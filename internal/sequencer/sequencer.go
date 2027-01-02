// Package sequencer orders transfers into epochs and ships each epoch to
// every shard. This milestone runs one sequencer; Raft replication comes later.
package sequencer

import (
	"context"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// ErrNotLeader is returned when a replica that is not the leader is asked to
// sequence an operation.
var ErrNotLeader = fmt.Errorf("sequencer: not leader")

const redirectPrefix = "redirect:"

// Replica is the Raft node that replicates epochs. A nil Replica keeps the
// unreplicated sequencer used by earlier milestones.
type Replica interface {
	Propose(payments []*pb.Payment) (*pb.Epoch, error)
	ProposeAsync(payments []*pb.Payment) (uint64, error)
	LeaderAddr() string
	Term() uint64
	IsLeader() bool
	CommittedFrom(from int64) []*pb.Epoch
	// ApplyBacklog is committed epochs not yet applied. Admission uses it
	// so a slow apply rejects new payments instead of stalling Raft.
	ApplyBacklog() int
}

// maxQueuedPayments is the inbox capacity. Submit rejects once it is full.
// At ~30k/s, 1024 payments is about 34ms of arrivals. Past it the client
// hears "overloaded" immediately.
const maxQueuedPayments = 1024

// maxApplyBacklog is the Milestone 4 apply-backlog count at 5ms epochs.
// Admission itself uses applyBacklogWindow.
const maxApplyBacklog = 8

// maxInflightEpochs is the Milestone 4 in-flight count at 5ms epochs.
// Admission itself uses inflightWindow.
const maxInflightEpochs = 12

// inflightWindow is queued epoch work the sequencer will hold. At 5ms
// epochs this is 12 epochs, the Milestone 4 value.
const inflightWindow = 60 * time.Millisecond

// applyBacklogWindow is committed work waiting on the apply loop. At 5ms
// epochs this is 8 epochs, the Milestone 4 value.
const applyBacklogWindow = 40 * time.Millisecond

// maxOutstandingPayments caps accepted payments that have not yet been
// answered. At 25k/s and a 30ms service time the sequencer holds about
// 750 payments. 1024 leaves room for seed-to-seed jitter and rejects
// before the queue can push accepted p99 through 100ms.
const maxOutstandingPayments = 1024

// RedirectError tells the client which address currently leads.
func RedirectError(addr string) error {
	if addr == "" {
		return status.Error(codes.Unavailable, "sequencer: no leader")
	}
	return status.Error(codes.FailedPrecondition, redirectPrefix+addr)
}

// ParseRedirect extracts a leader address from a redirect error.
func ParseRedirect(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	st, ok := status.FromError(err)
	if !ok {
		return "", false
	}
	msg := st.Message()
	if len(msg) > len(redirectPrefix) && msg[:len(redirectPrefix)] == redirectPrefix {
		return msg[len(redirectPrefix):], true
	}
	return "", false
}

// Escrow modes. Off runs the plain protocol. Every other mode promotes the
// hot accounts at startup and differs only in how slice balances are kept
// usable afterwards.
const (
	EscrowOff            = "off"
	EscrowStatic         = "static"
	EscrowStaticPeriodic = "static-periodic"
	EscrowOn             = "on"
)

// Config controls epoching and shard connections.
type Config struct {
	ShardAddrs []string
	NumShards  int
	// ShardReplicas is the number of processes per shard. Zero means 1.
	// ShardAddrs then holds NumShards*ShardReplicas addresses, shard-major.
	ShardReplicas int
	EpochMs       int
	EpochMax      int
	// FixedEpochs closes an epoch only at EpochMax or EpochMs after the
	// previous close stamp. Adaptive size-target and idle-gap closes stay
	// off. The cap is wall-clock time from the previous stamp, so a 1ms
	// fsync does not stretch a 5ms epoch to about 6ms.
	FixedEpochs bool
	// IdleGap closes an open epoch after this long with no new arrival.
	// Zero uses DefaultIdleGap. The close still waits for MinEpochGap.
	IdleGap time.Duration
	// MinEpochGap is the shortest time between epoch closes. Zero uses the
	// epoch-log sync latency, or 1ms when that latency is unset, so the
	// sequencer cannot ask the log for more syncs per second than it can do.
	MinEpochGap time.Duration
	LogPath     string
	InjectDelay time.Duration
	// DropReplyPct drops this percentage (0-100) of client replies after the
	// payment was applied. A dropped reply is never sent: the client waits
	// until its own deadline, as it would for a lost response. It exists to
	// force real retries of payments that already took effect.
	DropReplyPct float64
	// DropSeed seeds the drop decisions so a run is repeatable.
	DropSeed uint64

	// Escrow is one of the Escrow* modes; empty means off.
	Escrow string
	// HotAccounts are the accounts promoted in the first epoch.
	HotAccounts []string
	// EscrowSlices is the slice count per hot account; zero means one per
	// shard.
	EscrowSlices int
	// RebalanceEveryEpochs is the period of the static-periodic baseline: every
	// this many epochs each hot account is evened out across its slices. Zero
	// uses DefaultRebalanceEveryEpochs.
	RebalanceEveryEpochs int
	// NoFsync leaves epoch writes unsynced. The default is to fsync each epoch.
	NoFsync bool
	// GroupCommitMaxDelay waits this long to gather more epochs into one fsync.
	// Zero means the fsync itself is the batching window.
	GroupCommitMaxDelay time.Duration
	// FsyncSimLatency, when greater than zero, replaces each epoch sync with
	// a sleep of this duration. Zero uses the real disk sync.
	FsyncSimLatency time.Duration
	// Replica, if set, replicates each epoch through Raft before release.
	Replica Replica
}

// DefaultRebalanceEveryEpochs is 200 ms at the 1 ms minimum epoch gap.
const DefaultRebalanceEveryEpochs = 200

// DefaultIdleGap is the quiet time that closes a low-load epoch.
const DefaultIdleGap = 200 * time.Microsecond

// highRateIdle is the offered rate above which a short pause is treated as
// jitter. The idle gap then grows to highRateIdleGap so a busy stream stays
// open until the size target or the 5ms cap.
const highRateIdle = 15000

// highLoadEnter is the offered rate at which idle and size closes turn off.
// Above it, epochs close at the 5ms cap so a fast fsync cannot emit a short
// epoch. highLoadExit is lower so the mode does not flip every epoch.
const highLoadEnter = 15000
const highLoadExit = 12000

// highRateIdleGap is long enough to ignore replicated scheduling pauses and
// still shorter than the 5ms epoch cap.
const highRateIdleGap = 2 * time.Millisecond

// defaultMinEpochGap is used when the epoch log has no simulated sync latency.
const defaultMinEpochGap = time.Millisecond

// pending is one operation waiting for an epoch. reply and ctx are nil for
// the sequencer's own operations, which nobody waits on.
type pending struct {
	ctx      context.Context
	op       *pb.Payment
	reply    chan outcome
	admitted bool
}

type outcome struct {
	ok        bool
	reason    string
	duplicate bool
	balance   int64 // READ: the sum of the reported slices
	// dropped means the payment was applied but its reply is withheld.
	dropped bool
}

// opWait collects the reports for one operation. A transfer expects exactly
// one, from the shard that executes the debit.
type opWait struct {
	reply     chan outcome // nil: nobody is waiting
	admitted  bool
	kind      pb.OpKind
	reporters []int // shards whose report counts, each once
	seen      []bool
	expect    int
	got       int
	ok        bool
	reason    string
	dup       bool
	sum       int64
}

type epochWait struct {
	ops  []*opWait
	left int
	seen []bool
}

// Sequencer implements the Sequencer gRPC service.
type Sequencer struct {
	pb.UnimplementedSequencerServer
	cfg      Config
	log      *epochlog.Writer
	streams  []pb.Ledger_EpochStreamClient
	conns    []*grpc.ClientConn
	streamMu sync.Mutex

	inbox chan pending

	mu      sync.Mutex
	next    int64
	waiting map[int64]*epochWait
	dropRNG *rand.Rand // guarded by mu

	// table is built before the loop starts and never written afterwards,
	// so the loop goroutine may read it without a lock.
	table *escrow.Table

	// Rebalance operations asked for by shards, waiting for the next epoch.
	// donorTurn picks donors round-robin per account. Both guarded by mu.
	sysOps    []pending
	donorTurn map[string]int

	stop chan struct{}
	wg   sync.WaitGroup

	loopStarted bool
	loopDone    chan struct{}

	committed []*pb.Epoch
	leading   bool

	propQueue [][]pending
	inflight  chan struct{}

	inflightLimit int
	applyLimit    int

	outstanding atomic.Int64
	waitingN    atomic.Int64
	lastCloseNs atomic.Int64

	// capOnly is set by the epoch loop while the offered rate is high.
	// Idle and size closes stay off until the rate falls through highLoadExit.
	capOnly bool

	// offers records every Submit arrival, including payments admission
	// rejects. The size target uses this rate so a burst of overloaded
	// replies cannot shrink the next epoch.
	offerMu       sync.Mutex
	offerWindowNs int64
	offerCount    int64
	offerRateBits atomic.Uint64
	lastOfferNs   atomic.Int64

	// epochGapNs is the latest interval between epoch closes. Admission
	// uses it so the in-flight caps stay near 60ms and 40ms as the close
	// interval moves between the minimum gap and the 5ms cap.
	epochGapNs atomic.Int64

	sendMu   sync.Mutex
	senders  []chan *pb.Epoch
	sendWG   sync.WaitGroup
	sendOnce sync.Once

	diagBatch atomic.Int64
}

// closeDrainTimeout bounds how long Close waits for shards to acknowledge the
// epochs already logged.
const closeDrainTimeout = 10 * time.Second

// Start dials every shard, opens one epoch stream per shard, and begins
// closing epochs on the configured timer.
func Start(cfg Config) (*Sequencer, error) {
	if cfg.ShardReplicas <= 0 {
		cfg.ShardReplicas = 1
	}
	if cfg.NumShards <= 0 || len(cfg.ShardAddrs) != cfg.NumShards*cfg.ShardReplicas {
		return nil, fmt.Errorf("sequencer: shard address count must equal num shards times replicas")
	}
	if cfg.EpochMs <= 0 {
		cfg.EpochMs = 5
	}
	if cfg.EpochMax <= 0 {
		cfg.EpochMax = 4096
	}
	if cfg.IdleGap <= 0 {
		cfg.IdleGap = DefaultIdleGap
	}
	if cfg.MinEpochGap <= 0 {
		cfg.MinEpochGap = cfg.FsyncSimLatency
		if cfg.MinEpochGap <= 0 {
			cfg.MinEpochGap = defaultMinEpochGap
		}
	}
	if cfg.LogPath == "" {
		return nil, fmt.Errorf("sequencer: log path required")
	}
	switch cfg.Escrow {
	case "":
		cfg.Escrow = EscrowOff
	case EscrowOff, EscrowStatic, EscrowStaticPeriodic, EscrowOn:
	default:
		return nil, fmt.Errorf("sequencer: unknown escrow mode %q", cfg.Escrow)
	}
	if cfg.RebalanceEveryEpochs <= 0 {
		cfg.RebalanceEveryEpochs = DefaultRebalanceEveryEpochs
	}
	if cfg.EscrowSlices <= 0 || cfg.EscrowSlices > cfg.NumShards {
		cfg.EscrowSlices = cfg.NumShards
	}
	log, err := epochlog.CreateSimulated(cfg.LogPath, !cfg.NoFsync, cfg.GroupCommitMaxDelay, cfg.FsyncSimLatency)
	if err != nil {
		return nil, err
	}
	inflightLimit := epochSlots(inflightWindow, cfg.MinEpochGap)
	applyLimit := epochSlots(applyBacklogWindow, cfg.MinEpochGap)
	s := &Sequencer{
		cfg:     cfg,
		log:     log,
		inbox:   make(chan pending, maxQueuedPayments),
		next:    1,
		waiting: make(map[int64]*epochWait),
		dropRNG: rand.New(rand.NewPCG(cfg.DropSeed, cfg.DropSeed^0x9e3779b97f4a7c15)),
		table:   escrow.NewTable(cfg.NumShards),

		donorTurn: make(map[string]int),
		stop:      make(chan struct{}),
		loopDone:  make(chan struct{}),

		inflight:      make(chan struct{}, inflightLimit),
		inflightLimit: inflightLimit,
		applyLimit:    applyLimit,
	}
	if cfg.Replica == nil {
		if err := s.openStreams(); err != nil {
			s.Close()
			return nil, err
		}
		s.startSenders()
		s.leading = true
		s.promoteHot()
		s.wg.Add(1)
		s.loopStarted = true
		go s.loop()
		s.maybeDiag()
	}
	return s, nil
}

func (s *Sequencer) openStreams() error {
	s.streamMu.Lock()
	if len(s.streams) == 0 {
		s.streams = make([]pb.Ledger_EpochStreamClient, len(s.cfg.ShardAddrs))
		s.conns = make([]*grpc.ClientConn, len(s.cfg.ShardAddrs))
	}
	s.streamMu.Unlock()
	live := make([]int, s.cfg.NumShards)
	for i := range s.cfg.ShardAddrs {
		if s.ensureStream(i) {
			live[i/s.replicas()]++
		}
	}
	for shard, n := range live {
		if n == 0 {
			return fmt.Errorf("sequencer: no replica of shard %d accepted an epoch stream", shard)
		}
	}
	return nil
}

func (s *Sequencer) replicas() int {
	if s.cfg.ShardReplicas <= 0 {
		return 1
	}
	return s.cfg.ShardReplicas
}

func (s *Sequencer) ensureStream(i int) bool {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if i < 0 || i >= len(s.streams) {
		return false
	}
	if s.streams[i] != nil {
		return true
	}
	addr := s.cfg.ShardAddrs[i]
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	opts = append(opts, rpcdelay.DialOptions(s.cfg.InjectDelay)...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return false
	}
	// The stream lives until the connection closes. A timeout context would
	// cancel it as soon as EpochStream returned.
	stream, err := pb.NewLedgerClient(conn).EpochStream(context.Background())
	if err != nil {
		_ = conn.Close()
		return false
	}
	if s.conns[i] != nil {
		_ = s.conns[i].Close()
	}
	s.conns[i] = conn
	s.streams[i] = stream
	s.wg.Add(1)
	go s.recvLoop(i/s.replicas(), stream)
	return true
}

func (s *Sequencer) dropStream(i int, stream pb.Ledger_EpochStreamClient) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if i < 0 || i >= len(s.streams) || s.streams[i] != stream {
		return
	}
	s.streams[i] = nil
	if s.conns[i] != nil {
		_ = s.conns[i].Close()
		s.conns[i] = nil
	}
}

func (s *Sequencer) promoteHot() {
	if s.cfg.Escrow == EscrowOff || len(s.cfg.HotAccounts) == 0 {
		return
	}
	var ops []pending
	for _, acct := range s.cfg.HotAccounts {
		if _, fresh := s.table.Promote(acct, s.cfg.EscrowSlices); !fresh {
			continue
		}
		ops = append(ops, pending{op: &pb.Payment{
			Kind:    pb.OpKind_OP_PROMOTE,
			Account: acct,
			Slices:  int32(s.cfg.EscrowSlices),
		}})
	}
	if len(ops) > 0 {
		s.closeEpoch(ops)
	}
}

// BecomeLeader opens shard streams and starts epoching after a Raft election.
func (s *Sequencer) BecomeLeader() {
	s.mu.Lock()
	if s.leading {
		s.mu.Unlock()
		return
	}
	s.leading = true
	s.mu.Unlock()
	s.streamMu.Lock()
	opened := len(s.streams) > 0
	s.streamMu.Unlock()
	if !opened {
		if err := s.openStreams(); err != nil {
			return
		}
	}
	s.startSenders()
	s.rebuildEscrowFromLog()
	s.promoteHot()
	s.mu.Lock()
	startLoop := !s.loopStarted
	if startLoop {
		s.loopStarted = true
		s.wg.Add(1)
	}
	s.mu.Unlock()
	if startLoop {
		go s.loop()
		s.maybeDiag()
	}
}

func (s *Sequencer) maybeDiag() {
	if os.Getenv("RAFT_DIAG") != "1" {
		return
	}
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		var inboxMax, propMax, inflightMax, sendMax int
		for {
			select {
			case <-s.stop:
				log.Printf("seq diag: summary inbox_max=%d prop_max=%d inflight_max=%d send_max=%d", inboxMax, propMax, inflightMax, sendMax)
				return
			case <-tick.C:
				inbox := len(s.inbox)
				s.mu.Lock()
				prop := len(s.propQueue)
				s.mu.Unlock()
				inflight := len(s.inflight)
				s.sendMu.Lock()
				send := 0
				for _, ch := range s.senders {
					if ch != nil && len(ch) > send {
						send = len(ch)
					}
				}
				s.sendMu.Unlock()
				if inbox > inboxMax {
					inboxMax = inbox
				}
				if prop > propMax {
					propMax = prop
				}
				if inflight > inflightMax {
					inflightMax = inflight
				}
				if send > sendMax {
					sendMax = send
				}
				log.Printf("seq diag: inbox=%d batch=%d propQ=%d inflight=%d/%d sender_max=%d/256",
					inbox, s.diagBatch.Load(), prop, inflight, s.maxInflight(), send)
			}
		}
	}()
}

// rebuildEscrowFromLog restores the escrow table from committed PROMOTE
// operations. A follower that becomes leader never ran the original promote
// epoch, so its table would otherwise route hot accounts as plain balances.
func (s *Sequencer) rebuildEscrowFromLog() {
	s.mu.Lock()
	eps := append([]*pb.Epoch(nil), s.committed...)
	s.mu.Unlock()
	for _, ep := range eps {
		for _, p := range ep.GetPayments() {
			if p.GetKind() == pb.OpKind_OP_PROMOTE {
				s.table.Promote(p.GetAccount(), int(p.GetSlices()))
			}
		}
	}
}

// BecomeFollower stops accepting new epochs on this node.
func (s *Sequencer) BecomeFollower() {
	s.mu.Lock()
	s.leading = false
	pending := s.propQueue
	s.propQueue = nil
	s.mu.Unlock()
	for _, batch := range pending {
		for _, item := range batch {
			if item.reply != nil {
				item.reply <- outcome{reason: "not_leader"}
			}
			s.release(item.admitted)
		}
	}
	for {
		select {
		case <-s.inflight:
		default:
			return
		}
	}
}

// RestoreCommitted reloads the committed epoch list after a Raft restart.
// It does not release those epochs to shards; shards already applied them
// or will catch up from FetchEpochs.
func (s *Sequencer) RestoreCommitted(eps []*pb.Epoch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = append([]*pb.Epoch(nil), eps...)
	if n := len(eps); n > 0 {
		s.next = eps[n-1].GetNumber() + 1
	}
}

// RecordCommitted appends a committed epoch to the checker log.
// A Raft-backed sequencer writes without a second fsync: the epoch is already
// durable in the Raft log. Close still syncs the checker file.
func (s *Sequencer) RecordCommitted(ep *pb.Epoch) error {
	s.mu.Lock()
	s.committed = append(s.committed, ep)
	s.mu.Unlock()
	if s.log == nil {
		return nil
	}
	if s.cfg.Replica != nil {
		return s.log.AppendWritten(ep)
	}
	return s.log.Append(ep)
}

// ReleaseCommitted registers client waiters for a committed epoch and queues
// it to the shard senders. Apply and send stay in epoch order.
func (s *Sequencer) ReleaseCommitted(ep *pb.Epoch) {
	s.mu.Lock()
	leading := s.leading
	var batch []pending
	ok := false
	if leading && len(s.propQueue) > 0 {
		batch = s.propQueue[0]
		s.propQueue = s.propQueue[1:]
		ok = true
	}
	if ep.GetNumber() >= s.next {
		s.next = ep.GetNumber() + 1
	}
	s.mu.Unlock()
	if !leading || !ok {
		if ok {
			select {
			case <-s.inflight:
			default:
			}
		}
		return
	}
	s.armEpoch(ep, batch)
	_ = s.sendEpoch(ep)
	select {
	case <-s.inflight:
	default:
	}
}

// Close stops epoching and closes shard connections.
//
// An epoch is written to the log before it is sent, so the log is only a
// faithful record of what the shards applied if no epoch is cut off between
// the two. Close therefore stops the loop first, so no new epoch starts and
// the one in progress finishes, then waits until every shard has acknowledged
// every epoch that was logged, and only then closes the streams and the log.
func (s *Sequencer) Close() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	if s.loopStarted {
		<-s.loopDone
		s.waitInflight()
		s.stopSenders()
		deadline := time.Now().Add(closeDrainTimeout)
		for time.Now().Before(deadline) {
			s.mu.Lock()
			outstanding := len(s.waiting)
			s.mu.Unlock()
			if outstanding == 0 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
	} else {
		s.stopSenders()
	}
	s.streamMu.Lock()
	conns := append([]*grpc.ClientConn(nil), s.conns...)
	s.streamMu.Unlock()
	for _, c := range conns {
		if c != nil {
			_ = c.Close()
		}
	}
	_ = s.log.Close()
}

func (s *Sequencer) redirect() error {
	if s.cfg.Replica == nil || s.cfg.Replica.IsLeader() {
		return nil
	}
	return RedirectError(s.cfg.Replica.LeaderAddr())
}

// Submit holds the client until the payer shard reports this payment.
func (s *Sequencer) Submit(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if err := s.redirect(); err != nil {
		return nil, err
	}
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: "invalid_amount"}, nil
	}
	out, err := s.await(ctx, &pb.Payment{
		IdempotencyKey: req.GetIdempotencyKey(),
		From:           req.GetFrom(),
		To:             req.GetTo(),
		AmountCents:    req.GetAmountCents(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.TransferResult{Ok: out.ok, Reason: out.reason, Duplicate: out.duplicate}, nil
}

// Read returns an account's balance as of a READ operation placed in the log.
// For an escrowed account no single shard knows the balance: every slice shard
// reports its slice at that log position and the sequencer adds them. The read
// therefore sees exactly the operations sequenced before it.
func (s *Sequencer) Read(ctx context.Context, req *pb.BalanceRequest) (*pb.BalanceResult, error) {
	if err := s.redirect(); err != nil {
		return nil, err
	}
	out, err := s.await(ctx, &pb.Payment{Kind: pb.OpKind_OP_READ, Account: req.GetAccount()})
	if err != nil {
		return nil, err
	}
	if !out.ok {
		return nil, status.Errorf(codes.NotFound, "read %q: %s", req.GetAccount(), out.reason)
	}
	return &pb.BalanceResult{BalanceCents: out.balance}, nil
}

// FetchEpochs returns committed epochs from from_seq onward.
func (s *Sequencer) FetchEpochs(ctx context.Context, req *pb.FetchEpochsRequest) (*pb.FetchEpochsResponse, error) {
	if err := s.redirect(); err != nil {
		return nil, err
	}
	from := req.GetFromSeq()
	var epochs []*pb.Epoch
	term := uint64(1)
	if s.cfg.Replica != nil {
		epochs = s.cfg.Replica.CommittedFrom(from)
		term = s.cfg.Replica.Term()
	} else {
		s.mu.Lock()
		for _, ep := range s.committed {
			if ep.GetNumber() >= from {
				epochs = append(epochs, ep)
			}
		}
		s.mu.Unlock()
	}
	return &pb.FetchEpochsResponse{Epochs: epochs, Term: term}, nil
}

// Leader reports the current leader.
func (s *Sequencer) Leader(context.Context, *pb.Empty) (*pb.LeaderInfo, error) {
	if s.cfg.Replica == nil {
		return &pb.LeaderInfo{Term: 1}, nil
	}
	return &pb.LeaderInfo{Addr: s.cfg.Replica.LeaderAddr(), Term: s.cfg.Replica.Term()}, nil
}

// overloaded is true when queued or in-flight work is past the measured
// bound. The caller rejects before enqueue, so a payment is never accepted
// and dropped later.
func (s *Sequencer) overloaded() bool {
	if len(s.inbox) >= maxQueuedPayments {
		return true
	}
	if s.inflightBusy() {
		return true
	}
	if s.applyBusy() {
		return true
	}
	if s.outstanding.Load() >= maxOutstandingPayments {
		return true
	}
	return false
}

func (s *Sequencer) admit() bool {
	for {
		n := s.outstanding.Load()
		if n >= maxOutstandingPayments {
			return false
		}
		if s.outstanding.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (s *Sequencer) release(admitted bool) {
	if admitted {
		s.outstanding.Add(-1)
	}
}

// await sequences one operation and waits for its outcome.
func (s *Sequencer) await(ctx context.Context, op *pb.Payment) (outcome, error) {
	s.noteOffer(time.Now())
	if s.overloaded() || !s.admit() {
		return outcome{reason: "overloaded"}, nil
	}
	reply := make(chan outcome, 1)
	select {
	case s.inbox <- pending{ctx: ctx, op: op, reply: reply, admitted: true}:
	default:
		s.release(true)
		return outcome{reason: "overloaded"}, nil
	case <-ctx.Done():
		s.release(true)
		return outcome{}, ctx.Err()
	case <-s.stop:
		s.release(true)
		return outcome{}, fmt.Errorf("sequencer: stopped")
	}
	select {
	case out := <-reply:
		if out.dropped {
			// The payment is applied; the reply is lost. The caller sees
			// only its own deadline.
			select {
			case <-ctx.Done():
				return outcome{}, ctx.Err()
			case <-s.stop:
				return outcome{}, fmt.Errorf("sequencer: stopped")
			}
		}
		return out, nil
	case <-ctx.Done():
		return outcome{}, ctx.Err()
	case <-s.stop:
		return outcome{}, fmt.Errorf("sequencer: stopped")
	}
}

func (s *Sequencer) loop() {
	defer s.wg.Done()
	defer close(s.loopDone)
	capDur := time.Duration(s.cfg.EpochMs) * time.Millisecond
	timer := time.NewTimer(capDur)
	defer timer.Stop()
	var batch []pending
	var opened, lastArrival, lastClose time.Time
	flush := func() {
		live := batch[:0]
		for _, item := range batch {
			if item.ctx != nil && item.ctx.Err() != nil {
				s.release(item.admitted)
				continue
			}
			live = append(live, item)
		}
		batch = live

		// The sequencer's own operations go first, so a rebalance asked for
		// in one epoch is in effect before that epoch's payments.
		s.mu.Lock()
		sys := s.sysOps
		s.sysOps = nil
		if s.cfg.Escrow == EscrowStaticPeriodic && s.next%int64(s.cfg.RebalanceEveryEpochs) == 0 {
			sys = append(sys, evenOutOps(s.table)...)
		}
		s.mu.Unlock()
		if len(batch) == 0 && len(sys) == 0 {
			return
		}
		ops := append(sys, batch...)
		if s.cfg.Replica != nil {
			s.proposeReplicated(ops)
		} else {
			s.closeEpoch(ops)
		}
		batch = nil
		opened = time.Time{}
		now := time.Now()
		if !lastClose.IsZero() {
			s.epochGapNs.Store(now.Sub(lastClose).Nanoseconds())
		}
		lastClose = now
		s.diagBatch.Store(0)
	}
	arm := func() {
		d := s.nextCloseWait(batch, opened, lastArrival, lastClose, s.offeredRate(), capDur)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
	}
	for {
		select {
		case <-s.stop:
			flush()
			return
		case item := <-s.inbox:
			s.mu.Lock()
			leading := s.leading || s.cfg.Replica == nil
			s.mu.Unlock()
			if !leading {
				if item.reply != nil {
					item.reply <- outcome{reason: "not_leader"}
				}
				s.release(item.admitted)
				continue
			}
			if item.ctx != nil && item.ctx.Err() != nil {
				s.release(item.admitted)
				continue
			}
			now := time.Now()
			if len(batch) == 0 {
				opened = now
			}
			batch = append(batch, item)
			lastArrival = now
			rate := s.offeredRate()
			s.diagBatch.Store(int64(len(batch)))
			if s.shouldClose(batch, opened, lastArrival, lastClose, rate, capDur, now) || s.sysOnlyReady(batch, lastClose, now) {
				flush()
			}
			arm()
		case now := <-timer.C:
			rate := s.offeredRate()
			if s.shouldClose(batch, opened, lastArrival, lastClose, rate, capDur, now) || s.sysOnlyReady(batch, lastClose, now) {
				flush()
			}
			arm()
		}
	}
}

func (s *Sequencer) noteOffer(now time.Time) {
	ns := now.UnixNano()
	s.lastOfferNs.Store(ns)
	s.offerMu.Lock()
	if s.offerWindowNs == 0 {
		s.offerWindowNs = ns
	}
	s.offerCount++
	elapsed := ns - s.offerWindowNs
	if elapsed >= int64(20*time.Millisecond) {
		rate := float64(s.offerCount) / (float64(elapsed) / 1e9)
		s.offerRateBits.Store(math.Float64bits(rate))
		s.offerWindowNs = ns
		s.offerCount = 0
	}
	s.offerMu.Unlock()
}

func (s *Sequencer) offeredRate() float64 {
	last := s.lastOfferNs.Load()
	if last == 0 || time.Now().UnixNano()-last > int64(20*time.Millisecond) {
		return 0
	}
	return math.Float64frombits(s.offerRateBits.Load())
}

func arrivalRate(arrivals []time.Time, now time.Time) float64 {
	if len(arrivals) < 2 {
		return 0
	}
	span := now.Sub(arrivals[0]).Seconds()
	if span <= 0 {
		return 0
	}
	return float64(len(arrivals)-1) / span
}

// epochSlots is how many epochs fit in window at gap. The inflight channel
// is sized from the minimum gap so a short epoch can still fill the time
// window. At 5ms, 60ms is 12 slots and 40ms is 8 slots.
func epochSlots(window, gap time.Duration) int {
	if gap <= 0 {
		gap = 5 * time.Millisecond
	}
	n := int(window / gap)
	if n < 1 {
		n = 1
	}
	return n
}

func (s *Sequencer) liveEpochGap() time.Duration {
	gap := time.Duration(s.epochGapNs.Load())
	minGap := s.cfg.MinEpochGap
	if minGap <= 0 {
		minGap = defaultMinEpochGap
	}
	if gap < minGap {
		gap = minGap
	}
	cap := time.Duration(s.cfg.EpochMs) * time.Millisecond
	if cap <= 0 {
		cap = 5 * time.Millisecond
	}
	if gap > cap {
		gap = cap
	}
	return gap
}

func (s *Sequencer) maxInflight() int {
	if s.inflightLimit > 0 {
		return epochSlots(inflightWindow, s.liveEpochGap())
	}
	return maxInflightEpochs
}

func (s *Sequencer) maxApply() int {
	if s.applyLimit > 0 {
		return epochSlots(applyBacklogWindow, s.liveEpochGap())
	}
	return maxApplyBacklog
}

func (s *Sequencer) inflightBusy() bool {
	n := s.waitingN.Load()
	if queued := int64(len(s.inflight)); queued > n {
		n = queued
	}
	if s.inflightLimit <= 0 {
		return n >= int64(maxInflightEpochs)
	}
	return time.Duration(n)*s.liveEpochGap() >= inflightWindow
}

func (s *Sequencer) applyBusy() bool {
	if s.cfg.Replica == nil {
		return false
	}
	n := s.cfg.Replica.ApplyBacklog()
	if s.applyLimit <= 0 {
		return n >= maxApplyBacklog
	}
	return time.Duration(n)*s.liveEpochGap() >= applyBacklogWindow
}

func (s *Sequencer) stampClose() int64 {
	now := time.Now().UnixNano()
	for {
		last := s.lastCloseNs.Load()
		if now <= last {
			now = last + 1
		}
		if s.lastCloseNs.CompareAndSwap(last, now) {
			return now
		}
	}
}

func (s *Sequencer) idleGap(rate float64) time.Duration {
	gap := s.cfg.IdleGap
	if gap <= 0 {
		gap = DefaultIdleGap
	}
	if rate >= highRateIdle && gap < highRateIdleGap {
		return highRateIdleGap
	}
	return gap
}

func (s *Sequencer) idleDue(rate float64, now time.Time) bool {
	last := s.lastOfferNs.Load()
	if last == 0 || len(s.inbox) != 0 {
		return false
	}
	return now.UnixNano()-last >= s.idleGap(rate).Nanoseconds()
}

func sizeTarget(rate float64, cap time.Duration, epochMax int) int {
	n := int(rate * cap.Seconds())
	if n < 1 {
		n = 1
	}
	if n > epochMax {
		n = epochMax
	}
	return n
}

// sysOnlyReady closes an epoch that carries only sequencer operations, such as
// a rebalance asked for after the client batch has already been logged.
func (s *Sequencer) sysOnlyReady(batch []pending, lastClose, now time.Time) bool {
	if len(batch) != 0 {
		return false
	}
	if !lastClose.IsZero() && now.Sub(lastClose) < s.cfg.MinEpochGap {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sysOps) > 0
}

func (s *Sequencer) shouldClose(batch []pending, opened, lastArrival, lastClose time.Time, rate float64, capDur time.Duration, now time.Time) bool {
	if len(batch) == 0 {
		return false
	}
	if !lastClose.IsZero() && now.Sub(lastClose) < s.cfg.MinEpochGap {
		return false
	}
	if len(batch) >= s.cfg.EpochMax {
		return true
	}
	if s.cfg.FixedEpochs {
		return s.fixedCapDue(opened, capDur, now)
	}
	capDue := !opened.IsZero() && now.Sub(opened) >= capDur
	target := sizeTarget(rate, capDur, s.cfg.EpochMax)
	sizeDue := target >= 2 && len(batch) >= target
	if s.highLoad(rate) {
		// Size target is offered-rate times the 5ms cap, so the two
		// closes name the same batch. Waiting for the cap stops the
		// size target from firing early on payments queued during fsync.
		// The cap is 5ms after the previous close stamp, matching a
		// fixed 5ms epoch. Measuring from opened would add the previous
		// fsync and stretch every epoch to about 6ms.
		return s.fixedCapDue(opened, capDur, now)
	}
	// A size target of 1 would close every payment as its own epoch before
	// the arrival-rate estimate has seen the load. Low load closes on the
	// idle gap instead.
	if sizeDue {
		return true
	}
	// Idle means no Submit has arrived for the idle gap. Dequeue time is
	// the wrong clock: the loop can be busy while new payments are arriving.
	// At a high offered rate a 200µs pause is normal jitter, and closing on
	// it splits the batch the size target is filling.
	if s.idleDue(rate, now) {
		return true
	}
	return capDue
}

// highLoad reports whether idle and size closes are suppressed. The epoch
// loop is the only caller, so the mode bit needs no lock.
func (s *Sequencer) highLoad(rate float64) bool {
	if s.capOnly {
		if rate > 0 && rate < highLoadExit {
			s.capOnly = false
		}
	} else if rate >= highLoadEnter {
		s.capOnly = true
	}
	return s.capOnly
}

// fixedCapDue closes a fixed epoch EpochMs after the previous close stamp.
// Measuring from opened would add the previous fsync to every epoch, because
// the next epoch opens only after that fsync returns.
func (s *Sequencer) fixedCapDue(opened time.Time, capDur time.Duration, now time.Time) bool {
	if stamp := s.lastCloseNs.Load(); stamp != 0 {
		return now.UnixNano()-stamp >= capDur.Nanoseconds()
	}
	return !opened.IsZero() && now.Sub(opened) >= capDur
}

func (s *Sequencer) nextCloseWait(batch []pending, opened, lastArrival, lastClose time.Time, rate float64, capDur time.Duration) time.Duration {
	now := time.Now()
	if len(batch) == 0 {
		if s.sysOnlyReady(batch, lastClose, now) {
			return 50 * time.Microsecond
		}
		return s.cfg.MinEpochGap
	}
	if s.shouldClose(batch, opened, lastArrival, lastClose, rate, capDur, now) {
		return 50 * time.Microsecond
	}
	wait := capDur
	if s.cfg.FixedEpochs || s.highLoad(rate) {
		if stamp := s.lastCloseNs.Load(); stamp != 0 {
			if left := capDur - time.Duration(now.UnixNano()-stamp); left < wait {
				wait = left
			}
		} else if !opened.IsZero() {
			if left := capDur - now.Sub(opened); left < wait {
				wait = left
			}
		}
	} else if !opened.IsZero() {
		if left := capDur - now.Sub(opened); left < wait {
			wait = left
		}
	}
	if !s.cfg.FixedEpochs && !s.highLoad(rate) {
		if last := s.lastOfferNs.Load(); last != 0 {
			idleLeft := s.idleGap(rate) - time.Duration(now.UnixNano()-last)
			if idleLeft < wait {
				wait = idleLeft
			}
		}
	}
	if !lastClose.IsZero() {
		if left := s.cfg.MinEpochGap - now.Sub(lastClose); left > wait {
			wait = left
		}
	}
	if wait < 50*time.Microsecond {
		wait = 50 * time.Microsecond
	}
	return wait
}

func (s *Sequencer) closeEpoch(batch []pending) {
	var payments []*pb.Payment
	for _, item := range batch {
		payments = append(payments, item.op)
	}

	var ep *pb.Epoch
	if s.cfg.Replica != nil {
		committed, err := s.cfg.Replica.Propose(payments)
		if err != nil {
			for _, item := range batch {
				if item.reply != nil {
					item.reply <- outcome{reason: "not_leader"}
				}
				s.release(item.admitted)
			}
			return
		}
		ep = committed
		ep.Term = s.cfg.Replica.Term()
	} else {
		s.mu.Lock()
		num := s.next
		s.next++
		s.mu.Unlock()
		ep = &pb.Epoch{Number: num, Payments: payments, Term: 1, ClosedUnixNano: s.stampClose()}
		if err := s.RecordCommitted(ep); err != nil {
			for _, item := range batch {
				if item.reply != nil {
					item.reply <- outcome{reason: "log_error"}
				}
				s.release(item.admitted)
			}
			return
		}
	}

	s.armEpoch(ep, batch)

	if err := s.sendEpoch(ep); err != nil {
		s.failEpoch(ep.GetNumber(), "stream_error")
	}
}

func (s *Sequencer) proposeReplicated(batch []pending) {
	if s.inflightBusy() {
		for _, item := range batch {
			if item.reply != nil {
				item.reply <- outcome{reason: "overloaded"}
			}
			s.release(item.admitted)
		}
		return
	}
	select {
	case <-s.stop:
		for _, item := range batch {
			if item.reply != nil {
				item.reply <- outcome{reason: "not_leader"}
			}
			s.release(item.admitted)
		}
		return
	case s.inflight <- struct{}{}:
	default:
		for _, item := range batch {
			if item.reply != nil {
				item.reply <- outcome{reason: "overloaded"}
			}
			s.release(item.admitted)
		}
		return
	}
	var payments []*pb.Payment
	for _, item := range batch {
		payments = append(payments, item.op)
	}
	s.mu.Lock()
	s.propQueue = append(s.propQueue, batch)
	s.next++
	s.mu.Unlock()
	if _, err := s.cfg.Replica.ProposeAsync(payments); err != nil {
		s.mu.Lock()
		if n := len(s.propQueue); n > 0 {
			s.propQueue = s.propQueue[:n-1]
		}
		s.mu.Unlock()
		select {
		case <-s.inflight:
		default:
		}
		for _, item := range batch {
			if item.reply != nil {
				item.reply <- outcome{reason: "not_leader"}
			}
			s.release(item.admitted)
		}
	}
}

func (s *Sequencer) waitInflight() {
	deadline := time.Now().Add(closeDrainTimeout)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		left := len(s.propQueue)
		s.mu.Unlock()
		if left == 0 && len(s.inflight) == 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (s *Sequencer) armEpoch(ep *pb.Epoch, batch []pending) {
	s.mu.Lock()
	if ep.GetNumber() >= s.next {
		s.next = ep.GetNumber() + 1
	}
	wait := &epochWait{ops: make([]*opWait, len(batch)), left: s.cfg.NumShards, seen: make([]bool, s.cfg.NumShards)}
	for i, item := range batch {
		w := &opWait{reply: item.reply, admitted: item.admitted, kind: item.op.GetKind(), ok: true, seen: make([]bool, s.cfg.NumShards)}
		switch w.kind {
		case pb.OpKind_OP_TRANSFER:
			w.reporters = []int{ReporterShard(s.table, item.op.GetFrom(), item.op.GetTo())}
		case pb.OpKind_OP_READ:
			w.reporters = readers(s.table, item.op.GetAccount(), s.cfg.NumShards)
		}
		w.expect = len(w.reporters)
		wait.ops[i] = w
	}
	s.waiting[ep.GetNumber()] = wait
	s.waitingN.Add(1)
	s.mu.Unlock()
}

func (s *Sequencer) startSenders() {
	s.sendOnce.Do(func() {
		s.sendMu.Lock()
		defer s.sendMu.Unlock()
		s.senders = make([]chan *pb.Epoch, len(s.cfg.ShardAddrs))
		for i := range s.cfg.ShardAddrs {
			ch := make(chan *pb.Epoch, 256)
			s.senders[i] = ch
			s.sendWG.Add(1)
			go s.peerSendLoop(i, ch)
		}
	})
}

func (s *Sequencer) stopSenders() {
	s.sendMu.Lock()
	senders := s.senders
	s.senders = nil
	s.sendMu.Unlock()
	for _, ch := range senders {
		if ch != nil {
			close(ch)
		}
	}
	s.sendWG.Wait()
}

func (s *Sequencer) peerSendLoop(i int, ch <-chan *pb.Epoch) {
	defer s.sendWG.Done()
	for ep := range ch {
		_ = s.sendOne(i, ep)
	}
}

// sendEpoch queues ep on every per-peer sender and returns without waiting
// for the twelve shard replicas. A replica that misses the epoch fetches the
// gap from the sequencer. One live replica is enough for a shard.
func (s *Sequencer) sendEpoch(ep *pb.Epoch) error {
	s.sendMu.Lock()
	senders := append([]chan *pb.Epoch(nil), s.senders...)
	s.sendMu.Unlock()
	if len(senders) == 0 {
		return fmt.Errorf("sequencer: epoch senders are not running")
	}
	closing := false
	select {
	case <-s.stop:
		closing = true
	default:
	}
	for _, ch := range senders {
		if ch == nil {
			continue
		}
		if closing {
			ch <- ep
			continue
		}
		select {
		case ch <- ep:
		default:
			// A full sender must not stall apply or Raft Ready. The replica
			// fetches the gap from the committed log.
		}
	}
	return nil
}

const streamSendTimeout = 200 * time.Millisecond

func (s *Sequencer) sendOne(i int, ep *pb.Epoch) bool {
	if !s.ensureStream(i) {
		return false
	}
	s.streamMu.Lock()
	stream := s.streams[i]
	s.streamMu.Unlock()
	if stream == nil {
		return false
	}
	if err := sendStream(stream, ep); err != nil {
		s.dropStream(i, stream)
		if !s.ensureStream(i) {
			return false
		}
		s.streamMu.Lock()
		stream = s.streams[i]
		s.streamMu.Unlock()
		if stream == nil || sendStream(stream, ep) != nil {
			if stream != nil {
				s.dropStream(i, stream)
			}
			return false
		}
	}
	return true
}

func sendStream(stream pb.Ledger_EpochStreamClient, ep *pb.Epoch) error {
	done := make(chan error, 1)
	go func() { done <- stream.Send(ep) }()
	select {
	case err := <-done:
		return err
	case <-time.After(streamSendTimeout):
		return fmt.Errorf("sequencer: epoch stream send timed out")
	}
}

func (s *Sequencer) failEpoch(num int64, reason string) {
	s.mu.Lock()
	wait := s.waiting[num]
	delete(s.waiting, num)
	if wait != nil {
		s.waitingN.Add(-1)
		for _, w := range wait.ops {
			if w.admitted {
				w.admitted = false
				s.release(true)
			}
		}
	}
	s.mu.Unlock()
	if wait == nil {
		return
	}
	for _, w := range wait.ops {
		if w.reply != nil {
			w.reply <- outcome{reason: reason}
		}
	}
}

func (s *Sequencer) recvLoop(shard int, stream pb.Ledger_EpochStreamClient) {
	defer s.wg.Done()
	for {
		batch, err := stream.Recv()
		if err != nil {
			return
		}
		s.noteShardBatch(shard, batch)
	}
}

func (s *Sequencer) noteShardBatch(shard int, batch *pb.EpochResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wait := s.waiting[batch.GetEpoch()]
	if wait == nil {
		return
	}
	for _, r := range batch.GetResults() {
		idx := int(r.GetIndex())
		if idx < 0 || idx >= len(wait.ops) {
			continue
		}
		w := wait.ops[idx]
		if w.got >= w.expect || shard >= len(w.seen) || w.seen[shard] || !slices.Contains(w.reporters, shard) {
			continue
		}
		w.seen[shard] = true
		w.got++
		w.sum += r.GetBalanceCents()
		w.ok = w.ok && r.GetOk()
		if !r.GetOk() {
			w.reason = r.GetReason()
		}
		w.dup = r.GetDuplicate()
		if w.got < w.expect || w.reply == nil {
			continue
		}
		out := outcome{ok: w.ok, reason: w.reason, duplicate: w.dup, balance: w.sum}
		// Only a transfer has a retry to provoke.
		if w.kind == pb.OpKind_OP_TRANSFER && s.cfg.DropReplyPct > 0 && s.dropRNG.Float64()*100 < s.cfg.DropReplyPct {
			out = outcome{dropped: true}
		}
		select {
		case w.reply <- out:
		default:
		}
		if w.admitted {
			w.admitted = false
			s.release(true)
		}
	}
	for _, rq := range batch.GetRebalanceRequests() {
		s.queueRebalance(rq.GetAccount(), int(rq.GetShard()))
	}
	if wait.seen == nil {
		wait.left--
		if wait.left <= 0 {
			delete(s.waiting, batch.GetEpoch())
			s.waitingN.Add(-1)
		}
		return
	}
	if shard >= 0 && shard < len(wait.seen) && !wait.seen[shard] {
		wait.seen[shard] = true
		wait.left--
		if wait.left <= 0 {
			delete(s.waiting, batch.GetEpoch())
			s.waitingN.Add(-1)
		}
	}
}

// evenOutOps returns the operations that make every hot account's slices
// equal, up to integer rounding. Per account, with home h and slice shards
// s_1..s_{S-1}:
//
//	collect: for each s_i, REBALANCE(donor s_i, recipient h, divisor 1)
//	spread:  for k = 1..S-1, REBALANCE(donor h, recipient s_k, divisor S-k+1)
//
// After collecting, h holds the whole balance T. Giving s_1 a 1/S share of T,
// then s_2 a 1/(S-1) share of what is left, and so on leaves every slice with
// about T/S. The operations are ordinary REBALANCEs, so shards need nothing
// special to apply them.
func evenOutOps(t *escrow.Table) []pending {
	var ops []pending
	add := func(account string, donor, recipient, divisor int) {
		ops = append(ops, pending{op: &pb.Payment{
			Kind:      pb.OpKind_OP_REBALANCE,
			Account:   account,
			Donor:     int32(donor),
			Recipient: int32(recipient),
			Divisor:   int32(divisor),
		}})
	}
	for _, acct := range t.Accounts() {
		info, _ := t.Escrowed(acct)
		n := len(info.Shards)
		if n < 2 {
			continue
		}
		for _, sh := range info.Shards[1:] {
			add(acct, sh, info.Home, 1)
		}
		for k := 1; k < n; k++ {
			add(acct, info.Home, info.Shards[k], n-k+1)
		}
	}
	return ops
}

// queueRebalance turns a shard's request into a REBALANCE operation: the
// recipient is the asking shard, the donor is the next other slice shard in
// round-robin order, and the donor gives half its slice. The choice is made
// here, once, and written to the log; no shard repeats it from its own state.
// The caller holds s.mu.
func (s *Sequencer) queueRebalance(account string, recipient int) {
	if s.cfg.Escrow != EscrowOn {
		return
	}
	info, ok := s.table.Escrowed(account)
	if !ok || !info.HasSlice(recipient) {
		return
	}
	var donors []int
	for _, sh := range info.Shards {
		if sh != recipient {
			donors = append(donors, sh)
		}
	}
	if len(donors) == 0 {
		return
	}
	donor := donors[s.donorTurn[account]%len(donors)]
	s.donorTurn[account]++
	s.sysOps = append(s.sysOps, pending{op: &pb.Payment{
		Kind:      pb.OpKind_OP_REBALANCE,
		Account:   account,
		Donor:     int32(donor),
		Recipient: int32(recipient),
		Divisor:   2,
	}})
}

// readers lists the shards that report a READ: every shard holding a slice of
// an escrowed account, or the home shard of a plain one.
func readers(t *escrow.Table, account string, numShards int) []int {
	if info, ok := t.Escrowed(account); ok {
		return info.Shards
	}
	return []int{shardmap.ShardOf(account, numShards)}
}

// ReporterShard returns the shard whose result answers a payment: the shard
// that executes the debit. It is the same escrow.Table.Route the shards use to
// decide who executes, so the sequencer waits for the shard that decides.
func ReporterShard(t *escrow.Table, from, to string) int {
	return t.Route(from, to).Debit
}
