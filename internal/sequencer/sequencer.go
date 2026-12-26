// Package sequencer orders transfers into epochs and ships each epoch to
// every shard. This milestone runs one sequencer; Raft replication comes later.
package sequencer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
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
	ShardAddrs  []string
	NumShards   int
	EpochMs     int
	EpochMax    int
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
}

// DefaultRebalanceEveryEpochs is 200 ms at 5 ms epochs.
const DefaultRebalanceEveryEpochs = 40

// pending is one operation waiting for an epoch. reply and ctx are nil for
// the sequencer's own operations, which nobody waits on.
type pending struct {
	ctx   context.Context
	op    *pb.Payment
	reply chan outcome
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
}

// Sequencer implements the Sequencer gRPC service.
type Sequencer struct {
	pb.UnimplementedSequencerServer
	cfg     Config
	log     *epochlog.Writer
	streams []pb.Ledger_EpochStreamClient
	conns   []*grpc.ClientConn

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
}

// closeDrainTimeout bounds how long Close waits for shards to acknowledge the
// epochs already logged.
const closeDrainTimeout = 10 * time.Second

// Start dials every shard, opens one epoch stream per shard, and begins
// closing epochs on the configured timer.
func Start(cfg Config) (*Sequencer, error) {
	if cfg.NumShards <= 0 || len(cfg.ShardAddrs) != cfg.NumShards {
		return nil, fmt.Errorf("sequencer: shard address count must equal num shards")
	}
	if cfg.EpochMs <= 0 {
		cfg.EpochMs = 5
	}
	if cfg.EpochMax <= 0 {
		cfg.EpochMax = 4096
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
	s := &Sequencer{
		cfg:     cfg,
		log:     log,
		inbox:   make(chan pending, 262144),
		next:    1,
		waiting: make(map[int64]*epochWait),
		dropRNG: rand.New(rand.NewPCG(cfg.DropSeed, cfg.DropSeed^0x9e3779b97f4a7c15)),
		table:   escrow.NewTable(cfg.NumShards),

		donorTurn: make(map[string]int),
		stop:      make(chan struct{}),
		loopDone:  make(chan struct{}),
	}
	for i, addr := range cfg.ShardAddrs {
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		opts = append(opts, rpcdelay.DialOptions(cfg.InjectDelay)...)
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			s.Close()
			return nil, fmt.Errorf("sequencer: dial shard %d: %w", i, err)
		}
		s.conns = append(s.conns, conn)
		stream, err := pb.NewLedgerClient(conn).EpochStream(context.Background())
		if err != nil {
			s.Close()
			return nil, fmt.Errorf("sequencer: epoch stream shard %d: %w", i, err)
		}
		s.streams = append(s.streams, stream)
		s.wg.Add(1)
		go s.recvLoop(i, stream)
	}
	// Escrow modes promote the hot accounts in an epoch of their own, before
	// any client payment can be sequenced. The table is complete once it is
	// closed.
	if cfg.Escrow != EscrowOff && len(cfg.HotAccounts) > 0 {
		var ops []pending
		for _, acct := range cfg.HotAccounts {
			if _, fresh := s.table.Promote(acct, cfg.EscrowSlices); !fresh {
				continue
			}
			ops = append(ops, pending{op: &pb.Payment{
				Kind:    pb.OpKind_OP_PROMOTE,
				Account: acct,
				Slices:  int32(cfg.EscrowSlices),
			}})
		}
		s.closeEpoch(ops)
	}
	s.wg.Add(1)
	s.loopStarted = true
	go s.loop()
	return s, nil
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
	}
	for _, c := range s.conns {
		_ = c.Close()
	}
	_ = s.log.Close()
}

// Submit holds the client until the payer shard reports this payment.
func (s *Sequencer) Submit(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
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
	out, err := s.await(ctx, &pb.Payment{Kind: pb.OpKind_OP_READ, Account: req.GetAccount()})
	if err != nil {
		return nil, err
	}
	if !out.ok {
		return nil, status.Errorf(codes.NotFound, "read %q: %s", req.GetAccount(), out.reason)
	}
	return &pb.BalanceResult{BalanceCents: out.balance}, nil
}

// await sequences one operation and waits for its outcome.
func (s *Sequencer) await(ctx context.Context, op *pb.Payment) (outcome, error) {
	reply := make(chan outcome, 1)
	select {
	case s.inbox <- pending{ctx: ctx, op: op, reply: reply}:
	case <-ctx.Done():
		return outcome{}, ctx.Err()
	case <-s.stop:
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
	ticker := time.NewTicker(time.Duration(s.cfg.EpochMs) * time.Millisecond)
	defer ticker.Stop()
	var batch []pending
	flush := func() {
		live := batch[:0]
		for _, item := range batch {
			if item.ctx != nil && item.ctx.Err() != nil {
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
		s.closeEpoch(append(sys, batch...))
		batch = nil
	}
	for {
		select {
		case <-s.stop:
			return
		case item := <-s.inbox:
			if item.ctx != nil && item.ctx.Err() != nil {
				continue
			}
			batch = append(batch, item)
			if len(batch) >= s.cfg.EpochMax {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (s *Sequencer) closeEpoch(batch []pending) {
	s.mu.Lock()
	num := s.next
	s.next++
	wait := &epochWait{ops: make([]*opWait, len(batch)), left: s.cfg.NumShards}
	ep := &pb.Epoch{Number: num}
	for i, item := range batch {
		w := &opWait{reply: item.reply, kind: item.op.GetKind(), ok: true, seen: make([]bool, s.cfg.NumShards)}
		switch w.kind {
		case pb.OpKind_OP_TRANSFER:
			w.reporters = []int{ReporterShard(s.table, item.op.GetFrom(), item.op.GetTo())}
		case pb.OpKind_OP_READ:
			w.reporters = readers(s.table, item.op.GetAccount(), s.cfg.NumShards)
		}
		w.expect = len(w.reporters)
		wait.ops[i] = w
		ep.Payments = append(ep.Payments, item.op)
	}
	s.waiting[num] = wait
	s.mu.Unlock()

	// Log before any shard sees the epoch.
	if err := s.log.Append(ep); err != nil {
		s.failEpoch(num, "log_error")
		return
	}
	for _, stream := range s.streams {
		if err := stream.Send(ep); err != nil {
			s.failEpoch(num, "stream_error")
			return
		}
	}
}

func (s *Sequencer) failEpoch(num int64, reason string) {
	s.mu.Lock()
	wait := s.waiting[num]
	delete(s.waiting, num)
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
	}
	for _, rq := range batch.GetRebalanceRequests() {
		s.queueRebalance(rq.GetAccount(), int(rq.GetShard()))
	}
	wait.left--
	if wait.left <= 0 {
		delete(s.waiting, batch.GetEpoch())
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
