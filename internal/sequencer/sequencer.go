// Package sequencer orders transfers into epochs and ships each epoch to
// every shard. This milestone runs one sequencer; Raft replication comes later.
package sequencer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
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
}

// pending is one operation waiting for an epoch. reply is nil for the
// sequencer's own operations, which nobody waits on.
type pending struct {
	op    *pb.Payment
	reply chan outcome
}

type outcome struct {
	ok        bool
	reason    string
	duplicate bool
	// dropped means the payment was applied but its reply is withheld.
	dropped bool
}

// opWait collects the reports for one operation. A transfer expects exactly
// one, from the shard that executes the debit.
type opWait struct {
	reply    chan outcome // nil: nobody is waiting
	reporter int          // shard whose report counts
	expect   int
	got      int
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

	stop chan struct{}
	wg   sync.WaitGroup
}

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
	if cfg.EscrowSlices <= 0 || cfg.EscrowSlices > cfg.NumShards {
		cfg.EscrowSlices = cfg.NumShards
	}
	log, err := epochlog.Create(cfg.LogPath)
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
		stop:    make(chan struct{}),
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
	go s.loop()
	return s, nil
}

// Close stops epoching and closes shard connections.
func (s *Sequencer) Close() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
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
	reply := make(chan outcome, 1)
	item := pending{reply: reply, op: &pb.Payment{
		IdempotencyKey: req.GetIdempotencyKey(),
		From:           req.GetFrom(),
		To:             req.GetTo(),
		AmountCents:    req.GetAmountCents(),
	}}
	select {
	case s.inbox <- item:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.stop:
		return nil, fmt.Errorf("sequencer: stopped")
	}
	select {
	case out := <-reply:
		if out.dropped {
			// The payment is applied; the reply is lost. The caller sees
			// only its own deadline.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-s.stop:
				return nil, fmt.Errorf("sequencer: stopped")
			}
		}
		return &pb.TransferResult{Ok: out.ok, Reason: out.reason, Duplicate: out.duplicate}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.stop:
		return nil, fmt.Errorf("sequencer: stopped")
	}
}

func (s *Sequencer) loop() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Duration(s.cfg.EpochMs) * time.Millisecond)
	defer ticker.Stop()
	var batch []pending
	flush := func() {
		if len(batch) == 0 {
			return
		}
		s.closeEpoch(batch)
		batch = nil
	}
	for {
		select {
		case <-s.stop:
			return
		case item := <-s.inbox:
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
		w := &opWait{reply: item.reply}
		if item.op.GetKind() == pb.OpKind_OP_TRANSFER {
			w.reporter = ReporterShard(s.table, item.op.GetFrom(), item.op.GetTo())
			w.expect = 1
		}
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
		if w.got >= w.expect || shard != w.reporter {
			continue
		}
		w.got++
		out := outcome{ok: r.GetOk(), reason: r.GetReason(), duplicate: r.GetDuplicate()}
		if s.cfg.DropReplyPct > 0 && s.dropRNG.Float64()*100 < s.cfg.DropReplyPct {
			out = outcome{dropped: true}
		}
		if w.reply != nil {
			select {
			case w.reply <- out:
			default:
			}
		}
	}
	wait.left--
	if wait.left <= 0 {
		delete(s.waiting, batch.GetEpoch())
	}
}

// ReporterShard returns the shard whose result answers a payment: the shard
// that executes the debit. It is the same escrow.Table.Route the shards use to
// decide who executes, so the sequencer waits for the shard that decides.
func ReporterShard(t *escrow.Table, from, to string) int {
	return t.Route(from, to).Debit
}
