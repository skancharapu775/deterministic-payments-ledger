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
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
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
}

type pending struct {
	req   *pb.TransferRequest
	reply chan outcome
}

type outcome struct {
	ok        bool
	reason    string
	duplicate bool
	// dropped means the payment was applied but its reply is withheld.
	dropped bool
}

type epochWait struct {
	replies []chan outcome
	left    int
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
	item := pending{req: req, reply: reply}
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
	wait := &epochWait{replies: make([]chan outcome, len(batch)), left: s.cfg.NumShards}
	ep := &pb.Epoch{Number: num}
	for i, item := range batch {
		wait.replies[i] = item.reply
		ep.Payments = append(ep.Payments, &pb.Payment{
			IdempotencyKey: item.req.GetIdempotencyKey(),
			From:           item.req.GetFrom(),
			To:             item.req.GetTo(),
			AmountCents:    item.req.GetAmountCents(),
		})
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
	for _, ch := range wait.replies {
		ch <- outcome{reason: reason}
	}
}

func (s *Sequencer) recvLoop(shard int, stream pb.Ledger_EpochStreamClient) {
	defer s.wg.Done()
	_ = shard
	for {
		batch, err := stream.Recv()
		if err != nil {
			return
		}
		s.noteShardBatch(batch)
	}
}

func (s *Sequencer) noteShardBatch(batch *pb.EpochResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wait := s.waiting[batch.GetEpoch()]
	if wait == nil {
		return
	}
	for _, r := range batch.GetResults() {
		idx := int(r.GetIndex())
		if idx < 0 || idx >= len(wait.replies) {
			continue
		}
		out := outcome{ok: r.GetOk(), reason: r.GetReason(), duplicate: r.GetDuplicate()}
		if s.cfg.DropReplyPct > 0 && s.dropRNG.Float64()*100 < s.cfg.DropReplyPct {
			out = outcome{dropped: true}
		}
		select {
		case wait.replies[idx] <- out:
		default:
		}
	}
	wait.left--
	if wait.left <= 0 {
		delete(s.waiting, batch.GetEpoch())
	}
}

// ReporterShard returns the shard that reports a payment: the payer's shard.
func ReporterShard(from string, numShards int) int {
	return shardmap.ShardOf(from, numShards)
}
