package loadgen

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// flakySequencer fails the first failFirst attempts of every key, as a lost
// reply would, then answers with a duplicate-flagged stored result.
type flakySequencer struct {
	pb.UnimplementedSequencerServer
	failFirst int
	mu        sync.Mutex
	attempts  map[string]int
	total     atomic.Int64
}

func (f *flakySequencer) Submit(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	f.total.Add(1)
	f.mu.Lock()
	f.attempts[req.GetIdempotencyKey()]++
	n := f.attempts[req.GetIdempotencyKey()]
	f.mu.Unlock()
	if n <= f.failFirst {
		return nil, status.Error(codes.Unavailable, "reply dropped")
	}
	return &pb.TransferResult{Ok: true, Duplicate: n > 1}, nil
}

func startFlaky(t *testing.T, failFirst int) (*flakySequencer, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &flakySequencer{failFirst: failFirst, attempts: make(map[string]int)}
	gs := grpc.NewServer()
	pb.RegisterSequencerServer(gs, f)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return f, lis.Addr().String()
}

func retryCfg(addr string, window time.Duration) Config {
	return Config{
		ShardAddrs:       []string{"unused"},
		NumShards:        1,
		AccountsPerShard: 8,
		Rate:             100,
		Duration:         300 * time.Millisecond,
		Seed:             5,
		PayerMode:        PayerUniform,
		MinAmountCents:   1,
		MaxAmountCents:   1,
		Mode:             ModeSequencer,
		Targets:          []string{addr},
		RetryWindow:      window,
		AttemptTimeout:   200 * time.Millisecond,
	}
}

func TestRetriesReuseTheKeyAndCountDuplicates(t *testing.T) {
	f, addr := startFlaky(t, 2)
	st, err := Run(context.Background(), retryCfg(addr, 5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if st.Scheduled == 0 || st.OK != st.Scheduled || st.UnknownOutcomes != 0 {
		t.Fatalf("scheduled=%d ok=%d unknown=%d, want every payment to succeed after retries", st.Scheduled, st.OK, st.UnknownOutcomes)
	}
	if st.Retries != 2*st.Scheduled {
		t.Fatalf("retries=%d, want %d (two failures per payment)", st.Retries, 2*st.Scheduled)
	}
	if st.DuplicatesDetected != st.Scheduled {
		t.Fatalf("duplicates=%d, want %d", st.DuplicatesDetected, st.Scheduled)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if int64(len(f.attempts)) != st.Scheduled {
		t.Fatalf("server saw %d distinct keys for %d payments: retries must reuse the key", len(f.attempts), st.Scheduled)
	}
	// Retrying inflates latency: two backoffs of at least 25ms and 50ms.
	if st.P50Micros < 75_000 {
		t.Fatalf("p50=%dus, want at least the two backoffs", st.P50Micros)
	}
}

func TestRetryWindowEndsAsUnknownOutcome(t *testing.T) {
	f, addr := startFlaky(t, 1<<30) // never answers
	begin := time.Now()
	st, err := Run(context.Background(), retryCfg(addr, 400*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(begin); elapsed > 3*time.Second {
		t.Fatalf("run took %s; the retry window did not stop the retries", elapsed)
	}
	if st.OK != 0 || st.UnknownOutcomes != st.Scheduled || st.Scheduled == 0 {
		t.Fatalf("scheduled=%d ok=%d unknown=%d", st.Scheduled, st.OK, st.UnknownOutcomes)
	}
	if st.RejectionsByReason[ReasonOutcomeUnknown] != st.Scheduled {
		t.Fatalf("rejections = %v", st.RejectionsByReason)
	}
	if st.Retries == 0 {
		t.Fatal("no retries before giving up")
	}
	// No attempt starts after the window: with backoffs of 25ms.. each
	// payment makes a bounded number of attempts.
	if per := f.total.Load() / st.Scheduled; per > 12 {
		t.Fatalf("%d attempts per payment inside a 400ms window", per)
	}
}

func TestRetriesDisabledKeepsSingleAttempt(t *testing.T) {
	f, addr := startFlaky(t, 1)
	cfg := retryCfg(addr, 0)
	st, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if st.Retries != 0 || f.total.Load() != st.Scheduled {
		t.Fatalf("retries=%d attempts=%d scheduled=%d", st.Retries, f.total.Load(), st.Scheduled)
	}
	if st.RejectionsByReason["rpc_error"] != st.Scheduled {
		t.Fatalf("rejections = %v, want rpc_error for every payment", st.RejectionsByReason)
	}
}

type countingCoordinator struct {
	pb.UnimplementedCoordinatorServer
	fail  bool
	total atomic.Int64
}

func (c *countingCoordinator) Transfer(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	c.total.Add(1)
	if c.fail {
		return nil, status.Error(codes.Unavailable, "coordinator down")
	}
	return &pb.TransferResult{Ok: true}, nil
}

func startCoordinator(t *testing.T, fail bool) (*countingCoordinator, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &countingCoordinator{fail: fail}
	gs := grpc.NewServer()
	pb.RegisterCoordinatorServer(gs, c)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return c, lis.Addr().String()
}

func Test2PCRetriesMoveToTheOtherCoordinator(t *testing.T) {
	down, downAddr := startCoordinator(t, true)
	up, upAddr := startCoordinator(t, false)
	cfg := retryCfg(downAddr, 2*time.Second)
	cfg.Mode = Mode2PC
	cfg.Targets = []string{downAddr, upAddr}
	cfg.Duration = 200 * time.Millisecond
	st, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if st.Scheduled == 0 || st.OK != st.Scheduled || st.UnknownOutcomes != 0 {
		t.Fatalf("scheduled=%d ok=%d unknown=%d down=%d up=%d", st.Scheduled, st.OK, st.UnknownOutcomes, down.total.Load(), up.total.Load())
	}
	if down.total.Load() == 0 || up.total.Load() == 0 {
		t.Fatalf("traffic down=%d up=%d, want both coordinators used", down.total.Load(), up.total.Load())
	}
}
