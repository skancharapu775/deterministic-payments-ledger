package loadgen

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// stuckLedger never answers a transfer; it only counts callers that gave up.
type stuckLedger struct {
	pb.UnimplementedLedgerServer
	canceled atomic.Int64
}

func (s *stuckLedger) Transfer(ctx context.Context, _ *pb.TransferRequest) (*pb.TransferResult, error) {
	<-ctx.Done()
	s.canceled.Add(1)
	return nil, ctx.Err()
}

func TestMaxDrainMarksRunSaturated(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stub := &stuckLedger{}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, stub)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	const maxDrain = 300 * time.Millisecond
	begin := time.Now()
	st, err := Run(context.Background(), Config{
		ShardAddrs:       []string{lis.Addr().String()},
		NumShards:        1,
		AccountsPerShard: 8,
		Rate:             200,
		Duration:         200 * time.Millisecond,
		Seed:             1,
		PayerMode:        PayerUniform,
		MinAmountCents:   1,
		MaxAmountCents:   1,
		MaxDrain:         maxDrain,
	})
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(begin); elapsed > 3*time.Second {
		t.Fatalf("run took %s; the drain bound did not stop it", elapsed)
	}
	if !st.Saturated {
		t.Fatal("run with unanswered requests was not marked saturated")
	}
	if st.Scheduled == 0 || st.InFlight != st.Scheduled || st.Completed != 0 {
		t.Fatalf("scheduled=%d in_flight=%d completed=%d, want every request in flight", st.Scheduled, st.InFlight, st.Completed)
	}
	// In-flight requests count at their age at the cutoff, so the median
	// is at least the drain bound.
	if st.P50Micros < maxDrain.Microseconds() {
		t.Fatalf("p50=%dus, want >= %dus", st.P50Micros, maxDrain.Microseconds())
	}
	deadline := time.Now().Add(2 * time.Second)
	for stub.canceled.Load() < st.InFlight && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := stub.canceled.Load(); got != st.InFlight {
		t.Fatalf("server saw %d canceled requests, want %d", got, st.InFlight)
	}
}
