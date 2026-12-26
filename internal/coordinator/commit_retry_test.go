package coordinator

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// slowCommitShard times out the first failures Commit calls, then succeeds.
type slowCommitShard struct {
	pb.LedgerClient
	failures int
	calls    int
}

func (s *slowCommitShard) Commit(ctx context.Context, _ *pb.TxnAccount, _ ...grpc.CallOption) (*pb.TxnAck, error) {
	s.calls++
	if s.calls <= s.failures {
		return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	}
	return &pb.TxnAck{Ok: true}, nil
}

func TestDecidedCommitRetriesPastOldLimits(t *testing.T) {
	oldTimeout, oldMin, oldMax := commitAttemptTimeout, commitBackoffMin, commitBackoffMax
	commitAttemptTimeout, commitBackoffMin, commitBackoffMax = time.Second, time.Microsecond, time.Microsecond
	t.Cleanup(func() { commitAttemptTimeout, commitBackoffMin, commitBackoffMax = oldTimeout, oldMin, oldMax })

	// The old retry loop gave up after 5 attempts, leaving a committed
	// debit without its credit.
	shard := &slowCommitShard{failures: 25}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ack := commitUntilDone(context.WithoutCancel(ctx), shard, "txn", "acct")
	if !ack.GetOk() {
		t.Fatalf("ack = %+v", ack)
	}
	if shard.calls != 26 {
		t.Fatalf("calls = %d, want 26", shard.calls)
	}
}

func TestCommitUntilDoneStopsWhenContextEnds(t *testing.T) {
	oldTimeout, oldMin, oldMax := commitAttemptTimeout, commitBackoffMin, commitBackoffMax
	commitAttemptTimeout, commitBackoffMin, commitBackoffMax = 20*time.Millisecond, time.Millisecond, time.Millisecond
	t.Cleanup(func() { commitAttemptTimeout, commitBackoffMin, commitBackoffMax = oldTimeout, oldMin, oldMax })

	shard := &slowCommitShard{failures: 1 << 30}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	ack := commitUntilDone(ctx, shard, "txn", "acct")
	if ack.GetOk() {
		t.Fatalf("ack = %+v, want canceled", ack)
	}
	if shard.calls == 0 {
		t.Fatal("no commit attempts")
	}
}
