package coordinator

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// votingShard votes no on the payer prepare so the coordinator must abort
// both participants. Abort blocks until the test has seen both shards.
type votingShard struct {
	pb.UnimplementedLedgerServer
	started chan struct{}
	release <-chan struct{}
}

func (s *votingShard) Prepare(_ context.Context, req *pb.PrepareRequest) (*pb.PrepareResult, error) {
	if req.GetDebit() {
		return &pb.PrepareResult{Ok: false, Reason: ReasonLockConflict}, nil
	}
	return &pb.PrepareResult{Ok: true}, nil
}

func (s *votingShard) Abort(ctx context.Context, _ *pb.TxnAccount) (*pb.TxnAck, error) {
	s.started <- struct{}{}
	select {
	case <-s.release:
		return &pb.TxnAck{Ok: true}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *votingShard) Commit(context.Context, *pb.TxnAccount) (*pb.TxnAck, error) {
	return &pb.TxnAck{Ok: true}, nil
}

func TestAbortsRunConcurrently(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	addrs := make([]string, 2)
	var servers []*grpc.Server
	for i := 0; i < 2; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = lis.Addr().String()
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, &votingShard{started: started, release: release})
		servers = append(servers, gs)
		go func() { _ = gs.Serve(lis) }()
	}
	defer func() {
		for _, gs := range servers {
			gs.Stop()
		}
	}()

	co, err := DialWith("t", addrs, 0, PrepareParallel, PolicyNoWait)
	if err != nil {
		t.Fatal(err)
	}
	defer co.Close()
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *pb.TransferResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		res, err := co.Transfer(ctx, &pb.TransferRequest{
			From: groups[0][0], To: groups[1][0], AmountCents: 1,
		})
		if err != nil {
			done <- &pb.TransferResult{Ok: false, Reason: err.Error()}
			return
		}
		done <- res
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("aborts did not overlap: second shard was not asked to abort while the first abort was still waiting")
		}
	}
	close(release)
	select {
	case res := <-done:
		if res.GetOk() || res.GetReason() != ReasonLockConflict {
			t.Fatalf("transfer = %+v, want lock_conflict", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("transfer did not finish after both aborts were released")
	}
}
