package coordinator

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestCrossShardCommitAndAbort(t *testing.T) {
	const (
		shards = 2
		per    = 8
		start  = int64(100)
	)
	addrs, stop := start2PCShards(t, shards, per, start)
	defer stop()

	co, err := Dial("t", addrs, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer co.Close()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ok, err := co.Transfer(ctx, &pb.TransferRequest{
		From: groups[0][0], To: groups[1][0], AmountCents: 30,
	})
	if err != nil || !ok.GetOk() {
		t.Fatalf("cross = %+v %v", ok, err)
	}
	same, err := co.Transfer(ctx, &pb.TransferRequest{
		From: groups[0][1], To: groups[0][2], AmountCents: 5,
	})
	if err != nil || !same.GetOk() {
		t.Fatalf("same = %+v %v", same, err)
	}
	bad, err := co.Transfer(ctx, &pb.TransferRequest{
		From: groups[1][1], To: groups[0][1], AmountCents: start + 1,
	})
	if err != nil || bad.GetOk() || bad.GetReason() != "insufficient_funds" {
		t.Fatalf("insufficient = %+v %v", bad, err)
	}

	// A later transfer on the same accounts must proceed, which means the
	// failed prepare released its locks.
	again, err := co.Transfer(ctx, &pb.TransferRequest{
		From: groups[1][1], To: groups[0][1], AmountCents: 4,
	})
	if err != nil || !again.GetOk() {
		t.Fatalf("after abort = %+v %v", again, err)
	}
}

func TestConcurrentCrossShardConserves(t *testing.T) {
	const (
		shards = 2
		per    = 6
		start  = int64(1000)
		n      = 40
	)
	addrs, stop := start2PCShards(t, shards, per, start)
	defer stop()
	co, err := Dial("t", addrs, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer co.Close()
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res, err := co.Transfer(ctx, &pb.TransferRequest{
				From: groups[0][0], To: groups[1][0], AmountCents: 1,
			})
			if err != nil || !res.GetOk() {
				t.Errorf("transfer = %+v %v", res, err)
			}
		}()
	}
	wg.Wait()

	conn, err := grpc.NewClient(addrs[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	bal, err := pb.NewLedgerClient(conn).Balance(context.Background(), &pb.BalanceRequest{Account: groups[0][0]})
	if err != nil {
		t.Fatal(err)
	}
	if bal.GetBalanceCents() != start-n {
		t.Fatalf("payer balance %d, want %d", bal.GetBalanceCents(), start-n)
	}
}

func start2PCShards(t *testing.T, shards, per int, bal int64) ([]string, func()) {
	t.Helper()
	addrs := make([]string, shards)
	var servers []*grpc.Server
	var runtimes []*shard.Runtime
	for i := 0; i < shards; i++ {
		rt, err := shard.Start2PC(i, shards, per, bal)
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = lis.Addr().String()
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go func() { _ = gs.Serve(lis) }()
	}
	return addrs, func() {
		for _, gs := range servers {
			gs.Stop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
}
