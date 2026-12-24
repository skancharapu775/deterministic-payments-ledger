package coordinator

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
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

func TestCommitRetryIsIdempotent(t *testing.T) {
	const (
		shards = 2
		per    = 4
		start  = int64(100)
	)
	_, clients, stop := start2PCShardsWithClients(t, shards, per, start)
	defer stop()
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	ctx := context.Background()
	if _, err := clients[0].Prepare(ctx, &pb.PrepareRequest{TxnId: "txn", Account: from, AmountCents: 7, Debit: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := clients[1].Prepare(ctx, &pb.PrepareRequest{TxnId: "txn", Account: to, AmountCents: 7, Debit: false}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		ack, err := clients[0].Commit(ctx, &pb.TxnAccount{TxnId: "txn", Account: from})
		if err != nil || !ack.GetOk() {
			t.Fatalf("payer commit %d = %+v %v", i, ack, err)
		}
		ack, err = clients[1].Commit(ctx, &pb.TxnAccount{TxnId: "txn", Account: to})
		if err != nil || !ack.GetOk() {
			t.Fatalf("payee commit %d = %+v %v", i, ack, err)
		}
	}
	payer, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: from})
	if err != nil {
		t.Fatal(err)
	}
	payee, err := clients[1].Balance(ctx, &pb.BalanceRequest{Account: to})
	if err != nil {
		t.Fatal(err)
	}
	if payer.GetBalanceCents() != start-7 || payee.GetBalanceCents() != start+7 {
		t.Fatalf("balances payer=%d payee=%d", payer.GetBalanceCents(), payee.GetBalanceCents())
	}
}

func TestCanceledClientStillConservesAfterPrepare(t *testing.T) {
	const (
		shards = 2
		per    = 6
		start  = int64(1000)
		n      = 30
	)
	addrs, clients, stop := start2PCShardsWithClients(t, shards, per, start)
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
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+i%3)*time.Millisecond)
			defer cancel()
			from, to := groups[0][i%per], groups[1][(i+1)%per]
			_, _ = co.Transfer(ctx, &pb.TransferRequest{
				From: from, To: to, AmountCents: 1,
			})
		}(i)
	}
	wg.Wait()

	deadline := time.Now().Add(3 * time.Second)
	for {
		states := make([]map[string]int64, shards)
		for i, c := range clients {
			dump, err := c.DumpState(context.Background(), &pb.Empty{})
			if err != nil {
				t.Fatal(err)
			}
			states[i] = dump.GetBalances()
		}
		rep := check.Evaluate(states, shards, per, start)
		if rep.Pass {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("I2 after canceled clients: %+v", rep)
		}
		time.Sleep(20 * time.Millisecond)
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
	addrs, _, stop := start2PCShardsWithClients(t, shards, per, bal)
	return addrs, stop
}

func start2PCShardsWithClients(t *testing.T, shards, per int, bal int64) ([]string, []pb.LedgerClient, func()) {
	t.Helper()
	addrs := make([]string, shards)
	var servers []*grpc.Server
	var runtimes []*shard.Runtime
	var conns []*grpc.ClientConn
	clients := make([]pb.LedgerClient, shards)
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
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	return addrs, clients, func() {
		for _, c := range conns {
			_ = c.Close()
		}
		for _, gs := range servers {
			gs.Stop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
}
