package shard

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestFlushBeforeWaitOnLiveShards(t *testing.T) {
	const (
		shards = 2
		per    = 8
		start  = int64(1000)
	)
	_, clients, stop := startSequencerShards(t, shards, per, start)
	defer stop()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	streams := make([]pb.Ledger_EpochStreamClient, shards)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, c := range clients {
		st, err := c.EpochStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = st
	}
	epoch := &pb.Epoch{
		Number: 1,
		Payments: []*pb.Payment{
			{IdempotencyKey: "a", From: groups[0][0], To: groups[1][0], AmountCents: 10},
			{IdempotencyKey: "b", From: groups[1][1], To: groups[0][1], AmountCents: 7},
		},
	}
	for _, st := range streams {
		if err := st.Send(epoch); err != nil {
			t.Fatal(err)
		}
	}
	for i, st := range streams {
		if _, err := st.Recv(); err != nil {
			t.Fatalf("shard %d epoch result: %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		a0, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: groups[0][0]})
		if err != nil {
			t.Fatal(err)
		}
		a1, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: groups[0][1]})
		if err != nil {
			t.Fatal(err)
		}
		b0, err := clients[1].Balance(ctx, &pb.BalanceRequest{Account: groups[1][0]})
		if err != nil {
			t.Fatal(err)
		}
		b1, err := clients[1].Balance(ctx, &pb.BalanceRequest{Account: groups[1][1]})
		if err != nil {
			t.Fatal(err)
		}
		if a0.GetBalanceCents() == start-10 && a1.GetBalanceCents() == start+7 &&
			b0.GetBalanceCents() == start+10 && b1.GetBalanceCents() == start-7 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("balances a0=%d a1=%d b0=%d b1=%d",
				a0.GetBalanceCents(), a1.GetBalanceCents(), b0.GetBalanceCents(), b1.GetBalanceCents())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSequencerShardsApplyCrossShardEpoch(t *testing.T) {
	const (
		shards = 2
		per    = 8
		start  = int64(1000)
	)
	addrs, clients, stop := startSequencerShards(t, shards, per, start)
	defer stop()
	_ = addrs

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]

	streams := make([]pb.Ledger_EpochStreamClient, shards)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, c := range clients {
		st, err := c.EpochStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = st
	}
	epoch := &pb.Epoch{
		Number: 1,
		Payments: []*pb.Payment{{
			IdempotencyKey: "x",
			From:           from,
			To:             to,
			AmountCents:    25,
		}},
	}
	for _, st := range streams {
		if err := st.Send(epoch); err != nil {
			t.Fatal(err)
		}
	}
	// Shard 0 owns the payer and reports the result.
	res, err := streams[0].Recv()
	if err != nil {
		t.Fatal(err)
	}
	if res.GetEpoch() != 1 || len(res.GetResults()) != 1 || !res.GetResults()[0].GetOk() {
		t.Fatalf("epoch result = %+v", res)
	}
	// Shard 1 owns only the payee and reports nothing for this payment.
	res1, err := streams[1].Recv()
	if err != nil {
		t.Fatal(err)
	}
	if len(res1.GetResults()) != 0 {
		t.Fatalf("payee shard reported %+v", res1.GetResults())
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		payer, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: from})
		if err != nil {
			t.Fatal(err)
		}
		payee, err := clients[1].Balance(ctx, &pb.BalanceRequest{Account: to})
		if err != nil {
			t.Fatal(err)
		}
		if payer.GetBalanceCents() == start-25 && payee.GetBalanceCents() == start+25 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("balances payer=%d payee=%d", payer.GetBalanceCents(), payee.GetBalanceCents())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startSequencerShards(t *testing.T, shards, per int, bal int64) ([]string, []pb.LedgerClient, func()) {
	t.Helper()
	listeners := make([]net.Listener, shards)
	addrs := make([]string, shards)
	for i := 0; i < shards; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
	}
	var runtimes []*Runtime
	var servers []*grpc.Server
	for i := 0; i < shards; i++ {
		rt, err := StartSequencer(i, shards, per, bal, addrs, 0)
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go func(gs *grpc.Server, lis net.Listener) { _ = gs.Serve(lis) }(gs, listeners[i])
	}
	clients := make([]pb.LedgerClient, shards)
	var conns []*grpc.ClientConn
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	stop := func() {
		for _, c := range conns {
			_ = c.Close()
		}
		for _, gs := range servers {
			gs.GracefulStop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
	return addrs, clients, stop
}
