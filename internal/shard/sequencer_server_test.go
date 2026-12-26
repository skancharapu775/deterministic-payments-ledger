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

type gatedLedgerServer struct {
	pb.LedgerServer
	entered chan struct{}
	release <-chan struct{}
}

func (g *gatedLedgerServer) ExchangeChecks(ctx context.Context, batch *pb.DecisionBatch) (*pb.Empty, error) {
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.LedgerServer.ExchangeChecks(ctx, batch)
}

func TestOutboundPeersDoNotHeadOfLineBlockEachOther(t *testing.T) {
	const (
		shards = 3
		per    = 4
		start  = int64(1000)
	)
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
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var runtimes []*Runtime
	var servers []*grpc.Server
	for i := 0; i < shards; i++ {
		rt, err := StartSequencer(i, shards, per, start, addrs, 0)
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		gs := grpc.NewServer()
		var srv pb.LedgerServer = rt.Server
		if i == 1 {
			srv = &gatedLedgerServer{LedgerServer: rt.Server, entered: entered, release: release}
		}
		pb.RegisterLedgerServer(gs, srv)
		servers = append(servers, gs)
		go func(gs *grpc.Server, lis net.Listener) { _ = gs.Serve(lis) }(gs, listeners[i])
	}
	var conns []*grpc.ClientConn
	clients := make([]pb.LedgerClient, shards)
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		for _, c := range conns {
			_ = c.Close()
		}
		for _, gs := range servers {
			gs.GracefulStop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streams := make([]pb.Ledger_EpochStreamClient, shards)
	for i, c := range clients {
		st, err := c.EpochStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = st
	}
	// Shard 0 flushes dest=1 then dest=2 at epoch end. Shard 1's ExchangeChecks
	// blocks until release is closed; Shard 2 must still receive its decision
	// and finish applying Epoch 1 without waiting behind Shard 1.
	epoch := &pb.Epoch{
		Number: 1,
		Payments: []*pb.Payment{
			{IdempotencyKey: "to-1", From: groups[0][0], To: groups[1][0], AmountCents: 10},
			{IdempotencyKey: "to-2", From: groups[0][1], To: groups[2][0], AmountCents: 20},
		},
	}
	for _, st := range streams {
		if err := st.Send(epoch); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("shard 1 never received ExchangeChecks")
	}

	shard2Done := make(chan error, 1)
	go func() {
		_, err := streams[2].Recv()
		shard2Done <- err
	}()
	select {
	case err := <-shard2Done:
		if err != nil {
			t.Fatalf("shard 2 epoch result: %v", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("shard 2 blocked behind slow ExchangeChecks RPC to shard 1")
	}

	close(release)
	if _, err := streams[0].Recv(); err != nil {
		t.Fatalf("shard 0 epoch result: %v", err)
	}
	if _, err := streams[1].Recv(); err != nil {
		t.Fatalf("shard 1 epoch result: %v", err)
	}
}

func TestNewerEpochStreamSurvivesStuckPredecessor(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rt, err := StartSequencer(0, 1, 4, 1000, []string{lis.Addr().String()}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, rt.Server)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewLedgerClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stuck, err := client.EpochStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	// Do not read results. A frozen leader leaves Send blocked the same way.
	for n := int64(1); n <= 80; n++ {
		if err := stuck.Send(&pb.Epoch{
			Number: n,
			Term:   1,
			Payments: []*pb.Payment{{
				IdempotencyKey: "stuck",
				From:           groups[0][0],
				To:             groups[0][1],
				AmountCents:    1,
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	nextConn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer nextConn.Close()
	next, err := pb.NewLedgerClient(nextConn).EpochStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Send(&pb.Epoch{
		Number: 81,
		Term:   2,
		Payments: []*pb.Payment{{
			IdempotencyKey: "next",
			From:           groups[0][0],
			To:             groups[0][1],
			AmountCents:    1,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, err := next.Recv()
		if err != nil {
			t.Fatalf("new stream received no result: %v", err)
		}
		if got.GetEpoch() == 81 {
			return
		}
	}
	t.Fatal("new stream never received epoch 81")
}
