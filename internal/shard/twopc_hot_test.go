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

func TestStart2PCWithAppliesHotBalanceOverrides(t *testing.T) {
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	hot := groups[0][0]
	cold := groups[0][1]
	const start int64 = 10_000
	const sized int64 = 250

	rt, err := Start2PCWith(0, 2, 4, start, map[string]int64{hot: sized})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, rt.Server)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.GracefulStop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewLedgerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	gotHot, err := client.Balance(ctx, &pb.BalanceRequest{Account: hot})
	if err != nil {
		t.Fatal(err)
	}
	if gotHot.GetBalanceCents() != sized {
		t.Fatalf("hot account %s balance %d, want sized %d", hot, gotHot.GetBalanceCents(), sized)
	}
	gotCold, err := client.Balance(ctx, &pb.BalanceRequest{Account: cold})
	if err != nil {
		t.Fatal(err)
	}
	if gotCold.GetBalanceCents() != start {
		t.Fatalf("cold account %s balance %d, want default %d", cold, gotCold.GetBalanceCents(), start)
	}
}
