package rpcdelay_test

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
)

func TestUnaryDelay(t *testing.T) {
	srv, cmds, err := shard.Launch(0, 1, 4, 100, 16)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	defer close(cmds)

	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	opts = append(opts, rpcdelay.DialOptions(25*time.Millisecond)...)
	conn, err := grpc.NewClient(lis.Addr().String(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	start := time.Now()
	_, err = pb.NewLedgerClient(conn).DumpState(context.Background(), &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 25*time.Millisecond {
		t.Fatalf("RPC returned in %s, want at least the injected delay", time.Since(start))
	}
}

func TestZeroDelayAddsNoOptions(t *testing.T) {
	if rpcdelay.DialOptions(0) != nil {
		t.Fatal("zero delay should not install interceptors")
	}
}
