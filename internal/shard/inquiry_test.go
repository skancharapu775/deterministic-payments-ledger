package shard

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

type abortCoordinator struct {
	pb.UnimplementedCoordinatorServer
	queries atomic.Int64
}

func (c *abortCoordinator) QueryTxn(context.Context, *pb.TxnAccount) (*pb.TxnAck, error) {
	c.queries.Add(1)
	return &pb.TxnAck{Ok: false, Reason: "abort"}, nil
}

type unknownCoordinator struct {
	pb.UnimplementedCoordinatorServer
	queries atomic.Int64
}

func (c *unknownCoordinator) QueryTxn(context.Context, *pb.TxnAccount) (*pb.TxnAck, error) {
	c.queries.Add(1)
	return &pb.TxnAck{Ok: false, Reason: "unknown"}, nil
}

func TestInquiryIgnoresUnknownFromNonOwner(t *testing.T) {
	nonOwner := &unknownCoordinator{}
	owner := &abortCoordinator{}
	start := func(srv pb.CoordinatorServer) string {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gs := grpc.NewServer()
		pb.RegisterCoordinatorServer(gs, srv)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		return lis.Addr().String()
	}
	rt, err := Start2PC(0, 1, 4, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	// Address order is c0, c1. The txn belongs to c1.
	rt.Server.SetCoordinators([]string{start(nonOwner), start(owner)})

	shardLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	shardGS := grpc.NewServer()
	pb.RegisterLedgerServer(shardGS, rt.Server)
	go func() { _ = shardGS.Serve(shardLis) }()
	t.Cleanup(shardGS.Stop)
	conn, err := grpc.NewClient(shardLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewLedgerClient(conn)
	dump, err := client.DumpState(context.Background(), &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	var acct string
	for id := range dump.GetBalances() {
		acct = id
		break
	}
	prep, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "c1-1", Account: acct, AmountCents: 1, Debit: true,
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("prepare = %+v %v", prep, err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if owner.queries.Load() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if owner.queries.Load() == 0 {
		t.Fatal("inquiry never asked the owning coordinator")
	}
	if nonOwner.queries.Load() != 0 {
		t.Fatalf("inquiry asked the non-owner %d times", nonOwner.queries.Load())
	}
}

func TestPreparedLockAsksCoordinatorOnSharedConnection(t *testing.T) {
	coord := &abortCoordinator{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterCoordinatorServer(gs, coord)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	rt, err := Start2PC(0, 1, 4, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	rt.Server.SetCoordinators([]string{lis.Addr().String()})

	shardLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	shardGS := grpc.NewServer()
	pb.RegisterLedgerServer(shardGS, rt.Server)
	go func() { _ = shardGS.Serve(shardLis) }()
	t.Cleanup(shardGS.Stop)

	conn, err := grpc.NewClient(shardLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewLedgerClient(conn)
	dump, err := client.DumpState(context.Background(), &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	var acct string
	for id := range dump.GetBalances() {
		acct = id
		break
	}
	prep, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "c0-1", Account: acct, AmountCents: 1, Debit: true,
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("prepare = %+v %v", prep, err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if coord.queries.Load() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if coord.queries.Load() == 0 {
		t.Fatal("shard never asked the coordinator about the prepared lock")
	}
	// A second prepare on the same account must proceed once inquiry abort
	// released the lock.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		again, err := client.Prepare(context.Background(), &pb.PrepareRequest{
			TxnId: "next", Account: acct, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
		})
		if err != nil {
			t.Fatal(err)
		}
		if again.GetOk() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("prepared lock stayed held after the coordinator answered abort")
}
