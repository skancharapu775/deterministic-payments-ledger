package shard

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func TestPrepareLogWrittenBeforeYes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prepare.log")
	rt, err := Start2PCWithLog(0, 1, 4, 100, path, true)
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
	defer gs.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewLedgerClient(conn)
	var acct string
	dump, err := client.DumpState(context.Background(), &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	for id := range dump.GetBalances() {
		acct = id
		break
	}
	res, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "t1", Account: acct, AmountCents: 1, Debit: true,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("prepare = %+v %v", res, err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"txn":"t1"`) || !strings.Contains(string(b), `"kind":"prepare"`) {
		t.Fatalf("prepare log = %s", b)
	}
}

func TestHoldStatsRecordsPreparedLockTime(t *testing.T) {
	rt, err := Start2PCWithLog(0, 1, 4, 100, filepath.Join(t.TempDir(), "prepare.log"), false)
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
	defer gs.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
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
	res, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "hold", Account: acct, AmountCents: 1, Debit: true,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("prepare = %+v %v", res, err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := client.Abort(context.Background(), &pb.TxnAccount{TxnId: "hold", Account: acct}); err != nil {
		t.Fatal(err)
	}
	maxHold, total := rt.Server.HoldStats()
	if maxHold < 10_000 || total < 10_000 {
		t.Fatalf("hold max=%dus total=%dus, want at least the 20ms wait", maxHold, total)
	}
}
