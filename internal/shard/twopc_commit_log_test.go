package shard

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// TestCommitWriteDoesNotBlockOtherAccounts stalls the shard log and checks
// that a Commit waiting for its record does not pin the executor. A prepare
// on an unknown account needs the executor and does not write the log, so it
// must return while the Commit is still waiting.
func TestCommitWriteDoesNotBlockOtherAccounts(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "shard.log")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}

	readerReady := make(chan *os.File, 1)
	go func() {
		f, err := os.OpenFile(fifo, os.O_RDONLY, 0)
		if err != nil {
			readerReady <- nil
			return
		}
		readerReady <- f
	}()

	rt, err := Start2PCWithLog(0, 1, 4, 10_000, fifo, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	var reader *os.File
	select {
	case reader = <-readerReady:
	case <-time.After(2 * time.Second):
		t.Fatal("log reader did not open")
	}
	if reader == nil {
		t.Fatal("log reader failed")
	}
	defer reader.Close()

	draining := make(chan struct{})
	go func() {
		buf := make([]byte, 4096)
		for {
			select {
			case <-draining:
				return
			default:
			}
			_ = reader.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			_, _ = reader.Read(buf)
		}
	}()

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

	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	acct := groups[0][0]

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	prep, err := client.Prepare(ctx, &pb.PrepareRequest{
		TxnId: "txn-1", Account: acct, AmountCents: 10, Debit: true, LockPolicy: PolicyNoWait,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !prep.GetOk() {
		t.Fatalf("prepare = %+v", prep)
	}

	close(draining)
	time.Sleep(40 * time.Millisecond)

	fillerDone := make(chan struct{})
	go func() {
		defer close(fillerDone)
		w, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			return
		}
		defer w.Close()
		buf := make([]byte, 64*1024)
		for i := range buf {
			buf[i] = 'x'
		}
		_, _ = w.Write(buf)
		_, _ = w.Write(buf)
	}()
	time.Sleep(40 * time.Millisecond)

	commitDone := make(chan error, 1)
	go func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer ccancel()
		_, err := client.Commit(cctx, &pb.TxnAccount{TxnId: "txn-1", Account: acct})
		commitDone <- err
	}()
	time.Sleep(50 * time.Millisecond)

	probeCtx, probeCancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer probeCancel()
	probe, err := client.Prepare(probeCtx, &pb.PrepareRequest{
		TxnId: "probe", Account: "missing-account", AmountCents: 1, Debit: true, LockPolicy: PolicyNoWait,
	})
	if err != nil {
		t.Fatalf("prepare on another account waited behind the commit log write: %v", err)
	}
	if probe.GetOk() || probe.GetReason() == "" {
		t.Fatalf("probe prepare = %+v, want a wrong-shard rejection", probe)
	}

	// Unblock the log so the Commit and the filler can finish.
	go func() {
		buf := make([]byte, 64*1024)
		for {
			_ = reader.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			if _, err := reader.Read(buf); err != nil {
				return
			}
		}
	}()
	select {
	case err := <-commitDone:
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("commit did not finish after the log was drained")
	}
	select {
	case <-fillerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("fifo filler did not finish")
	}
}
