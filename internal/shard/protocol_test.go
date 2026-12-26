package shard

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestNoVoteWritesNoPrepareRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prepare.log")
	rt, err := Start2PCWithLog(0, 1, 4, 5, path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	client := dialShard(t, rt)
	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	acct := groups[0][0]
	res, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "poor", Account: acct, AmountCents: 100, Debit: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetOk() || res.GetReason() != "insufficient_funds" {
		t.Fatalf("prepare = %+v, want insufficient_funds", res)
	}
	rt.Close()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "poor") {
		t.Fatalf("no vote wrote a log record: %s", b)
	}
}

func TestCommitWritesUnforcedCommittedAndSingleShardIsDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shard.log")
	rt, err := Start2PCWithLog(0, 1, 4, 1000, path, true)
	if err != nil {
		t.Fatal(err)
	}
	client := dialShard(t, rt)
	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[0][1]
	prep, err := client.Prepare(context.Background(), &pb.PrepareRequest{
		TxnId: "t-commit", Account: from, AmountCents: 3, Debit: true,
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("prepare = %+v %v", prep, err)
	}
	ack, err := client.Commit(context.Background(), &pb.TxnAccount{TxnId: "t-commit", Account: from})
	if err != nil || !ack.GetOk() {
		t.Fatalf("commit = %+v %v", ack, err)
	}
	ack, err = client.Commit(context.Background(), &pb.TxnAccount{TxnId: "t-commit", Account: from})
	if err != nil || !ack.GetOk() {
		t.Fatalf("idempotent commit = %+v %v", ack, err)
	}
	xfer, err := client.Transfer(context.Background(), &pb.TransferRequest{
		From: from, To: to, AmountCents: 4, IdempotencyKey: "same-shard",
	})
	if err != nil || !xfer.GetOk() {
		t.Fatalf("transfer = %+v %v", xfer, err)
	}
	rt.Close()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	log := string(b)
	if !strings.Contains(log, `"kind":"prepare"`) || !strings.Contains(log, `"kind":"committed"`) {
		t.Fatalf("log = %s", log)
	}
	if !strings.Contains(log, "same-shard") {
		t.Fatalf("single-shard transfer was not logged as committed: %s", log)
	}
	if !strings.Contains(log, `"kind":"committed"`) {
		t.Fatalf("missing committed record: %s", log)
	}
}

func TestLatePrepareAfterAbortIsRefused(t *testing.T) {
	ex, acct := newTwopcState(t)
	if res := <-run(ex, twopcOp{kind: twopcAbort, txn: "late", account: acct}); !res.OK {
		t.Fatalf("abort = %+v", res)
	}
	res := <-run(ex, twopcOp{kind: twopcPrepare, txn: "late", account: acct, amount: 1, debit: true})
	if res.OK || res.Reason != ReasonAborted {
		t.Fatalf("late prepare = %+v, want aborted", res)
	}
}
