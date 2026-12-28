package coordinator

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestDuplicateKeyIsNotAppliedTwice(t *testing.T) {
	const start = int64(100)
	addrs, clients, stop := start2PCShardsWithClients(t, 2, 8, start)
	defer stop()
	c, err := Dial("c0", addrs, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.TransferRequest{IdempotencyKey: "same", From: groups[0][0], To: groups[1][0], AmountCents: 5}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := c.Transfer(ctx, req)
	if err != nil || !res.GetOk() {
		t.Fatalf("first: %v %+v", err, res)
	}
	res, err = c.Transfer(ctx, req)
	if err != nil || !res.GetOk() || !res.GetDuplicate() {
		t.Fatalf("retry: %v %+v", err, res)
	}
	bal, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: groups[0][0]})
	if err != nil {
		t.Fatal(err)
	}
	if bal.GetBalanceCents() != start-5 {
		t.Fatalf("payer balance %d, want %d", bal.GetBalanceCents(), start-5)
	}
}

func TestRecoverResendsUnackedCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.log")
	addrs, stop := start2PCShards(t, 2, 8, 100)
	defer stop()
	c, err := Dial("c0", addrs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.OpenDecisionLog(path, true); err != nil {
		t.Fatal(err)
	}
	groups, _ := shardmap.Accounts(2, 8)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := c.Transfer(ctx, &pb.TransferRequest{IdempotencyKey: "k1", From: groups[0][0], To: groups[1][0], AmountCents: 3})
	if err != nil || !res.GetOk() {
		t.Fatalf("transfer: %v %+v", err, res)
	}
	c.Close()

	c2, err := Dial("c0", addrs, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if err := c2.Recover(path, true, 0, 0); err != nil {
		t.Fatal(err)
	}
	ack, err := c2.QueryTxn(ctx, &pb.TxnAccount{TxnId: "c0-1"})
	if err != nil || !ack.GetOk() {
		t.Fatalf("query: %v %+v", err, ack)
	}
}

func TestRecoverReturnsWhenShardsStayDown(t *testing.T) {
	old := recoverTimeout
	recoverTimeout = 200 * time.Millisecond
	t.Cleanup(func() { recoverTimeout = old })
	oldTimeout, oldMin, oldMax := commitAttemptTimeout, commitBackoffMin, commitBackoffMax
	commitAttemptTimeout, commitBackoffMin, commitBackoffMax = 30*time.Millisecond, time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { commitAttemptTimeout, commitBackoffMin, commitBackoffMax = oldTimeout, oldMin, oldMax })

	path := filepath.Join(t.TempDir(), "decision.log")
	if err := os.WriteFile(path, []byte("{\"kind\":\"prepare\",\"txn\":\"c0-1\",\"from\":\"acct-000000\",\"to\":\"acct-000001\"}\n{\"kind\":\"commit\",\"txn\":\"c0-1\",\"from\":\"acct-000000\",\"to\":\"acct-000001\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Dial("c0", []string{"127.0.0.1:1", "127.0.0.1:2"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	start := time.Now()
	err = c.Recover(path, false, 0, 0)
	if err == nil {
		t.Fatal("recover succeeded with unreachable shards")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("recover took %s", time.Since(start))
	}
}
