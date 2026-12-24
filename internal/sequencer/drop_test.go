package sequencer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func startSeq(t *testing.T, shards, per int, start int64, cfg Config) (*Sequencer, []pb.LedgerClient) {
	t.Helper()
	return startSeqWith(t, shards, per, start, cfg, shard.Options{})
}

func startSeqWith(t *testing.T, shards, per int, start int64, cfg Config, opts shard.Options) (*Sequencer, []pb.LedgerClient) {
	t.Helper()
	addrs, clients, stop := startShardsWith(t, shards, per, start, opts)
	t.Cleanup(stop)
	cfg.ShardAddrs = addrs
	cfg.NumShards = shards
	cfg.EpochMs = 2
	cfg.EpochMax = 64
	cfg.LogPath = filepath.Join(t.TempDir(), "epochs.log")
	seq, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(seq.Close)
	return seq, clients
}

func balance(t *testing.T, clients []pb.LedgerClient, account string, shards int) int64 {
	t.Helper()
	c := clients[shardmap.ShardOf(account, shards)]
	res, err := c.Balance(context.Background(), &pb.BalanceRequest{Account: account})
	if err != nil {
		t.Fatal(err)
	}
	return res.GetBalanceCents()
}

func TestDroppedReplyIsRetriedAndAppliesExactlyOnce(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	seq, clients := startSeq(t, shards, per, start, Config{DropReplyPct: 100, DropSeed: 1})
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	req := &pb.TransferRequest{IdempotencyKey: "k", From: from, To: to, AmountCents: 40}

	// Every reply is dropped, so each attempt ends at the client's deadline.
	for attempt := 1; attempt <= 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, err := seq.Submit(ctx, req)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("attempt %d: err = %v, want the client's deadline", attempt, err)
		}
	}
	if got := balance(t, clients, from, shards); got != start-40 {
		t.Fatalf("payer = %d after 3 attempts, want %d (applied once)", got, start-40)
	}
	// Credit is applied by the payee's shard when its decision arrives.
	deadline := time.Now().Add(2 * time.Second)
	for balance(t, clients, to, shards) != start+40 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := balance(t, clients, to, shards); got != start+40 {
		t.Fatalf("payee = %d, want %d (credited once)", got, start+40)
	}
}

func TestRetryAfterDroppedReplyReturnsStoredResultAsDuplicate(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	req := &pb.TransferRequest{IdempotencyKey: "k", From: from, To: to, AmountCents: 40}

	// Drop the first reply only: a seed whose first draw drops and second
	// does not, found by trying seeds against the 50% rate.
	for seed := uint64(0); seed < 64; seed++ {
		seq, clients := startSeq(t, shards, per, start, Config{DropReplyPct: 50, DropSeed: seed})
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		_, err := seq.Submit(ctx, req)
		cancel()
		if err == nil {
			continue // first reply was not dropped; try another seed
		}
		ctx, cancel = context.WithTimeout(context.Background(), 250*time.Millisecond)
		res, err := seq.Submit(ctx, req)
		cancel()
		if err != nil {
			continue // second reply dropped too
		}
		if !res.GetOk() || !res.GetDuplicate() {
			t.Fatalf("retry = %+v, want the stored ok result flagged duplicate", res)
		}
		if got := balance(t, clients, from, shards); got != start-40 {
			t.Fatalf("payer = %d, want %d", got, start-40)
		}
		return
	}
	t.Fatal("no seed produced drop-then-deliver")
}

func TestNoDropWhenPercentIsZero(t *testing.T) {
	seq, _ := startSeq(t, 2, 8, 1000, Config{})
	groups, _ := shardmap.Accounts(2, 8)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := seq.Submit(ctx, &pb.TransferRequest{From: groups[0][0], To: groups[1][0], AmountCents: 1})
		cancel()
		if err != nil {
			t.Fatalf("payment %d: %v", i, err)
		}
	}
}
