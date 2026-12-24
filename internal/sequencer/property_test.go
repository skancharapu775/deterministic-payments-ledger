package sequencer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestRandomCrossShardWorkloadKeepsInvariants(t *testing.T) {
	const (
		shards = 3
		per    = 12
		start  = int64(200)
		n      = 300
	)
	addrs, clients, stop := startShards(t, shards, per, start)
	defer stop()

	logPath := filepath.Join(t.TempDir(), "epochs.log")
	seq, err := Start(Config{
		ShardAddrs: addrs,
		NumShards:  shards,
		EpochMs:    2,
		EpochMax:   16,
		LogPath:    logPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	flat := append(append([]string{}, groups[0]...), groups[1]...)
	flat = append(flat, groups[2]...)
	rng := rand.New(rand.NewPCG(7, 11))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for i := 0; i < n; i++ {
		from := flat[rng.IntN(len(flat))]
		to := flat[rng.IntN(len(flat))]
		if from == to {
			to = flat[(rng.IntN(len(flat)-1)+1)%len(flat)]
			if to == from {
				continue
			}
		}
		amount := int64(1 + rng.IntN(15))
		_, err := seq.Submit(ctx, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("p-%d", i),
			From:           from,
			To:             to,
			AmountCents:    amount,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	epochs, err := epochlog.ReadAll(logPath)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := check.Replay(epochs, shards, per, start)
	if err != nil {
		t.Fatal(err)
	}

	// Payee credits can still be in flight after Submit returns, because the
	// payer shard reports before the payee applies the decision. Dump until
	// the cluster matches the replay, or fail.
	deadline := time.Now().Add(5 * time.Second)
	var last check.Report
	var lastI3 check.Invariant
	for time.Now().Before(deadline) {
		states := make([]map[string]int64, shards)
		for i, c := range clients {
			dump, err := c.DumpState(ctx, &pb.Empty{})
			if err != nil {
				t.Fatal(err)
			}
			states[i] = dump.GetBalances()
		}
		last = check.Evaluate(states, shards, per, start)
		lastI3 = check.CompareI3(replayed, check.MergeDumps(states))
		if last.Pass && lastI3.Pass {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("invariants did not settle: report=%+v I3=%+v", last, lastI3)
}
