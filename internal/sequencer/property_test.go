package sequencer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// A random workload through the real sequencer and shards must satisfy every
// invariant, with escrow off and with each escrow mode, while a fifth of the
// replies are dropped and the client retries the same key until it hears back.
func TestRandomWorkloadKeepsInvariants(t *testing.T) {
	for _, mode := range []string{EscrowOff, EscrowStatic, EscrowStaticPeriodic, EscrowOn} {
		t.Run(mode, func(t *testing.T) { randomWorkload(t, mode) })
	}
}

func randomWorkload(t *testing.T, mode string) {
	const (
		shards = 3
		per    = 12
		start  = int64(200)
		n      = 100
	)
	hot, err := shardmap.Hottest(shards, per, 3)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Escrow: mode, HotAccounts: hot, DropReplyPct: 20, DropSeed: 5, RebalanceEveryEpochs: 7}
	seq, clients := startSeqWith(t, shards, per, start, cfg, shard.Options{RebalanceThreshold: 0.5})
	logPath := seq.cfg.LogPath

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	var flat []string
	for _, g := range groups {
		flat = append(flat, g...)
	}
	rng := rand.New(rand.NewPCG(7, 11))
	pick := func() string {
		if rng.IntN(2) == 0 {
			return hot[rng.IntN(len(hot))]
		}
		return flat[rng.IntN(len(flat))]
	}
	for i := 0; i < n; i++ {
		from, to := pick(), pick()
		if from == to {
			continue
		}
		req := &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("p-%d", i),
			From:           from,
			To:             to,
			AmountCents:    int64(1 + rng.IntN(40)),
		}
		for attempt := 0; ; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
			_, err := seq.Submit(ctx, req)
			cancel()
			if err == nil {
				break
			}
			if !errors.Is(err, context.DeadlineExceeded) || attempt > 50 {
				t.Fatalf("payment %d: %v", i, err)
			}
		}
	}

	// Payee credits and rebalances can still be in flight after the last
	// reply. Dump until the cluster matches the replay of the log, or fail.
	p := check.Params{NumShards: shards, AccountsPerShard: per, StartingBalance: start, DedupeEpochs: exec.DefaultDedupeEpochs}
	deadline := time.Now().Add(5 * time.Second)
	var last check.Report
	for time.Now().Before(deadline) {
		epochs, err := epochlog.ReadAll(logPath)
		if err != nil {
			t.Fatal(err)
		}
		dumps := make([]check.Dump, shards)
		for i, c := range clients {
			st, err := c.DumpState(context.Background(), &pb.Empty{})
			if err != nil {
				t.Fatal(err)
			}
			dumps[i] = check.DumpFromProto(st)
		}
		last = check.EvaluateSequencer(dumps, epochs, p)
		if last.Pass {
			if mode != EscrowOff && (last.Escrow == nil || last.Escrow.Promotes != len(hot)) {
				t.Fatalf("escrow stats = %+v", last.Escrow)
			}
			if last.Escrow.Duplicates == 0 {
				t.Fatal("20% of replies were dropped but no retry was deduplicated")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("invariants did not settle: %+v", last.Invariants)
}
