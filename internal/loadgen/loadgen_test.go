package loadgen

import (
	"context"
	"math/rand/v2"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestExponentialInterarrivalPositive(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 100; i++ {
		d := exponentialInterarrival(rng, 100)
		if d <= 0 {
			t.Fatalf("non-positive delay %v", d)
		}
	}
}

func TestValidateRejectsBadZipf(t *testing.T) {
	err := validate(Config{
		ShardAddrs:       []string{"127.0.0.1:1"},
		NumShards:        1,
		AccountsPerShard: 10,
		Rate:             10,
		Duration:         time.Second,
		PayerMode:        PayerZipf,
		ZipfS:            1.0,
		MinAmountCents:   1,
		MaxAmountCents:   10,
	})
	if err == nil {
		t.Fatal("expected error for zipf s=1")
	}
}

func TestValidateAllowsReplicaShardAddresses(t *testing.T) {
	err := validate(Config{
		ShardAddrs:       []string{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3", "127.0.0.1:4", "127.0.0.1:5", "127.0.0.1:6"},
		NumShards:        2,
		AccountsPerShard: 10,
		Rate:             10,
		Duration:         time.Second,
		PayerMode:        PayerUniform,
		MinAmountCents:   1,
		MaxAmountCents:   10,
		Mode:             ModeSequencer,
		Targets:          []string{"127.0.0.1:9"},
	})
	if err != nil {
		t.Fatalf("replica addresses rejected: %v", err)
	}
}

func TestPayerPlanSameShardPayee(t *testing.T) {
	groups, err := shardmap.Accounts(4, 50)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := newPayerPlan(groups, Config{NumShards: 4, AccountsPerShard: 50, PayerMode: PayerZipf, ZipfS: 1.2, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(9, 9))
	for i := 0; i < 200; i++ {
		from, to, shardID, err := plan.pick(rng, 0)
		if err != nil {
			t.Fatal(err)
		}
		if from == to {
			t.Fatalf("self payee at %d", i)
		}
		if plan.shardOf[from] != shardID || plan.shardOf[to] != shardID {
			t.Fatalf("cross-shard pick %s -> %s shard %d", from, to, shardID)
		}
	}
}

func TestRejectedResponsesAreInAllLatencyHistogram(t *testing.T) {
	const (
		shards = 1
		per    = 8
		start  = int64(1)
	)
	addrs, stop := startTestShards(t, shards, per, start)
	defer stop()

	st, err := Run(context.Background(), Config{
		ShardAddrs:       addrs,
		NumShards:        shards,
		AccountsPerShard: per,
		Rate:             200,
		Duration:         150 * time.Millisecond,
		Seed:             3,
		PayerMode:        PayerUniform,
		MinAmountCents:   50,
		MaxAmountCents:   50,
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.OK != 0 {
		t.Fatalf("ok=%d, want every transfer rejected", st.OK)
	}
	if st.RejectionsByReason["insufficient_funds"] == 0 {
		t.Fatalf("rejections = %v", st.RejectionsByReason)
	}
	if st.P50Micros <= 0 || st.P99Micros <= 0 {
		t.Fatalf("all-response latency missing: p50=%d p99=%d", st.P50Micros, st.P99Micros)
	}
	if st.OKP50Micros != 0 {
		t.Fatalf("ok-only p50=%d, want 0 when nothing succeeded", st.OKP50Micros)
	}
	if st.StartedUnixNano == 0 {
		t.Fatal("timeline start was not recorded")
	}
	var completed int64
	for _, b := range st.Timeline {
		completed += b.Completed
	}
	if completed != st.Completed {
		t.Fatalf("timeline completed=%d, stats completed=%d", completed, st.Completed)
	}
}

func TestPickCrossShardPayee(t *testing.T) {
	groups, err := shardmap.Accounts(4, 20)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := newPayerPlan(groups, Config{NumShards: 4, AccountsPerShard: 20, PayerMode: PayerUniform, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(4, 5))
	for i := 0; i < 100; i++ {
		from, to, shardID, err := plan.pick(rng, 100)
		if err != nil {
			t.Fatal(err)
		}
		if plan.shardOf[from] != shardID {
			t.Fatalf("payer shard %d != %d", plan.shardOf[from], shardID)
		}
		if plan.shardOf[to] == shardID {
			t.Fatalf("expected cross-shard payee, got %s -> %s", from, to)
		}
	}
}

func TestOpenLoopSchedulesManyRequests(t *testing.T) {
	const (
		shards = 2
		per    = 20
		start  = int64(1_000_000)
	)
	addrs, stop := startTestShards(t, shards, per, start)
	defer stop()

	cfg := Config{
		ShardAddrs:       addrs,
		NumShards:        shards,
		AccountsPerShard: per,
		Rate:             500,
		Duration:         200 * time.Millisecond,
		Seed:             99,
		PayerMode:        PayerUniform,
		MinAmountCents:   1,
		MaxAmountCents:   5,
	}
	st, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if st.Scheduled < 20 {
		t.Fatalf("scheduled=%d, expected open-loop to schedule well ahead of replies", st.Scheduled)
	}
}

func TestHotPlacementHashedSpreadsZipfAcrossShardsAndMatchesHottest(t *testing.T) {
	const shards, per = 4, 250
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	// shard0 placement keeps rank 0..per-1 on shard 0.
	pShard0, err := newPayerPlan(groups, Config{
		NumShards: shards, AccountsPerShard: per, PayerMode: PayerZipf, ZipfS: 1.5,
		HotPlacement: shardmap.PlacementShard0, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for r := 0; r < per; r++ {
		if pShard0.shardOf[pShard0.flat[r]] != 0 {
			t.Fatalf("shard0 rank %d mapped to shard %d", r, pShard0.shardOf[pShard0.flat[r]])
		}
	}

	// Default (hashed) placement matches shardmap.HottestWith and spreads Zipf
	// cross-shard debits across all shards across seeds.
	totals := make([]int, shards)
	for seed := uint64(1); seed <= 8; seed++ {
		pHashed, err := newPayerPlan(groups, Config{
			NumShards: shards, AccountsPerShard: per, PayerMode: PayerZipf, ZipfS: 1.2,
			Seed: seed,
		})
		if err != nil {
			t.Fatal(err)
		}
		hot, err := shardmap.HottestWith(shards, per, 10, shardmap.PlacementHashed, seed)
		if err != nil {
			t.Fatal(err)
		}
		for r, id := range hot {
			if pHashed.flat[r] != id {
				t.Fatalf("seed %d rank %d: payerPlan=%s, HottestWith=%s", seed, r, pHashed.flat[r], id)
			}
		}
		rng := rand.New(rand.NewPCG(seed, seed^0x12345))
		for i := 0; i < 5000; i++ {
			_, _, s, err := pHashed.pick(rng, 100)
			if err != nil {
				t.Fatal(err)
			}
			totals[s]++
		}
	}
	for s, c := range totals {
		share := float64(c) / float64(8*5000)
		if share < 0.12 || share > 0.38 {
			t.Fatalf("shard %d share = %.3f across 8 seeds, totals=%v", s, share, totals)
		}
	}
}

func startTestShards(t *testing.T, numShards, per int, balance int64) ([]string, func()) {
	t.Helper()
	addrs := make([]string, numShards)
	var servers []*grpc.Server
	var closers []func()
	for id := 0; id < numShards; id++ {
		srv, ingress, err := shard.Launch(id, numShards, per, balance, 256)
		if err != nil {
			t.Fatal(err)
		}
		closers = append(closers, func() { close(ingress) })
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[id] = lis.Addr().String()
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, srv)
		servers = append(servers, gs)
		go func() { _ = gs.Serve(lis) }()
	}
	stop := func() {
		for _, gs := range servers {
			gs.GracefulStop()
		}
		for _, c := range closers {
			c()
		}
	}
	return addrs, stop
}
