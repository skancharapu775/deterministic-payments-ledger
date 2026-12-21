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
		from, to, shardID, err := plan.pick(rng)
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
