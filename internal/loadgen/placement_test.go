package loadgen

import (
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestHashedPlacementSpreadsTopZipfRanks(t *testing.T) {
	const shards, per = 4, 250
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for seed := uint64(1); seed <= 8; seed++ {
		plan, err := newPayerPlan(groups, Config{
			NumShards: shards, AccountsPerShard: per, PayerMode: PayerZipf, ZipfS: 1.2,
			HotPlacement: shardmap.PlacementHashed, Seed: seed,
		})
		if err != nil {
			t.Fatal(err)
		}
		seen[plan.shardOf[plan.flat[0]]] = true
	}
	if len(seen) < 2 {
		t.Fatalf("hottest rank landed on %d shards across seeds, want spread", len(seen))
	}
	shard0, err := newPayerPlan(groups, Config{
		NumShards: shards, AccountsPerShard: per, HotPlacement: shardmap.PlacementShard0, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if shard0.shardOf[shard0.flat[0]] != 0 {
		t.Fatalf("shard0 rank 0 on shard %d", shard0.shardOf[shard0.flat[0]])
	}
}
