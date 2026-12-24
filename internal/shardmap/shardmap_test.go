package shardmap

import (
	"math"
	"testing"
)

func TestAccountIDFormat(t *testing.T) {
	if got := AccountID(123); got != "acct-000123" {
		t.Fatalf("AccountID(123) = %q, want acct-000123", got)
	}
	if got := AccountID(0); got != "acct-000000" {
		t.Fatalf("AccountID(0) = %q, want acct-000000", got)
	}
}

func TestShardOfStable(t *testing.T) {
	const shards = 4
	id := "acct-000123"
	first := ShardOf(id, shards)
	if first < 0 || first >= shards {
		t.Fatalf("shard %d out of range", first)
	}
	for i := 0; i < 100; i++ {
		if got := ShardOf(id, shards); got != first {
			t.Fatalf("ShardOf changed: %d then %d", first, got)
		}
	}
	// A different shard count is a different map, but it must stay put too.
	other := ShardOf(id, 8)
	if ShardOf(id, 8) != other {
		t.Fatal("ShardOf unstable for 8 shards")
	}
}

func TestShardOfRoughlyEven(t *testing.T) {
	const (
		n      = 20000
		shards = 8
	)
	counts := make([]int, shards)
	for i := 0; i < n; i++ {
		counts[ShardOf(AccountID(i), shards)]++
	}
	mean := float64(n) / float64(shards)
	for s, c := range counts {
		dev := math.Abs(float64(c)-mean) / mean
		if dev > 0.10 {
			t.Fatalf("shard %d has %d accounts, mean %.0f (deviation %.1f%%); counts=%v", s, c, mean, dev*100, counts)
		}
	}
}

func TestAccountsExactAndOwned(t *testing.T) {
	const (
		shards = 4
		per    = 250
	)
	a, err := Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]int, shards*per)
	for s := 0; s < shards; s++ {
		if len(a[s]) != per {
			t.Fatalf("shard %d has %d accounts, want %d", s, len(a[s]), per)
		}
		for i, id := range a[s] {
			if b[s][i] != id {
				t.Fatalf("Accounts not deterministic at shard %d index %d", s, i)
			}
			if prev, ok := seen[id]; ok {
				t.Fatalf("account %s on shard %d and %d", id, prev, s)
			}
			seen[id] = s
			if got := ShardOf(id, shards); got != s {
				t.Fatalf("account %s stored on shard %d but hashes to %d", id, s, got)
			}
		}
	}
	if len(seen) != shards*per {
		t.Fatalf("unique accounts = %d, want %d", len(seen), shards*per)
	}
}

func TestAccountsRejectsBadArgs(t *testing.T) {
	if _, err := Accounts(0, 10); err == nil {
		t.Fatal("expected error for zero shards")
	}
	if _, err := Accounts(4, 0); err == nil {
		t.Fatal("expected error for zero accounts")
	}
}

func TestHottestIsTheFirstAccountsInRankOrder(t *testing.T) {
	groups, err := Accounts(3, 5)
	if err != nil {
		t.Fatal(err)
	}
	hot, err := Hottest(3, 5, 7)
	if err != nil {
		t.Fatal(err)
	}
	var flat []string
	for _, g := range groups {
		flat = append(flat, g...)
	}
	for i, id := range hot {
		if id != flat[i] {
			t.Fatalf("hot[%d] = %s, want %s", i, id, flat[i])
		}
	}
	if _, err := Hottest(3, 5, 16); err == nil {
		t.Fatal("k beyond the account count accepted")
	}
}
