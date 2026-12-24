// Package shardmap assigns account IDs to shards. Every binary uses these
// functions so the shard server, load generator, and checker agree on
// ownership without a network round trip.
package shardmap

import (
	"fmt"
	"hash/fnv"
)

// AccountIDWidth is the zero-padded width of the numeric portion of an
// account ID. IDs look like "acct-000123". Values that do not fit are
// still unique; they just are not padded.
const AccountIDWidth = 6

// AccountID returns the canonical ID for the nth account in ID order.
func AccountID(n int) string {
	return fmt.Sprintf("acct-%0*d", AccountIDWidth, n)
}

// ShardOf returns the shard that owns accountID.
// shard = fnv64a(accountID) % numShards.
func ShardOf(accountID string, numShards int) int {
	if numShards <= 0 {
		panic("shardmap: numShards must be positive")
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(accountID))
	return int(h.Sum64() % uint64(numShards))
}

// Accounts returns the deterministic account IDs owned by each shard.
// Every shard receives exactly accountsPerShard accounts.
//
// IDs are considered in order (acct-000000, acct-000001, ...) and
// given to ShardOf until that shard's quota is full. Later IDs that hash to a
// full shard are skipped. The walk is a pure function of the two arguments,
// so every process computes the same ownership.
func Accounts(numShards, accountsPerShard int) ([][]string, error) {
	if numShards <= 0 || accountsPerShard <= 0 {
		return nil, fmt.Errorf("shardmap: numShards and accountsPerShard must be positive")
	}
	out := make([][]string, numShards)
	counts := make([]int, numShards)
	filled := 0
	// FNV-1a is close to uniform, so a full assignment finishes in a small
	// multiple of the account count. The cap turns a logic bug into an error
	// instead of a hang.
	limit := numShards * accountsPerShard * 100
	for i := 0; filled < numShards; i++ {
		if i > limit {
			return nil, fmt.Errorf("shardmap: shards did not fill within %d ids", limit)
		}
		id := AccountID(i)
		s := ShardOf(id, numShards)
		if counts[s] >= accountsPerShard {
			continue
		}
		out[s] = append(out[s], id)
		counts[s]++
		if counts[s] == accountsPerShard {
			filled++
		}
	}
	return out, nil
}

// Hottest returns the k accounts a Zipf payer ranking visits most. The load
// generator ranks accounts in shard order, so rank 0 is the first account of
// shard 0. Escrow and starting-balance sizing use the same ranking.
func Hottest(numShards, accountsPerShard, k int) ([]string, error) {
	groups, err := Accounts(numShards, accountsPerShard)
	if err != nil {
		return nil, err
	}
	var flat []string
	for _, g := range groups {
		flat = append(flat, g...)
	}
	if k < 0 || k > len(flat) {
		return nil, fmt.Errorf("shardmap: hot accounts %d out of range 0..%d", k, len(flat))
	}
	return flat[:k], nil
}
