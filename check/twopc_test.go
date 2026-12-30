package check

import "testing"

func TestCheck2PCI5AllowsSameKeyOnTwoShards(t *testing.T) {
	logs := [][]map[string]any{
		{{"kind": "committed", "key": "1-2", "txn": "c0-1"}},
		{{"kind": "committed", "key": "1-2", "txn": "c0-1"}},
	}
	inv := Check2PCI5(logs)
	if !inv.Pass {
		t.Fatalf("cross-shard commit counted as a double apply: %s", inv.Detail)
	}
}

func TestOldGlobalI5FlagsCrossShardKey(t *testing.T) {
	// daf4b3d and 0f5157b counted a client key once across every shard.
	// The seed-3 bisect logs held "3-1" and "3-17" once on each participant.
	logs := [][]map[string]any{
		{{"kind": "committed", "key": "3-1", "txn": "c0-3"}},
		{{"kind": "committed", "key": "3-1", "txn": "c0-3"}},
	}
	seen := map[string]int{}
	failed := false
	for _, recs := range logs {
		for _, rec := range recs {
			key, _ := rec["key"].(string)
			seen[key]++
			if seen[key] == 2 {
				failed = true
			}
		}
	}
	if !failed {
		t.Fatal("old global I5 did not flag the cross-shard key")
	}
	if inv := Check2PCI5(logs); !inv.Pass {
		t.Fatalf("per-shard I5 rejected a paired commit: %s", inv.Detail)
	}
}

func TestCheck2PCI5CatchesSameShardReplay(t *testing.T) {
	logs := [][]map[string]any{
		{
			{"kind": "committed", "key": "1-2", "txn": "c0-1"},
			{"kind": "committed", "key": "1-2", "txn": "c0-2"},
		},
	}
	inv := Check2PCI5(logs)
	if inv.Pass {
		t.Fatal("same-shard replay passed I5")
	}
}

func TestCheck2PCAtomicPairsDebitAndCredit(t *testing.T) {
	logs := [][]map[string]any{
		{{"kind": "committed", "txn": "c0-1", "account": "a", "key": "k"}},
		{{"kind": "committed", "txn": "c0-1", "account": "b", "key": "k"}},
	}
	inv := Check2PCAtomic(logs)
	if !inv.Pass {
		t.Fatalf("paired commit failed: %s", inv.Detail)
	}
}

func TestCheck2PCAtomicCatchesDebitWithoutCredit(t *testing.T) {
	logs := [][]map[string]any{
		{{"kind": "committed", "txn": "c0-1", "account": "a", "key": "k"}},
		{},
	}
	inv := Check2PCAtomic(logs)
	if inv.Pass {
		t.Fatal("debit without credit passed ATOMIC")
	}
}
