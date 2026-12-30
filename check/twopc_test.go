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
