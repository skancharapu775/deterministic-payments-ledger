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
