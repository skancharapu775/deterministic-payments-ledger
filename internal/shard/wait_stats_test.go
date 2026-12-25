package shard

import (
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestWaitStatsOffByDefault(t *testing.T) {
	eng, err := NewEngine(0, 1, 2, 100)
	if err != nil {
		t.Fatal(err)
	}
	if eng.WaitStats {
		t.Fatal("wait stats enabled by default")
	}
	eng.SendBatch = func(int, []Decision) {}
	eng.ApplyEpoch(Epoch{Number: 1})
	if eng.LastWaitStats() != (WaitStats{}) {
		t.Fatalf("stats = %+v, want zero", eng.LastWaitStats())
	}
}

func TestWaitStatsCountAccountWaits(t *testing.T) {
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	engines := startEnginesMode(t, 2, 4, 1000, WaitModeAccount)
	for _, eng := range engines {
		eng.WaitStats = true
	}
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{
		{Key: "a", From: groups[0][0], To: groups[1][0], Amount: 5},
	}})
	st := engines[1].LastWaitStats()
	if st.PendingAccounts != 1 || st.BlockingWaits == 0 {
		t.Fatalf("payee wait stats = %+v", st)
	}
	if engines[0].LastWaitStats().BlockingWaits != 0 {
		t.Fatalf("payer waited: %+v", engines[0].LastWaitStats())
	}
}
