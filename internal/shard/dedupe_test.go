package shard

import (
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func twoShardAccounts(t *testing.T) (a0, a1, b0 string) {
	t.Helper()
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	return groups[0][0], groups[0][1], groups[1][0]
}

func balanceOf(engines []*Engine, account string) int64 {
	for _, e := range engines {
		if v, ok := e.State.Balances[account]; ok {
			return v
		}
	}
	return -1
}

func applyReturning(engines []*Engine, ep Epoch) [][]PayResult {
	done := make(chan struct{})
	results := make([][]PayResult, len(engines))
	for i, eng := range engines {
		go func(i int, eng *Engine) {
			results[i] = eng.ApplyEpoch(ep)
			done <- struct{}{}
		}(i, eng)
	}
	for range engines {
		<-done
	}
	return results
}

func TestRetriedCrossShardPaymentAppliesOnce(t *testing.T) {
	a0, _, b0 := twoShardAccounts(t)
	engines := startEngines(t, 2, 8, 1000)

	// The same key arrives in three epochs, as a client retrying after
	// dropped replies would send it.
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{{Key: "k", From: a0, To: b0, Amount: 10}}})
	res2 := applyReturning(engines, Epoch{Number: 2, Payments: []Payment{{Key: "k", From: a0, To: b0, Amount: 10}}})
	applyAll(engines, Epoch{Number: 3, Payments: []Payment{{Key: "k", From: a0, To: b0, Amount: 10}}})

	if got := balanceOf(engines, a0); got != 990 {
		t.Fatalf("payer = %d, want 990 (debited once)", got)
	}
	if got := balanceOf(engines, b0); got != 1010 {
		t.Fatalf("payee = %d, want 1010 (credited once)", got)
	}
	var dup *PayResult
	for _, rs := range res2 {
		for i := range rs {
			dup = &rs[i]
		}
	}
	if dup == nil || !dup.Duplicate || !dup.OK {
		t.Fatalf("retry result = %+v, want the stored ok result flagged duplicate", dup)
	}
}

func TestRetriedSameShardPaymentAppliesOnce(t *testing.T) {
	a0, a1, _ := twoShardAccounts(t)
	engines := startEngines(t, 2, 8, 1000)
	p := Payment{Key: "k", From: a0, To: a1, Amount: 25}
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{p, p}}) // twice in one epoch
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{p}})
	if balanceOf(engines, a0) != 975 || balanceOf(engines, a1) != 1025 {
		t.Fatalf("balances %d %d, want 975 1025", balanceOf(engines, a0), balanceOf(engines, a1))
	}
}

func TestRejectedResultIsStoredAndReturnedOnRetry(t *testing.T) {
	a0, _, b0 := twoShardAccounts(t)
	engines := startEngines(t, 2, 8, 1000)
	big := Payment{Key: "k", From: a0, To: b0, Amount: 5000}
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{big}})
	// Even if the payer could now afford it, the stored rejection stands.
	engines[0].State.Balances[a0] = 9000
	res := applyReturning(engines, Epoch{Number: 2, Payments: []Payment{big}})
	var got PayResult
	for _, rs := range res {
		for _, r := range rs {
			got = r
		}
	}
	if got.OK || got.Reason != "insufficient_funds" || !got.Duplicate {
		t.Fatalf("retry of a rejected payment = %+v", got)
	}
	if balanceOf(engines, a0) != 9000 || balanceOf(engines, b0) != 1000 {
		t.Fatalf("retry moved money: %d %d", balanceOf(engines, a0), balanceOf(engines, b0))
	}
}

func TestDuplicatesCaughtUpToExpiryWindowThenKeyIsFresh(t *testing.T) {
	a0, _, b0 := twoShardAccounts(t)
	engines := startEngines(t, 2, 8, 1000)
	const window = 5
	for _, e := range engines {
		e.DedupeEpochs = window
	}
	p := Payment{Key: "k", From: a0, To: b0, Amount: 10}
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{p}})
	// Epochs 2..1+window carry no payments except the retry at the last
	// epoch the entry is still remembered.
	for n := int64(2); n <= 1+window; n++ {
		ep := Epoch{Number: n}
		if n == 1+window {
			ep.Payments = []Payment{p}
		}
		applyAll(engines, ep)
	}
	if balanceOf(engines, a0) != 990 {
		t.Fatalf("retry at epoch %d (last in window) applied again: payer %d", 1+window, balanceOf(engines, a0))
	}
	// One epoch later the entry from epoch 1 is gone. The retry at epoch
	// 1+window refreshed nothing (it was a duplicate), so epoch 2+window
	// applies the key again.
	applyAll(engines, Epoch{Number: 2 + window, Payments: []Payment{p}})
	if balanceOf(engines, a0) != 980 {
		t.Fatalf("expired key did not apply again: payer %d", balanceOf(engines, a0))
	}
}

func TestRetryAfterOldWindowAtOneMillisecondEpochs(t *testing.T) {
	a0, _, b0 := twoShardAccounts(t)
	engines := startEngines(t, 2, 8, 1000)
	p := Payment{Key: "k", From: a0, To: b0, Amount: 10}
	t0 := time.Unix(1_700_000_000, 0).UnixNano()
	applyAll(engines, Epoch{Number: 1, ClosedUnixNano: t0, Payments: []Payment{p}})

	// One epoch per millisecond. After the Milestone 4 window of 20s, a
	// 4000-epoch count would already have dropped the key. The time window
	// must still return the stored result.
	steps := int(exec.OldDedupeWindow / time.Millisecond)
	for n := 1; n <= steps; n++ {
		applyAll(engines, Epoch{Number: int64(n + 1), ClosedUnixNano: t0 + int64(n)*int64(time.Millisecond)})
	}
	retryAt := t0 + exec.OldDedupeWindow.Nanoseconds()
	res := applyReturning(engines, Epoch{Number: int64(steps + 2), ClosedUnixNano: retryAt, Payments: []Payment{p}})
	if got := balanceOf(engines, a0); got != 990 {
		t.Fatalf("retry after %s at 1ms epochs applied again: payer %d", exec.OldDedupeWindow, got)
	}
	if got := balanceOf(engines, b0); got != 1010 {
		t.Fatalf("payee = %d, want 1010", got)
	}
	var dup *PayResult
	for _, rs := range res {
		for i := range rs {
			dup = &rs[i]
		}
	}
	if dup == nil || !dup.Duplicate || !dup.OK {
		t.Fatalf("retry result = %+v, want the stored ok result flagged duplicate", dup)
	}
}

func TestEnginesAgreeOnAppliedTables(t *testing.T) {
	a0, a1, b0 := twoShardAccounts(t)
	epochs := []Epoch{
		{Number: 1, Payments: []Payment{{Key: "x", From: a0, To: b0, Amount: 3}, {Key: "y", From: a0, To: a1, Amount: 4}}},
		{Number: 2, Payments: []Payment{{Key: "x", From: a0, To: b0, Amount: 3}, {Key: "z", From: b0, To: a1, Amount: 1}}},
	}
	run := func() map[string]int64 {
		engines := startEngines(t, 2, 8, 1000)
		for _, ep := range epochs {
			applyAll(engines, ep)
		}
		if engines[0].State.Applied.Len() != 2 || engines[1].State.Applied.Len() != 1 {
			t.Fatalf("applied entries %d/%d, want 2/1", engines[0].State.Applied.Len(), engines[1].State.Applied.Len())
		}
		return mergeSnapshots(engines)
	}
	first, second := run(), run()
	for k, v := range first {
		if second[k] != v {
			t.Fatalf("runs diverged at %s", k)
		}
	}
}
