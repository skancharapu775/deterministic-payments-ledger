package exec

import (
	"testing"
	"time"
)

func TestAppliedTableRemembersThroughWindow(t *testing.T) {
	tab := NewAppliedTable()
	const window = 10
	tab.Expire(1, window)
	tab.Record("k", true, "", 1)

	// A duplicate in epoch 1+window is still caught; in the next epoch the
	// entry is gone.
	tab.Expire(1+window, window)
	if e, ok := tab.Lookup("k"); !ok || !e.OK || e.Epoch != 1 {
		t.Fatalf("lookup at window edge = %+v %v", e, ok)
	}
	tab.Expire(1+window+1, window)
	if _, ok := tab.Lookup("k"); ok {
		t.Fatal("entry survived past the window")
	}
	if tab.Len() != 0 {
		t.Fatalf("len = %d", tab.Len())
	}
}

func TestAppliedTableExpiryIsEpochDriven(t *testing.T) {
	// Two tables fed the same epochs agree no matter when they are queried.
	a, b := NewAppliedTable(), NewAppliedTable()
	for ep := int64(1); ep <= 50; ep++ {
		a.Expire(ep, 7)
		b.Expire(ep, 7)
		key := string(rune('a' + ep%5))
		if _, ok := a.Lookup(key); !ok {
			a.Record(key, ep%2 == 0, "r", ep)
		}
		if _, ok := b.Lookup(key); !ok {
			b.Record(key, ep%2 == 0, "r", ep)
		}
	}
	as, bs := a.Snapshot(), b.Snapshot()
	if len(as) != len(bs) {
		t.Fatalf("diverged: %v vs %v", as, bs)
	}
	for k, v := range as {
		if bs[k] != v {
			t.Fatalf("diverged at %s: %v vs %v", k, v, bs[k])
		}
	}
}

func TestAppliedTableNilAndEmptyKey(t *testing.T) {
	var nilTab *AppliedTable
	nilTab.Record("k", true, "", 1)
	nilTab.Expire(5, 3)
	if _, ok := nilTab.Lookup("k"); ok || nilTab.Len() != 0 || nilTab.Snapshot() != nil {
		t.Fatal("nil table must behave as empty")
	}
	tab := NewAppliedTable()
	tab.Record("", true, "", 1)
	if tab.Len() != 0 {
		t.Fatal("empty key was stored")
	}
}

func TestAppliedTableReappliedKeyKeepsNewEntry(t *testing.T) {
	tab := NewAppliedTable()
	tab.Record("k", true, "", 1)
	tab.Expire(20, 5)
	tab.Record("k", false, "insufficient_funds", 20)
	// The stale queue entry for epoch 1 is already gone; epoch 20's stays.
	tab.Expire(21, 5)
	if e, ok := tab.Lookup("k"); !ok || e.OK || e.Epoch != 20 {
		t.Fatalf("lookup = %+v %v", e, ok)
	}
}

func TestMinDedupeEpochsExceedsRetryWindowInEpochs(t *testing.T) {
	// 10s window, 5ms epochs: 2000 epochs, so the minimum must exceed it
	// with a margin, and the default must clear the minimum.
	min := MinDedupeEpochs(10*time.Second, 5*time.Millisecond)
	if min <= 2000 {
		t.Fatalf("min %d does not exceed 2000 epochs", min)
	}
	if DefaultDedupeEpochs < min {
		t.Fatalf("default %d below the minimum %d for the default retry window", DefaultDedupeEpochs, min)
	}
	if MinDedupeEpochs(0, time.Millisecond) != 1 {
		t.Fatal("no retries needs no window")
	}
}
