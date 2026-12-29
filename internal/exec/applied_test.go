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

func TestAppliedTableRemembersThroughTimeWindow(t *testing.T) {
	tab := NewAppliedTable()
	t0 := int64(1_000_000_000)
	tab.RecordAt("k", true, "", 1, t0)
	tab.ExpireBefore(t0+DefaultDedupeWindow.Nanoseconds(), DefaultDedupeWindow)
	if _, ok := tab.Lookup("k"); !ok {
		t.Fatal("key expired at the window edge")
	}
	tab.ExpireBefore(t0+DefaultDedupeWindow.Nanoseconds()+1, DefaultDedupeWindow)
	if _, ok := tab.Lookup("k"); ok {
		t.Fatal("key survived past the time window")
	}
}

func TestMinDedupeEpochsExceedsRetryWindowInEpochs(t *testing.T) {
	// 10s window, 1ms minimum epoch gap: 10000 epochs, so the minimum must
	// exceed it with a margin, and the default must clear the minimum.
	min := MinDedupeEpochs(10*time.Second, time.Millisecond)
	if min <= 10000 {
		t.Fatalf("min %d does not exceed 10000 epochs", min)
	}
	if DefaultDedupeEpochs < min {
		t.Fatalf("default %d below the minimum %d for the default retry window", DefaultDedupeEpochs, min)
	}
	if MinDedupeEpochs(0, time.Millisecond) != 1 {
		t.Fatal("no retries needs no window")
	}
}

func TestAppliedDigestTracksLiveEntries(t *testing.T) {
	a := NewAppliedTable()
	b := NewAppliedTable()
	a.Record("k1", true, "", 1)
	a.Record("k2", false, "insufficient", 2)
	b.Record("k2", false, "insufficient", 2)
	b.Record("k1", true, "", 1)
	a0, a1 := a.Digest()
	b0, b1 := b.Digest()
	if a0 != b0 || a1 != b1 {
		t.Fatal("same entries in different order produced different digests")
	}
	a.Expire(2+10+1, 10)
	got0, got1 := a.Digest()
	if got0 == a0 && got1 == a1 {
		t.Fatal("expire left the digest unchanged")
	}
	if a.Len() != 0 {
		t.Fatalf("len %d after expire", a.Len())
	}
	empty0, empty1 := NewAppliedTable().Digest()
	if got0 != empty0 || got1 != empty1 {
		t.Fatal("empty table digest mismatch after expire")
	}
}
