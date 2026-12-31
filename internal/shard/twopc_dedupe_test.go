package shard

import (
	"fmt"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
)

func TestTwoPCDedupeWindowIsAtLeastMilestone3(t *testing.T) {
	// Milestone 3 remembered 4000 epochs at 5ms, which is 20s.
	if exec.DefaultDedupeWindow < 20*time.Second {
		t.Fatalf("2PC window %s is shorter than the Milestone 3 retention of 20s", exec.DefaultDedupeWindow)
	}
	ex := &twopcState{}
	if ex.dedupeWindow != 0 {
		t.Fatal("zero value should disable expiry until the runtime sets the window")
	}
}

func TestRecordKeyExpiresByTime(t *testing.T) {
	now := time.Unix(0, 0)
	ex := &twopcState{
		keys:         make(map[string]committedKey),
		dedupeWindow: 20 * time.Second,
		now:          func() time.Time { return now },
	}
	ex.recordKey("a", true, "")
	now = now.Add(20 * time.Second)
	if _, ok := ex.lookupKey("a"); !ok {
		t.Fatal("key a expired at exactly the window")
	}
	now = now.Add(time.Nanosecond)
	ex.recordKey("b", true, "")
	if _, ok := ex.lookupKey("a"); ok {
		t.Fatal("key a still live after the window")
	}
	if _, ok := ex.lookupKey("b"); !ok {
		t.Fatal("key b missing")
	}
	if len(ex.keys) != 1 {
		t.Fatalf("live keys = %d, want 1", len(ex.keys))
	}
}

func TestRecordKeyKeepsARefreshedKey(t *testing.T) {
	now := time.Unix(0, 0)
	ex := &twopcState{
		keys:         make(map[string]committedKey),
		dedupeWindow: 20 * time.Second,
		now:          func() time.Time { return now },
	}
	ex.recordKey("hot", true, "first")
	now = now.Add(15 * time.Second)
	ex.recordKey("hot", true, "second")
	now = now.Add(10 * time.Second)
	ex.recordKey("later", true, "")
	rec, ok := ex.lookupKey("hot")
	if !ok || rec.reason != "second" {
		t.Fatalf("refreshed key = %+v ok=%v, want the second record", rec, ok)
	}
}

func TestRecordKeyCostDoesNotGrowWithRetainedKeys(t *testing.T) {
	measure := func(retained int) time.Duration {
		ex := &twopcState{
			keys:         make(map[string]committedKey),
			dedupeWindow: time.Hour,
		}
		for i := 0; i < retained; i++ {
			ex.recordKey(fmt.Sprintf("keep-%d", i), true, "")
		}
		const n = 4000
		start := time.Now()
		for i := 0; i < n; i++ {
			ex.recordKey(fmt.Sprintf("new-%d", i), true, "")
		}
		return time.Since(start) / n
	}
	small := measure(200)
	large := measure(20000)
	// An O(n) scan of 20000 keys is tens of times slower than a scan of 200.
	// Front expiry stays in the same range. Allow timer noise, but not growth
	// with the retained set.
	if large > 5*small+50*time.Microsecond {
		t.Fatalf("recordKey cost grew with retained keys: 200 keys %s/commit, 20000 keys %s/commit", small, large)
	}
}
