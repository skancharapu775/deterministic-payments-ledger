package exec

import (
	"encoding/binary"
	"hash/fnv"
	"time"
)

// DefaultDedupeEpochs is the fallback epoch window for logs that carry no
// epoch close time. Sequencer shards and 2PC shards expire keys by
// DefaultDedupeWindow instead.
const DefaultDedupeEpochs int64 = 20000

// DefaultDedupeWindow is how long a shard remembers an idempotency key.
// Milestone 3 remembered 4000 epochs at 5ms, which is 20s. Sequencer shards
// use elapsed logged time, so a shorter epoch cannot shrink the window.
// 2PC shards use wall-clock time, independent of Calvin's epoch length.
const DefaultDedupeWindow = 20 * time.Second

// OldDedupeWindow is the Milestone 4 retention in real time: 4000 epochs
// times the 5ms epoch period.
const OldDedupeWindow = 20 * time.Second

// MinDedupeEpochs is the smallest safe dedupe window for a client that
// retries for retryWindow against epochs at least epochLen apart:
//
//	window_epochs > retry_window / epoch_length
//
// A retry can reach the sequencer at most retryWindow after the original, and
// at most one epoch closes per epochLen, so it lands within
// ceil(retryWindow/epochLen) epochs of the original. The result adds a 50%
// safety margin for epochs that run shorter than epochLen when a batch fills
// early. A window below it can let a late retry apply a second time.
func MinDedupeEpochs(retryWindow, epochLen time.Duration) int64 {
	if retryWindow <= 0 || epochLen <= 0 {
		return 1
	}
	n := int64((retryWindow + epochLen - 1) / epochLen)
	return n + n/2 + 1
}

// AppliedEntry is the stored outcome of one idempotency key, the epoch it
// was applied in, and that epoch's logged close time.
type AppliedEntry struct {
	OK        bool
	Reason    string
	Epoch     int64
	AppliedAt int64
}

type appliedRef struct {
	epoch int64
	key   string
}

// AppliedTable maps idempotency key to its stored outcome. It is part of a
// shard's deterministic state: every change is driven by the epoch log.
// Logs with a close timestamp expire entries by elapsed logged time.
// Logs without one expire by epoch number. Replay never uses wall clock.
//
// A key applied in epoch e is remembered through epoch e+window when the
// log has no timestamps, so a duplicate in any of those epochs returns the
// stored result. In epoch e+window+1 the entry is gone and the key would
// apply again. With timestamps, the key stays while the logged close time
// is at most window after the apply.
//
// Only the shard executor touches a table. All methods accept a nil receiver
// so modes without dedupe need no special cases.
type AppliedTable struct {
	entries map[string]AppliedEntry
	order   []appliedRef // epoch order, oldest first
	head    int
	// xor is a commutative digest of the live entries. Record and Expire
	// keep it in step so a shard can publish a digest every epoch without
	// sorting the whole table.
	xor0, xor1 uint64
}

// NewAppliedTable returns an empty table.
func NewAppliedTable() *AppliedTable {
	return &AppliedTable{entries: make(map[string]AppliedEntry)}
}

// Lookup returns the stored outcome for key.
func (t *AppliedTable) Lookup(key string) (AppliedEntry, bool) {
	if t == nil || key == "" {
		return AppliedEntry{}, false
	}
	e, ok := t.entries[key]
	return e, ok
}

// Record stores key's outcome. Epochs must not decrease between calls. An
// empty key is never stored.
func (t *AppliedTable) Record(key string, ok bool, reason string, epoch int64) {
	t.RecordAt(key, ok, reason, epoch, 0)
}

// RecordAt stores key's outcome with the logged close time of its epoch.
func (t *AppliedTable) RecordAt(key string, ok bool, reason string, epoch, appliedAt int64) {
	if t == nil || key == "" {
		return
	}
	if old, exists := t.entries[key]; exists {
		t.xorOut(key, old)
	}
	entry := AppliedEntry{OK: ok, Reason: reason, Epoch: epoch, AppliedAt: appliedAt}
	t.entries[key] = entry
	t.order = append(t.order, appliedRef{epoch: epoch, key: key})
	t.xorIn(key, entry)
}

// Expire drops every entry applied before epoch-window. Call it once at the
// start of each epoch, before applying that epoch's payments.
func (t *AppliedTable) Expire(epoch, window int64) {
	if t == nil || window <= 0 {
		return
	}
	for t.head < len(t.order) && t.order[t.head].epoch < epoch-window {
		ref := t.order[t.head]
		if e, ok := t.entries[ref.key]; ok && e.Epoch == ref.epoch {
			t.xorOut(ref.key, e)
			delete(t.entries, ref.key)
		}
		t.head++
	}
	if t.head > 4096 && t.head*2 > len(t.order) {
		t.order = append([]appliedRef(nil), t.order[t.head:]...)
		t.head = 0
	}
}

// ExpireBefore drops every entry whose logged apply time is more than
// window before now. A retry at exactly window after the apply still hits.
func (t *AppliedTable) ExpireBefore(now int64, window time.Duration) {
	if t == nil || window <= 0 || now == 0 {
		return
	}
	cutoff := now - window.Nanoseconds()
	for t.head < len(t.order) {
		ref := t.order[t.head]
		e, ok := t.entries[ref.key]
		if !ok || e.Epoch != ref.epoch {
			t.head++
			continue
		}
		if e.AppliedAt == 0 || e.AppliedAt >= cutoff {
			break
		}
		t.xorOut(ref.key, e)
		delete(t.entries, ref.key)
		t.head++
	}
	if t.head > 4096 && t.head*2 > len(t.order) {
		t.order = append([]appliedRef(nil), t.order[t.head:]...)
		t.head = 0
	}
}

// Len is the number of live entries.
func (t *AppliedTable) Len() int {
	if t == nil {
		return 0
	}
	return len(t.entries)
}

// Digest returns the commutative digest of the live entries.
func (t *AppliedTable) Digest() (uint64, uint64) {
	if t == nil {
		return 0, 0
	}
	return t.xor0, t.xor1
}

func (t *AppliedTable) xorIn(key string, e AppliedEntry) {
	a, b := appliedMix(key, e)
	t.xor0 ^= a
	t.xor1 ^= b
}

func (t *AppliedTable) xorOut(key string, e AppliedEntry) {
	t.xorIn(key, e)
}

func appliedMix(key string, e AppliedEntry) (uint64, uint64) {
	h := fnv.New128a()
	_, _ = h.Write([]byte(key))
	var buf [10]byte
	if e.OK {
		buf[0] = 1
	}
	binary.LittleEndian.PutUint64(buf[1:], uint64(e.Epoch))
	_, _ = h.Write(buf[:9])
	var at [8]byte
	binary.LittleEndian.PutUint64(at[:], uint64(e.AppliedAt))
	_, _ = h.Write(at[:])
	_, _ = h.Write([]byte(e.Reason))
	sum := h.Sum(nil)
	return binary.LittleEndian.Uint64(sum[:8]), binary.LittleEndian.Uint64(sum[8:])
}

// Snapshot copies the live entries. A nil or empty table returns nil.
func (t *AppliedTable) Snapshot() map[string]AppliedEntry {
	if t == nil || len(t.entries) == 0 {
		return nil
	}
	cp := make(map[string]AppliedEntry, len(t.entries))
	for k, v := range t.entries {
		cp[k] = v
	}
	return cp
}
