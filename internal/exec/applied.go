package exec

import "time"

// DefaultDedupeEpochs is how many epochs a shard remembers an idempotency
// key. At the default 5ms epoch that is 20s, twice the default 10s client
// retry window.
const DefaultDedupeEpochs int64 = 4000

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

// AppliedEntry is the stored outcome of one idempotency key and the epoch it
// was applied in.
type AppliedEntry struct {
	OK     bool
	Reason string
	Epoch  int64
}

type appliedRef struct {
	epoch int64
	key   string
}

// AppliedTable maps idempotency key to its stored outcome. It is part of a
// shard's deterministic state: every change is driven by the epoch log, and
// entries expire by epoch number, never by wall clock.
//
// A key applied in epoch e is remembered through epoch e+window, so a
// duplicate in any of those epochs returns the stored result. In epoch
// e+window+1 the entry is gone and the key would apply again.
//
// Only the shard executor touches a table. All methods accept a nil receiver
// so modes without dedupe need no special cases.
type AppliedTable struct {
	entries map[string]AppliedEntry
	order   []appliedRef // epoch order, oldest first
	head    int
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
	if t == nil || key == "" {
		return
	}
	t.entries[key] = AppliedEntry{OK: ok, Reason: reason, Epoch: epoch}
	t.order = append(t.order, appliedRef{epoch: epoch, key: key})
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
			delete(t.entries, ref.key)
		}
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
