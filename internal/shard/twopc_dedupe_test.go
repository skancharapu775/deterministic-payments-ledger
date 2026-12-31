package shard

import (
	"fmt"
	"testing"
)

func TestRecordKeyExpiresFromTheFront(t *testing.T) {
	ex := &twopcState{
		keys:   make(map[string]committedKey),
		dedupe: 3,
	}
	ex.recordKey("a", true, "")
	ex.recordKey("b", true, "")
	ex.recordKey("c", true, "")
	ex.recordKey("d", true, "")
	if _, ok := ex.lookupKey("a"); !ok {
		t.Fatal("key a expired while commitSeq-seq == dedupe")
	}
	ex.recordKey("e", true, "")
	if _, ok := ex.lookupKey("a"); ok {
		t.Fatal("key a still live after commitSeq-seq > dedupe")
	}
	if _, ok := ex.lookupKey("b"); !ok {
		t.Fatal("key b expired too early")
	}
	if len(ex.keys) != 4 {
		t.Fatalf("live keys = %d, want 4", len(ex.keys))
	}
}

func TestRecordKeyKeepsARefreshedKey(t *testing.T) {
	ex := &twopcState{
		keys:   make(map[string]committedKey),
		dedupe: 2,
	}
	ex.recordKey("hot", true, "first")
	ex.recordKey("other", false, "no")
	ex.recordKey("hot", true, "second")
	ex.recordKey("later", true, "")
	rec, ok := ex.lookupKey("hot")
	if !ok || rec.reason != "second" {
		t.Fatalf("refreshed key = %+v ok=%v, want the second record", rec, ok)
	}
}

func TestRecordKeyWindowDoesNotGrowWithoutBound(t *testing.T) {
	ex := &twopcState{
		keys:   make(map[string]committedKey),
		dedupe: 8,
	}
	for i := 0; i < 40; i++ {
		ex.recordKey(fmt.Sprintf("k%d", i), true, "")
	}
	if len(ex.keys) > 9 {
		t.Fatalf("live keys = %d, want at most dedupe+1", len(ex.keys))
	}
	if _, ok := ex.lookupKey("k0"); ok {
		t.Fatal("oldest key still live")
	}
	if _, ok := ex.lookupKey("k39"); !ok {
		t.Fatal("newest key missing")
	}
}
