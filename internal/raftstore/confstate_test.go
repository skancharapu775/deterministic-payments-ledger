package raftstore

import (
	"path/filepath"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestOpenRestoresBootstrapConfState(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.log")
	store, err := Open(path, false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	rn, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         store,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rn.Bootstrap(peers); err != nil {
		t.Fatal(err)
	}
	if !rn.HasReady() {
		t.Fatal("bootstrap produced no Ready")
	}
	rd := rn.Ready()
	if err := store.PersistReady(rd.Entries, rd.HardState, rd.MustSync); err != nil {
		t.Fatal(err)
	}
	rn.Advance(rd)
	last, err := store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	hs := &raftpb.HardState{Term: new(uint64(1)), Commit: new(last)}
	if err := store.PersistReady(nil, hs, true); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, cs, err := reopened.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if len(cs.GetVoters()) != 3 {
		t.Fatalf("voters %v, want [1 2 3]", cs.GetVoters())
	}
}
