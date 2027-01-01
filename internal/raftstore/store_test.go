package raftstore

import (
	"os"
	"path/filepath"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestPersistSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	st, err := Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	term, idx := uint64(2), uint64(1)
	vote := uint64(1)
	commit := uint64(1)
	hs := &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}
	ent := &pb.Entry{Term: &term, Index: &idx, Data: []byte("epoch")}
	if err := st.Persist([]*pb.Entry{ent}, hs); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st, err = Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	got, _, err := st.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if got.GetTerm() != 2 || got.GetCommit() != 1 {
		t.Fatalf("hard state %+v", got)
	}
	last, err := st.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 1 {
		t.Fatalf("last index %d, want 1", last)
	}
	ents, err := st.Entries(1, 2, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 1 || string(ents[0].GetData()) != "epoch" {
		t.Fatalf("entries %+v", ents)
	}
}

func TestPersistEntriesAndHardStateShareOneFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	st, err := Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	term, idx := uint64(2), uint64(1)
	vote := uint64(1)
	commit := uint64(1)
	hs := &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}
	ent := &pb.Entry{Term: &term, Index: &idx, Data: []byte("epoch")}
	if err := st.PersistReady([]*pb.Entry{ent}, hs, true); err != nil {
		t.Fatal(err)
	}
	got := st.Stats()
	if got.Fsyncs != 1 {
		t.Fatalf("fsyncs %d, want 1 for entries and hard state together", got.Fsyncs)
	}
	if got.Records != 1 {
		t.Fatalf("records %d, want 1 combined persist", got.Records)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitOnlyHardStateDoesNotForceFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	st, err := Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	term, idx := uint64(1), uint64(1)
	vote := uint64(1)
	commit := uint64(1)
	hs := &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}
	ent := &pb.Entry{Term: &term, Index: &idx, Data: []byte("epoch")}
	if err := st.PersistReady([]*pb.Entry{ent}, hs, true); err != nil {
		t.Fatal(err)
	}
	commit = 1
	later := &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}
	commit2 := uint64(1)
	later.Commit = &commit2
	if err := st.PersistReady(nil, later, false); err != nil {
		t.Fatal(err)
	}
	got := st.Stats()
	if got.Fsyncs != 1 {
		t.Fatalf("fsyncs %d, want 1 after a commit-only hard state write", got.Fsyncs)
	}
}

func TestReplayDiscardsTornLastRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	st, err := Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	term, idx := uint64(2), uint64(1)
	vote := uint64(1)
	commit := uint64(1)
	hs := &pb.HardState{Term: &term, Vote: &vote, Commit: &commit}
	ent := &pb.Entry{Term: &term, Index: &idx, Data: []byte("epoch")}
	if err := st.Persist([]*pb.Entry{ent}, hs); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{kindEntry, 0, 0, 0, 8, 1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	st, err = Open(path, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	last, err := st.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 1 {
		t.Fatalf("last index %d, want 1 after discarding the torn tail", last)
	}
}
