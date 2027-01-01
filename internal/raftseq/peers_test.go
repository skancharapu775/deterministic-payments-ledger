package raftseq

import "testing"

func TestBootstrapPeersAreSortedByID(t *testing.T) {
	peers := map[uint64]string{3: "c", 1: "a", 2: "b"}
	got := bootstrapPeers(peers)
	if len(got) != 3 || got[0].ID != 1 || got[1].ID != 2 || got[2].ID != 3 {
		t.Fatalf("peers %+v, want ids 1,2,3", got)
	}
}
