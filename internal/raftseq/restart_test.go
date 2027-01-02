package raftseq

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestRestartKeepsCommittedEpochsAndMembership(t *testing.T) {
	c := startCluster(t)
	defer c.stop()

	leader := c.waitLeader(t)
	c.waitReady(t, leader)
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := c.submit(ctx, leader, &pb.TransferRequest{
		IdempotencyKey: "before-restart",
		From:           groups[0][0],
		To:             groups[0][1],
		AmountCents:    10,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit before restart: %v %+v", err, res)
	}

	follower := (leader + 1) % 3
	before := c.nodes[follower].CommittedFrom(1)
	if len(before) == 0 {
		t.Fatal("follower committed no epoch before restart")
	}

	c.nodes[follower].Stop()
	c.nodes[follower] = nil

	n, err := Start(Config{
		ID:       uint64(follower + 1),
		Addr:     c.seqAddrs[follower],
		Peers:    c.peers,
		RaftLog:  filepath.Join(c.dir, fmt.Sprintf("raft-%d.log", follower+1)),
		EpochLog: filepath.Join(c.dir, fmt.Sprintf("epochs-%d.log", follower+1)),
		Sequencer: sequencer.Config{
			ShardAddrs: c.addrs,
			NumShards:  2,
			EpochMs:    5,
			EpochMax:   64,
			NoFsync:    true,
		},
	})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	c.nodes[follower] = n
	gs := grpc.NewServer()
	pb.RegisterSequencerServer(gs, n.Sequencer())
	pb.RegisterRaftTransportServer(gs, n)
	c.servers = append(c.servers, gs)
	go gs.Serve(c.seqLis[follower])

	// Check before the apply loop can redeliver. Main left Applied at 0, so
	// RestartNode returned every committed entry and rebuilt n.committed from
	// that redelivery. A wait would hide the missing restore.
	st := n.core.Status()
	if st.Applied == 0 {
		t.Fatal("restart left Applied at 0; committed entries would be delivered again")
	}
	if len(st.Config.Voters.IDs()) != 3 {
		t.Fatalf("restarted voters %v, want 3", st.Config.Voters.IDs())
	}
	after := n.CommittedFrom(1)
	if len(after) != len(before) {
		t.Fatalf("restarted follower committed %d epochs immediately, want %d", len(after), len(before))
	}
	for i := range before {
		if after[i].GetNumber() != before[i].GetNumber() {
			t.Fatalf("epoch %d number %d, want %d", i, after[i].GetNumber(), before[i].GetNumber())
		}
	}

	newLeader := c.waitLeader(t)
	c.waitReady(t, newLeader)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	res, err = c.submit(ctx2, newLeader, &pb.TransferRequest{
		IdempotencyKey: "after-restart",
		From:           groups[0][1],
		To:             groups[0][0],
		AmountCents:    10,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit after restart: %v %+v", err, res)
	}
}

func TestQuietLoggerPanicfPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("quietLogger.Panicf returned; Raft invariant failures would be silent")
		}
	}()
	quietLogger{}.Panicf("tocommit(%d) is out of range [lastIndex(%d)]", 26, 25)
}
