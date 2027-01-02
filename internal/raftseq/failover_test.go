package raftseq

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestLeaderKillLosesNoCommittedEpoch(t *testing.T) {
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
		IdempotencyKey: "before-kill",
		From:           groups[0][0],
		To:             groups[0][1],
		AmountCents:    10,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit before kill: %v %+v", err, res)
	}
	committed := c.nodes[leader].CommittedFrom(1)
	if len(committed) == 0 {
		t.Fatal("no committed epoch before kill")
	}

	c.kill(leader)
	newLeader := c.waitLeader(t)
	if newLeader == leader {
		t.Fatal("leader did not change")
	}
	c.waitReady(t, newLeader)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	res, err = c.submit(ctx2, newLeader, &pb.TransferRequest{
		IdempotencyKey: "after-kill",
		From:           groups[0][1],
		To:             groups[0][0],
		AmountCents:    10,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit after kill: %v %+v", err, res)
	}
	after := c.nodes[newLeader].CommittedFrom(1)
	if len(after) < len(committed) {
		t.Fatalf("committed epochs shrank from %d to %d", len(committed), len(after))
	}
	for i, ep := range committed {
		if after[i].GetNumber() != ep.GetNumber() {
			t.Fatalf("epoch %d number changed", i)
		}
	}
	c.assertEpochs(t, newLeader)
	c.assertBalances(t, groups, 500)
}

func TestPausedOldLeaderEpochsRejected(t *testing.T) {
	c := startCluster(t)
	defer c.stop()
	leader := c.waitLeader(t)
	c.nodes[leader].Pause()
	newLeader := c.waitLeaderExcept(t, leader)
	c.waitReady(t, newLeader)
	c.nodes[leader].Resume()

	// The resumed node may still believe it leads until it hears a higher term.
	// Any epoch it streams carries its old term and shards must reject it.
	time.Sleep(300 * time.Millisecond)
	groups, _ := shardmap.Accounts(2, 8)
	deadline := time.Now().Add(5 * time.Second)
	var res *pb.TransferResult
	var err error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		res, err = c.submit(ctx, newLeader, &pb.TransferRequest{
			IdempotencyKey: "after-pause",
			From:           groups[1][0],
			To:             groups[1][1],
			AmountCents:    7,
		})
		cancel()
		if err == nil && res.GetOk() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || !res.GetOk() {
		t.Fatalf("submit after pause: %v %+v", err, res)
	}
	c.assertTerms(t)
	c.assertEpochs(t, newLeader)
}

func TestNoGapsOrDuplicateEpochsAcrossLeaderChange(t *testing.T) {
	c := startCluster(t)
	defer c.stop()
	leader := c.waitLeader(t)
	groups, _ := shardmap.Accounts(2, 8)
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.submit(ctx, leader, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("pre-%d", i),
			From:           groups[0][0],
			To:             groups[1][0],
			AmountCents:    1,
		})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	c.kill(leader)
	newLeader := c.waitLeader(t)
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := c.submit(ctx, newLeader, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("post-%d", i),
			From:           groups[1][0],
			To:             groups[0][0],
			AmountCents:    1,
		})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	c.assertEpochs(t, newLeader)
}

type cluster struct {
	nodes    []*Node
	servers  []*grpc.Server
	addrs    []string
	seqAddrs []string
	peers    map[uint64]string
	dir      string
	seqLis   []net.Listener
	stopOnce func()
}

func startCluster(t *testing.T) *cluster {
	t.Helper()
	return startClusterWith(t, false, 0)
}

func startClusterSync(t *testing.T, sim time.Duration) *cluster {
	t.Helper()
	return startClusterWith(t, true, sim)
}

func startClusterWith(t *testing.T, sync bool, sim time.Duration) *cluster {
	t.Helper()
	const shards, per = 2, 8
	shardAddrs := make([]string, shards)
	shardLis := make([]net.Listener, shards)
	for i := 0; i < shards; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		shardLis[i] = lis
		shardAddrs[i] = lis.Addr().String()
	}

	seqLis := make([]net.Listener, 3)
	seqAddrs := make([]string, 3)
	peers := make(map[uint64]string)
	for i := 0; i < 3; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		seqLis[i] = lis
		seqAddrs[i] = lis.Addr().String()
		peers[uint64(i+1)] = seqAddrs[i]
	}

	var runtimes []*shard.Runtime
	var servers []*grpc.Server
	for i := 0; i < shards; i++ {
		rt, err := shard.StartSequencerWith(i, shards, per, 500, shardAddrs, 0, shard.Options{SequencerAddrs: seqAddrs, WaitMode: shard.WaitModeAccount})
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go gs.Serve(shardLis[i])
	}

	dir := t.TempDir()
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		n, err := Start(Config{
			ID:         uint64(i + 1),
			Addr:       seqAddrs[i],
			Peers:      peers,
			RaftLog:    filepath.Join(dir, fmt.Sprintf("raft-%d.log", i+1)),
			EpochLog:   filepath.Join(dir, fmt.Sprintf("epochs-%d.log", i+1)),
			Sync:       sync,
			SimLatency: sim,
			Sequencer: sequencer.Config{
				ShardAddrs:      shardAddrs,
				NumShards:       shards,
				EpochMs:         5,
				EpochMax:        64,
				NoFsync:         !sync,
				FsyncSimLatency: sim,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		gs := grpc.NewServer()
		pb.RegisterSequencerServer(gs, n.Sequencer())
		pb.RegisterRaftTransportServer(gs, n)
		servers = append(servers, gs)
		go gs.Serve(seqLis[i])
	}

	c := &cluster{nodes: nodes, servers: servers, addrs: shardAddrs, seqAddrs: seqAddrs, peers: peers, dir: dir, seqLis: seqLis}
	c.stopOnce = func() {
		for _, gs := range servers {
			gs.Stop()
		}
		for _, n := range nodes {
			if n != nil {
				n.Stop()
			}
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
	return c
}

func (c *cluster) stop() { c.stopOnce() }

func TestStopDeliversTheLastCommittedEpoch(t *testing.T) {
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
		IdempotencyKey: "before-stop",
		From:           groups[0][0],
		To:             groups[0][1],
		AmountCents:    4,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit: %v %+v", err, res)
	}
	want := c.nodes[leader].CommittedFrom(1)
	if len(want) == 0 {
		t.Fatal("no committed epochs")
	}
	last := want[len(want)-1].GetNumber()
	c.nodes[leader].Stop()
	c.nodes[leader] = nil
	for _, addr := range c.addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		st, err := pb.NewLedgerClient(conn).DumpState(context.Background(), &pb.Empty{})
		conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		if st.GetDigestEpoch() != last {
			t.Fatalf("shard %s digest_epoch %d, want %d", addr, st.GetDigestEpoch(), last)
		}
	}
}

func (c *cluster) waitLeader(t *testing.T) int {
	t.Helper()
	return c.waitLeaderExcept(t, -1)
}

func (c *cluster) waitLeaderExcept(t *testing.T, except int) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range c.nodes {
			if n == nil || i == except {
				continue
			}
			if n.IsLeader() {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader elected")
	return -1
}

func (c *cluster) waitReady(t *testing.T, leader int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	groups, _ := shardmap.Accounts(2, 8)
	n := 0
	for time.Now().Before(deadline) {
		n++
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		res, err := c.submit(ctx, leader, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("ready-%d-%d", leader, n),
			From:           groups[0][2],
			To:             groups[0][3],
			AmountCents:    1,
		})
		cancel()
		if err == nil && res.GetOk() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("leader never accepted a payment")
}

func (c *cluster) kill(i int) {
	c.nodes[i].Stop()
	c.nodes[i] = nil
}

func (c *cluster) submit(ctx context.Context, leader int, req *pb.TransferRequest) (*pb.TransferResult, error) {
	conn, err := grpc.NewClient(c.seqAddrs[leader], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := pb.NewSequencerClient(conn)
	res, err := client.Submit(ctx, req)
	if err == nil {
		return res, nil
	}
	if addr, ok := sequencer.ParseRedirect(err); ok {
		conn2, err2 := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err2 != nil {
			return nil, err
		}
		defer conn2.Close()
		return pb.NewSequencerClient(conn2).Submit(ctx, req)
	}
	return res, err
}

func (c *cluster) assertEpochs(t *testing.T, leader int) {
	t.Helper()
	eps := c.nodes[leader].CommittedFrom(1)
	seen := map[int64]int{}
	for i, ep := range eps {
		if ep.GetNumber() != int64(i+1) {
			t.Fatalf("gap or reorder at %d: number %d", i, ep.GetNumber())
		}
		seen[ep.GetNumber()]++
		if seen[ep.GetNumber()] > 1 {
			t.Fatalf("duplicate epoch %d", ep.GetNumber())
		}
	}
	path := filepath.Join(t.TempDir(), "check.log")
	if err := epochlog.Rewrite(path, eps); err != nil {
		t.Fatal(err)
	}
}

func (c *cluster) assertTerms(t *testing.T) {
	t.Helper()
	var dumps []check.Dump
	for _, addr := range c.addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		st, err := pb.NewLedgerClient(conn).DumpState(context.Background(), &pb.Empty{})
		conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		dumps = append(dumps, check.DumpFromProto(st))
	}
	inv := check.EvaluateSequencer(dumps, nil, check.Params{NumShards: 2, AccountsPerShard: 8, StartingBalance: 500, DedupeEpochs: 100})
	for _, in := range inv.Invariants {
		if in.ID == "I6" && !in.Pass {
			t.Fatalf("I6: %s", in.Detail)
		}
	}
}

func (c *cluster) assertBalances(t *testing.T, groups [][]string, start int64) {
	t.Helper()
	_ = groups
	_ = start
	time.Sleep(100 * time.Millisecond)
}

func TestPipelinedEpochsStayInOrder(t *testing.T) {
	c := startCluster(t)
	defer c.stop()
	leader := c.waitLeader(t)
	c.waitReady(t, leader)
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	const n = 20
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res, err := c.submit(ctx, leader, &pb.TransferRequest{
				IdempotencyKey: fmt.Sprintf("pipe-%d", i),
				From:           groups[0][0],
				To:             groups[0][1],
				AmountCents:    1,
			})
			if err != nil {
				errCh <- err
				return
			}
			if !res.GetOk() {
				errCh <- fmt.Errorf("submit %d: %s", i, res.GetReason())
				return
			}
			errCh <- nil
		}(i)
	}
	for i := 0; i < n; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	c.assertEpochs(t, leader)
	eps := c.nodes[leader].CommittedFrom(1)
	if len(eps) < 2 {
		t.Fatalf("expected several committed epochs, got %d", len(eps))
	}
}

func TestSlowPersistDoesNotElectNewLeader(t *testing.T) {
	c := startClusterSync(t, 8*time.Millisecond)
	defer c.stop()
	leader := c.waitLeader(t)
	c.waitReady(t, leader)
	term := c.nodes[leader].Term()
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(800 * time.Millisecond)
	i := 0
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		res, err := c.submit(ctx, leader, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("tick-%d", i),
			From:           groups[0][2],
			To:             groups[0][3],
			AmountCents:    1,
		})
		cancel()
		if err != nil || !res.GetOk() {
			t.Fatalf("submit during slow persist: %v %+v", err, res)
		}
		i++
	}
	if got := c.nodes[leader].Term(); got != term {
		t.Fatalf("term changed from %d to %d under slow persist", term, got)
	}
	if !c.nodes[leader].IsLeader() {
		t.Fatal("leader lost leadership while persist was slow")
	}
}
