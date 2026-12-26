package shard_test

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestReplicasMatchDigestsAndCatchUp(t *testing.T) {
	const (
		shards   = 2
		replicas = 3
		per      = 8
		start    = int64(500)
	)
	addrs, servers, runtimes, listeners := startReplicaShards(t, shards, replicas, per, start, nil, false)
	seq, err := sequencer.Start(sequencer.Config{
		ShardAddrs:    addrs,
		NumShards:     shards,
		ShardReplicas: replicas,
		EpochMs:       5,
		EpochMax:      32,
		LogPath:       filepath.Join(t.TempDir(), "epochs.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()
	seqLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	seqGS := grpc.NewServer()
	pb.RegisterSequencerServer(seqGS, seq)
	go seqGS.Serve(seqLis)
	defer seqGS.Stop()
	seqAddr := seqLis.Addr().String()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := seq.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "cross",
		From:           groups[0][0],
		To:             groups[1][0],
		AmountCents:    11,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit: %v %+v", err, res)
	}
	time.Sleep(50 * time.Millisecond)

	dumps := dumpReplicas(t, addrs)
	rep := check.CheckI4(dumps, check.Params{NumShards: shards, Replicas: replicas})
	if !rep.Pass {
		t.Fatalf("I4: %s", rep.Detail)
	}

	// Restart replica 0 of shard 0 and catch up from the committed log.
	servers[0].Stop()
	runtimes[0].Close()
	_ = listeners[0].Close()

	lis, err := net.Listen("tcp", addrs[0])
	if err != nil {
		t.Fatal(err)
	}
	rt, err := shard.StartSequencerWith(0, shards, per, start, addrs, 0, shard.Options{
		Replicas: replicas, ReplicaID: 0, CatchUp: true, WaitMode: shard.WaitModeAccount,
		SequencerAddrs: []string{seqAddr},
	})
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, rt.Server)
	go gs.Serve(lis)
	defer gs.Stop()
	defer rt.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		dumps = dumpReplicas(t, addrs)
		rep = check.CheckI4(dumps, check.Params{NumShards: shards, Replicas: replicas})
		if rep.Pass && dumps[0].Digest != "" && dumps[0].Digest == dumps[1].Digest {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("caught-up replica digest mismatch: %+v", dumps[0].Digest)
}

func TestSubmitContinuesAfterReplicaKill(t *testing.T) {
	const (
		shards   = 2
		replicas = 3
		per      = 8
		start    = int64(500)
	)
	addrs, servers, runtimes, listeners := startReplicaShards(t, shards, replicas, per, start, nil, false)
	seq, err := sequencer.Start(sequencer.Config{
		ShardAddrs:    addrs,
		NumShards:     shards,
		ShardReplicas: replicas,
		EpochMs:       5,
		EpochMax:      32,
		LogPath:       filepath.Join(t.TempDir(), "epochs.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := seq.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "before",
		From:           groups[0][0],
		To:             groups[1][0],
		AmountCents:    11,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit before kill: %v %+v", err, res)
	}

	servers[0].Stop()
	runtimes[0].Close()
	_ = listeners[0].Close()

	res, err = seq.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "during",
		From:           groups[0][1],
		To:             groups[1][1],
		AmountCents:    7,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("submit while replica 0 is down: %v %+v", err, res)
	}
}

func startReplicaShards(t *testing.T, shards, replicas, per int, bal int64, seqAddrs []string, catchUp bool) ([]string, []*grpc.Server, []*shard.Runtime, []net.Listener) {
	t.Helper()
	n := shards * replicas
	listeners := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := 0; i < n; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
	}
	var runtimes []*shard.Runtime
	var servers []*grpc.Server
	for i := 0; i < n; i++ {
		rt, err := shard.StartSequencerWith(i/replicas, shards, per, bal, addrs, 0, shard.Options{
			Replicas: replicas, ReplicaID: i % replicas, WaitMode: shard.WaitModeAccount,
			SequencerAddrs: seqAddrs, CatchUp: catchUp,
		})
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go gs.Serve(listeners[i])
	}
	t.Cleanup(func() {
		for _, gs := range servers {
			gs.Stop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	})
	return addrs, servers, runtimes, listeners
}

func dumpReplicas(t *testing.T, addrs []string) []check.Dump {
	t.Helper()
	out := make([]check.Dump, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		st, err := pb.NewLedgerClient(conn).DumpState(ctx, &pb.Empty{})
		cancel()
		conn.Close()
		if err != nil {
			t.Fatalf("dump %s: %v", addr, err)
		}
		out[i] = check.DumpFromProto(st)
	}
	return out
}
