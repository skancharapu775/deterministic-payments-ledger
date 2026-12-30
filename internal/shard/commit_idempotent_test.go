package shard

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

type commitCoordinator struct {
	pb.UnimplementedCoordinatorServer
}

func (c *commitCoordinator) QueryTxn(context.Context, *pb.TxnAccount) (*pb.TxnAck, error) {
	return &pb.TxnAck{Ok: true, Reason: "commit"}, nil
}

// TestRetriedAndInquiryCommitApplyOnce covers the bisect I5 keys. A
// cross-shard commit writes the same client key on both participants.
// Retrying Commit, and racing a live Commit with an inquiry-driven Commit,
// must apply each side once. The Milestone 4 checker counted that shared
// key across shards and reported a double apply.
func TestRetriedAndInquiryCommitApplyOnce(t *testing.T) {
	dir := t.TempDir()
	const start = int64(100)
	clients, logs, runtimes, stop := startLoggedTestShards(t, dir, 2, 4, start)
	defer stop()

	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	prepareBoth(t, ctx, clients, "c0-3", "3-1", from, to, 7)
	commitBoth(t, ctx, clients, "c0-3", from, to)
	commitBoth(t, ctx, clients, "c0-3", from, to)
	var race sync.WaitGroup
	race.Add(2)
	go func() {
		defer race.Done()
		commitBoth(t, ctx, clients, "c0-3", from, to)
	}()
	go func() {
		defer race.Done()
		commitBoth(t, ctx, clients, "c0-3", from, to)
	}()
	race.Wait()
	assertBalances(t, ctx, clients, from, to, start-7, start+7)

	coordLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	coordGS := grpc.NewServer()
	pb.RegisterCoordinatorServer(coordGS, &commitCoordinator{})
	go func() { _ = coordGS.Serve(coordLis) }()
	t.Cleanup(coordGS.Stop)
	for _, rt := range runtimes {
		rt.Server.SetCoordinators([]string{coordLis.Addr().String()})
	}

	prepareBoth(t, ctx, clients, "c0-10", "3-17", from, to, 5)
	// Hold the prepares until inquiry starts, then race a live Commit
	// with the inquiry-driven Commit.
	time.Sleep(prepareInquiryAfter)
	race.Add(2)
	go func() {
		defer race.Done()
		commitBoth(t, ctx, clients, "c0-10", from, to)
	}()
	go func() {
		defer race.Done()
		commitBoth(t, ctx, clients, "c0-10", from, to)
	}()
	race.Wait()
	assertBalances(t, ctx, clients, from, to, start-12, start+12)

	for _, rt := range runtimes {
		rt.Close()
	}
	var recs [][]map[string]any
	for _, path := range logs {
		rows, err := durablelog.ReadAll(path)
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, rows)
	}
	if inv := check.Check2PCI5(recs); !inv.Pass {
		t.Fatal(inv.Detail)
	}
	if inv := check.Check2PCAtomic(recs); !inv.Pass {
		t.Fatal(inv.Detail)
	}
	if !globalKeySeenTwice(recs, "3-1") || !globalKeySeenTwice(recs, "3-17") {
		t.Fatal("expected each client key once on each participant")
	}
	for shard, rows := range recs {
		if n := committedKeyCount(rows, "3-1"); n != 1 {
			t.Fatalf("shard %d key 3-1 committed %d times", shard, n)
		}
		if n := committedKeyCount(rows, "3-17"); n != 1 {
			t.Fatalf("shard %d key 3-17 committed %d times", shard, n)
		}
	}
}

func prepareBoth(t *testing.T, ctx context.Context, clients []pb.LedgerClient, txn, key, from, to string, amount int64) {
	t.Helper()
	p1, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: txn, Account: from, AmountCents: amount, Debit: true, IdempotencyKey: key,
	})
	if err != nil || !p1.GetOk() {
		t.Fatalf("prepare payer: %v %+v", err, p1)
	}
	p2, err := clients[1].Prepare(ctx, &pb.PrepareRequest{
		TxnId: txn, Account: to, AmountCents: amount, Debit: false, IdempotencyKey: key,
	})
	if err != nil || !p2.GetOk() {
		t.Fatalf("prepare payee: %v %+v", err, p2)
	}
}

func commitBoth(t *testing.T, ctx context.Context, clients []pb.LedgerClient, txn, from, to string) {
	t.Helper()
	a1, err := clients[0].Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: from})
	if err != nil || !a1.GetOk() {
		t.Errorf("commit payer: %v %+v", err, a1)
	}
	a2, err := clients[1].Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: to})
	if err != nil || !a2.GetOk() {
		t.Errorf("commit payee: %v %+v", err, a2)
	}
}

func assertBalances(t *testing.T, ctx context.Context, clients []pb.LedgerClient, from, to string, wantFrom, wantTo int64) {
	t.Helper()
	b1, err := clients[0].Balance(ctx, &pb.BalanceRequest{Account: from})
	if err != nil {
		t.Fatal(err)
	}
	b2, err := clients[1].Balance(ctx, &pb.BalanceRequest{Account: to})
	if err != nil {
		t.Fatal(err)
	}
	if b1.GetBalanceCents() != wantFrom || b2.GetBalanceCents() != wantTo {
		t.Fatalf("balances %d %d, want %d %d", b1.GetBalanceCents(), b2.GetBalanceCents(), wantFrom, wantTo)
	}
}

func committedKeyCount(recs []map[string]any, key string) int {
	n := 0
	for _, rec := range recs {
		if rec["kind"] == "committed" && rec["key"] == key {
			n++
		}
	}
	return n
}

func globalKeySeenTwice(logs [][]map[string]any, key string) bool {
	n := 0
	for _, recs := range logs {
		n += committedKeyCount(recs, key)
	}
	return n == 2
}

func startLoggedTestShards(t *testing.T, dir string, shards, per int, bal int64) ([]pb.LedgerClient, []string, []*Runtime, func()) {
	t.Helper()
	clients := make([]pb.LedgerClient, shards)
	logs := make([]string, shards)
	runtimes := make([]*Runtime, shards)
	var servers []*grpc.Server
	var conns []*grpc.ClientConn
	for i := 0; i < shards; i++ {
		logs[i] = filepath.Join(dir, fmt.Sprintf("shard-%d.log", i))
		rt, err := Start2PCWithLog(i, shards, per, bal, logs[i], true)
		if err != nil {
			t.Fatal(err)
		}
		runtimes[i] = rt
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go func() { _ = gs.Serve(lis) }()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	return clients, logs, runtimes, func() {
		for _, c := range conns {
			_ = c.Close()
		}
		for _, gs := range servers {
			gs.Stop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
}
