package coordinator

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestRestartOneCoordinatorLeavesNoHalfAppliedTxn(t *testing.T) {
	for i := 0; i < 40; i++ {
		t.Run(fmt.Sprintf("trial-%d", i), func(t *testing.T) {
			runCoordinatorRestartTrial(t, rand.IntN(40)+5)
		})
	}
}

func runCoordinatorRestartTrial(t *testing.T, killAfterMS int) {
	t.Helper()
	dir := t.TempDir()
	const shards, per = 4, 8
	const start = int64(1_000_000)
	addrs, clients, logs, runtimes, stopShards := startLoggedShards(t, dir, shards, per, start)
	defer stopShards()

	coordLogs := []string{
		filepath.Join(dir, "c0.decision.log"),
		filepath.Join(dir, "c1.decision.log"),
	}
	c0 := startCoordProc(t, "c0", addrs, coordLogs[0])
	c1 := startCoordProc(t, "c1", addrs, coordLogs[1])
	defer c1.stop()
	setRuntimeCoordinators(runtimes, []string{c0.addr, c1.addr})

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	var stopLoad atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			n := 0
			for !stopLoad.Load() {
				from := groups[w%shards][n%per]
				to := groups[(w+1)%shards][(n+3)%per]
				target := c1.addr
				if n%2 == 0 {
					target = c0.addr
				}
				n++
				conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				_, _ = pb.NewCoordinatorClient(conn).Transfer(ctx, &pb.TransferRequest{
					IdempotencyKey: fmt.Sprintf("%d-%d-%d", w, n, killAfterMS),
					From:           from,
					To:             to,
					AmountCents:    1,
				})
				cancel()
				_ = conn.Close()
			}
		}(w)
	}

	time.Sleep(time.Duration(killAfterMS) * time.Millisecond)
	c0.stop()
	time.Sleep(time.Duration(rand.IntN(20)+1) * time.Millisecond)
	c0 = startCoordProc(t, "c0", addrs, coordLogs[0])
	defer c0.stop()
	setRuntimeCoordinators(runtimes, []string{c0.addr, c1.addr})
	time.Sleep(80 * time.Millisecond)
	stopLoad.Store(true)
	wg.Wait()
	time.Sleep(50 * time.Millisecond)

	var total int64
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, client := range clients {
		dump, err := client.DumpState(ctx, &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		for _, bal := range dump.GetBalances() {
			total += bal
		}
	}
	want := int64(shards*per) * start
	if total != want {
		t.Fatalf("total %d, want %d", total, want)
	}
	var recs [][]map[string]any
	for _, path := range logs {
		rows, err := durablelog.ReadAll(path)
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, rows)
	}
	if inv := check.Check2PCAtomic(recs); !inv.Pass {
		t.Fatal(inv.Detail)
	}
	if inv := check.Check2PCI5(recs); !inv.Pass {
		t.Fatal(inv.Detail)
	}
}

type coordProc struct {
	addr string
	gs   *grpc.Server
	co   *Coordinator
}

func (p *coordProc) stop() {
	if p == nil {
		return
	}
	if p.gs != nil {
		p.gs.Stop()
	}
	if p.co != nil {
		p.co.Close()
	}
}

func startCoordProc(t *testing.T, id string, shardAddrs []string, logPath string) *coordProc {
	t.Helper()
	co, err := DialWith(id, shardAddrs, 0, PrepareParallel, PolicyWaitDie)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := durablelog.ReadAll(logPath)
	if err != nil {
		t.Fatal(err)
	}
	recovering := len(recs) > 0
	if recovering {
		if err := co.LoadDecisions(logPath, true, 0, 0); err != nil {
			t.Fatal(err)
		}
	} else if err := co.OpenDecisionLog(logPath, true); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterCoordinatorServer(gs, co)
	go func() { _ = gs.Serve(lis) }()
	if recovering {
		if err := co.FinishRecovery(); err != nil {
			t.Logf("recover %s: %v", id, err)
		}
	}
	return &coordProc{addr: lis.Addr().String(), gs: gs, co: co}
}

func startLoggedShards(t *testing.T, dir string, shards, per int, bal int64) ([]string, []pb.LedgerClient, []string, []*shard.Runtime, func()) {
	t.Helper()
	addrs := make([]string, shards)
	logs := make([]string, shards)
	var servers []*grpc.Server
	var runtimes []*shard.Runtime
	var conns []*grpc.ClientConn
	clients := make([]pb.LedgerClient, shards)
	for i := 0; i < shards; i++ {
		logs[i] = filepath.Join(dir, fmt.Sprintf("shard-%d.log", i))
		rt, err := shard.Start2PCWithLog(i, shards, per, bal, logs[i], true)
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = lis.Addr().String()
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go func() { _ = gs.Serve(lis) }()
	}
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	return addrs, clients, logs, runtimes, func() {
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

func setRuntimeCoordinators(runtimes []*shard.Runtime, coordAddrs []string) {
	for _, rt := range runtimes {
		rt.Server.SetCoordinators(coordAddrs)
	}
}
