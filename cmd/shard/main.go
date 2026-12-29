// Command shard serves one partition of the payments ledger.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	goruntime "runtime"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func main() {
	shardID := flag.Int("shard-id", 0, "this process's shard id, starting at 0")
	numShards := flag.Int("num-shards", 1, "number of shards in the cluster")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts seeded on each shard")
	balance := flag.Int64("starting-balance", 10_000_000, "starting balance of each account, in cents")
	addr := flag.String("addr", "127.0.0.1:50051", "listen address")
	queue := flag.Int("queue", 8192, "executor command queue length")
	pprofAddr := flag.String("pprof", "", "if set, serve Go pprof on this address (e.g. 127.0.0.1:6060)")
	mode := flag.String("mode", "direct", "direct, sequencer, or 2pc")
	shardAddrs := flag.String("shard-addrs", "", "comma-separated shard addresses, required in sequencer mode")
	injectDelay := flag.Duration("inject-delay", 0, "sleep before each outbound shard-to-shard RPC")
	dedupeEpochs := flag.Int64("dedupe-epochs", exec.DefaultDedupeEpochs, "sequencer mode: fallback epoch window for logs with no close time")
	dedupeWindow := flag.Duration("dedupe-window", exec.DefaultDedupeWindow, "sequencer mode: how long an idempotency key is remembered, independent of epoch length")
	rebalanceThreshold := flag.Float64("rebalance-threshold", 0, "sequencer mode: ask for a rebalance when a hot-account slice falls below this fraction of its initial size; 0 disables (escrow \"on\" mode)")
	rebalanceCooldown := flag.Int64("rebalance-cooldown-epochs", 0, "sequencer mode: least epochs between rebalance requests for one account; 0 uses the default (50)")
	hotBalances := flag.String("hot-balances", "", "comma-separated starting balances for the hottest accounts (account=cents or rank order)")
	hotPlacement := flag.String("hot-placement", shardmap.PlacementHashed, "Zipf rank-to-account mapping for bare --hot-balances: hashed or shard0")
	seed := flag.Uint64("seed", 1, "RNG seed used when --hot-placement=hashed")
	twopcLog := flag.String("twopc-log", "", "2PC prepare log path")
	fsyncFlag := flag.String("fsync", "on", "fsync each 2PC prepare log write: on, off, or sim")
	fsyncSim := flag.Duration("fsync-sim-latency", time.Millisecond, "simulated sync latency when --fsync=sim")
	twopcEscrow := flag.String("twopc-escrow", "off", "2PC hot-account escrow: off or on")
	waitMode := flag.String("wait-mode", shard.WaitModeShard, "sequencer mode: shard waits for each decision before the next payment; account waits per account")
	waitStats := flag.Bool("wait-stats", false, "sequencer mode: log per-epoch wait counters")
	sequencerAddrs := flag.String("sequencer-addrs", "", "sequencer mode: comma-separated Raft sequencer addresses for FetchEpochs")
	shardReplicas := flag.Int("shard-replicas", 1, "sequencer mode: processes per shard")
	replicaID := flag.Int("replica-id", 0, "sequencer mode: this process's replica index")
	catchUp := flag.Bool("catch-up", false, "sequencer mode: replay the committed log from epoch 1 before joining")
	coordinatorAddrs := flag.String("coordinator-addrs", "", "2PC mode: coordinator addresses used to resolve prepared locks")
	holdStats := flag.String("hold-stats", "", "2PC mode: write prepared-lock hold times here on DumpState")
	groupDelay := flag.Duration("group-commit-max-delay", 0, "extra wait to gather records into one fsync; 0 lets fsync be the batching window")
	flag.Parse()
	fsyncOn, simLatency, err := parseFsync(*fsyncFlag, *fsyncSim)
	if err != nil {
		log.Fatal(err)
	}
	escrowOn, err := parseEscrow(*twopcEscrow)
	if err != nil {
		log.Fatal(err)
	}
	if *waitMode != shard.WaitModeShard && *waitMode != shard.WaitModeAccount {
		log.Fatal("shard: --wait-mode must be shard or account")
	}

	if *pprofAddr != "" {
		goruntime.SetBlockProfileRate(1)
		host, _, err := net.SplitHostPort(*pprofAddr)
		if err != nil {
			log.Fatalf("pprof: invalid address %q: %v", *pprofAddr, err)
		}
		if host != "127.0.0.1" && host != "localhost" {
			log.Fatalf("pprof: must bind to 127.0.0.1 or localhost, got %q", host)
		}
		go func() {
			log.Printf("pprof http://%s/debug/pprof/", *pprofAddr)
			if err := http.ListenAndServe(*pprofAddr, nil); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("pprof: %v", err)
			}
		}()
	}

	var srv *shard.Server
	var runtime *shard.Runtime
	switch *mode {
	case "direct", "":
		var err error
		srv, _, err = shard.Launch(*shardID, *numShards, *accounts, *balance, *queue)
		if err != nil {
			log.Fatal(err)
		}
	case "2pc":
		overrides, err := exec.ParseHotBalancesWith(*numShards, *accounts, *hotBalances, *hotPlacement, *seed)
		if err != nil {
			log.Fatal(err)
		}
		runtime, err = shard.Start2PCEscrowSimulated(*shardID, *numShards, *accounts, *balance, overrides, *twopcLog, fsyncOn, escrowOn, *groupDelay, simLatency)
		if err != nil {
			log.Fatal(err)
		}
		srv = runtime.Server
		srv.SetCoordinators(splitAddrs(*coordinatorAddrs))
		srv.SetHoldStatsPath(*holdStats)
		defer runtime.Close()
	case "sequencer":
		addrs := splitAddrs(*shardAddrs)
		overrides, err := exec.ParseHotBalancesWith(*numShards, *accounts, *hotBalances, *hotPlacement, *seed)
		if err != nil {
			log.Fatal(err)
		}
		runtime, err = shard.StartSequencerWith(*shardID, *numShards, *accounts, *balance, addrs, *injectDelay,
			shard.Options{Overrides: overrides, DedupeEpochs: *dedupeEpochs, DedupeWindow: *dedupeWindow, RebalanceThreshold: *rebalanceThreshold, RebalanceCooldownEpochs: *rebalanceCooldown, WaitMode: *waitMode, WaitStats: *waitStats, SequencerAddrs: splitAddrs(*sequencerAddrs), Replicas: *shardReplicas, ReplicaID: *replicaID, CatchUp: *catchUp})
		if err != nil {
			log.Fatal(err)
		}
		srv = runtime.Server
		defer runtime.Close()
	default:
		log.Fatalf("shard: unsupported mode %q", *mode)
	}
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, srv)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		gs.GracefulStop()
	}()

	log.Printf("shard %d/%d listening on %s (%d accounts, %d cents each)",
		*shardID, *numShards, lis.Addr(), *accounts, *balance)
	if err := gs.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		log.Fatal(err)
	}
}

func parseEscrow(v string) (bool, error) {
	switch v {
	case "off", "":
		return false, nil
	case "on":
		return true, nil
	default:
		return false, errors.New("shard: --twopc-escrow must be on or off")
	}
}

func parseFsync(v string, sim time.Duration) (bool, time.Duration, error) {
	switch v {
	case "on", "":
		return true, 0, nil
	case "off":
		return false, 0, nil
	case "sim":
		if sim <= 0 {
			return false, 0, errors.New("shard: --fsync-sim-latency must be positive when --fsync=sim")
		}
		return true, sim, nil
	default:
		return false, 0, errors.New("shard: --fsync must be on, off, or sim")
	}
}

func splitAddrs(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
