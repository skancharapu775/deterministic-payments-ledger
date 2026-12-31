// Command check dumps every shard and verifies I1, I2, and the account count.
// Sequencer mode also replays the epoch log and checks I3.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func main() {
	addrsFlag := flag.String("addrs", "", "comma-separated shard addresses in shard-id order")
	numShards := flag.Int("num-shards", 0, "number of shards; defaults to the address count")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts seeded on each shard")
	balance := flag.Int64("starting-balance", 10_000_000, "starting balance of each account, in cents")
	timeout := flag.Duration("timeout", 10*time.Second, "per-shard DumpState timeout")
	jsonOut := flag.String("json-out", "", "write check.Report JSON to this file")
	mode := flag.String("mode", "direct", "direct, sequencer, or 2pc")
	epochLog := flag.String("epoch-log", "", "sequencer epoch log for I3 and I5 replay")
	dedupeEpochs := flag.Int64("dedupe-epochs", exec.DefaultDedupeEpochs, "sequencer mode: fallback idempotency-key window in epochs for logs with no close time")
	dedupeWindow := flag.Duration("dedupe-window", exec.DefaultDedupeWindow, "sequencer mode: idempotency-key retention when the epoch log carries close times")
	hotBalances := flag.String("hot-balances", "", "comma-separated starting balances for the hottest accounts, as given to the shards")
	hotPlacement := flag.String("hot-placement", shardmap.PlacementHashed, "Zipf rank-to-account mapping for bare --hot-balances: hashed or shard0")
	seed := flag.Uint64("seed", 1, "RNG seed used when --hot-placement=hashed")
	replicas := flag.Int("shard-replicas", 1, "processes per shard; --addrs lists every replica, shard-major")
	twopcLogs := flag.String("twopc-logs", "", "2PC mode: comma-separated shard prepare/commit logs for I5")
	flag.Parse()

	addrs := splitAddrs(*addrsFlag)
	if len(addrs) == 0 {
		log.Fatal("check: --addrs is required")
	}
	if *replicas <= 0 {
		*replicas = 1
	}
	if *numShards == 0 {
		*numShards = len(addrs) / *replicas
	}
	if *numShards**replicas != len(addrs) {
		log.Fatalf("check: --num-shards=%d replicas=%d but %d addresses were given", *numShards, *replicas, len(addrs))
	}

	overrides, err := exec.ParseHotBalancesWith(*numShards, *accounts, *hotBalances, *hotPlacement, *seed)
	if err != nil {
		log.Fatalf("check: %v", err)
	}
	params := check.Params{
		NumShards:        *numShards,
		AccountsPerShard: *accounts,
		StartingBalance:  *balance,
		Overrides:        overrides,
		DedupeEpochs:     *dedupeEpochs,
		DedupeWindow:     *dedupeWindow,
		Replicas:         *replicas,
	}
	dumps, err := dumpAll(addrs, *timeout)
	var rep check.Report
	switch {
	case err != nil:
		rep = check.Report{
			Pass: false,
			Invariants: []check.Invariant{
				{ID: "I1", Pass: false, Detail: err.Error()},
				{ID: "I2", Pass: false, Detail: err.Error()},
			},
		}
	case *mode == "sequencer":
		rep = withLogReplicas(dumps, *epochLog, params)
	case *mode == "2pc":
		rep = check.EvaluateDumps(dumps, params)
		rep.Invariants = append(rep.Invariants,
			check.Invariant{ID: "I3", Pass: rep.Pass, Detail: "2PC has no epoch log; I2 covers conservation and ATOMIC pairs debit with credit"},
			check.Invariant{ID: "I4", Pass: true, Detail: "2PC shards are single-copy"},
			check.Invariant{ID: "I6", Pass: true, Detail: "2PC shards apply no Raft terms"},
		)
		if *twopcLogs != "" {
			var logs [][]map[string]any
			for _, path := range splitAddrs(*twopcLogs) {
				recs, err := durablelog.ReadAll(path)
				if err != nil {
					rep.Pass = false
					rep.Invariants = append(rep.Invariants, check.Invariant{ID: "I5", Detail: err.Error()})
					logs = nil
					break
				}
				logs = append(logs, recs)
			}
			if logs != nil {
				inv := check.Check2PCI5(logs)
				rep.Invariants = append(rep.Invariants, inv)
				rep.Pass = rep.Pass && inv.Pass
				atomic := check.Check2PCAtomic(logs)
				rep.Invariants = append(rep.Invariants, atomic)
				rep.Pass = rep.Pass && atomic.Pass
			}
		} else {
			rep.Invariants = append(rep.Invariants, check.Invariant{ID: "I5", Detail: "2PC mode requires --twopc-logs"})
			rep.Pass = false
		}
	default:
		rep = check.EvaluateDumps(replicaSlice(dumps, params, 0), params)
	}
	printReport(rep)
	if *jsonOut != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			log.Fatal(err)
		}
		b = append(b, '\n')
		if err := os.WriteFile(*jsonOut, b, 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if !rep.Pass {
		os.Exit(1)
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

func dumpAll(addrs []string, timeout time.Duration) ([]check.Dump, error) {
	dumps := make([]check.Dump, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20)),
		)
		if err != nil {
			return nil, fmt.Errorf("shard %d (%s): %w", i, addr, err)
		}
		client := pb.NewLedgerClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		resp, err := client.DumpState(ctx, &pb.Empty{})
		cancel()
		_ = conn.Close()
		if err != nil {
			return nil, fmt.Errorf("shard %d (%s): %w", i, addr, err)
		}
		dumps[i] = check.DumpFromProto(resp)
	}
	return dumps, nil
}

// withLog runs the invariants that need the epoch log. Without a readable log
// the sequencer-only invariants fail rather than being skipped.
func replicaSlice(dumps []check.Dump, p check.Params, replica int) []check.Dump {
	if p.Replicas <= 1 {
		return dumps
	}
	out := make([]check.Dump, p.NumShards)
	for shard := 0; shard < p.NumShards; shard++ {
		out[shard] = dumps[shard*p.Replicas+replica]
	}
	return out
}

func withLogReplicas(dumps []check.Dump, logPath string, p check.Params) check.Report {
	if p.Replicas <= 1 {
		return withLog(dumps, logPath, p)
	}
	var merged check.Report
	merged.Pass = true
	one := p
	one.Replicas = 1
	for r := 0; r < p.Replicas; r++ {
		rep := withLog(replicaSlice(dumps, p, r), logPath, one)
		if r == 0 {
			merged = rep
		} else {
			merged.Pass = merged.Pass && rep.Pass
			merged.Invariants = append(merged.Invariants, rep.Invariants...)
		}
	}
	i4 := check.CheckI4(dumps, p)
	merged.Invariants = append(merged.Invariants, i4)
	merged.Pass = merged.Pass && i4.Pass
	return merged
}

func withLog(dumps []check.Dump, logPath string, p check.Params) check.Report {
	fail := func(detail string) check.Report {
		rep := check.EvaluateDumps(dumps, p)
		rep.Invariants = append(rep.Invariants, check.Invariant{ID: "I3", Detail: detail})
		rep.Pass = false
		return rep
	}
	if logPath == "" {
		return fail("sequencer mode requires --epoch-log")
	}
	epochs, err := epochlog.ReadAll(logPath)
	if err != nil {
		return fail(err.Error())
	}
	return check.EvaluateSequencer(dumps, epochs, p)
}

func printReport(rep check.Report) {
	for _, inv := range rep.Invariants {
		status := "PASS"
		if !inv.Pass {
			status = "FAIL"
		}
		fmt.Printf("%s %s: %s\n", inv.ID, status, inv.Detail)
	}
	if e := rep.Escrow; e != nil {
		fmt.Printf("ESCROW: promotes=%d rebalances=%d reads=%d transfers=%d applied=%d duplicates=%d rejected=%d slice_insufficient=%d false_rejections=%d (%.4f%%)\n",
			e.Promotes, e.Rebalances, e.Reads, e.Transfers, e.Applied, e.Duplicates, e.Rejected, e.SliceInsufficient, e.FalseRejections, e.FalseRejectionRate*100)
	}
	if rep.Pass {
		fmt.Println("OVERALL PASS")
		return
	}
	fmt.Println("OVERALL FAIL")
}
