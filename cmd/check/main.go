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
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func main() {
	addrsFlag := flag.String("addrs", "", "comma-separated shard addresses in shard-id order")
	numShards := flag.Int("num-shards", 0, "number of shards; defaults to the address count")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts seeded on each shard")
	balance := flag.Int64("starting-balance", 10_000_000, "starting balance of each account, in cents")
	timeout := flag.Duration("timeout", 10*time.Second, "per-shard DumpState timeout")
	jsonOut := flag.String("json-out", "", "write check.Report JSON to this file")
	mode := flag.String("mode", "direct", "direct, sequencer, or 2pc")
	epochLog := flag.String("epoch-log", "", "sequencer epoch log for I3 replay")
	flag.Parse()

	addrs := splitAddrs(*addrsFlag)
	if len(addrs) == 0 {
		log.Fatal("check: --addrs is required")
	}
	if *numShards == 0 {
		*numShards = len(addrs)
	}
	if *numShards != len(addrs) {
		log.Fatalf("check: --num-shards=%d but %d addresses were given", *numShards, len(addrs))
	}

	states, err := dumpAll(addrs, *timeout)
	var rep check.Report
	if err != nil {
		rep = check.Report{
			Pass: false,
			Invariants: []check.Invariant{
				{ID: "I1", Pass: false, Detail: err.Error()},
				{ID: "I2", Pass: false, Detail: err.Error()},
			},
		}
	} else {
		rep = check.Evaluate(states, *numShards, *accounts, *balance)
		if *mode == "sequencer" {
			rep = withI3(rep, states, *epochLog, *numShards, *accounts, *balance)
		}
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

func dumpAll(addrs []string, timeout time.Duration) ([]map[string]int64, error) {
	states := make([]map[string]int64, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20)),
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
		if resp.GetBalances() == nil {
			states[i] = map[string]int64{}
		} else {
			states[i] = resp.GetBalances()
		}
	}
	return states, nil
}

func withI3(rep check.Report, states []map[string]int64, logPath string, numShards, accounts int, balance int64) check.Report {
	var inv check.Invariant
	if logPath == "" {
		inv = check.Invariant{ID: "I3", Detail: "sequencer mode requires --epoch-log"}
	} else {
		epochs, err := epochlog.ReadAll(logPath)
		if err != nil {
			inv = check.Invariant{ID: "I3", Detail: err.Error()}
		} else {
			replayed, err := check.Replay(epochs, numShards, accounts, balance)
			if err != nil {
				inv = check.Invariant{ID: "I3", Detail: err.Error()}
			} else {
				inv = check.CompareI3(replayed, check.MergeDumps(states))
			}
		}
	}
	rep.Invariants = append(rep.Invariants, inv)
	rep.Pass = rep.Pass && inv.Pass
	return rep
}

func printReport(rep check.Report) {
	for _, inv := range rep.Invariants {
		status := "PASS"
		if !inv.Pass {
			status = "FAIL"
		}
		fmt.Printf("%s %s: %s\n", inv.ID, status, inv.Detail)
	}
	if rep.Pass {
		fmt.Println("OVERALL PASS")
		return
	}
	fmt.Println("OVERALL FAIL")
}
