// Command wait-shards probes each shard with Balance until all respond or timeout.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func main() {
	addrsFlag := flag.String("addrs", "", "comma-separated shard addresses")
	numShards := flag.Int("num-shards", 0, "shard count; defaults to address list length")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts per shard (for probe account)")
	timeout := flag.Duration("timeout", 30*time.Second, "max wait for all shards")
	flag.Parse()

	addrs := splitAddrs(*addrsFlag)
	if len(addrs) == 0 {
		log.Fatal("wait-shards: --addrs is required")
	}
	if *numShards == 0 {
		*numShards = len(addrs)
	}
	if *numShards <= 0 || len(addrs)%*numShards != 0 {
		log.Fatalf("wait-shards: --num-shards=%d but %d addresses", *numShards, len(addrs))
	}
	replicas := len(addrs) / *numShards

	groups, err := shardmap.Accounts(*numShards, *accounts)
	if err != nil {
		log.Fatal(err)
	}

	deadline := time.Now().Add(*timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		allOK := true
		for i, addr := range addrs {
			shard := i / replicas
			if err := probe(addr, groups[shard][0]); err != nil {
				allOK = false
				lastErr = fmt.Errorf("shard %d (%s): %w", i, addr, err)
				break
			}
		}
		if allOK {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	if lastErr != nil {
		log.Fatal(lastErr)
	}
	log.Fatal("wait-shards: timeout")
}

func probe(addr, account string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewLedgerClient(conn)
	_, err = client.Balance(ctx, &pb.BalanceRequest{Account: account})
	return err
}

func splitAddrs(s string) []string {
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
