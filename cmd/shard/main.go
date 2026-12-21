// Command shard serves one partition of the payments ledger.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
)

func main() {
	shardID := flag.Int("shard-id", 0, "this process's shard id, starting at 0")
	numShards := flag.Int("num-shards", 1, "number of shards in the cluster")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts seeded on each shard")
	balance := flag.Int64("starting-balance", 10_000_000, "starting balance of each account, in cents")
	addr := flag.String("addr", "127.0.0.1:50051", "listen address")
	queue := flag.Int("queue", 8192, "executor command queue length")
	flag.Parse()

	srv, _, err := shard.Launch(*shardID, *numShards, *accounts, *balance, *queue)
	if err != nil {
		log.Fatal(err)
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
