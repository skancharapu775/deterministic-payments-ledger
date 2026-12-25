// Command coordinator is one 2PC coordinator process.
package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/coordinator"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50071", "listen address")
	id := flag.String("id", "c0", "coordinator id, unique among coordinators")
	shardAddrs := flag.String("shard-addrs", "", "comma-separated shard addresses in shard-id order")
	injectDelay := flag.Duration("inject-delay", 0, "sleep before each RPC to a shard")
	prepare := flag.String("twopc-prepare", coordinator.PrepareSequential, "sequential or parallel prepares")
	policy := flag.String("twopc-policy", coordinator.PolicyWaitSorted, "wait-sorted, no-wait, or wait-die")
	flag.Parse()

	addrs := splitAddrs(*shardAddrs)
	if len(addrs) == 0 {
		log.Fatal("coordinator: --shard-addrs is required")
	}
	co, err := coordinator.DialWith(*id, addrs, *injectDelay, *prepare, *policy)
	if err != nil {
		log.Fatal(err)
	}
	defer co.Close()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterCoordinatorServer(gs, co)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		gs.GracefulStop()
	}()
	log.Printf("coordinator %s listening on %s", *id, lis.Addr())
	if err := gs.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		log.Fatal(err)
	}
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
