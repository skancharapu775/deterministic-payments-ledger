// Command coordinator is one 2PC coordinator process.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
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
	decisionLog := flag.String("decision-log", "", "2PC decision log path")
	fsyncFlag := flag.String("fsync", "on", "fsync each decision log write: on or off")
	groupDelay := flag.Duration("group-commit-max-delay", 0, "extra wait to gather records into one fsync; 0 lets fsync be the batching window")
	pprofAddr := flag.String("pprof", "", "if set, serve pprof and enable block profiling")
	flag.Parse()
	fsyncOn, err := parseFsync(*fsyncFlag)
	if err != nil {
		log.Fatal(err)
	}

	addrs := splitAddrs(*shardAddrs)
	if len(addrs) == 0 {
		log.Fatal("coordinator: --shard-addrs is required")
	}
	co, err := coordinator.DialWith(*id, addrs, *injectDelay, *prepare, *policy)
	if err != nil {
		log.Fatal(err)
	}
	defer co.Close()
	if err := co.OpenDecisionLogDelayed(*decisionLog, fsyncOn, *groupDelay); err != nil {
		log.Fatal(err)
	}
	if *pprofAddr != "" {
		runtime.SetBlockProfileRate(1)
		go func() {
			if err := http.ListenAndServe(*pprofAddr, nil); err != nil {
				log.Printf("coordinator pprof: %v", err)
			}
		}()
	}
	defer func() {
		if *decisionLog == "" {
			return
		}
		attempts, restarts := co.RestartStats()
		b, _ := json.Marshal(map[string]uint64{"attempts": attempts, "restarts": restarts})
		_ = os.WriteFile(*decisionLog+".restarts.json", append(b, '\n'), 0o644)
	}()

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

func parseFsync(v string) (bool, error) {
	switch v {
	case "on", "":
		return true, nil
	case "off":
		return false, nil
	default:
		return false, errors.New("coordinator: --fsync must be on or off")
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
