// Command sequencer orders transfers into epochs for deterministic shard execution.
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

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50061", "listen address")
	shardAddrs := flag.String("shard-addrs", "", "comma-separated shard addresses in shard-id order")
	numShards := flag.Int("num-shards", 0, "number of shards; defaults to address count")
	epochMs := flag.Int("epoch-ms", 5, "close an epoch after this many milliseconds")
	epochMax := flag.Int("epoch-max", 4096, "close an epoch after this many payments")
	logPath := flag.String("log", "", "append-only epoch log path")
	injectDelay := flag.Duration("inject-delay", 0, "sleep before each RPC to a shard")
	dropReplyPct := flag.Float64("drop-reply-pct", 0, "drop this percentage of client replies after the payment is applied, to force retries")
	dropSeed := flag.Uint64("drop-seed", 1, "seed for reply dropping")
	flag.Parse()

	addrs := splitAddrs(*shardAddrs)
	if len(addrs) == 0 {
		log.Fatal("sequencer: --shard-addrs is required")
	}
	if *numShards == 0 {
		*numShards = len(addrs)
	}
	if *logPath == "" {
		log.Fatal("sequencer: --log is required")
	}
	seq, err := sequencer.Start(sequencer.Config{
		ShardAddrs:  addrs,
		NumShards:   *numShards,
		EpochMs:     *epochMs,
		EpochMax:    *epochMax,
		LogPath:     *logPath,
		InjectDelay: *injectDelay,

		DropReplyPct: *dropReplyPct,
		DropSeed:     *dropSeed,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer seq.Close()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterSequencerServer(gs, seq)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		gs.GracefulStop()
	}()
	log.Printf("sequencer listening on %s epoch-ms=%d epoch-max=%d", lis.Addr(), *epochMs, *epochMax)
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
