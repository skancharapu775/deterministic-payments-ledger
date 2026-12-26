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
	"time"

	"google.golang.org/grpc"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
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
	escrowMode := flag.String("escrow", "off", "escrow mode: off, static, static-periodic or on")
	hotAccounts := flag.Int("hot-accounts", 10, "number of hottest accounts to promote when escrow is not off")
	accountsPerShard := flag.Int("accounts-per-shard", 1000, "accounts per shard, used to name the hot accounts")
	hotPlacement := flag.String("hot-placement", shardmap.PlacementHashed, "Zipf rank-to-account mapping: hashed or shard0")
	seed := flag.Uint64("seed", 1, "RNG seed used when --hot-placement=hashed")
	escrowSlices := flag.Int("escrow-slices", 0, "slices per hot account; 0 means one per shard")
	rebalanceEvery := flag.Int("rebalance-every-epochs", sequencer.DefaultRebalanceEveryEpochs, "static-periodic mode: even out hot-account slices every this many epochs")
	fsyncFlag := flag.String("fsync", "on", "fsync each epoch log write: on, off, or sim")
	fsyncSim := flag.Duration("fsync-sim-latency", time.Millisecond, "simulated sync latency when --fsync=sim")
	groupDelay := flag.Duration("group-commit-max-delay", 0, "extra wait to gather records into one fsync; 0 lets fsync be the batching window")
	flag.Parse()
	noFsync, simLatency, err := parseFsync(*fsyncFlag, *fsyncSim)
	if err != nil {
		log.Fatal(err)
	}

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
	var hot []string
	if *escrowMode != sequencer.EscrowOff {
		var err error
		hot, err = shardmap.HottestWith(*numShards, *accountsPerShard, *hotAccounts, *hotPlacement, *seed)
		if err != nil {
			log.Fatal(err)
		}
	}
	seq, err := sequencer.Start(sequencer.Config{
		ShardAddrs:   addrs,
		NumShards:    *numShards,
		EpochMs:      *epochMs,
		EpochMax:     *epochMax,
		LogPath:      *logPath,
		InjectDelay:  *injectDelay,
		DropReplyPct: *dropReplyPct,
		DropSeed:     *dropSeed,

		Escrow:       *escrowMode,
		HotAccounts:  hot,
		EscrowSlices: *escrowSlices,

		RebalanceEveryEpochs: *rebalanceEvery,
		NoFsync:              noFsync,
		FsyncSimLatency:      simLatency,
		GroupCommitMaxDelay:  *groupDelay,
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

func parseFsync(v string, sim time.Duration) (bool, time.Duration, error) {
	switch v {
	case "on", "":
		return false, 0, nil
	case "off":
		return true, 0, nil
	case "sim":
		if sim <= 0 {
			return false, 0, errors.New("sequencer: --fsync-sim-latency must be positive when --fsync=sim")
		}
		return false, sim, nil
	default:
		return false, 0, errFsync
	}
}

var errFsync = errors.New("sequencer: --fsync must be on, off, or sim")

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
