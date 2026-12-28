// Command loadgen runs open-loop transfer load against ledger shards.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/loadgen"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/runrec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func main() {
	addrsFlag := flag.String("addrs", "", "comma-separated shard addresses in shard-id order")
	numShards := flag.Int("num-shards", 0, "number of shards; defaults to address count")
	accounts := flag.Int("accounts-per-shard", 1000, "accounts seeded on each shard")
	balance := flag.Int64("starting-balance", 10_000_000, "starting balance per account in cents")
	rate := flag.Float64("rate", 200, "scheduled transfers per second (Poisson)")
	duration := flag.Duration("duration", 30*time.Second, "how long to schedule requests")
	seed := flag.Uint64("seed", 1, "RNG seed for payer, payee, and amounts")
	payerMode := flag.String("payer", "zipf", "payer selection: uniform or zipf")
	zipfS := flag.Float64("zipf-s", 1.2, "Zipf exponent s (must be > 1)")
	hotPlacement := flag.String("hot-placement", shardmap.PlacementHashed, "Zipf rank-to-account mapping: hashed or shard0")
	minAmt := flag.Int64("min-amount", 1, "minimum transfer amount in cents")
	maxAmt := flag.Int64("max-amount", 100, "maximum transfer amount in cents")
	label := flag.String("label", "", "run label stored in the result JSON")
	resultsDir := flag.String("results-dir", "", "if set, write bench/results-style JSON here")
	timestamp := flag.String("timestamp", "", "result filename stamp (default: UTC now)")
	modeFlag := flag.String("mode", "direct", "direct, sequencer, or 2pc")
	crossPct := flag.Int("cross-shard-pct", 0, "percent of transfers whose payee is on another shard")
	sequencerAddr := flag.String("sequencer", "", "sequencer address for --mode=sequencer")
	coordinators := flag.String("coordinators", "", "comma-separated coordinator addresses for --mode=2pc")
	injectDelay := flag.Duration("inject-delay", 0, "sleep before each outbound RPC")
	requestTimeout := flag.Duration("request-timeout", 0, "per-transfer RPC deadline; 0 uses mode default (30s direct, 15m sequencer/2pc)")
	epochMs := flag.Int("epoch-ms", 5, "sequencer epoch period, recorded in the result config")
	maxDrain := flag.Duration("max-drain", 60*time.Second, "stop waiting for in-flight requests this long after the load window and mark the run saturated; 0 waits forever")
	retryWindow := flag.Duration("retry-window", 10*time.Second, "sequencer mode: retry a failed transfer with the same key for this long, then count it as an unknown outcome; 0 disables retries")
	attemptTimeout := flag.Duration("attempt-timeout", 2*time.Second, "sequencer mode: per-attempt deadline when retrying")
	dedupeEpochs := flag.Int64("dedupe-epochs", exec.DefaultDedupeEpochs, "the shards' dedupe window, checked against retry-window and recorded")
	dropReplyPct := flag.Float64("drop-reply-pct", 0, "the sequencer's reply drop rate, recorded in the result config")
	escrowMode := flag.String("escrow", "", "the escrow mode the sequencer runs, recorded in the result config")
	hotAccounts := flag.Int("hot-accounts", 0, "the number of hot accounts, recorded in the result config")
	escrowSlices := flag.Int("escrow-slices", 0, "slices per hot account, recorded")
	rebalanceThreshold := flag.Float64("rebalance-threshold", 0, "the shards' rebalance threshold, recorded")
	rebalanceEvery := flag.Int("rebalance-every-epochs", 0, "the static-periodic period, recorded")
	hotBalances := flag.String("hot-balances", "", "the hot accounts' starting balances, recorded")
	twopcPrepare := flag.String("twopc-prepare", "", "2PC prepare mode recorded in the result")
	twopcPolicy := flag.String("twopc-policy", "", "2PC lock policy recorded in the result")
	fsyncFlag := flag.String("fsync", "on", "fsync setting recorded in the result")
	fsyncSim := flag.Duration("fsync-sim-latency", 0, "simulated sync latency recorded when --fsync=sim")
	twopcEscrow := flag.String("twopc-escrow", "", "2PC escrow setting recorded in the result")
	waitMode := flag.String("wait-mode", "", "sequencer wait mode recorded in the result")
	flag.Parse()

	addrs := splitAddrs(*addrsFlag)
	if len(addrs) == 0 {
		log.Fatal("loadgen: --addrs is required")
	}
	if *numShards == 0 {
		*numShards = len(addrs)
	}
	if *numShards <= 0 || len(addrs)%*numShards != 0 {
		log.Fatalf("loadgen: --num-shards=%d but %d addresses", *numShards, len(addrs))
	}
	mode := strings.ToLower(strings.TrimSpace(*payerMode))
	if mode != loadgen.PayerUniform && mode != loadgen.PayerZipf {
		log.Fatalf("loadgen: --payer must be uniform or zipf, got %q", *payerMode)
	}
	placement := strings.ToLower(strings.TrimSpace(*hotPlacement))
	if placement == "" {
		placement = shardmap.PlacementHashed
	}
	if placement != shardmap.PlacementHashed && placement != shardmap.PlacementShard0 {
		log.Fatalf("loadgen: --hot-placement must be %s or %s, got %q", shardmap.PlacementHashed, shardmap.PlacementShard0, *hotPlacement)
	}

	execMode := strings.ToLower(strings.TrimSpace(*modeFlag))
	var targets []string
	switch execMode {
	case loadgen.ModeSequencer:
		if strings.TrimSpace(*sequencerAddr) == "" {
			log.Fatal("loadgen: --sequencer is required for --mode=sequencer")
		}
		targets = splitAddrs(*sequencerAddr)
		if len(targets) == 0 {
			log.Fatal("loadgen: --sequencer is required for --mode=sequencer")
		}
	case loadgen.Mode2PC:
		targets = splitAddrs(*coordinators)
		if len(targets) == 0 {
			log.Fatal("loadgen: --coordinators is required for --mode=2pc")
		}
	}

	if execMode == loadgen.ModeSequencer && *retryWindow > 0 {
		// Adaptive close can emit an epoch every 1ms, even when the cap is
		// --epoch-ms. The dedupe check uses that shorter gap.
		epochLen := time.Duration(*epochMs) * time.Millisecond
		if epochLen <= 0 || epochLen > time.Millisecond {
			epochLen = time.Millisecond
		}
		if min := exec.MinDedupeEpochs(*retryWindow, epochLen); *dedupeEpochs < min {
			log.Fatalf("loadgen: --dedupe-epochs=%d is below %d, the minimum for retry-window %s at %s epochs (window_epochs > retry_window / epoch_length); a late retry could apply twice",
				*dedupeEpochs, min, *retryWindow, epochLen)
		}
	}

	cfg := loadgen.Config{
		ShardAddrs:       addrs,
		NumShards:        *numShards,
		AccountsPerShard: *accounts,
		Rate:             *rate,
		Duration:         *duration,
		Seed:             *seed,
		PayerMode:        mode,
		ZipfS:            *zipfS,
		HotPlacement:     placement,
		MinAmountCents:   *minAmt,
		MaxAmountCents:   *maxAmt,
		Mode:             execMode,
		CrossShardPct:    *crossPct,
		Targets:          targets,
		InjectDelay:      *injectDelay,
		RequestTimeout:   *requestTimeout,
		MaxDrain:         *maxDrain,
		RetryWindow:      *retryWindow,
		AttemptTimeout:   *attemptTimeout,
		TwoPCPrepare:     *twopcPrepare,
		TwoPCPolicy:      *twopcPolicy,
		Fsync:            *fsyncFlag,
		TwoPCEscrow:      *twopcEscrow,
		WaitMode:         *waitMode,
	}
	st, err := loadgen.Run(context.Background(), cfg)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Print(loadgen.FormatStats(st, cfg.Duration))

	ts := *timestamp
	if ts == "" {
		ts = runrec.NewTimestamp()
	}
	retryWindowRecord, attemptRecord := "", ""
	if (execMode == loadgen.ModeSequencer || execMode == loadgen.Mode2PC) && *retryWindow > 0 {
		retryWindowRecord = retryWindow.String()
		attemptRecord = loadgen.AttemptDeadline(cfg).String()
	}
	status := "drained"
	if st.Saturated {
		status = loadgen.StatusSaturated
	}
	if *resultsDir != "" {
		result := runrec.Result{
			Timestamp: ts,
			Label:     *label,
			Git:       runrec.ReadGit(),
			Machine:   runrec.ReadMachine(),
			Power:     runrec.ReadPower(),
			Config: runrec.LoadConfig{
				NumShards:        *numShards,
				AccountsPerShard: *accounts,
				StartingBalance:  *balance,
				Rate:             *rate,
				DurationSec:      cfg.Duration.Seconds(),
				Seed:             *seed,
				PayerMode:        mode,
				ZipfS:            *zipfS,
				HotPlacement:     placement,
				MinAmountCents:   *minAmt,
				MaxAmountCents:   *maxAmt,
				ShardAddrs:       addrs,
				Mode:             execMode,
				CrossShardPct:    *crossPct,
				EpochMs:          *epochMs,
				InjectDelay:      injectDelay.String(),
				RequestTimeout:   loadgen.RequestDeadline(cfg).String(),
				MaxDrain:         maxDrain.String(),
				RetryWindow:      retryWindowRecord,
				AttemptTimeout:   attemptRecord,
				DropReplyPct:     *dropReplyPct,
				DedupeEpochs:     *dedupeEpochs,

				Escrow:               *escrowMode,
				HotAccounts:          *hotAccounts,
				EscrowSlices:         *escrowSlices,
				RebalanceThreshold:   *rebalanceThreshold,
				RebalanceEveryEpochs: *rebalanceEvery,
				HotBalances:          *hotBalances,
				TwoPCPrepare:         cfg.TwoPCPrepare,
				TwoPCPolicy:          cfg.TwoPCPolicy,
				Fsync:                cfg.Fsync,
				FsyncSimLatency:      fsyncSimLatencyRecord(*fsyncFlag, *fsyncSim),
				TwoPCEscrow:          cfg.TwoPCEscrow,
				WaitMode:             cfg.WaitMode,
				Protocol:             execMode,
			},
			Metrics: runrec.Metrics{
				Status:             status,
				InFlight:           st.InFlight,
				ThroughputOKPerSec: st.ThroughputOKPerSec,
				DrainSeconds:       st.DrainSeconds,
				P50Micros:          st.P50Micros,
				P99Micros:          st.P99Micros,
				P999Micros:         st.P999Micros,
				OKP50Micros:        st.OKP50Micros,
				OKP99Micros:        st.OKP99Micros,
				OKP999Micros:       st.OKP999Micros,
				Scheduled:          st.Scheduled,
				Completed:          st.Completed,
				OK:                 st.OK,
				SuccessRate:        st.SuccessRate,
				LockConflicts:      st.LockConflicts,
				RejectionsByReason: st.RejectionsByReason,
				Retries:            st.Retries,
				DuplicatesDetected: st.DuplicatesDetected,
				UnknownOutcomes:    st.UnknownOutcomes,
				StartedUnixNano:    st.StartedUnixNano,
				Timeline:           copyTimeline(st.Timeline),
			},
		}
		path, err := runrec.WriteJSON(*resultsDir, ts, result)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprintf(os.Stderr, "wrote %s\n", path)
	}
}

func copyTimeline(in []loadgen.TimelineBucket) []runrec.TimelineBucket {
	if len(in) == 0 {
		return nil
	}
	out := make([]runrec.TimelineBucket, len(in))
	for i, b := range in {
		out[i] = runrec.TimelineBucket{OffsetMs: b.OffsetMs, OK: b.OK, Completed: b.Completed, P99Micros: b.P99Micros}
	}
	return out
}

func fsyncSimLatencyRecord(mode string, sim time.Duration) string {
	if mode != "sim" {
		return ""
	}
	return sim.String()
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
