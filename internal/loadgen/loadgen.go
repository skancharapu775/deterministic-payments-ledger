// Package loadgen drives open-loop transfer load against ledger shards.
package loadgen

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	PayerUniform = "uniform"
	PayerZipf    = "zipf"
)

// Config controls one open-loop run.
type Config struct {
	ShardAddrs       []string
	NumShards        int
	AccountsPerShard int
	Rate             float64
	Duration         time.Duration
	Seed             uint64
	PayerMode        string
	ZipfS            float64
	MinAmountCents   int64
	MaxAmountCents   int64
}

// Stats summarizes a completed run.
// P50/P99/P999 cover every response: ok, rejected, and rpc_error.
// OKP50/OKP99/OKP999 cover successful transfers only.
type Stats struct {
	Scheduled          int64
	Completed          int64
	OK                 int64
	ThroughputOKPerSec float64
	DrainSeconds       float64
	P50Micros          int64
	P99Micros          int64
	P999Micros         int64
	OKP50Micros        int64
	OKP99Micros        int64
	OKP999Micros       int64
	RejectionsByReason map[string]int64
}

// Run executes an open-loop load test. Requests are scheduled on a Poisson
// clock regardless of in-flight replies. Latency is measured from each
// request's scheduled time, not its actual send time.
func Run(ctx context.Context, cfg Config) (Stats, error) {
	if err := validate(cfg); err != nil {
		return Stats{}, err
	}
	clients, cleanup, err := dialAll(cfg.ShardAddrs)
	if err != nil {
		return Stats{}, err
	}
	defer cleanup()

	groups, err := shardmap.Accounts(cfg.NumShards, cfg.AccountsPerShard)
	if err != nil {
		return Stats{}, err
	}
	plan, err := newPayerPlan(groups, cfg)
	if err != nil {
		return Stats{}, err
	}

	histAll := hdr.New(1, 60_000_000, 3)
	histOK := hdr.New(1, 60_000_000, 3)
	var histMu sync.Mutex
	var scheduled, completed, okCount atomic.Int64
	rej := make(map[string]int64)
	var rejMu sync.Mutex
	var seq atomic.Uint64

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup

	// Open-loop scheduler: exponential inter-arrivals, no back-pressure.
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0xdeadbeefcafebabe))
	scheduleAt := time.Now()
	for {
		if cfg.Rate <= 0 {
			break
		}
		delay := exponentialInterarrival(rng, cfg.Rate)
		scheduleAt = scheduleAt.Add(delay)
		wait := time.Until(scheduleAt)
		timer := time.NewTimer(wait)
		select {
		case <-runCtx.Done():
			timer.Stop()
			goto waitInflight
		case <-timer.C:
		}
		scheduled.Add(1)
		from, to, shardID, err := plan.pick(rng)
		if err != nil {
			rejMu.Lock()
			rej["pick_error"]++
			rejMu.Unlock()
			completed.Add(1)
			continue
		}
		amount := pickAmount(rng, cfg.MinAmountCents, cfg.MaxAmountCents)
		idem := fmt.Sprintf("%d-%d", cfg.Seed, seq.Add(1))
		scheduledAt := scheduleAt
		client := clients[shardID]

		wg.Add(1)
		go func() {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			res, err := client.Transfer(reqCtx, &pb.TransferRequest{
				IdempotencyKey: idem,
				From:           from,
				To:             to,
				AmountCents:    amount,
			})
			completed.Add(1)
			latMicros := time.Since(scheduledAt).Microseconds()
			if latMicros < 1 {
				latMicros = 1
			}
			// Every response is a latency sample, including rejections and
			// transport errors. Coordinated omission is already handled by
			// measuring from the scheduled send time.
			histMu.Lock()
			recordLatency(histAll, latMicros)
			if err == nil && res.Ok {
				recordLatency(histOK, latMicros)
			}
			histMu.Unlock()
			if err != nil {
				rejMu.Lock()
				rej["rpc_error"]++
				rejMu.Unlock()
				return
			}
			if res.Ok {
				okCount.Add(1)
				return
			}
			reason := res.Reason
			if reason == "" {
				reason = "unknown"
			}
			rejMu.Lock()
			rej[reason]++
			rejMu.Unlock()
		}()
	}

waitInflight:
	scheduleEnd := time.Now()
	wg.Wait()
	drainSec := time.Since(scheduleEnd).Seconds()
	windowSec := cfg.Duration.Seconds()
	if windowSec <= 0 {
		windowSec = 1
	}
	st := Stats{
		Scheduled:          scheduled.Load(),
		Completed:          completed.Load(),
		OK:                 okCount.Load(),
		ThroughputOKPerSec: float64(okCount.Load()) / windowSec,
		DrainSeconds:       drainSec,
		P50Micros:          percentile(histAll, &histMu, 50),
		P99Micros:          percentile(histAll, &histMu, 99),
		P999Micros:         percentile(histAll, &histMu, 99.9),
		OKP50Micros:        percentile(histOK, &histMu, 50),
		OKP99Micros:        percentile(histOK, &histMu, 99),
		OKP999Micros:       percentile(histOK, &histMu, 99.9),
		RejectionsByReason: rej,
	}
	return st, nil
}

func percentile(hist *hdr.Histogram, mu *sync.Mutex, p float64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if hist.TotalCount() == 0 {
		return 0
	}
	return hist.ValueAtPercentile(p)
}

func recordLatency(hist *hdr.Histogram, micros int64) {
	if micros > 60_000_000 {
		micros = 60_000_000
	}
	_ = hist.RecordValue(micros)
}

func validate(cfg Config) error {
	if len(cfg.ShardAddrs) == 0 {
		return fmt.Errorf("loadgen: shard addresses required")
	}
	if cfg.NumShards <= 0 || cfg.NumShards != len(cfg.ShardAddrs) {
		return fmt.Errorf("loadgen: num-shards must match address count")
	}
	if cfg.AccountsPerShard <= 0 {
		return fmt.Errorf("loadgen: accounts-per-shard must be positive")
	}
	if cfg.Rate <= 0 {
		return fmt.Errorf("loadgen: rate must be positive")
	}
	if cfg.Duration <= 0 {
		return fmt.Errorf("loadgen: duration must be positive")
	}
	if cfg.MinAmountCents <= 0 || cfg.MaxAmountCents < cfg.MinAmountCents {
		return fmt.Errorf("loadgen: invalid amount range")
	}
	switch cfg.PayerMode {
	case PayerUniform:
	case PayerZipf:
		if cfg.ZipfS <= 1 {
			return fmt.Errorf("loadgen: zipf s must be > 1")
		}
	default:
		return fmt.Errorf("loadgen: payer mode %q", cfg.PayerMode)
	}
	return nil
}

func exponentialInterarrival(rng *rand.Rand, rate float64) time.Duration {
	u := rng.Float64()
	if u <= 0 {
		u = math.SmallestNonzeroFloat64
	}
	sec := -math.Log(u) / rate
	return time.Duration(sec * float64(time.Second))
}

func pickAmount(rng *rand.Rand, minC, maxC int64) int64 {
	span := maxC - minC + 1
	return minC + rng.Int64N(span)
}

func dialAll(addrs []string) ([]pb.LedgerClient, func(), error) {
	out := make([]pb.LedgerClient, len(addrs))
	conns := make([]*grpc.ClientConn, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			closeConns(conns[:i])
			return nil, nil, fmt.Errorf("shard %d %s: %w", i, addr, err)
		}
		conns[i] = conn
		out[i] = pb.NewLedgerClient(conn)
	}
	return out, func() { closeConns(conns) }, nil
}

func closeConns(conns []*grpc.ClientConn) {
	for _, c := range conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

// payerPlan selects payers and same-shard payees.
type payerPlan struct {
	groups          [][]string
	shardOf         map[string]int
	flat            []string
	zipf            *rand.Zipf
	byShardAccounts [][]string
}

func newPayerPlan(groups [][]string, cfg Config) (*payerPlan, error) {
	flat := make([]string, 0, cfg.NumShards*cfg.AccountsPerShard)
	shardOf := make(map[string]int, len(flat))
	byShard := make([][]string, cfg.NumShards)
	for s, accts := range groups {
		byShard[s] = append([]string(nil), accts...)
		for _, id := range accts {
			flat = append(flat, id)
			shardOf[id] = s
		}
	}
	if len(flat) < 2 {
		return nil, fmt.Errorf("loadgen: need at least two accounts")
	}
	p := &payerPlan{
		groups:          groups,
		shardOf:         shardOf,
		flat:            flat,
		byShardAccounts: byShard,
	}
	if cfg.PayerMode == PayerZipf {
		rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0xc0ffee))
		p.zipf = rand.NewZipf(rng, cfg.ZipfS, 1, uint64(len(flat)-1))
		if p.zipf == nil {
			return nil, fmt.Errorf("loadgen: zipf s must be > 1")
		}
	}
	return p, nil
}

func (p *payerPlan) pick(rng *rand.Rand) (from, to string, shardID int, err error) {
	if p.zipf != nil {
		from = p.flat[p.zipf.Uint64()]
	} else {
		from = p.flat[rng.IntN(len(p.flat))]
	}
	shardID = p.shardOf[from]
	accts := p.byShardAccounts[shardID]
	if len(accts) < 2 {
		return "", "", 0, fmt.Errorf("shard %d has <2 accounts", shardID)
	}
	for tries := 0; tries < 16; tries++ {
		cand := accts[rng.IntN(len(accts))]
		if cand != from {
			return from, cand, shardID, nil
		}
	}
	// Deterministic fallback: next account in slice order.
	for _, cand := range accts {
		if cand != from {
			return from, cand, shardID, nil
		}
	}
	return "", "", 0, fmt.Errorf("no payee for %s", from)
}

// FormatStats prints human-readable summary lines.
func FormatStats(st Stats, duration time.Duration) string {
	var b strings.Builder
	fmt.Fprintf(&b, "duration=%s scheduled=%d completed=%d ok=%d throughput_ok_per_sec=%.2f drain_seconds=%.2f\n",
		duration, st.Scheduled, st.Completed, st.OK, st.ThroughputOKPerSec, st.DrainSeconds)
	fmt.Fprintf(&b, "latency_all_micros p50=%d p99=%d p99.9=%d\n",
		st.P50Micros, st.P99Micros, st.P999Micros)
	fmt.Fprintf(&b, "latency_ok_micros p50=%d p99=%d p99.9=%d\n",
		st.OKP50Micros, st.OKP99Micros, st.OKP999Micros)
	fmt.Fprint(&b, "rejections:")
	if len(st.RejectionsByReason) == 0 {
		fmt.Fprint(&b, " none\n")
	} else {
		fmt.Fprint(&b, "\n")
		for _, k := range sortedKeys(st.RejectionsByReason) {
			fmt.Fprintf(&b, "  %s: %d\n", k, st.RejectionsByReason[k])
		}
	}
	return b.String()
}

func sortedKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// Deterministic order for display.
	for i := 0; i < len(keys); i++ {
		for j := i + 1; j < len(keys); j++ {
			if keys[j] < keys[i] {
				keys[i], keys[j] = keys[j], keys[i]
			}
		}
	}
	return keys
}
