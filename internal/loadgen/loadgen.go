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

	"github.com/skancharapu775/deterministic-payments-ledger/internal/env"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func sequencerRedirect(err error) (string, bool) {
	st, ok := status.FromError(err)
	if !ok {
		return "", false
	}
	const prefix = "redirect:"
	msg := st.Message()
	if len(msg) > len(prefix) && msg[:len(prefix)] == prefix {
		return msg[len(prefix):], true
	}
	return "", false
}

const (
	PayerUniform = "uniform"
	PayerZipf    = "zipf"

	// StatusSaturated marks a run whose in-flight requests outlasted MaxDrain.
	StatusSaturated = "saturated: did not drain"

	// ReasonOutcomeUnknown is counted when the retry window ends with no
	// response: the payment may or may not have been applied.
	ReasonOutcomeUnknown = "outcome_unknown"

	ModeDirect    = "direct"
	ModeSequencer = "sequencer"
	Mode2PC       = "2pc"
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
	// HotPlacement maps Zipf ranks onto accounts: "hashed" (default) permutes
	// accounts with Seed so hot accounts spread across shards; "shard0" keeps
	// ranks 0..AccountsPerShard-1 on shard 0.
	HotPlacement   string
	MinAmountCents int64
	MaxAmountCents int64
	Mode           string
	CrossShardPct  int
	// Targets are sequencer or coordinator addresses. Direct mode ignores them
	// and sends each transfer to the payer's shard.
	Targets        []string
	InjectDelay    time.Duration
	RequestTimeout time.Duration
	// MaxDrain bounds the wait for in-flight requests after the scheduling
	// window. Zero waits until every request finishes.
	MaxDrain time.Duration
	// RetryWindow turns on retries in sequencer mode. A transfer that times
	// out or fails is resent with the same idempotency key, with exponential
	// backoff and jitter, until the window since its first attempt ends. The
	// payment is then counted as an unknown outcome. Zero disables retries.
	RetryWindow time.Duration
	// AttemptTimeout is the per-attempt deadline when retrying; zero uses 2s.
	AttemptTimeout time.Duration
	// Recorded only. The coordinator processes own the 2PC mode.
	TwoPCPrepare string
	TwoPCPolicy  string
	Fsync        string
	TwoPCEscrow  string
	WaitMode     string
}

// Stats summarizes a completed run.
// P50/P99/P999 cover every response: ok, rejected, and rpc_error. If the
// run did not drain, each request still in flight at the cutoff is also
// counted, at its age at the cutoff, which is a lower bound on its latency.
// OKP50/OKP99/OKP999 cover successful transfers only.
type Stats struct {
	Scheduled          int64
	Completed          int64
	OK                 int64
	ThroughputOKPerSec float64
	DrainSeconds       float64
	// Saturated is true when in-flight requests did not finish within
	// MaxDrain. InFlight is how many were still outstanding at the cutoff.
	Saturated          bool
	InFlight           int64
	P50Micros          int64
	P99Micros          int64
	P999Micros         int64
	OKP50Micros        int64
	OKP99Micros        int64
	OKP999Micros       int64
	RejectionsByReason map[string]int64
	// Retries counts extra attempts after a timeout or RPC error.
	Retries int64
	// DuplicatesDetected counts final responses the shard flagged as
	// duplicates: an earlier attempt had already been applied.
	DuplicatesDetected int64
	// UnknownOutcomes counts payments whose retry window ended with no
	// response, so the client cannot tell whether they were applied.
	UnknownOutcomes int64
	// SuccessRate is (ok + insufficient_funds) / scheduled. Lock conflicts
	// and aborts are client-visible failures and are not successes.
	SuccessRate   float64
	LockConflicts int64
	// StartedUnixNano is the wall time of the first scheduled instant.
	StartedUnixNano int64
	// Timeline is completions per 100 ms from StartedUnixNano.
	Timeline []TimelineBucket
}

// TimelineBucket is one 100 ms slice of a run.
type TimelineBucket struct {
	OffsetMs  int64 `json:"offset_ms"`
	OK        int64 `json:"ok"`
	Completed int64 `json:"completed"`
	P99Micros int64 `json:"p99_micros"`
}

// Run executes an open-loop load test. Requests are scheduled on a Poisson
// clock regardless of in-flight replies. Latency is measured from each
// request's scheduled time, not its actual send time.
func Run(ctx context.Context, cfg Config) (Stats, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModeDirect
	}
	if err := validate(cfg); err != nil {
		return Stats{}, err
	}
	reqTimeout := RequestDeadline(cfg)
	send, cleanup, err := dialTargets(cfg)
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
	// histMu guards both histograms, the in-flight set, cutoff, and timeline.
	var histMu sync.Mutex
	inflight := make(map[uint64]time.Time)
	cutoff := false
	var timeline []timelineAcc
	var scheduled, completed, okCount atomic.Int64
	var retries, duplicates, unknown atomic.Int64
	retrying := (cfg.Mode == ModeSequencer || cfg.Mode == Mode2PC) && cfg.RetryWindow > 0
	retryRNG := env.NewLockedRand(cfg.Seed ^ 0x72657472796a6974)
	rej := make(map[string]int64)
	var rejMu sync.Mutex
	var seq atomic.Uint64

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
	// Canceling abandon tells servers the client gave up on every request
	// still in flight when the drain bound expires.
	abandon, abandonAll := context.WithCancel(context.Background())
	defer abandonAll()

	var wg sync.WaitGroup

	// Open-loop scheduler: exponential inter-arrivals, no back-pressure.
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0xdeadbeefcafebabe))
	scheduleAt := time.Now()
	started := scheduleAt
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
		from, to, shardID, err := plan.pick(rng, cfg.CrossShardPct)
		if err != nil {
			rejMu.Lock()
			rej["pick_error"]++
			rejMu.Unlock()
			completed.Add(1)
			continue
		}
		amount := pickAmount(rng, cfg.MinAmountCents, cfg.MaxAmountCents)
		id := seq.Add(1)
		idem := fmt.Sprintf("%d-%d", cfg.Seed, id)
		scheduledAt := scheduleAt
		target := send(shardID)

		histMu.Lock()
		inflight[id] = scheduledAt
		histMu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := &pb.TransferRequest{
				IdempotencyKey: idem,
				From:           from,
				To:             to,
				AmountCents:    amount,
			}
			var res *pb.TransferResult
			var err error
			if retrying {
				res, err = sendWithRetry(abandon, target, req, cfg.RetryWindow, AttemptDeadline(cfg), &retries, retryRNG)
			} else {
				reqCtx, cancel := context.WithTimeout(abandon, reqTimeout)
				defer cancel()
				res, err = target(reqCtx, req)
			}
			latMicros := time.Since(scheduledAt).Microseconds()
			if latMicros < 1 {
				latMicros = 1
			}
			// Every response is a latency sample, including rejections and
			// transport errors. Coordinated omission is already handled by
			// measuring from the scheduled send time.
			histMu.Lock()
			if cutoff {
				// Already counted as in flight at the drain cutoff.
				histMu.Unlock()
				return
			}
			delete(inflight, id)
			completed.Add(1)
			recordLatency(histAll, latMicros)
			ok := err == nil && res.Ok
			if ok {
				recordLatency(histOK, latMicros)
			}
			timeline = recordTimeline(timeline, started, latMicros, ok)
			histMu.Unlock()
			if err != nil {
				reason := "rpc_error"
				if retrying {
					reason = ReasonOutcomeUnknown
					unknown.Add(1)
				}
				rejMu.Lock()
				rej[reason]++
				rejMu.Unlock()
				return
			}
			if res.Duplicate {
				duplicates.Add(1)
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
	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()
	var bound <-chan time.Time
	if cfg.MaxDrain > 0 {
		t := time.NewTimer(cfg.MaxDrain)
		defer t.Stop()
		bound = t.C
	}
	saturated := false
	select {
	case <-drained:
	case <-bound:
		saturated = true
	}

	histMu.Lock()
	cutoff = true
	now := time.Now()
	inFlight := int64(len(inflight))
	for _, at := range inflight {
		recordLatency(histAll, max(now.Sub(at).Microseconds(), 1))
	}
	histMu.Unlock()
	drainSec := now.Sub(scheduleEnd).Seconds()
	if saturated {
		abandonAll()
	}

	windowSec := cfg.Duration.Seconds()
	if windowSec <= 0 {
		windowSec = 1
	}
	rejMu.Lock()
	rejCopy := make(map[string]int64, len(rej))
	for k, v := range rej {
		rejCopy[k] = v
	}
	rejMu.Unlock()
	st := Stats{
		Scheduled:          scheduled.Load(),
		Completed:          completed.Load(),
		OK:                 okCount.Load(),
		ThroughputOKPerSec: float64(okCount.Load()) / windowSec,
		DrainSeconds:       drainSec,
		Saturated:          saturated,
		InFlight:           inFlight,
		P50Micros:          percentile(histAll, &histMu, 50),
		P99Micros:          percentile(histAll, &histMu, 99),
		P999Micros:         percentile(histAll, &histMu, 99.9),
		OKP50Micros:        percentile(histOK, &histMu, 50),
		OKP99Micros:        percentile(histOK, &histMu, 99),
		OKP999Micros:       percentile(histOK, &histMu, 99.9),
		RejectionsByReason: rejCopy,
		Retries:            retries.Load(),
		DuplicatesDetected: duplicates.Load(),
		UnknownOutcomes:    unknown.Load(),
		LockConflicts:      rejCopy["lock_conflict"],
		StartedUnixNano:    started.UnixNano(),
		Timeline:           freezeTimeline(timeline),
	}
	if st.Scheduled > 0 {
		st.SuccessRate = float64(st.OK+rejCopy["insufficient_funds"]) / float64(st.Scheduled)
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

type timelineAcc struct {
	ok, completed int64
	hist          *hdr.Histogram
}

func recordTimeline(buckets []timelineAcc, started time.Time, latMicros int64, ok bool) []timelineAcc {
	idx := int(time.Since(started) / (100 * time.Millisecond))
	if idx < 0 {
		idx = 0
	}
	for len(buckets) <= idx {
		buckets = append(buckets, timelineAcc{hist: hdr.New(1, 60_000_000, 3)})
	}
	buckets[idx].completed++
	if ok {
		buckets[idx].ok++
	}
	recordLatency(buckets[idx].hist, latMicros)
	return buckets
}

func freezeTimeline(buckets []timelineAcc) []TimelineBucket {
	out := make([]TimelineBucket, len(buckets))
	for i, b := range buckets {
		p99 := int64(0)
		if b.hist != nil && b.hist.TotalCount() > 0 {
			p99 = b.hist.ValueAtPercentile(99)
		}
		out[i] = TimelineBucket{
			OffsetMs:  int64(i) * 100,
			OK:        b.ok,
			Completed: b.completed,
			P99Micros: p99,
		}
	}
	return out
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
	if cfg.NumShards <= 0 || len(cfg.ShardAddrs)%cfg.NumShards != 0 {
		return fmt.Errorf("loadgen: num-shards must match address count")
	}
	if (cfg.Mode == "" || cfg.Mode == ModeDirect) && cfg.NumShards != len(cfg.ShardAddrs) {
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
	if cfg.Mode == "" {
		cfg.Mode = ModeDirect
	}
	switch cfg.Mode {
	case ModeDirect:
	case ModeSequencer, Mode2PC:
		if len(cfg.Targets) == 0 {
			return fmt.Errorf("loadgen: mode %s requires target addresses", cfg.Mode)
		}
	default:
		return fmt.Errorf("loadgen: mode %q", cfg.Mode)
	}
	if cfg.CrossShardPct < 0 || cfg.CrossShardPct > 100 {
		return fmt.Errorf("loadgen: cross-shard-pct must be 0-100")
	}
	if cfg.CrossShardPct > 0 && cfg.NumShards < 2 {
		return fmt.Errorf("loadgen: cross-shard transfers need at least 2 shards")
	}
	switch cfg.HotPlacement {
	case "", "hashed", "shard0":
	default:
		return fmt.Errorf("loadgen: hot-placement %q", cfg.HotPlacement)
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
	switch cfg.HotPlacement {
	case "", shardmap.PlacementHashed, shardmap.PlacementShard0:
	default:
		return fmt.Errorf("loadgen: hot-placement %q (want %s or %s)", cfg.HotPlacement, shardmap.PlacementHashed, shardmap.PlacementShard0)
	}
	return nil
}

// RequestDeadline is the per-transfer RPC timeout when RequestTimeout is zero.
func RequestDeadline(cfg Config) time.Duration {
	if cfg.RequestTimeout > 0 {
		return cfg.RequestTimeout
	}
	switch cfg.Mode {
	case ModeSequencer:
		// Submit stays open until the payer shard reports; backlog can run
		// many minutes past the scheduling window under open-loop load.
		return 15 * time.Minute
	case Mode2PC:
		// Cross-shard 2PC cannot complete 600k transfers at 20k/s within
		// 30s, but a multi-minute deadline would pin one goroutine per
		// scheduled transfer. Two minutes is enough for saturated runs to
		// drain without rpc_error storms.
		return 2 * time.Minute
	default:
		return 30 * time.Second
	}
}

// AttemptDeadline is the per-attempt timeout when retrying.
func AttemptDeadline(cfg Config) time.Duration {
	if cfg.AttemptTimeout > 0 {
		return cfg.AttemptTimeout
	}
	return 2 * time.Second
}

const (
	retryBackoffStart = 50 * time.Millisecond
	retryBackoffMax   = 2 * time.Second
)

// sendWithRetry sends req until a shard answers or the retry window since the
// first attempt ends. Every attempt carries the same idempotency key, so an
// attempt whose reply was lost cannot apply twice. The sleep before attempt n
// is backoff * (0.5 + U[0,1)) with backoff doubling from 50ms up to 2s.
// ctx ends the whole send early, for example at the drain bound.
func sendWithRetry(ctx context.Context, target transferFunc, req *pb.TransferRequest, window, attempt time.Duration, retries *atomic.Int64, rng env.Rand) (*pb.TransferResult, error) {
	start := time.Now()
	backoff := retryBackoffStart
	for {
		actx, cancel := context.WithTimeout(ctx, attempt)
		res, err := target(actx, req)
		cancel()
		overloaded := err == nil && res != nil && res.GetReason() == "overloaded"
		if err == nil && !overloaded {
			return res, nil
		}
		if ctx.Err() != nil {
			return nil, err
		}
		// An overloaded sequencer is a retryable rejection. Sleep with jitter
		// before another attempt so a retry window does not spin.
		sleep := time.Duration(float64(backoff) * (0.5 + rng.Float64()))
		if time.Since(start)+sleep >= window {
			if overloaded {
				return res, nil
			}
			return nil, fmt.Errorf("retry window %s ended after %d ms: %w", window, time.Since(start).Milliseconds(), err)
		}
		timer := time.NewTimer(sleep)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, err
		}
		retries.Add(1)
		backoff = min(backoff*2, retryBackoffMax)
	}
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

type transferFunc func(context.Context, *pb.TransferRequest) (*pb.TransferResult, error)

func dialTargets(cfg Config) (func(shardID int) transferFunc, func(), error) {
	mode := cfg.Mode
	if mode == "" {
		mode = ModeDirect
	}
	switch mode {
	case ModeDirect:
		clients, cleanup, err := dialLedger(cfg.ShardAddrs, cfg.InjectDelay)
		if err != nil {
			return nil, nil, err
		}
		return func(shardID int) transferFunc {
			c := clients[shardID]
			return func(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
				return c.Transfer(ctx, req)
			}
		}, cleanup, nil
	case ModeSequencer:
		if len(cfg.Targets) == 0 {
			return nil, nil, fmt.Errorf("loadgen: sequencer mode needs --sequencer")
		}
		clients := make([]pb.SequencerClient, len(cfg.Targets))
		conns := make([]*grpc.ClientConn, len(cfg.Targets))
		byAddr := make(map[string]pb.SequencerClient, len(cfg.Targets))
		for i, addr := range cfg.Targets {
			conn, err := grpc.NewClient(addr, dialOpts(cfg.InjectDelay)...)
			if err != nil {
				closeConns(conns[:i])
				return nil, nil, err
			}
			conns[i] = conn
			clients[i] = pb.NewSequencerClient(conn)
			byAddr[addr] = clients[i]
		}
		var mu sync.Mutex
		cur := 0
		return func(int) transferFunc {
			return func(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
				mu.Lock()
				idx := cur
				mu.Unlock()
				res, err := clients[idx].Submit(ctx, req)
				if err == nil {
					return res, nil
				}
				if addr, ok := sequencerRedirect(err); ok {
					if c, found := byAddr[addr]; found {
						mu.Lock()
						for i, a := range cfg.Targets {
							if a == addr {
								cur = i
								break
							}
						}
						mu.Unlock()
						return c.Submit(ctx, req)
					}
				}
				// The next retry should try another replica. One attempt is
				// still one Submit, so a retry-window test keeps its counts.
				mu.Lock()
				cur = (idx + 1) % len(clients)
				mu.Unlock()
				return nil, err
			}
		}, func() { closeConns(conns) }, nil
	case Mode2PC:
		clients := make([]pb.CoordinatorClient, len(cfg.Targets))
		conns := make([]*grpc.ClientConn, len(cfg.Targets))
		for i, addr := range cfg.Targets {
			conn, err := grpc.NewClient(addr, dialOpts(cfg.InjectDelay)...)
			if err != nil {
				closeConns(conns[:i])
				return nil, nil, err
			}
			conns[i] = conn
			clients[i] = pb.NewCoordinatorClient(conn)
		}
		var next atomic.Uint64
		return func(int) transferFunc {
			// Each payment keeps its own coordinator. A retry after an RPC
			// error moves that payment to the next coordinator, so a killed
			// process does not pin every later attempt.
			idx := int(next.Add(1)-1) % len(clients)
			return func(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
				res, err := clients[idx].Transfer(ctx, req)
				if err != nil {
					idx = (idx + 1) % len(clients)
				}
				return res, err
			}
		}, func() { closeConns(conns) }, nil
	default:
		return nil, nil, fmt.Errorf("loadgen: mode %q", mode)
	}
}

func dialOpts(delay time.Duration) []grpc.DialOption {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	return append(opts, rpcdelay.DialOptions(delay)...)
}

func dialLedger(addrs []string, delay time.Duration) ([]pb.LedgerClient, func(), error) {
	out := make([]pb.LedgerClient, len(addrs))
	conns := make([]*grpc.ClientConn, len(addrs))
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, dialOpts(delay)...)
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
	shardOf := make(map[string]int, cfg.NumShards*cfg.AccountsPerShard)
	byShard := make([][]string, cfg.NumShards)
	for s, accts := range groups {
		byShard[s] = append([]string(nil), accts...)
		for _, id := range accts {
			shardOf[id] = s
		}
	}
	flat, err := shardmap.RankOrder(groups, cfg.HotPlacement, cfg.Seed)
	if err != nil {
		return nil, err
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

func (p *payerPlan) pick(rng *rand.Rand, crossPct int) (from, to string, shardID int, err error) {
	if p.zipf != nil {
		from = p.flat[p.zipf.Uint64()]
	} else {
		from = p.flat[rng.IntN(len(p.flat))]
	}
	shardID = p.shardOf[from]
	if crossPct > 0 && rng.IntN(100) < crossPct {
		other := rng.IntN(len(p.byShardAccounts) - 1)
		if other >= shardID {
			other++
		}
		peers := p.byShardAccounts[other]
		if len(peers) == 0 {
			return "", "", 0, fmt.Errorf("shard %d has no accounts", other)
		}
		return from, peers[rng.IntN(len(peers))], shardID, nil
	}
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
	fmt.Fprintf(&b, "duration=%s scheduled=%d completed=%d ok=%d throughput_ok_per_sec=%.2f drain_seconds=%.2f success_rate=%.4f lock_conflicts=%d\n",
		duration, st.Scheduled, st.Completed, st.OK, st.ThroughputOKPerSec, st.DrainSeconds, st.SuccessRate, st.LockConflicts)
	if st.Saturated {
		fmt.Fprintf(&b, "%s: %d requests still in flight at the drain cutoff\n", StatusSaturated, st.InFlight)
	}
	fmt.Fprintf(&b, "latency_all_micros p50=%d p99=%d p99.9=%d\n",
		st.P50Micros, st.P99Micros, st.P999Micros)
	fmt.Fprintf(&b, "latency_ok_micros p50=%d p99=%d p99.9=%d\n",
		st.OKP50Micros, st.OKP99Micros, st.OKP999Micros)
	if st.Retries > 0 || st.DuplicatesDetected > 0 || st.UnknownOutcomes > 0 {
		fmt.Fprintf(&b, "retries=%d duplicates_detected=%d unknown_outcomes=%d\n",
			st.Retries, st.DuplicatesDetected, st.UnknownOutcomes)
	}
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
