// Package runrec records benchmark runs under bench/results/.
package runrec

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
)

const IndexFile = "index.csv"

// Git describes the working tree at run time.
type Git struct {
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
}

// Power is the host power source recorded for one benchmark run.
type Power struct {
	Source string `json:"source"`
	Start  string `json:"start,omitempty"`
	End    string `json:"end,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Machine describes the host that ran the benchmark.
type Machine struct {
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUModel  string `json:"cpu_model"`
	NumCPU    int    `json:"num_cpu"`
	GoVersion string `json:"go_version"`
}

// LoadConfig is the load generator configuration for reproducibility.
type LoadConfig struct {
	NumShards        int      `json:"num_shards"`
	AccountsPerShard int      `json:"accounts_per_shard"`
	StartingBalance  int64    `json:"starting_balance_cents"`
	Rate             float64  `json:"rate_per_sec"`
	DurationSec      float64  `json:"duration_sec"`
	Seed             uint64   `json:"seed"`
	PayerMode        string   `json:"payer_mode"`
	ZipfS            float64  `json:"zipf_s,omitempty"`
	HotPlacement     string   `json:"hot_placement,omitempty"`
	MinAmountCents   int64    `json:"min_amount_cents"`
	MaxAmountCents   int64    `json:"max_amount_cents"`
	ShardAddrs       []string `json:"shard_addrs"`
	Mode             string   `json:"mode,omitempty"`
	CrossShardPct    int      `json:"cross_shard_pct"`
	EpochMs          int      `json:"epoch_ms,omitempty"`
	InjectDelay      string   `json:"inject_delay,omitempty"`
	RequestTimeout   string   `json:"request_timeout,omitempty"`
	MaxDrain         string   `json:"max_drain,omitempty"`
	// Retry and dedupe settings. DedupeEpochs and DropReplyPct configure the
	// shards and sequencer; the load generator records them.
	RetryWindow    string  `json:"retry_window,omitempty"`
	AttemptTimeout string  `json:"attempt_timeout,omitempty"`
	DedupeEpochs   int64   `json:"dedupe_epochs,omitempty"`
	DropReplyPct   float64 `json:"drop_reply_pct,omitempty"`
	// Escrow settings. They configure the sequencer and shards; the load
	// generator records them. HotBalances is the sized starting balances of the
	// hot accounts, identical in every escrow mode of a comparison.
	Escrow               string  `json:"escrow,omitempty"`
	HotAccounts          int     `json:"hot_accounts,omitempty"`
	EscrowSlices         int     `json:"escrow_slices,omitempty"`
	RebalanceThreshold   float64 `json:"rebalance_threshold,omitempty"`
	RebalanceEveryEpochs int     `json:"rebalance_every_epochs,omitempty"`
	HotBalances          string  `json:"hot_balances,omitempty"`
	TwoPCPrepare         string  `json:"twopc_prepare,omitempty"`
	TwoPCPolicy          string  `json:"twopc_policy,omitempty"`
	Fsync                string  `json:"fsync,omitempty"`
	FsyncSimLatency      string  `json:"fsync_sim_latency,omitempty"`
	TwoPCEscrow          string  `json:"twopc_escrow,omitempty"`
	WaitMode             string  `json:"wait_mode,omitempty"`
	Protocol             string  `json:"protocol,omitempty"`
}

// Metrics are load-test outcomes.
// ThroughputOKPerSec is successful transfers per second within the scheduled
// duration window (not including drain). DrainSeconds is wall time after the
// scheduling window until all in-flight requests finished or timed out.
// P50/P99/P999 are latencies of every response (ok, rejected, rpc_error).
// OK percentiles cover successful transfers only.
// Status is "drained", "saturated: did not drain" when in-flight requests
// outlasted the max-drain bound, or "aborted: exceeded time cap" when the
// bench driver stopped the run at duration + max-drain + 120s. InFlight
// counts requests still outstanding at a drain or abort cutoff.
type Metrics struct {
	Status             string           `json:"status,omitempty"`
	InFlight           int64            `json:"in_flight"`
	ThroughputOKPerSec float64          `json:"throughput_ok_per_sec"`
	DrainSeconds       float64          `json:"drain_seconds"`
	P50Micros          int64            `json:"p50_micros"`
	P99Micros          int64            `json:"p99_micros"`
	P999Micros         int64            `json:"p999_micros"`
	OKP50Micros        int64            `json:"ok_p50_micros"`
	OKP99Micros        int64            `json:"ok_p99_micros"`
	OKP999Micros       int64            `json:"ok_p999_micros"`
	Scheduled          int64            `json:"scheduled"`
	Completed          int64            `json:"completed"`
	OK                 int64            `json:"ok"`
	SuccessRate        float64          `json:"success_rate"`
	LockConflicts      int64            `json:"lock_conflicts"`
	RejectionsByReason map[string]int64 `json:"rejections_by_reason"`
	// Retries are extra attempts with the same key; DuplicatesDetected are
	// responses the payer shard flagged as already applied; UnknownOutcomes
	// are payments whose retry window ended with no response.
	Retries            int64 `json:"retries,omitempty"`
	DuplicatesDetected int64 `json:"duplicates_detected,omitempty"`
	UnknownOutcomes    int64 `json:"unknown_outcomes,omitempty"`
	// CPUSeconds is each process's total CPU time over the run, by name
	// (shard0.., sequencer). It includes startup and the checker's dumps.
	CPUSeconds map[string]float64 `json:"cpu_seconds,omitempty"`
	// StartedUnixNano is the load generator's first scheduled instant.
	StartedUnixNano int64 `json:"started_unix_nano,omitempty"`
	// Timeline is completions per 100 ms from StartedUnixNano.
	Timeline []TimelineBucket `json:"timeline,omitempty"`
}

// TimelineBucket is one 100 ms slice of a run.
type TimelineBucket struct {
	OffsetMs  int64 `json:"offset_ms"`
	OK        int64 `json:"ok"`
	Completed int64 `json:"completed"`
	P99Micros int64 `json:"p99_micros"`
}

// Result is stored as bench/results/<timestamp>.json.
type Result struct {
	Timestamp string        `json:"timestamp"`
	Label     string        `json:"label"`
	Git       Git           `json:"git"`
	Machine   Machine       `json:"machine"`
	Power     Power         `json:"power"`
	Config    LoadConfig    `json:"config"`
	Metrics   Metrics       `json:"metrics"`
	Checker   *check.Report `json:"checker,omitempty"`
}

// NewTimestamp returns a UTC filename-safe stamp.
func NewTimestamp() string {
	return time.Now().UTC().Format("20060102T150405Z")
}

// ReadGit returns HEAD commit and whether the tree is dirty.
func ReadGit() Git {
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	commit := strings.TrimSpace(string(out))
	if err != nil {
		commit = "unknown"
	}
	st, _ := exec.Command("git", "status", "--porcelain").Output()
	dirty := len(strings.TrimSpace(string(st))) > 0
	return Git{Commit: commit, Dirty: dirty}
}

// ReadPower returns the current macOS power source from pmset.
// Source is "AC Power", "Battery Power", or "unknown".
func ReadPower() Power {
	out, err := exec.Command("pmset", "-g", "batt").Output()
	detail := strings.TrimSpace(string(out))
	if err != nil || detail == "" {
		return Power{Source: "unknown", Detail: detail}
	}
	source := "unknown"
	switch {
	case strings.Contains(detail, "AC Power"):
		source = "AC Power"
	case strings.Contains(detail, "Battery Power"):
		source = "Battery Power"
	}
	start := strings.TrimSpace(os.Getenv("BENCH_POWER_START"))
	return Power{Source: source, Start: start, End: source, Detail: detail}
}

// ReadMachine collects OS and Go version metadata.
func ReadMachine() Machine {
	cpu := readCPUModel()
	return Machine{
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		CPUModel:  cpu,
		NumCPU:    runtime.NumCPU(),
		GoVersion: runtime.Version(),
	}
}

func readCPUModel() string {
	switch runtime.GOOS {
	case "darwin":
		out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output()
		if err == nil {
			return strings.TrimSpace(string(out))
		}
	case "linux":
		b, err := os.ReadFile("/proc/cpuinfo")
		if err == nil {
			for _, line := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(line, "model name") {
					if i := strings.Index(line, ":"); i >= 0 {
						return strings.TrimSpace(line[i+1:])
					}
				}
			}
		}
	}
	return "unknown"
}

// WriteJSON writes r to dir/<timestamp>.json without overwriting.
func WriteJSON(dir, timestamp string, r Result) (string, error) {
	if timestamp == "" {
		timestamp = NewTimestamp()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, timestamp+".json")
	if _, err := os.Stat(path); err == nil {
		return "", fmt.Errorf("runrec: refuse to overwrite %s", path)
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	b = append(b, '\n')
	if err := os.WriteFile(path, b, 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// AttachCPU records per-process CPU seconds in an existing result file.
func AttachCPU(resultPath string, cpu map[string]float64) error {
	b, err := os.ReadFile(resultPath)
	if err != nil {
		return err
	}
	var r Result
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	r.Metrics.CPUSeconds = cpu
	b, err = json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(resultPath, append(b, '\n'), 0o644)
}

// AttachChecker merges a checker report into an existing result file and
// appends one line to index.csv.
func AttachChecker(resultPath string, rep check.Report) error {
	b, err := os.ReadFile(resultPath)
	if err != nil {
		return err
	}
	var r Result
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	r.Checker = &rep
	b, err = json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if err := os.WriteFile(resultPath, b, 0o644); err != nil {
		return err
	}
	return appendIndex(filepath.Dir(resultPath), r)
}

var indexHeader = []string{
	"timestamp", "commit", "label", "shards", "rate", "skew",
	"throughput", "drain_seconds", "p50_micros", "p99_micros", "p999_micros", "checker",
	"mode", "cross_shard_pct", "epoch_ms", "inject_delay",
	"status", "in_flight",
	"escrow", "hot_accounts", "retries", "duplicates", "unknown",
	"false_rejection_rate", "rebalances_per_sec", "hot_placement",
	"twopc_prepare", "twopc_policy", "fsync", "twopc_escrow",
	"wait_mode", "power_source", "fsync_sim_latency",
}

func appendIndex(dir string, r Result) error {
	path := filepath.Join(dir, IndexFile)
	if err := ensureIndexHeader(path); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write(indexRow(r))
	w.Flush()
	return w.Error()
}

func ensureIndexHeader(path string) error {
	st, err := os.Stat(path)
	if err != nil || st.Size() == 0 {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		w := csv.NewWriter(f)
		_ = w.Write(indexHeader)
		w.Flush()
		cerr := f.Close()
		if err := w.Error(); err != nil {
			return err
		}
		return cerr
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	rows, err := csv.NewReader(f).ReadAll()
	_ = f.Close()
	if err != nil {
		return err
	}
	if len(rows) > 0 && len(rows[0]) == len(indexHeader) && rows[0][len(rows[0])-1] == indexHeader[len(indexHeader)-1] {
		return nil
	}
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(out)
	_ = w.Write(indexHeader)
	for i, row := range rows {
		if i == 0 {
			continue
		}
		for len(row) < len(indexHeader) {
			row = append(row, "")
		}
		_ = w.Write(row)
	}
	w.Flush()
	cerr := out.Close()
	if err := w.Error(); err != nil {
		return err
	}
	return cerr
}

func indexRow(r Result) []string {
	skew := r.Config.PayerMode
	if skew == "zipf" {
		skew = fmt.Sprintf("zipf:%g", r.Config.ZipfS)
	}
	checker := "FAIL"
	if r.Checker != nil && r.Checker.Pass {
		checker = "PASS"
	}
	mode := r.Config.Mode
	if mode == "" {
		mode = "direct"
	}
	return []string{
		r.Timestamp,
		r.Git.Commit,
		r.Label,
		fmt.Sprintf("%d", r.Config.NumShards),
		fmt.Sprintf("%g", r.Config.Rate),
		skew,
		fmt.Sprintf("%.4f", r.Metrics.ThroughputOKPerSec),
		fmt.Sprintf("%.2f", r.Metrics.DrainSeconds),
		fmt.Sprintf("%d", r.Metrics.P50Micros),
		fmt.Sprintf("%d", r.Metrics.P99Micros),
		fmt.Sprintf("%d", r.Metrics.P999Micros),
		checker,
		mode,
		fmt.Sprintf("%d", r.Config.CrossShardPct),
		fmt.Sprintf("%d", r.Config.EpochMs),
		r.Config.InjectDelay,
		r.Metrics.Status,
		fmt.Sprintf("%d", r.Metrics.InFlight),
		escrowMode(r),
		fmt.Sprintf("%d", r.Config.HotAccounts),
		fmt.Sprintf("%d", r.Metrics.Retries),
		fmt.Sprintf("%d", r.Metrics.DuplicatesDetected),
		fmt.Sprintf("%d", r.Metrics.UnknownOutcomes),
		falseRejectionRate(r),
		rebalancesPerSec(r),
		r.Config.HotPlacement,
		r.Config.TwoPCPrepare,
		r.Config.TwoPCPolicy,
		r.Config.Fsync,
		r.Config.TwoPCEscrow,
		r.Config.WaitMode,
		r.Power.Source,
		r.Config.FsyncSimLatency,
	}
}

func escrowMode(r Result) string {
	if r.Config.Escrow == "" {
		return "off"
	}
	return r.Config.Escrow
}

// falseRejectionRate and rebalancesPerSec come from the checker's replay of
// the epoch log; they are empty for runs the checker could not replay.
func falseRejectionRate(r Result) string {
	if r.Checker == nil || r.Checker.Escrow == nil {
		return ""
	}
	return fmt.Sprintf("%.6f", r.Checker.Escrow.FalseRejectionRate)
}

func rebalancesPerSec(r Result) string {
	if r.Checker == nil || r.Checker.Escrow == nil || r.Config.DurationSec <= 0 {
		return ""
	}
	return fmt.Sprintf("%.2f", float64(r.Checker.Escrow.Rebalances)/r.Config.DurationSec)
}
