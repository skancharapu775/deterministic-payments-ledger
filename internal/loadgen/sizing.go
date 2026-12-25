package loadgen

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Sizing describes the load a hot account is expected to carry, so its
// starting balance can be set relative to that load.
type Sizing struct {
	// K is how many of the hottest accounts to size.
	K int
	// NumAccounts is the total account count (shards * accounts per shard).
	NumAccounts int
	PayerMode   string
	ZipfS       float64
	Rate        float64
	Duration    time.Duration
	// MeanAmountCents is the mean transfer amount.
	MeanAmountCents float64
	// Headroom multiplies the expected debits. 1.2 means the account can pay
	// out 20% more than expected over the run.
	Headroom float64
}

// PayerProbability is the chance that a transfer's payer is the account at the
// given rank (0 is the hottest). A uniform payer picks every account with
// probability 1/n. The Zipf payer is math/rand's Zipf with v=1 over n ranks:
//
//	P(rank) = (1+rank)^-s / sum_{k=1..n} k^-s
func PayerProbability(mode string, rank, n int, s float64) float64 {
	if n <= 0 || rank < 0 || rank >= n {
		return 0
	}
	if mode != PayerZipf {
		return 1 / float64(n)
	}
	var norm float64
	for k := 1; k <= n; k++ {
		norm += math.Pow(float64(k), -s)
	}
	return math.Pow(float64(1+rank), -s) / norm
}

// HotBalances returns the starting balance, in rank order, of each of the K
// hottest accounts:
//
//	start(rank) = ceil( headroom * rate * duration * P(rank) * meanAmount )
//
// that is, headroom times the cents the account is expected to pay out over
// the run. An account sized this way is solvent in aggregate, so a rejection
// of one of its payments under escrow comes from slicing the balance, not from
// the account running dry. Each balance is at least 1 cent.
func HotBalances(sz Sizing) ([]int64, error) {
	if sz.K < 0 || sz.K > sz.NumAccounts {
		return nil, fmt.Errorf("loadgen: hot accounts %d out of range 0..%d", sz.K, sz.NumAccounts)
	}
	if sz.Headroom <= 0 || sz.Rate <= 0 || sz.Duration <= 0 || sz.MeanAmountCents <= 0 {
		return nil, fmt.Errorf("loadgen: sizing needs positive headroom, rate, duration and mean amount")
	}
	if sz.PayerMode == PayerZipf && sz.ZipfS <= 1 {
		return nil, fmt.Errorf("loadgen: zipf s must be > 1")
	}
	out := make([]int64, sz.K)
	debits := sz.Rate * sz.Duration.Seconds() * sz.MeanAmountCents
	for r := range out {
		want := math.Ceil(sz.Headroom * debits * PayerProbability(sz.PayerMode, r, sz.NumAccounts, sz.ZipfS))
		out[r] = max(int64(want), 1)
	}
	return out, nil
}

// FormatCSV renders balances as a comma-separated list in rank order.
func FormatCSV(balances []int64) string {
	parts := make([]string, len(balances))
	for i, b := range balances {
		parts[i] = strconv.FormatInt(b, 10)
	}
	return strings.Join(parts, ",")
}

// FormatNamedCSV renders explicit account=cents pairs so shards and the checker
// receive the exact hot-account mapping alongside each starting balance.
func FormatNamedCSV(accounts []string, balances []int64) (string, error) {
	if len(accounts) != len(balances) {
		return "", fmt.Errorf("loadgen: %d hot accounts != %d balances", len(accounts), len(balances))
	}
	parts := make([]string, len(accounts))
	for i, acct := range accounts {
		parts[i] = acct + "=" + strconv.FormatInt(balances[i], 10)
	}
	return strings.Join(parts, ","), nil
}
