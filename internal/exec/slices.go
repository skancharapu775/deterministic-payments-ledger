package exec

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// The functions below are the pure steps behind escrow. A hot account is
// split into slices, one per slice shard. The owner's slice stays in
// State.Balances; every other shard's slice lives in State.Slices. Like Debit
// and Credit, these steps read no clock and draw no randomness.

// sliceOf returns the container holding this state's slice of account.
func sliceOf(state *State, account string) (m map[string]int64, ok bool) {
	if _, ok := state.Balances[account]; ok {
		return state.Balances, true
	}
	if _, ok := state.Slices[account]; ok {
		return state.Slices, true
	}
	return nil, false
}

// SliceBalance returns this state's slice of account.
func SliceBalance(state *State, account string) (int64, bool) {
	m, ok := sliceOf(state, account)
	if !ok {
		return 0, false
	}
	return m[account], true
}

// DebitSlice subtracts amountCents from this state's slice of account. It
// fails with slice_insufficient when the slice alone cannot cover the debit.
func DebitSlice(state *State, account string, amountCents int64) Result {
	if amountCents <= 0 {
		return Result{OK: false, Reason: ReasonInvalidAmount}
	}
	m, ok := sliceOf(state, account)
	if !ok {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	if m[account] < amountCents {
		return Result{OK: false, Reason: ReasonSliceInsufficient}
	}
	m[account] -= amountCents
	return Result{OK: true}
}

// CreditSlice adds amountCents to this state's slice of account.
func CreditSlice(state *State, account string, amountCents int64) Result {
	if amountCents <= 0 {
		return Result{OK: false, Reason: ReasonInvalidAmount}
	}
	m, ok := sliceOf(state, account)
	if !ok {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	if m[account] > math.MaxInt64-amountCents {
		return Result{OK: false, Reason: ReasonOverflow}
	}
	m[account] += amountCents
	return Result{OK: true}
}

// SplitEqual divides balance into slices equal parts. The remainder stays
// with the owner: home >= each, and home + (slices-1)*each == balance.
func SplitEqual(balance int64, slices int) (home, each int64) {
	if slices <= 1 {
		return balance, 0
	}
	each = balance / int64(slices)
	return balance - each*int64(slices-1), each
}

// PromoteOwner splits the owner's balance of account into slices equal parts,
// keeps the owner's part in Balances, and returns the amount every other
// slice receives.
func PromoteOwner(state *State, account string, slices int) (each int64, res Result) {
	bal, ok := state.Balances[account]
	if !ok {
		return 0, Result{OK: false, Reason: ReasonWrongShard}
	}
	home, each := SplitEqual(bal, slices)
	state.Balances[account] = home
	return each, Result{OK: true}
}

// InstallSlice sets this state's slice of account. A non-owner shard calls it
// when the owner's slice amount arrives.
func InstallSlice(state *State, account string, amountCents int64) {
	if state.Slices == nil {
		state.Slices = make(map[string]int64)
	}
	state.Slices[account] = amountCents
}

// RebalanceTake removes floor(slice/divisor) from this state's slice of
// account and returns it. A divisor below 1 is treated as 1.
func RebalanceTake(state *State, account string, divisor int) int64 {
	m, ok := sliceOf(state, account)
	if !ok {
		return 0
	}
	if divisor < 1 {
		divisor = 1
	}
	amt := m[account] / int64(divisor)
	m[account] -= amt
	return amt
}

// RebalanceGive adds amountCents (which may be zero) to this state's slice of
// account.
func RebalanceGive(state *State, account string, amountCents int64) Result {
	if amountCents == 0 {
		return Result{OK: true}
	}
	return CreditSlice(state, account, amountCents)
}

// ParseHotBalances maps a comma-separated list of starting balances onto the
// hottest accounts in rank order. An empty string means no overrides.
func ParseHotBalances(numShards, accountsPerShard int, csv string) (map[string]int64, error) {
	csv = strings.TrimSpace(csv)
	if csv == "" {
		return nil, nil
	}
	parts := strings.Split(csv, ",")
	hot, err := shardmap.Hottest(numShards, accountsPerShard, len(parts))
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(parts))
	for i, p := range parts {
		v, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("exec: hot balance %q: want a non-negative integer", p)
		}
		out[hot[i]] = v
	}
	return out, nil
}

// ExpectedTotal is the total cents a ledger seeded with SeedWith holds.
func ExpectedTotal(numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64) int64 {
	total := int64(numShards) * int64(accountsPerShard) * startingBalance
	for _, v := range overrides {
		total += v - startingBalance
	}
	return total
}
