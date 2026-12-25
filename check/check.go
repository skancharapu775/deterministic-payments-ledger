// Package check verifies ledger invariants from shard dumps.
//
//	I1: no balance is below zero.
//	I2: total cents across shards equals numShards * accountsPerShard * startingBalance.
//	ACCOUNTS: the dumped account count equals numShards * accountsPerShard,
//	and no account ID appears on two shards.
//	I3 (sequencer mode): replaying the epoch log reproduces the dumped
//	balances, escrow slices and idempotency tables.
//	I5 (sequencer mode): an idempotency key applies once within the dedupe
//	window; a retry inside it is answered as a duplicate and changes nothing.
//
// Escrow slices count toward I1 and I2: a hot account's money is the sum of
// its slices, wherever they sit.
package check

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Invariant is one named check and the detail printed with it.
type Invariant struct {
	ID     string `json:"id"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// Report is the full checker result. It is embedded in run summaries.
type Report struct {
	Pass               bool        `json:"pass"`
	Invariants         []Invariant `json:"invariants"`
	ExpectedTotalCents int64       `json:"expected_total_cents"`
	ActualTotalCents   int64       `json:"actual_total_cents"`
	Accounts           int         `json:"accounts"`
	Negatives          []string    `json:"negatives,omitempty"`
	// Escrow is set by EvaluateSequencer.
	Escrow *EscrowStats `json:"escrow,omitempty"`
}

type negative struct {
	id  string
	bal int64
}

// Evaluate checks I1 and I2 against the balances returned by every shard.
// states[i] is shard i's account -> cents map. Account identity is not
// re-checked here; conservation and non-negativity are.
func Evaluate(states []map[string]int64, numShards, accountsPerShard int, startingBalance int64) Report {
	expected, ok := expectedTotal(numShards, accountsPerShard, startingBalance)
	return evaluate(states, nil, numShards, accountsPerShard, startingBalance, expected, ok)
}

// evaluate is Evaluate with the expected total supplied and with each shard's
// escrow slices counted alongside its balances. A slice is part of an account
// that also has an entry in states, so slices add to the total and the sign
// check but not to the account count.
func evaluate(states, slices []map[string]int64, numShards, accountsPerShard int, startingBalance int64, expected int64, expectedOK bool) Report {
	var actual int64
	var accounts int
	var negatives []negative
	seen := make(map[string]int)
	var duplicates []string
	for shard, st := range states {
		for id, bal := range st {
			accounts++
			actual += bal
			if prev, ok := seen[id]; ok {
				duplicates = append(duplicates, fmt.Sprintf("%s on shards %d and %d", id, prev, shard))
			} else {
				seen[id] = shard
			}
			if bal < 0 {
				negatives = append(negatives, negative{id: id, bal: bal})
			}
		}
	}
	for shard, sl := range slices {
		for id, bal := range sl {
			actual += bal
			if bal < 0 {
				negatives = append(negatives, negative{id: fmt.Sprintf("%s@%d", id, shard), bal: bal})
			}
		}
	}
	sort.Strings(duplicates)
	sort.Slice(negatives, func(i, j int) bool {
		if negatives[i].id != negatives[j].id {
			return negatives[i].id < negatives[j].id
		}
		return negatives[i].bal < negatives[j].bal
	})

	i1 := Invariant{ID: "I1", Pass: len(negatives) == 0}
	if i1.Pass {
		i1.Detail = fmt.Sprintf("all %d balances >= 0", accounts+countSlices(slices))
	} else {
		i1.Detail = formatNegatives(negatives)
	}

	i2 := Invariant{ID: "I2"}
	switch {
	case !expectedOK:
		i2.Detail = fmt.Sprintf("cannot compute expected total from shards=%d accounts-per-shard=%d starting=%d", numShards, accountsPerShard, startingBalance)
	case actual != expected:
		i2.Detail = fmt.Sprintf("total %d cents, expected %d, delta %d", actual, expected, actual-expected)
	default:
		i2.Pass = true
		i2.Detail = fmt.Sprintf("total %d cents", actual)
	}

	wantAccounts := numShards * accountsPerShard
	acct := Invariant{ID: "ACCOUNTS"}
	switch {
	case numShards <= 0 || accountsPerShard <= 0:
		acct.Detail = fmt.Sprintf("cannot compute expected account count from shards=%d accounts-per-shard=%d", numShards, accountsPerShard)
	case len(duplicates) > 0:
		acct.Detail = fmt.Sprintf("%d duplicate account ids: %s", len(duplicates), strings.Join(duplicates, ", "))
	case accounts != wantAccounts:
		acct.Detail = fmt.Sprintf("account count %d, expected %d", accounts, wantAccounts)
	default:
		acct.Pass = true
		acct.Detail = fmt.Sprintf("%d accounts", accounts)
	}

	rep := Report{
		Pass:               i1.Pass && i2.Pass && acct.Pass,
		Invariants:         []Invariant{i1, i2, acct},
		ExpectedTotalCents: expected,
		ActualTotalCents:   actual,
		Accounts:           accounts,
	}
	if !expectedOK {
		rep.ExpectedTotalCents = 0
	}
	const maxListed = 20
	for i := 0; i < len(negatives) && i < maxListed; i++ {
		rep.Negatives = append(rep.Negatives, fmt.Sprintf("%s=%d", negatives[i].id, negatives[i].bal))
	}
	return rep
}

func countSlices(slices []map[string]int64) int {
	n := 0
	for _, sl := range slices {
		n += len(sl)
	}
	return n
}

func expectedTotal(numShards, accountsPerShard int, starting int64) (int64, bool) {
	if numShards <= 0 || accountsPerShard <= 0 || starting < 0 {
		return 0, false
	}
	ns := int64(numShards)
	per := int64(accountsPerShard)
	if per != 0 && ns > math.MaxInt64/per {
		return 0, false
	}
	accounts := ns * per
	if starting != 0 && accounts > math.MaxInt64/starting {
		return 0, false
	}
	return accounts * starting, true
}

func formatNegatives(ns []negative) string {
	const maxShow = 20
	shown := len(ns)
	if shown > maxShow {
		shown = maxShow
	}
	parts := make([]string, shown)
	for i := 0; i < shown; i++ {
		parts[i] = fmt.Sprintf("%s=%d", ns[i].id, ns[i].bal)
	}
	msg := fmt.Sprintf("%d balances below zero: %s", len(ns), strings.Join(parts, ", "))
	if len(ns) > maxShow {
		msg += fmt.Sprintf(", and %d more", len(ns)-maxShow)
	}
	return msg
}
