package check

import (
	"fmt"
	"sort"
	"strings"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// CheckI4 requires replica digests for the same shard and epoch to match.
func CheckI4(dumps []Dump, p Params) Invariant {
	return checkI4(dumps, p)
}

func checkI4(dumps []Dump, p Params) Invariant {
	inv := Invariant{ID: "I4"}
	if p.Replicas <= 1 {
		inv.Pass = true
		inv.Detail = "single replica"
		return inv
	}
	if p.NumShards <= 0 || len(dumps) != p.NumShards*p.Replicas {
		inv.Detail = fmt.Sprintf("need %d dumps for %d shards x %d replicas, got %d", p.NumShards*p.Replicas, p.NumShards, p.Replicas, len(dumps))
		return inv
	}
	var problems []string
	for shard := 0; shard < p.NumShards; shard++ {
		base := dumps[shard*p.Replicas]
		for r := 1; r < p.Replicas; r++ {
			got := dumps[shard*p.Replicas+r]
			if got.Digest != base.Digest || got.DigestEpoch != base.DigestEpoch {
				problems = append(problems, fmt.Sprintf("shard %d replica %d digest %s epoch %d != replica 0 %s epoch %d", shard, r, got.Digest, got.DigestEpoch, base.Digest, base.DigestEpoch))
			}
		}
	}
	if len(problems) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("%d shards, %d replicas, digests match", p.NumShards, p.Replicas)
		return inv
	}
	inv.Detail = strings.Join(problems, "; ")
	return inv
}

// checkI6 requires that each shard's logged apply terms never decrease.
func checkI6(dumps []Dump) Invariant {
	inv := Invariant{ID: "I6"}
	var problems []string
	logged := 0
	for i, d := range dumps {
		var prev uint64
		for _, rec := range d.TermLog {
			logged++
			if rec.GetTerm() < prev {
				problems = append(problems, fmt.Sprintf("shard %d epoch %d term %d after %d", i, rec.GetEpoch(), rec.GetTerm(), prev))
			}
			prev = rec.GetTerm()
		}
	}
	if len(problems) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("%d applied terms, none decreased", logged)
		return inv
	}
	inv.Detail = strings.Join(problems, "; ")
	return inv
}

// EscrowStats summarise what the epoch log did with escrow and retries.
type EscrowStats struct {
	Epochs     int `json:"epochs"`
	Promotes   int `json:"promotes"`
	Rebalances int `json:"rebalances"`
	Reads      int `json:"reads"`
	// Transfers counts transfer occurrences in the log, retries included.
	Transfers int `json:"transfers"`
	// Applied counts occurrences that were applied rather than answered from
	// the idempotency table.
	Applied int `json:"applied"`
	// Duplicates counts occurrences answered from the idempotency table.
	Duplicates int `json:"duplicates"`
	// Rejected counts applied transfers that were rejected.
	Rejected int `json:"rejected"`
	// SliceInsufficient counts rejections because one slice was too small.
	SliceInsufficient int `json:"slice_insufficient"`
	// FalseRejections counts slice_insufficient rejections that the same log
	// replayed with escrow off would have accepted.
	FalseRejections    int     `json:"false_rejections"`
	FalseRejectionRate float64 `json:"false_rejection_rate"`
}

// EvaluateDumps checks I1, I2 and the account count on full shard dumps:
// balances and escrow slices both count toward the total and the sign check.
// The expected total accounts for per-account starting balance overrides.
func EvaluateDumps(dumps []Dump, p Params) Report {
	balances := make([]map[string]int64, len(dumps))
	slices := make([]map[string]int64, len(dumps))
	for i, d := range dumps {
		balances[i] = d.Balances
		slices[i] = d.Slices
	}
	if p.NumShards <= 0 || p.AccountsPerShard <= 0 || p.StartingBalance < 0 {
		return evaluate(balances, slices, p.NumShards, p.AccountsPerShard, p.StartingBalance, 0, false)
	}
	expected := exec.ExpectedTotal(p.NumShards, p.AccountsPerShard, p.StartingBalance, p.Overrides)
	return evaluate(balances, slices, p.NumShards, p.AccountsPerShard, p.StartingBalance, expected, true)
}

// EvaluateSequencer is EvaluateDumps plus the two invariants that need the
// epoch log:
//
//	I3: replaying the log from the starting state reproduces every shard's
//	    balances, slices and idempotency table exactly.
//	I5: a key that was applied is answered as a duplicate, and applied nothing,
//	    whenever it recurs within the dedupe window; and no key is applied
//	    twice inside the window.
//
// It also replays the log with escrow off to count false rejections.
func EvaluateSequencer(dumps []Dump, epochs []*pb.Epoch, p Params) Report {
	rep := EvaluateDumps(dumps, p)
	add := func(inv Invariant) {
		rep.Invariants = append(rep.Invariants, inv)
		rep.Pass = rep.Pass && inv.Pass
	}
	replayed, err := ReplayLog(epochs, p, false)
	if err != nil {
		add(Invariant{ID: "I3", Detail: err.Error()})
		return rep
	}
	i3 := CompareState(replayed, dumps)
	if i3.Pass && len(epochs) > 0 {
		last := epochs[len(epochs)-1].GetNumber()
		for i, d := range dumps {
			if d.DigestEpoch != 0 && d.DigestEpoch != last {
				i3.Pass = false
				i3.Detail = fmt.Sprintf("shard %d digest_epoch %d, log ends at %d", i, d.DigestEpoch, last)
				break
			}
		}
	}
	add(i3)
	inv5, dups := checkI5(epochs, replayed, p)
	add(inv5)
	add(checkI6(dumps))
	if p.Replicas > 1 {
		add(checkI4(dumps, p))
	}

	stats := EscrowStats{
		Epochs:     replayed.Counts.Epochs,
		Promotes:   replayed.Counts.Promotes,
		Rebalances: replayed.Counts.Rebalances,
		Reads:      replayed.Counts.Reads,
		Transfers:  replayed.Counts.Transfers,
		Duplicates: dups,
	}
	plain, err := ReplayLog(epochs, p, true)
	if err != nil {
		add(Invariant{ID: "FALSE_REJECTIONS", Detail: err.Error()})
		return rep
	}
	for id, o := range replayed.Outcomes {
		if o.Duplicate {
			continue
		}
		stats.Applied++
		if o.OK {
			continue
		}
		stats.Rejected++
		if o.Reason != exec.ReasonSliceInsufficient {
			continue
		}
		stats.SliceInsufficient++
		// Money differs once the two runs diverge, so this is the count of
		// rejections the plain run would have accepted at that point in the
		// log, not a full counterfactual.
		if po := plain.Outcomes[id]; po.OK && !po.Duplicate {
			stats.FalseRejections++
		}
	}
	if stats.Applied > 0 {
		stats.FalseRejectionRate = float64(stats.FalseRejections) / float64(stats.Applied)
	}
	rep.Escrow = &stats
	return rep
}

// checkI5 scans the log on its own, with plain epoch arithmetic and no
// reference to the AppliedTable, and compares the result with what the
// replayed tables decided. It returns the invariant and the number of
// duplicates seen.
func checkI5(epochs []*pb.Epoch, r *Replayed, p Params) (Invariant, int) {
	window := p.DedupeEpochs
	dedupeWindow := p.DedupeWindow
	if dedupeWindow <= 0 {
		dedupeWindow = exec.DefaultDedupeWindow
	}
	useTime := false
	for _, ep := range epochs {
		if ep.GetClosedUnixNano() != 0 {
			useTime = true
			break
		}
	}
	lastApplied := make(map[string]int64)
	lastTime := make(map[string]int64)
	var problems []string
	var duplicates, retried int
	keyCount := make(map[string]int)
	for _, ep := range epochs {
		for i, op := range ep.GetPayments() {
			if op.GetKind() != pb.OpKind_OP_TRANSFER || op.GetIdempotencyKey() == "" {
				continue
			}
			key := op.GetIdempotencyKey()
			keyCount[key]++
			if keyCount[key] == 2 {
				retried++
			}
			at, seen := lastApplied[key]
			var wantDup bool
			if useTime {
				prev, ok := lastTime[key]
				wantDup = ok && ep.GetClosedUnixNano()-prev <= dedupeWindow.Nanoseconds()
			} else {
				wantDup = seen && ep.GetNumber()-at <= window
			}
			got := r.Outcomes[OpID{Epoch: ep.GetNumber(), Index: i}]
			switch {
			case wantDup && !got.Duplicate:
				if useTime {
					problems = append(problems, fmt.Sprintf("key %q applied in epoch %d and again in epoch %d, inside the %s window", key, at, ep.GetNumber(), dedupeWindow))
				} else {
					problems = append(problems, fmt.Sprintf("key %q applied in epoch %d and again in epoch %d, inside the %d-epoch window", key, at, ep.GetNumber(), window))
				}
			case !wantDup && got.Duplicate:
				if useTime {
					problems = append(problems, fmt.Sprintf("key %q in epoch %d answered as a duplicate but was not applied within %s", key, ep.GetNumber(), dedupeWindow))
				} else {
					problems = append(problems, fmt.Sprintf("key %q in epoch %d answered as a duplicate but was not applied within %d epochs", key, ep.GetNumber(), window))
				}
			}
			if got.Duplicate {
				duplicates++
			} else {
				lastApplied[key] = ep.GetNumber()
				lastTime[key] = ep.GetClosedUnixNano()
			}
		}
	}
	inv := Invariant{ID: "I5"}
	if len(problems) == 0 {
		inv.Pass = true
		if useTime {
			inv.Detail = fmt.Sprintf("%d keys seen again, %d duplicate occurrences, none applied twice within the %s window", retried, duplicates, dedupeWindow)
		} else {
			inv.Detail = fmt.Sprintf("%d keys seen again, %d duplicate occurrences, none applied twice within the %d-epoch window", retried, duplicates, window)
		}
		return inv, duplicates
	}
	sort.Strings(problems)
	shown := problems
	if len(shown) > 10 {
		shown = shown[:10]
	}
	inv.Detail = fmt.Sprintf("%d violations: %s", len(problems), strings.Join(shown, "; "))
	return inv, duplicates
}
