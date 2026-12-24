package check

import (
	"fmt"
	"sort"
	"strings"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Replay applies epochs on one reference ledger using the same debit and
// credit steps the shards use. A failed debit skips the credit.
func Replay(epochs []*pb.Epoch, numShards, accountsPerShard int, startingBalance int64) (map[string]int64, error) {
	groups, err := shardmap.Accounts(numShards, accountsPerShard)
	if err != nil {
		return nil, err
	}
	bals := make(map[string]int64, numShards*accountsPerShard)
	for _, ids := range groups {
		for _, id := range ids {
			bals[id] = startingBalance
		}
	}
	st := &exec.State{Balances: bals}
	for _, ep := range epochs {
		for _, p := range ep.GetPayments() {
			res := exec.Debit(st, p.GetFrom(), p.GetAmountCents())
			if !res.OK {
				continue
			}
			if credit := exec.Credit(st, p.GetTo(), p.GetAmountCents()); !credit.OK {
				return nil, fmt.Errorf("replay epoch %d: credit %s: %s", ep.GetNumber(), p.GetTo(), credit.Reason)
			}
		}
	}
	return bals, nil
}

// CompareI3 checks that replayed balances match the merged shard dump.
func CompareI3(replayed, dumped map[string]int64) Invariant {
	var diffs []string
	seen := make(map[string]struct{}, len(replayed))
	for id, want := range replayed {
		seen[id] = struct{}{}
		got, ok := dumped[id]
		if !ok {
			diffs = append(diffs, fmt.Sprintf("%s missing from dump, replay %d", id, want))
			continue
		}
		if got != want {
			diffs = append(diffs, fmt.Sprintf("%s dump %d replay %d", id, got, want))
		}
	}
	for id, got := range dumped {
		if _, ok := seen[id]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s in dump but not in replay, balance %d", id, got))
		}
	}
	sort.Strings(diffs)
	inv := Invariant{ID: "I3"}
	if len(diffs) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("replay matches dump for %d accounts", len(replayed))
		return inv
	}
	shown := diffs
	if len(shown) > 20 {
		shown = shown[:20]
	}
	inv.Detail = fmt.Sprintf("%d differences: %s", len(diffs), strings.Join(shown, "; "))
	if len(diffs) > 20 {
		inv.Detail += fmt.Sprintf(", and %d more", len(diffs)-20)
	}
	return inv
}

// MergeDumps combines per-shard dumps into one account map.
func MergeDumps(states []map[string]int64) map[string]int64 {
	out := make(map[string]int64)
	for _, st := range states {
		for id, bal := range st {
			out[id] = bal
		}
	}
	return out
}
