package check

import (
	"fmt"
)

// Check2PCI5 fails if a 2PC shard log applied the same idempotency key twice.
func Check2PCI5(logs [][]map[string]any) Invariant {
	inv := Invariant{ID: "I5"}
	seen := map[string]int{}
	var problems []string
	unique := 0
	for shard, recs := range logs {
		for _, rec := range recs {
			kind, _ := rec["kind"].(string)
			if kind != "committed" {
				continue
			}
			key, _ := rec["key"].(string)
			if key == "" {
				key, _ = rec["txn"].(string)
			}
			if key == "" {
				continue
			}
			// A cross-shard commit writes the same client key on the payer
			// and the payee. I5 is per shard: one apply on each participant.
			id := fmt.Sprintf("%d:%s", shard, key)
			if seen[id] == 0 {
				unique++
			}
			seen[id]++
			if seen[id] == 2 {
				problems = append(problems, fmt.Sprintf("key %q applied twice (shard %d)", key, shard))
			}
		}
	}
	if len(problems) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("%d committed keys, none applied twice", unique)
		return inv
	}
	inv.Detail = problems[0]
	return inv
}
