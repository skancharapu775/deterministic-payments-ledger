package check

import (
	"fmt"
)

// Check2PCI5 fails if a 2PC shard log applied the same idempotency key twice.
func Check2PCI5(logs [][]map[string]any) Invariant {
	inv := Invariant{ID: "I5"}
	seen := map[string]int{}
	var problems []string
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
			seen[key]++
			if seen[key] == 2 {
				problems = append(problems, fmt.Sprintf("key %q applied twice (shard %d)", key, shard))
			}
		}
	}
	if len(problems) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("%d committed keys, none applied twice", len(seen))
		return inv
	}
	inv.Detail = problems[0]
	return inv
}
