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

// Check2PCAtomic pairs every cross-shard debit with its credit by txn id.
// A committed record with an account is one side of a cross-shard transfer.
// Same-shard transfers write from and to on one record and are skipped.
func Check2PCAtomic(logs [][]map[string]any) Invariant {
	inv := Invariant{ID: "ATOMIC"}
	type sides struct {
		n   int
		key string
	}
	byTxn := map[string]*sides{}
	for _, recs := range logs {
		for _, rec := range recs {
			kind, _ := rec["kind"].(string)
			if kind != "committed" {
				continue
			}
			account, _ := rec["account"].(string)
			if account == "" {
				continue
			}
			txn, _ := rec["txn"].(string)
			if txn == "" {
				inv.Detail = "cross-shard commit missing txn id"
				return inv
			}
			s := byTxn[txn]
			if s == nil {
				s = &sides{}
				byTxn[txn] = s
			}
			s.n++
			if key, _ := rec["key"].(string); key != "" {
				if s.key == "" {
					s.key = key
				} else if s.key != key {
					inv.Detail = fmt.Sprintf("txn %s committed under keys %q and %q", txn, s.key, key)
					return inv
				}
			}
		}
	}
	paired := 0
	for txn, s := range byTxn {
		if s.n != 2 {
			inv.Detail = fmt.Sprintf("txn %s has %d cross-shard commit sides, want 2", txn, s.n)
			return inv
		}
		paired++
	}
	inv.Pass = true
	inv.Detail = fmt.Sprintf("%d cross-shard transactions paired debit with credit", paired)
	return inv
}
