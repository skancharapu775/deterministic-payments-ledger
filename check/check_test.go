package check

import "testing"

func TestEvaluatePass(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10, "acct-b": 0},
		{"acct-c": 15, "acct-d": 15},
	}
	rep := Evaluate(states, 2, 2, 10)
	if !rep.Pass {
		t.Fatalf("report = %+v", rep)
	}
	if rep.Invariants[0].ID != "I1" || !rep.Invariants[0].Pass {
		t.Fatalf("I1 = %+v", rep.Invariants[0])
	}
	if rep.Invariants[1].ID != "I2" || !rep.Invariants[1].Pass {
		t.Fatalf("I2 = %+v", rep.Invariants[1])
	}
	if len(rep.Invariants) < 3 || rep.Invariants[2].ID != "ACCOUNTS" || !rep.Invariants[2].Pass {
		t.Fatalf("ACCOUNTS = %+v", rep.Invariants)
	}
	if rep.ActualTotalCents != 40 || rep.ExpectedTotalCents != 40 {
		t.Fatalf("totals actual=%d expected=%d", rep.ActualTotalCents, rep.ExpectedTotalCents)
	}
	if rep.Invariants[0].Detail != "all 4 balances >= 0" {
		t.Fatalf("I1 detail = %q", rep.Invariants[0].Detail)
	}
	if rep.Invariants[1].Detail != "total 40 cents" {
		t.Fatalf("I2 detail = %q", rep.Invariants[1].Detail)
	}
}

func TestEvaluatePassMatchesSupply(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10, "acct-b": 10},
		{"acct-c": 10, "acct-d": 10},
	}
	rep := Evaluate(states, 2, 2, 10)
	if !rep.Pass {
		t.Fatalf("report = %+v", rep)
	}
	if rep.ActualTotalCents != 40 || rep.Accounts != 4 {
		t.Fatalf("report = %+v", rep)
	}
}

func TestEvaluateNegativeBalance(t *testing.T) {
	states := []map[string]int64{
		{"acct-b": -5, "acct-a": -1},
		{"acct-c": 36},
	}
	rep := Evaluate(states, 1, 3, 10)
	if rep.Pass {
		t.Fatal("expected failure")
	}
	if rep.Invariants[0].Pass {
		t.Fatalf("I1 passed: %+v", rep.Invariants[0])
	}
	if rep.Invariants[1].Pass != true {
		t.Fatalf("I2 = %+v", rep.Invariants[1])
	}
	if rep.Invariants[0].Detail != "2 balances below zero: acct-a=-1, acct-b=-5" {
		t.Fatalf("detail = %q", rep.Invariants[0].Detail)
	}
	if len(rep.Negatives) != 2 || rep.Negatives[0] != "acct-a=-1" {
		t.Fatalf("negatives = %v", rep.Negatives)
	}
}

func TestEvaluateTotalDrift(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10, "acct-b": 9},
	}
	rep := Evaluate(states, 1, 2, 10)
	if rep.Pass || !rep.Invariants[0].Pass || rep.Invariants[1].Pass {
		t.Fatalf("report = %+v", rep)
	}
	if rep.Invariants[1].Detail != "total 19 cents, expected 20, delta -1" {
		t.Fatalf("detail = %q", rep.Invariants[1].Detail)
	}
}

func TestEvaluateBothFail(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": -2},
	}
	rep := Evaluate(states, 1, 1, 10)
	if rep.Invariants[0].Pass || rep.Invariants[1].Pass || rep.Pass {
		t.Fatalf("report = %+v", rep)
	}
}

func TestEvaluateZeroBalanceAllowed(t *testing.T) {
	states := []map[string]int64{{"acct-a": 0, "acct-b": 0}}
	rep := Evaluate(states, 1, 2, 0)
	if !rep.Pass {
		t.Fatalf("report = %+v", rep)
	}
}

func TestEvaluateMissingAccount(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10},
		{"acct-c": 10, "acct-d": 10},
	}
	rep := Evaluate(states, 2, 2, 10)
	if rep.Pass {
		t.Fatal("expected failure for missing account")
	}
	if rep.Invariants[2].Pass || rep.Invariants[2].Detail != "account count 3, expected 4" {
		t.Fatalf("ACCOUNTS = %+v", rep.Invariants[2])
	}
}

func TestEvaluateExtraAccount(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10, "acct-b": 10, "acct-x": 0},
		{"acct-c": 10, "acct-d": 10},
	}
	rep := Evaluate(states, 2, 2, 10)
	if rep.Pass || rep.Invariants[2].Pass {
		t.Fatalf("expected extra account to fail: %+v", rep)
	}
	if rep.Invariants[2].Detail != "account count 5, expected 4" {
		t.Fatalf("detail = %q", rep.Invariants[2].Detail)
	}
}

func TestEvaluateDuplicateAccount(t *testing.T) {
	states := []map[string]int64{
		{"acct-a": 10, "acct-b": 10},
		{"acct-a": 10, "acct-d": 10},
	}
	rep := Evaluate(states, 2, 2, 10)
	if rep.Pass || rep.Invariants[2].Pass {
		t.Fatalf("expected duplicate to fail: %+v", rep)
	}
}
