package exec

import (
	"math"
	"testing"
)

func TestDebitSuccess(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100}}
	res := Debit(st, "alice", 40)
	if !res.OK || st.Balances["alice"] != 60 {
		t.Fatalf("res=%+v bal=%d", res, st.Balances["alice"])
	}
}

func TestDebitInsufficientAndMissing(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 10}}
	if res := Debit(st, "alice", 11); res.OK || res.Reason != ReasonInsufficientFunds {
		t.Fatalf("insufficient = %+v", res)
	}
	if st.Balances["alice"] != 10 {
		t.Fatal("insufficient debit changed balance")
	}
	if res := Debit(st, "bob", 1); res.OK || res.Reason != ReasonWrongShard {
		t.Fatalf("missing = %+v", res)
	}
	if res := Debit(st, "alice", 0); res.OK || res.Reason != ReasonInvalidAmount {
		t.Fatalf("zero = %+v", res)
	}
}

func TestDebitExactBalance(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 10}}
	if res := Debit(st, "alice", 10); !res.OK || st.Balances["alice"] != 0 {
		t.Fatalf("res=%+v bal=%d", res, st.Balances["alice"])
	}
}

func TestCreditSuccessAndOverflow(t *testing.T) {
	st := &State{Balances: map[string]int64{"bob": 5}}
	if res := Credit(st, "bob", 7); !res.OK || st.Balances["bob"] != 12 {
		t.Fatalf("credit = %+v bal=%d", res, st.Balances["bob"])
	}
	st.Balances["bob"] = math.MaxInt64 - 1
	if res := Credit(st, "bob", 2); res.OK || res.Reason != ReasonOverflow {
		t.Fatalf("overflow = %+v", res)
	}
	if st.Balances["bob"] != math.MaxInt64-1 {
		t.Fatal("overflow credit changed balance")
	}
	if res := Credit(st, "carol", 1); res.OK || res.Reason != ReasonWrongShard {
		t.Fatalf("missing = %+v", res)
	}
}

func TestDebitThenCreditMatchesTransfer(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 50, "bob": 5}}
	if res := Debit(st, "alice", 20); !res.OK {
		t.Fatal(res)
	}
	if res := Credit(st, "bob", 20); !res.OK {
		t.Fatal(res)
	}
	if st.Balances["alice"] != 30 || st.Balances["bob"] != 25 {
		t.Fatalf("balances = %v", st.Balances)
	}
}
