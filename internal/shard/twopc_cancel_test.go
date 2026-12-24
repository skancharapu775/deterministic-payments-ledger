package shard

import (
	"context"
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
)

func newTwopcState(t *testing.T) (*twopcState, string) {
	t.Helper()
	st, err := exec.Seed(0, 1, 4, 100)
	if err != nil {
		t.Fatal(err)
	}
	var acct string
	for id := range st.Balances {
		if acct == "" || id < acct {
			acct = id
		}
	}
	return &twopcState{
		state:     st,
		locks:     exec.NewLocks(),
		preps:     make(map[string]prepared),
		committed: make(map[string]struct{}),
		aborted:   make(map[string]struct{}),
	}, acct
}

func run(ex *twopcState, op twopcOp) chan exec.Result {
	reply := make(chan exec.Result, 1)
	op.reply = reply
	ex.handle(op)
	return reply
}

func TestAbortOfUnpreparedTxnDoesNotQueueBehindLock(t *testing.T) {
	ex, acct := newTwopcState(t)
	if res := <-run(ex, twopcOp{kind: twopcPrepare, txn: "holder", account: acct, amount: 10, debit: true}); !res.OK {
		t.Fatalf("holder prepare = %+v", res)
	}
	reply := run(ex, twopcOp{kind: twopcAbort, txn: "late", account: acct})
	select {
	case res := <-reply:
		if !res.OK {
			t.Fatalf("abort = %+v", res)
		}
	default:
		t.Fatal("abort of a txn holding nothing waited behind another txn's lock")
	}

	// The late Prepare for the aborted txn must not take the lock once it
	// is free.
	parked := run(ex, twopcOp{kind: twopcPrepare, txn: "late", account: acct, amount: 10, debit: true})
	<-run(ex, twopcOp{kind: twopcAbort, txn: "holder", account: acct})
	res := <-parked
	if res.OK || res.Reason != ReasonAborted {
		t.Fatalf("late prepare = %+v, want rejection %q", res, ReasonAborted)
	}
	if holder, held := ex.locks.Holder(acct); held {
		t.Fatalf("account still locked by %q", holder)
	}
}

func TestCanceledPrepareDoesNotAcquireLock(t *testing.T) {
	ex, acct := newTwopcState(t)
	<-run(ex, twopcOp{kind: twopcPrepare, txn: "holder", account: acct, amount: 10, debit: true})

	ctx, cancel := context.WithCancel(context.Background())
	parked := run(ex, twopcOp{ctx: ctx, kind: twopcPrepare, txn: "gone", account: acct, amount: 10, debit: true})
	cancel()
	<-run(ex, twopcOp{kind: twopcCommit, txn: "holder", account: acct})

	res := <-parked
	if res.OK || res.Reason != ReasonCanceled {
		t.Fatalf("canceled prepare = %+v, want rejection %q", res, ReasonCanceled)
	}
	if holder, held := ex.locks.Holder(acct); held {
		t.Fatalf("account locked by %q after canceled prepare", holder)
	}
	if got := ex.state.Balances[acct]; got != 90 {
		t.Fatalf("balance %d, want 90 after one committed debit", got)
	}
}

func TestAbortAfterCommitKeepsCommit(t *testing.T) {
	ex, acct := newTwopcState(t)
	<-run(ex, twopcOp{kind: twopcPrepare, txn: "t", account: acct, amount: 10, debit: true})
	<-run(ex, twopcOp{kind: twopcCommit, txn: "t", account: acct})
	<-run(ex, twopcOp{kind: twopcAbort, txn: "t", account: acct})
	if _, tomb := ex.aborted["t"]; tomb {
		t.Fatal("abort after commit left an aborted tombstone")
	}
	if got := ex.state.Balances[acct]; got != 90 {
		t.Fatalf("balance %d, want 90", got)
	}
}
