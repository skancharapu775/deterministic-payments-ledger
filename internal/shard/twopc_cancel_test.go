package shard

import (
	"context"
	"fmt"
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
		stamp:     make(map[string]int64),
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

func TestReleaseWakesOnlyUntilNextHolder(t *testing.T) {
	ex, acct := newTwopcState(t)
	<-run(ex, twopcOp{kind: twopcPrepare, txn: "holder", account: acct, amount: 1, debit: true})

	ctx, cancel := context.WithCancel(context.Background())
	gone := run(ex, twopcOp{ctx: ctx, kind: twopcPrepare, txn: "gone", account: acct, amount: 1, debit: true})
	cancel()
	const waiting = 1000
	replies := make([]chan exec.Result, waiting)
	for i := range replies {
		replies[i] = run(ex, twopcOp{kind: twopcPrepare, txn: fmt.Sprintf("w%d", i), account: acct, amount: 1, debit: true})
	}

	<-run(ex, twopcOp{kind: twopcCommit, txn: "holder", account: acct})
	if res := <-gone; res.OK {
		t.Fatal("canceled prepare ahead in the queue took the lock")
	}
	if res := <-replies[0]; !res.OK {
		t.Fatalf("oldest live waiter = %+v, want the lock", res)
	}
	if holder, _ := ex.locks.Holder(acct); holder != "w0" {
		t.Fatalf("holder = %q, want w0", holder)
	}
	for i := 1; i < waiting; i++ {
		select {
		case res := <-replies[i]:
			t.Fatalf("waiter %d ran on another txn's release: %+v", i, res)
		default:
		}
	}
	<-run(ex, twopcOp{kind: twopcCommit, txn: "w0", account: acct})
	if holder, _ := ex.locks.Holder(acct); holder != "w1" {
		t.Fatalf("holder after w0 commit = %q, want w1 (arrival order)", holder)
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
