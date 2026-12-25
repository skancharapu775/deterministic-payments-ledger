package shard

import (
	"testing"
	"time"
)

func TestWaitDieOlderWaitsAndYoungerDies(t *testing.T) {
	ex, acct := newTwopcState(t)
	held := run(ex, twopcOp{kind: twopcPrepare, txn: "old", account: acct, amount: 1, debit: true, policy: PolicyWaitDie, timestamp: 1})
	if res := <-held; !res.OK {
		t.Fatalf("holder prepare = %+v", res)
	}

	young := run(ex, twopcOp{kind: twopcPrepare, txn: "young", account: acct, amount: 1, debit: true, policy: PolicyWaitDie, timestamp: 2})
	select {
	case res := <-young:
		if res.OK || res.Reason != ReasonWaitDie {
			t.Fatalf("younger prepare = %+v, want wait_die", res)
		}
	case <-time.After(time.Second):
		t.Fatal("younger prepare waited instead of dying")
	}

	olderWait := run(ex, twopcOp{kind: twopcPrepare, txn: "older", account: acct, amount: 1, debit: true, policy: PolicyWaitDie, timestamp: 0})
	select {
	case res := <-olderWait:
		t.Fatalf("older prepare finished while the lock was held: %+v", res)
	case <-time.After(20 * time.Millisecond):
	}
	if _, held := ex.locks.Holder(acct); !held {
		t.Fatal("lock released before commit or abort")
	}
	ex.handle(twopcOp{kind: twopcAbort, txn: "old", account: acct})
	select {
	case res := <-olderWait:
		if !res.OK {
			t.Fatalf("older prepare after abort = %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("older waiter was not granted the lock after abort")
	}
}

func TestNoWaitDoesNotPark(t *testing.T) {
	ex, acct := newTwopcState(t)
	if res := <-run(ex, twopcOp{kind: twopcPrepare, txn: "a", account: acct, amount: 1, debit: true}); !res.OK {
		t.Fatalf("first prepare = %+v", res)
	}
	res := <-run(ex, twopcOp{kind: twopcPrepare, txn: "b", account: acct, amount: 1, debit: true, policy: PolicyNoWait})
	if res.OK || res.Reason != ReasonLockConflict {
		t.Fatalf("no-wait prepare = %+v", res)
	}
	if holder, ok := ex.locks.Holder(acct); !ok || holder != "a" {
		t.Fatalf("holder = %s %v, want a", holder, ok)
	}
}
