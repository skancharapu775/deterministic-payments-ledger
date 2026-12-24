package exec

import "testing"

func TestLockAcquireAndReleaseRunsQueue(t *testing.T) {
	l := NewLocks()
	if !l.Acquire("a", "t1") {
		t.Fatal("first acquire failed")
	}
	if l.Acquire("a", "t2") {
		t.Fatal("second txn acquired a held account")
	}
	ran := 0
	l.Park("a", Waiter{Accounts: []string{"a"}, Run: func() { ran++ }})
	if ran != 0 {
		t.Fatal("waiter ran while locked")
	}
	waiters := l.Release("a", "t1")
	if len(waiters) != 1 {
		t.Fatalf("waiters = %d", len(waiters))
	}
	if _, held := l.Holder("a"); held {
		t.Fatal("account still held")
	}
	waiters[0].Run()
	if ran != 1 {
		t.Fatalf("ran = %d", ran)
	}
}

func TestReleaseIgnoresOtherTxn(t *testing.T) {
	l := NewLocks()
	l.Acquire("a", "t1")
	l.Park("a", Waiter{Run: func() { t.Fatal("should stay parked") }})
	if got := l.Release("a", "t2"); got != nil {
		t.Fatalf("other txn released lock: %v", got)
	}
	if txn, ok := l.Holder("a"); !ok || txn != "t1" {
		t.Fatalf("holder = %s %v", txn, ok)
	}
}

func TestFirstHeld(t *testing.T) {
	l := NewLocks()
	l.Acquire("b", "t1")
	got, ok := l.FirstHeld([]string{"a", "b"})
	if !ok || got != "b" {
		t.Fatalf("first held = %s %v", got, ok)
	}
	if _, ok := l.FirstHeld([]string{"a"}); ok {
		t.Fatal("unlocked account reported held")
	}
}

func TestQueueOrder(t *testing.T) {
	l := NewLocks()
	l.Acquire("a", "t1")
	var order []int
	l.Park("a", Waiter{Run: func() { order = append(order, 1) }})
	l.Park("a", Waiter{Run: func() { order = append(order, 2) }})
	for _, w := range l.Release("a", "t1") {
		w.Run()
	}
	if len(order) != 2 || order[0] != 1 || order[1] != 2 {
		t.Fatalf("order = %v", order)
	}
}
