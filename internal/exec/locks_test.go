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
	if !l.Release("a", "t1") {
		t.Fatal("holder could not release")
	}
	if _, held := l.Holder("a"); held {
		t.Fatal("account still held")
	}
	w, ok := l.NextWaiter("a")
	if !ok {
		t.Fatal("parked waiter missing")
	}
	w.Run()
	if _, ok := l.NextWaiter("a"); ok {
		t.Fatal("queue not empty after taking its only waiter")
	}
	if ran != 1 {
		t.Fatalf("ran = %d", ran)
	}
}

func TestReleaseIgnoresOtherTxn(t *testing.T) {
	l := NewLocks()
	l.Acquire("a", "t1")
	l.Park("a", Waiter{Run: func() { t.Fatal("should stay parked") }})
	if l.Release("a", "t2") {
		t.Fatal("other txn released lock")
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
	l.Release("a", "t1")
	for {
		w, ok := l.NextWaiter("a")
		if !ok {
			break
		}
		w.Run()
	}
	if len(order) != 2 || order[0] != 1 || order[1] != 2 {
		t.Fatalf("order = %v", order)
	}
}
