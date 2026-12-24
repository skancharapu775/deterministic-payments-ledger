package exec

// Waiter is a command parked because an account it touches is locked.
type Waiter struct {
	Accounts []string
	Run      func()
}

// Locks is the 2PC lock table for one shard. Only the executor goroutine
// reads or writes it. A command that touches a locked account is parked on
// that account's queue and runs after the lock is released. The executor
// itself never waits.
type Locks struct {
	holder map[string]string
	queues map[string][]Waiter
}

// NewLocks returns an empty lock table.
func NewLocks() *Locks {
	return &Locks{
		holder: make(map[string]string),
		queues: make(map[string][]Waiter),
	}
}

// Holder returns the txn that holds account, if any.
func (l *Locks) Holder(account string) (string, bool) {
	txn, ok := l.holder[account]
	return txn, ok
}

// FirstHeld returns the first account in accounts that is locked.
func (l *Locks) FirstHeld(accounts []string) (string, bool) {
	for _, account := range accounts {
		if _, ok := l.holder[account]; ok {
			return account, true
		}
	}
	return "", false
}

// Acquire locks account for txn. It fails if another txn holds the account.
// The same txn may acquire again.
func (l *Locks) Acquire(account, txn string) bool {
	if cur, ok := l.holder[account]; ok && cur != txn {
		return false
	}
	l.holder[account] = txn
	return true
}

// Release drops txn's lock on account. It returns the waiters that were
// parked on that account, in arrival order. The caller rechecks each waiter
// and runs it or parks it again.
func (l *Locks) Release(account, txn string) []Waiter {
	if cur, ok := l.holder[account]; !ok || cur != txn {
		return nil
	}
	delete(l.holder, account)
	waiters := l.queues[account]
	delete(l.queues, account)
	return waiters
}

// Park appends w to account's queue.
func (l *Locks) Park(account string, w Waiter) {
	l.queues[account] = append(l.queues[account], w)
}
