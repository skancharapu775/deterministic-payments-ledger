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

// Release drops txn's lock on account. It reports whether txn held it.
// Waiters stay queued; the caller wakes them with NextWaiter.
func (l *Locks) Release(account, txn string) bool {
	if cur, ok := l.holder[account]; !ok || cur != txn {
		return false
	}
	delete(l.holder, account)
	return true
}

// NextWaiter removes and returns the oldest waiter parked on account.
// The caller should stop waking waiters once one of them locks the account
// again: waking the whole queue on every release makes each release cost
// the full queue length on a hot account.
func (l *Locks) NextWaiter(account string) (Waiter, bool) {
	q := l.queues[account]
	if len(q) == 0 {
		return Waiter{}, false
	}
	w := q[0]
	q[0] = Waiter{}
	if len(q) == 1 {
		delete(l.queues, account)
	} else {
		l.queues[account] = q[1:]
	}
	return w, true
}

// Park appends w to account's queue.
func (l *Locks) Park(account string, w Waiter) {
	l.queues[account] = append(l.queues[account], w)
}
