package shard

import (
	"context"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

var localTxn atomic.Uint64

// Prepare rejection reasons specific to 2PC.
const (
	ReasonCanceled     = "canceled"
	ReasonAborted      = "aborted"
	ReasonLockConflict = "lock_conflict"
	ReasonWaitDie      = "wait_die"
)

// Lock policies carried on Prepare.
const (
	PolicyWait    = "wait"
	PolicyNoWait  = "no-wait"
	PolicyWaitDie = "wait-die"
)

type twopcKind int

const (
	twopcPrepare twopcKind = iota + 1
	twopcCommit
	twopcAbort
	twopcTransfer
	twopcRead
	twopcHolds
	twopcListPrepared
)

type twopcOp struct {
	// ctx is the RPC context. A Prepare whose caller has gone away is
	// dropped instead of taking a lock nobody will commit or abort.
	ctx       context.Context
	kind      twopcKind
	txn       string
	account   string
	amount    int64
	debit     bool
	from      string
	to        string
	policy    string
	timestamp int64
	key       string
	received  time.Time
	read      exec.Command
	reply     chan exec.Result
	holds     chan holdStats
	prepared  chan []preparedTxn
}

type preparedTxn struct {
	txn     string
	account string
}

type holdStats struct {
	maxUS, totalUS int64
	trace          holdTrace
	long           []holdTrace
}

type holdTrace struct {
	Txn               string `json:"txn"`
	Account           string `json:"account"`
	HoldUS            int64  `json:"hold_us"`
	PrepareReceivedNS int64  `json:"prepare_received_ns"`
	PreparedDurableNS int64  `json:"prepared_durable_ns"`
	VoteSentNS        int64  `json:"vote_sent_ns"`
	OutcomeReceivedNS int64  `json:"outcome_received_ns"`
	ReleasedNS        int64  `json:"released_ns"`
	Outcome           string `json:"outcome"`
}

type prepared struct {
	account string
	debit   bool
	amount  int64
	// escrow means this prepare used a hot-account reservation or an
	// unlocked hot credit, and did not take the exclusive lock.
	escrow   bool
	key      string
	since    time.Time
	received time.Time
	durable  time.Time
	voted    time.Time
}

type committedKey struct {
	ok     bool
	reason string
	seq    int64
	at     int64 // unix nano when this record was stored
}

// keyRef is one recorded key in commit order. Expiry pops from the front
// instead of scanning the whole key map.
type keyRef struct {
	seq int64
	key string
	at  int64
}

type twopcState struct {
	state     *exec.State
	locks     *exec.Locks
	preps     map[string]prepared // txn -> prepared account on this shard
	committed map[string]struct{} // txn ids whose Commit already applied
	// commitWait holds Commit retries that arrived while the first
	// COMMITTED record was still being written. They reply with that write.
	commitWait map[string][]twopcOp
	// aborted holds txns aborted before their Prepare ran here, so a late
	// Prepare cannot lock an account for a transaction that already ended.
	aborted map[string]struct{}
	// stamp is the wait-die timestamp of the txn that holds a prepared lock.
	stamp map[string]int64
	log   *durablelog.Writer
	// escrow turns hot accounts into reservation accounts. Non-hot accounts
	// keep strict 2PL. reserved is the sum of outstanding debit reservations.
	escrow   bool
	hot      map[string]struct{}
	reserved map[string]int64
	// durable receives log completions. The executor replies only after a
	// forced record is durable, and keeps serving other accounts meanwhile
	// so the log writer can group those records into one fsync.
	durable   chan durableReply
	inflight  int
	awaiting  bool
	keys      map[string]committedKey
	keyOrder  []keyRef
	keyHead   int
	commitSeq int64
	// dedupeWindow is how long a 2PC shard remembers a committed key.
	// It is wall-clock time, independent of Calvin's epoch length.
	// Zero disables expiry.
	dedupeWindow time.Duration
	now          func() time.Time
	holds        []int64
	maxTrace     holdTrace
	longHolds    []holdTrace
}

type durableReply struct {
	op  twopcOp
	err error
}

// Start2PC seeds the shard and runs the lock-aware executor.
func Start2PC(shardID, numShards, accountsPerShard int, startingBalance int64) (*Runtime, error) {
	return Start2PCWith(shardID, numShards, accountsPerShard, startingBalance, nil)
}

// Start2PCWith is Start2PC with per-account starting balances. Hot-account
// sizing uses this so a Zipf payer does not drain a hot account to zero
// during a 2PC run.
func Start2PCWith(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64) (*Runtime, error) {
	return Start2PCConfigured(shardID, numShards, accountsPerShard, startingBalance, overrides, "", true)
}

// Start2PCWithLog is Start2PC with a prepare log. An empty path disables the log.
// fsync true makes each prepare record durable before the shard votes yes.
func Start2PCWithLog(shardID, numShards, accountsPerShard int, startingBalance int64, logPath string, fsync bool) (*Runtime, error) {
	return Start2PCConfigured(shardID, numShards, accountsPerShard, startingBalance, nil, logPath, fsync)
}

// Start2PCConfigured seeds the shard, optionally with hot-balance overrides,
// and runs the lock-aware executor. An empty log path disables the prepare log.
// fsync true makes each prepare record durable before the shard votes yes.
func Start2PCConfigured(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64, logPath string, fsync bool) (*Runtime, error) {
	return Start2PCEscrow(shardID, numShards, accountsPerShard, startingBalance, overrides, logPath, fsync, false)
}

// Start2PCEscrow is Start2PCConfigured with hot-account escrow. When escrow
// is on, every account named in overrides uses reservations instead of an
// exclusive lock. Accounts absent from overrides keep strict 2PL.
func Start2PCEscrow(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64, logPath string, fsync, escrow bool) (*Runtime, error) {
	return Start2PCEscrowDelayed(shardID, numShards, accountsPerShard, startingBalance, overrides, logPath, fsync, escrow, 0)
}

// Start2PCEscrowDelayed is Start2PCEscrow with a group-commit gathering delay.
func Start2PCEscrowDelayed(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64, logPath string, fsync, escrow bool, groupDelay time.Duration) (*Runtime, error) {
	return Start2PCEscrowSimulated(shardID, numShards, accountsPerShard, startingBalance, overrides, logPath, fsync, escrow, groupDelay, 0)
}

// Start2PCEscrowSimulated is Start2PCEscrowDelayed with an optional simulated sync latency.
func Start2PCEscrowSimulated(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64, logPath string, fsync, escrow bool, groupDelay, simLatency time.Duration) (*Runtime, error) {
	st, err := exec.SeedWith(shardID, numShards, accountsPerShard, startingBalance, overrides)
	if err != nil {
		return nil, err
	}
	hot := map[string]struct{}{}
	if escrow {
		for account := range overrides {
			if _, ok := st.Balances[account]; ok {
				hot[account] = struct{}{}
			}
		}
	}
	var log *durablelog.Writer
	if logPath != "" {
		log, err = durablelog.CreateSimulated(logPath, fsync, groupDelay, simLatency)
		if err != nil {
			return nil, err
		}
	}
	rt := &Runtime{
		stop: make(chan struct{}),
		done: make(chan struct{}),
		cmds: make(chan exec.Command, 1024),
	}
	ops := make(chan twopcOp, 1024)
	srv := &Server{
		mode:    "2pc",
		ingress: rt.cmds,
		ops:     ops,
		stop:    rt.stop,
	}
	rt.Server = srv
	go func() {
		defer close(rt.done)
		run2PC(rt.stop, st, ops, rt.cmds, log, escrow, hot)
	}()
	return rt, nil
}

func run2PC(stop <-chan struct{}, state *exec.State, ops <-chan twopcOp, reads <-chan exec.Command, log *durablelog.Writer, escrow bool, hot map[string]struct{}) {
	ex := &twopcState{
		state:        state,
		locks:        exec.NewLocks(),
		preps:        make(map[string]prepared),
		committed:    make(map[string]struct{}),
		commitWait:   make(map[string][]twopcOp),
		aborted:      make(map[string]struct{}),
		stamp:        make(map[string]int64),
		keys:         make(map[string]committedKey),
		dedupeWindow: exec.DefaultDedupeWindow,
		log:          log,
		escrow:       escrow,
		hot:          hot,
		reserved:     make(map[string]int64),
		durable:      make(chan durableReply, 4096),
	}
	for {
		select {
		case <-stop:
			for ex.inflight > 0 {
				ex.finishDurable(<-ex.durable)
			}
			_ = log.Close()
			return
		case d := <-ex.durable:
			ex.finishDurable(d)
		case op := <-ops:
			if op.kind == twopcHolds {
				var maxUS, totalUS int64
				for _, us := range ex.holds {
					totalUS += us
					if us > maxUS {
						maxUS = us
					}
				}
				if op.holds != nil {
					op.holds <- holdStats{maxUS: maxUS, totalUS: totalUS, trace: ex.maxTrace, long: append([]holdTrace(nil), ex.longHolds...)}
				}
				continue
			}
			if op.kind == twopcListPrepared {
				out := make([]preparedTxn, 0, len(ex.preps))
				for txn, prep := range ex.preps {
					out = append(out, preparedTxn{txn: txn, account: prep.account})
				}
				sort.Slice(out, func(i, j int) bool { return out[i].txn < out[j].txn })
				if op.prepared != nil {
					op.prepared <- out
				}
				continue
			}
			ex.handle(op)
		case cmd := <-reads:
			// Balance and DumpState only read. They do not take locks.
			res := exec.Apply(state, cmd)
			if cmd.Reply != nil {
				cmd.Reply <- res
			}
		}
	}
}

func (ex *twopcState) handle(op twopcOp) {
	if op.kind == twopcPrepare && op.ctx != nil && op.ctx.Err() != nil {
		ex.reply(op, exec.Result{OK: false, Reason: ReasonCanceled})
		return
	}
	if op.kind == twopcCommit || op.kind == twopcAbort {
		// A txn that holds nothing on this account has nothing to wait
		// for. Queueing it behind another txn's lock only grows the backlog.
		if prep, ok := ex.preps[op.txn]; !ok || prep.account != op.account {
			ex.finish(op)
			return
		}
	}
	if ex.escrowOp(op) {
		// Hot-account escrow does not take the exclusive lock. A debit
		// reserve or a credit proceeds even while other transactions hold
		// reservations on the same account. A reservation commit must not
		// wait behind any lock.
		ex.finish(op)
		return
	}
	accounts := opAccounts(op)
	if account, held := ex.locks.FirstHeld(accounts); held {
		// A commit or abort from the lock holder must proceed. Everyone
		// else waits in that account's queue, unless the prepare policy
		// refuses the lock instead of waiting.
		holder, _ := ex.locks.Holder(account)
		if !(op.kind == twopcCommit || op.kind == twopcAbort) || holder != op.txn {
			if op.kind == twopcPrepare && holder != op.txn {
				switch op.policy {
				case PolicyNoWait:
					ex.reply(op, exec.Result{OK: false, Reason: ReasonLockConflict})
					return
				case PolicyWaitDie:
					if younger(op.timestamp, op.txn, ex.stamp[holder], holder) {
						ex.reply(op, exec.Result{OK: false, Reason: ReasonWaitDie})
						return
					}
				}
			}
			ex.locks.Park(account, exec.Waiter{
				Accounts: accounts,
				Run:      func() { ex.handle(op) },
			})
			return
		}
	}
	ex.finish(op)
}

func (ex *twopcState) finish(op twopcOp) {
	res := ex.apply(op)
	if ex.awaiting {
		ex.awaiting = false
		return
	}
	ex.reply(op, res)
}

// younger reports whether the requester must die rather than wait. Smaller
// timestamp is older. Equal timestamps break ties by txn id so the order is
// total across coordinators.
func younger(reqTS int64, reqTxn string, holderTS int64, holderTxn string) bool {
	if reqTS != holderTS {
		return reqTS > holderTS
	}
	return reqTxn > holderTxn
}

func (ex *twopcState) reply(op twopcOp, res exec.Result) {
	if op.reply != nil {
		op.reply <- res
	}
}

// escrowOp reports whether this operation touches only hot accounts that
// escrow handles without the exclusive lock. A same-shard transfer uses
// escrow when its payer is hot; the payee credit does not lock either.
func (ex *twopcState) escrowOp(op twopcOp) bool {
	if !ex.escrow {
		return false
	}
	switch op.kind {
	case twopcPrepare, twopcCommit, twopcAbort:
		_, ok := ex.hot[op.account]
		return ok
	case twopcTransfer:
		_, fromHot := ex.hot[op.from]
		_, toHot := ex.hot[op.to]
		return fromHot || toHot
	default:
		return false
	}
}

func (ex *twopcState) available(account string) int64 {
	return ex.state.Balances[account] - ex.reserved[account]
}

func opAccounts(op twopcOp) []string {
	switch op.kind {
	case twopcTransfer:
		if op.from == op.to {
			return []string{op.from}
		}
		return []string{op.from, op.to}
	case twopcPrepare, twopcCommit, twopcAbort:
		return []string{op.account}
	default:
		return nil
	}
}

func (ex *twopcState) apply(op twopcOp) exec.Result {
	switch op.kind {
	case twopcPrepare:
		return ex.prepare(op)
	case twopcCommit:
		return ex.commit(op)
	case twopcAbort:
		return ex.abort(op)
	case twopcTransfer:
		return ex.transfer(op)
	default:
		return exec.Result{OK: false, Reason: exec.ReasonUnknownCommand}
	}
}

func (ex *twopcState) prepare(op twopcOp) exec.Result {
	if _, ok := ex.state.Balances[op.account]; !ok {
		return exec.Result{OK: false, Reason: exec.ReasonWrongShard}
	}
	if rec, ok := ex.lookupKey(op.key); ok {
		return exec.Result{OK: rec.ok, Reason: rec.reason, Duplicate: true}
	}
	if _, gone := ex.aborted[op.txn]; gone {
		delete(ex.aborted, op.txn)
		return exec.Result{OK: false, Reason: ReasonAborted}
	}
	if op.debit {
		if op.amount <= 0 {
			return exec.Result{OK: false, Reason: exec.ReasonInvalidAmount}
		}
	}
	_, hot := ex.hot[op.account]
	useEscrow := ex.escrow && hot
	if op.debit {
		funds := ex.state.Balances[op.account]
		if useEscrow {
			funds = ex.available(op.account)
		}
		if funds < op.amount {
			return exec.Result{OK: false, Reason: exec.ReasonInsufficientFunds}
		}
	}
	if useEscrow {
		if op.debit {
			ex.reserved[op.account] += op.amount
		}
	} else if !ex.locks.Acquire(op.account, op.txn) {
		return exec.Result{OK: false, Reason: "locked"}
	}
	now := time.Now()
	received := op.received
	if received.IsZero() {
		received = now
	}
	ex.preps[op.txn] = prepared{account: op.account, debit: op.debit, amount: op.amount, escrow: useEscrow, key: op.key, since: now, received: received}
	ex.stamp[op.txn] = op.timestamp
	// A waiter that parked while this account was free to wait for the
	// previous holder must be reconsidered now. Otherwise a younger
	// waiter can stay queued behind an older holder that is itself
	// waiting on the younger transaction.
	ex.recheckWaiters(op.account)
	if ex.log != nil {
		// Yes is sent only after this PREPARED record is durable.
		ex.beginDurable(op, map[string]any{
			"kind":    "prepare",
			"txn":     op.txn,
			"account": op.account,
			"debit":   op.debit,
			"amount":  op.amount,
		}, true)
		return exec.Result{}
	}
	prep := ex.preps[op.txn]
	prep.durable = time.Now()
	prep.voted = prep.durable
	ex.preps[op.txn] = prep
	return exec.Result{OK: true}
}

func (ex *twopcState) beginDurable(op twopcOp, rec map[string]any, force bool) {
	ex.awaiting = true
	ex.inflight++
	go func() {
		var err error
		if force {
			err = ex.log.Append(rec)
		} else {
			err = ex.log.AppendNoSync(rec)
		}
		ex.durable <- durableReply{op: op, err: err}
	}()
}

func (ex *twopcState) finishDurable(d durableReply) {
	ex.inflight--
	op := d.op
	switch op.kind {
	case twopcPrepare:
		prep, ok := ex.preps[op.txn]
		if !ok || prep.account != op.account {
			// An abort arrived while the prepare record was becoming durable.
			ex.reply(op, exec.Result{OK: false, Reason: ReasonAborted})
			return
		}
		if d.err != nil {
			ex.dropPrepare(op.txn, prep)
			ex.reply(op, exec.Result{OK: false, Reason: "log_error"})
			return
		}
		prep.durable = time.Now()
		prep.voted = prep.durable
		ex.preps[op.txn] = prep
		ex.reply(op, exec.Result{OK: true})
	case twopcCommit:
		// The balance change is already applied. Release the lock only
		// after the COMMITTED record is written, then reply.
		if _, hot := ex.hot[op.account]; !(ex.escrow && hot) {
			ex.release(op.account, op.txn)
		}
		waiters := ex.commitWait[op.txn]
		delete(ex.commitWait, op.txn)
		res := exec.Result{OK: true}
		if d.err != nil {
			res = exec.Result{OK: false, Reason: "log_error"}
		}
		ex.reply(op, res)
		for _, waiter := range waiters {
			ex.reply(waiter, res)
		}
	case twopcTransfer:
		ex.unlockTransfer(op)
		if d.err != nil {
			ex.reply(op, exec.Result{OK: false, Reason: "log_error"})
			return
		}
		ex.reply(op, exec.Result{OK: true})
	default:
		ex.reply(op, exec.Result{OK: d.err == nil, Reason: "log_error"})
	}
}

func (ex *twopcState) dropPrepare(txn string, prep prepared) {
	if prep.escrow && prep.debit {
		ex.reserved[prep.account] -= prep.amount
	}
	delete(ex.preps, txn)
	delete(ex.stamp, txn)
	if !prep.escrow {
		ex.release(prep.account, txn)
	}
}

// recheckWaiters reruns prepares parked on account. Wait-die waiters younger
// than the new holder are refused instead of staying queued.
func (ex *twopcState) recheckWaiters(account string) {
	var pending []exec.Waiter
	for {
		w, ok := ex.locks.NextWaiter(account)
		if !ok {
			break
		}
		pending = append(pending, w)
	}
	for _, w := range pending {
		w.Run()
	}
}

func (ex *twopcState) commit(op twopcOp) exec.Result {
	if _, done := ex.committed[op.txn]; done {
		// A retried Commit after the first one applied must succeed.
		// Otherwise a lost reply leaves a debit without its credit.
		// If the COMMITTED record is still being written, wait for that
		// write instead of acknowledging early.
		if _, pending := ex.commitWait[op.txn]; pending {
			ex.commitWait[op.txn] = append(ex.commitWait[op.txn], op)
			ex.awaiting = true
			return exec.Result{}
		}
		return exec.Result{OK: true}
	}
	prep, ok := ex.preps[op.txn]
	if !ok || prep.account != op.account {
		return exec.Result{OK: false, Reason: "not_prepared"}
	}
	var res exec.Result
	if prep.debit {
		res = exec.Debit(ex.state, prep.account, prep.amount)
	} else {
		res = exec.Credit(ex.state, prep.account, prep.amount)
	}
	if prep.escrow && prep.debit {
		ex.reserved[prep.account] -= prep.amount
	}
	ex.noteHold(op, prep, "commit")
	delete(ex.preps, op.txn)
	delete(ex.stamp, op.txn)
	ex.committed[op.txn] = struct{}{}
	ex.recordKey(prep.key, res.OK, res.Reason)
	if ex.log != nil {
		ex.commitWait[op.txn] = nil
		// COMMITTED is not forced. The coordinator already made the
		// decision durable, and a retry is idempotent. The reply waits
		// until the record is written, but the executor keeps serving
		// other accounts while that write is pending. The lock stays
		// held until the write callback releases it.
		ex.beginDurable(op, map[string]any{
			"kind":    "committed",
			"txn":     op.txn,
			"account": op.account,
			"key":     prep.key,
			"ok":      res.OK,
			"reason":  res.Reason,
		}, false)
		return exec.Result{}
	}
	if !prep.escrow {
		ex.release(prep.account, op.txn)
	}
	return res
}

func (ex *twopcState) abort(op twopcOp) exec.Result {
	prep, ok := ex.preps[op.txn]
	if !ok {
		if _, done := ex.committed[op.txn]; !done {
			ex.aborted[op.txn] = struct{}{}
		}
		return exec.Result{OK: true}
	}
	if prep.escrow && prep.debit {
		ex.reserved[prep.account] -= prep.amount
	}
	ex.noteHold(op, prep, "abort")
	delete(ex.preps, op.txn)
	delete(ex.stamp, op.txn)
	if !prep.escrow {
		ex.release(prep.account, op.txn)
	}
	return exec.Result{OK: true}
}

func (ex *twopcState) transfer(op twopcOp) exec.Result {
	if rec, ok := ex.lookupKey(op.txn); ok {
		return exec.Result{OK: rec.ok, Reason: rec.reason, Duplicate: true}
	}
	if op.amount <= 0 {
		return exec.Result{OK: false, Reason: exec.ReasonInvalidAmount}
	}
	if _, ok := ex.state.Balances[op.from]; !ok {
		return exec.Result{OK: false, Reason: exec.ReasonWrongShard}
	}
	if _, ok := ex.state.Balances[op.to]; !ok {
		return exec.Result{OK: false, Reason: exec.ReasonWrongShard}
	}
	useEscrow := ex.escrowOp(op)
	if !useEscrow {
		for _, account := range sortedAccounts(op.from, op.to) {
			if !ex.locks.Acquire(account, op.txn) {
				return exec.Result{OK: false, Reason: "locked"}
			}
		}
	} else if _, hot := ex.hot[op.from]; hot && ex.available(op.from) < op.amount {
		return exec.Result{OK: false, Reason: exec.ReasonInsufficientFunds}
	}
	res := exec.Apply(ex.state, exec.Command{
		Kind:        exec.KindTransfer,
		From:        op.from,
		To:          op.to,
		AmountCents: op.amount,
	})
	if !res.OK {
		ex.unlockTransfer(op)
		ex.recordKey(op.txn, res.OK, res.Reason)
		return res
	}
	ex.recordKey(op.txn, res.OK, res.Reason)
	if ex.log != nil {
		// Single-shard transfers reply only after COMMITTED is durable,
		// the same durability the sequencer gives one payment.
		ex.beginDurable(op, map[string]any{
			"kind":   "committed",
			"txn":    op.txn,
			"from":   op.from,
			"to":     op.to,
			"amount": op.amount,
			"key":    op.txn,
			"ok":     res.OK,
		}, true)
		return exec.Result{}
	}
	ex.unlockTransfer(op)
	return res
}

func (ex *twopcState) unlockTransfer(op twopcOp) {
	if ex.escrowOp(op) {
		return
	}
	for _, account := range sortedAccounts(op.from, op.to) {
		ex.release(account, op.txn)
	}
}

func sortedAccounts(a, b string) []string {
	if a == b {
		return []string{a}
	}
	if a < b {
		return []string{a, b}
	}
	return []string{b, a}
}

// release hands the account to waiters in arrival order, stopping at the
// first one that locks it. Canceled prepares and lock-free commands that
// were parked here run and drop out of the queue along the way.
func (ex *twopcState) release(account, txn string) {
	if !ex.locks.Release(account, txn) {
		return
	}
	for {
		if _, held := ex.locks.Holder(account); held {
			return
		}
		w, ok := ex.locks.NextWaiter(account)
		if !ok {
			return
		}
		w.Run()
	}
}

func (s *Server) submitOp(ctx context.Context, op twopcOp) (exec.Result, error) {
	reply := make(chan exec.Result, 1)
	op.reply = reply
	op.ctx = ctx
	select {
	case s.ops <- op:
	case <-ctx.Done():
		return exec.Result{}, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case res := <-reply:
		return res, nil
	case <-ctx.Done():
		return exec.Result{}, status.FromContextError(ctx.Err()).Err()
	}
}

// Prepare locks one account and, for the payer, checks funds.
func (s *Server) Prepare(ctx context.Context, req *pb.PrepareRequest) (*pb.PrepareResult, error) {
	if s.mode != "2pc" {
		return nil, status.Error(codes.FailedPrecondition, "Prepare requires 2pc mode")
	}
	if req == nil {
		return &pb.PrepareResult{Ok: false, Reason: exec.ReasonInvalidAmount}, nil
	}
	res, err := s.submitOp(ctx, twopcOp{
		kind:      twopcPrepare,
		txn:       req.GetTxnId(),
		account:   req.GetAccount(),
		amount:    req.GetAmountCents(),
		debit:     req.GetDebit(),
		policy:    req.GetLockPolicy(),
		timestamp: req.GetTimestamp(),
		key:       req.GetIdempotencyKey(),
		received:  time.Now(),
	})
	if err != nil {
		return nil, err
	}
	if res.OK && !res.Duplicate {
		s.watchPrepared(req.GetTxnId(), req.GetAccount())
	}
	return &pb.PrepareResult{Ok: res.OK, Reason: res.Reason, Duplicate: res.Duplicate}, nil
}

// Commit applies a prepared debit or credit and releases the lock.
func (s *Server) Commit(ctx context.Context, req *pb.TxnAccount) (*pb.TxnAck, error) {
	if s.mode != "2pc" {
		return nil, status.Error(codes.FailedPrecondition, "Commit requires 2pc mode")
	}
	res, err := s.submitOp(ctx, twopcOp{kind: twopcCommit, txn: req.GetTxnId(), account: req.GetAccount(), received: time.Now()})
	if err != nil {
		return nil, err
	}
	s.stopWatch(req.GetTxnId())
	return &pb.TxnAck{Ok: res.OK, Reason: res.Reason}, nil
}

// Abort releases a prepared lock without changing the balance.
func (s *Server) Abort(ctx context.Context, req *pb.TxnAccount) (*pb.TxnAck, error) {
	if s.mode != "2pc" {
		return nil, status.Error(codes.FailedPrecondition, "Abort requires 2pc mode")
	}
	res, err := s.submitOp(ctx, twopcOp{kind: twopcAbort, txn: req.GetTxnId(), account: req.GetAccount(), received: time.Now()})
	if err != nil {
		return nil, err
	}
	s.stopWatch(req.GetTxnId())
	return &pb.TxnAck{Ok: res.OK, Reason: res.Reason}, nil
}

// ListPrepared returns transactions that voted yes and have not finished.
func (s *Server) ListPrepared(ctx context.Context, _ *pb.Empty) (*pb.PreparedList, error) {
	if s.mode != "2pc" {
		return &pb.PreparedList{}, nil
	}
	ch := make(chan []preparedTxn, 1)
	select {
	case s.ops <- twopcOp{kind: twopcListPrepared, prepared: ch}:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-s.stop:
		return &pb.PreparedList{}, nil
	}
	var preps []preparedTxn
	select {
	case preps = <-ch:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-s.stop:
		return &pb.PreparedList{}, nil
	}
	out := &pb.PreparedList{Txns: make([]*pb.PreparedTxn, 0, len(preps))}
	for _, prep := range preps {
		out.Txns = append(out.Txns, &pb.PreparedTxn{TxnId: prep.txn, Account: prep.account})
	}
	return out, nil
}

func (s *Server) transfer2PC(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: exec.ReasonInvalidAmount}, nil
	}
	txn := req.GetIdempotencyKey()
	if txn == "" {
		txn = fmt.Sprintf("local-%d", localTxn.Add(1))
	}
	res, err := s.submitOp(ctx, twopcOp{
		kind:   twopcTransfer,
		from:   req.GetFrom(),
		to:     req.GetTo(),
		amount: req.GetAmountCents(),
		txn:    txn,
		policy: PolicyWait,
	})
	if err != nil {
		return nil, err
	}
	return &pb.TransferResult{Ok: res.OK, Reason: res.Reason, Duplicate: res.Duplicate}, nil
}

func (ex *twopcState) nowNano() int64 {
	if ex.now != nil {
		return ex.now().UnixNano()
	}
	return time.Now().UnixNano()
}

func (ex *twopcState) lookupKey(key string) (committedKey, bool) {
	if key == "" || ex.keys == nil {
		return committedKey{}, false
	}
	rec, ok := ex.keys[key]
	if !ok {
		return committedKey{}, false
	}
	if ex.dedupeWindow > 0 && ex.nowNano()-rec.at > ex.dedupeWindow.Nanoseconds() {
		return committedKey{}, false
	}
	return rec, true
}

func (ex *twopcState) recordKey(key string, ok bool, reason string) {
	if key == "" {
		return
	}
	ex.commitSeq++
	at := ex.nowNano()
	ex.keys[key] = committedKey{ok: ok, reason: reason, seq: ex.commitSeq, at: at}
	ex.keyOrder = append(ex.keyOrder, keyRef{seq: ex.commitSeq, key: key, at: at})
	if ex.dedupeWindow <= 0 {
		return
	}
	// A key stays while its age is at most the window. Entries are in
	// commit order, so expiry pops from the front. Each entry is appended
	// once and popped once, and the cost does not grow with the number of
	// retained keys.
	cutoff := at - ex.dedupeWindow.Nanoseconds()
	for ex.keyHead < len(ex.keyOrder) {
		ref := ex.keyOrder[ex.keyHead]
		rec, live := ex.keys[ref.key]
		if !live || rec.seq != ref.seq {
			ex.keyHead++
			continue
		}
		if ref.at >= cutoff {
			break
		}
		delete(ex.keys, ref.key)
		ex.keyHead++
	}
	if ex.keyHead > 4096 && ex.keyHead*2 > len(ex.keyOrder) {
		ex.keyOrder = append([]keyRef(nil), ex.keyOrder[ex.keyHead:]...)
		ex.keyHead = 0
	}
}

func (ex *twopcState) noteHold(op twopcOp, prep prepared, outcome string) {
	if prep.since.IsZero() {
		return
	}
	now := time.Now()
	us := now.Sub(prep.since).Microseconds()
	ex.holds = append(ex.holds, us)
	if us >= ex.maxTrace.HoldUS {
		received := op.received
		if received.IsZero() {
			received = now
		}
		trace := holdTrace{
			Txn:               op.txn,
			Account:           prep.account,
			HoldUS:            us,
			PrepareReceivedNS: prep.received.UnixNano(),
			PreparedDurableNS: prep.durable.UnixNano(),
			VoteSentNS:        prep.voted.UnixNano(),
			OutcomeReceivedNS: received.UnixNano(),
			ReleasedNS:        now.UnixNano(),
			Outcome:           outcome,
		}
		ex.maxTrace = trace
		if us >= 100_000 && len(ex.longHolds) < 64 {
			ex.longHolds = append(ex.longHolds, trace)
		}
	}
}

// HoldStats returns the longest and total prepared-lock hold times in microseconds.
func (s *Server) HoldStats() (maxHold, total int64) {
	if s.mode != "2pc" || s.ops == nil {
		return s.maxHold, s.totalHold
	}
	ch := make(chan holdStats, 1)
	select {
	case s.ops <- twopcOp{kind: twopcHolds, holds: ch}:
	case <-s.stop:
		return s.maxHold, s.totalHold
	}
	select {
	case st := <-ch:
		s.maxHold, s.totalHold = st.maxUS, st.totalUS
		s.maxTrace = st.trace
		s.longHolds = st.long
		return st.maxUS, st.totalUS
	case <-s.stop:
		return s.maxHold, s.totalHold
	}
}
