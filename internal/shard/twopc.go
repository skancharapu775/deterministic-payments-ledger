package shard

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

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
	read      exec.Command
	reply     chan exec.Result
}

type prepared struct {
	account string
	debit   bool
	amount  int64
	// escrow means this prepare used a hot-account reservation or an
	// unlocked hot credit, and did not take the exclusive lock.
	escrow bool
}

type twopcState struct {
	state     *exec.State
	locks     *exec.Locks
	preps     map[string]prepared // txn -> prepared account on this shard
	committed map[string]struct{} // txn ids whose Commit already applied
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
		log, err = durablelog.CreateDelayed(logPath, fsync, groupDelay)
		if err != nil {
			return nil, err
		}
	}
	rt := &Runtime{
		stop: make(chan struct{}),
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
	go run2PC(rt.stop, st, ops, rt.cmds, log, escrow, hot)
	return rt, nil
}

func run2PC(stop <-chan struct{}, state *exec.State, ops <-chan twopcOp, reads <-chan exec.Command, log *durablelog.Writer, escrow bool, hot map[string]struct{}) {
	ex := &twopcState{
		state:     state,
		locks:     exec.NewLocks(),
		preps:     make(map[string]prepared),
		committed: make(map[string]struct{}),
		aborted:   make(map[string]struct{}),
		stamp:     make(map[string]int64),
		log:       log,
		escrow:    escrow,
		hot:       hot,
		reserved:  make(map[string]int64),
	}
	for {
		select {
		case <-stop:
			_ = log.Close()
			return
		case op := <-ops:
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
			ex.reply(op, ex.apply(op))
			return
		}
	}
	if ex.escrowOp(op) {
		// Hot-account escrow does not take the exclusive lock. A debit
		// reserve or a credit proceeds even while other transactions hold
		// reservations on the same account.
		ex.reply(op, ex.apply(op))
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
	ex.reply(op, ex.apply(op))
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
		// A same-shard debit of a hot account must not spend money that
		// outstanding reservations already cover.
		if ex.escrow {
			if _, hot := ex.hot[op.from]; hot && ex.available(op.from) < op.amount {
				return exec.Result{OK: false, Reason: exec.ReasonInsufficientFunds}
			}
		}
		return exec.Apply(ex.state, exec.Command{
			Kind:        exec.KindTransfer,
			From:        op.from,
			To:          op.to,
			AmountCents: op.amount,
		})
	default:
		return exec.Result{OK: false, Reason: exec.ReasonUnknownCommand}
	}
}

func (ex *twopcState) prepare(op twopcOp) exec.Result {
	if _, ok := ex.state.Balances[op.account]; !ok {
		return exec.Result{OK: false, Reason: exec.ReasonWrongShard}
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
	if ex.log != nil {
		err := ex.log.Append(map[string]any{
			"kind":    "prepare",
			"txn":     op.txn,
			"account": op.account,
			"debit":   op.debit,
			"amount":  op.amount,
		})
		if err != nil {
			if useEscrow && op.debit {
				ex.reserved[op.account] -= op.amount
			} else if !useEscrow {
				ex.release(op.account, op.txn)
			}
			return exec.Result{OK: false, Reason: "log_error"}
		}
	}
	ex.preps[op.txn] = prepared{account: op.account, debit: op.debit, amount: op.amount, escrow: useEscrow}
	ex.stamp[op.txn] = op.timestamp
	// A waiter that parked while this account was free to wait for the
	// previous holder must be reconsidered now. Otherwise a younger
	// waiter can stay queued behind an older holder that is itself
	// waiting on the younger transaction.
	ex.recheckWaiters(op.account)
	return exec.Result{OK: true}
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
	delete(ex.preps, op.txn)
	delete(ex.stamp, op.txn)
	ex.committed[op.txn] = struct{}{}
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
	delete(ex.preps, op.txn)
	delete(ex.stamp, op.txn)
	if !prep.escrow {
		ex.release(prep.account, op.txn)
	}
	return exec.Result{OK: true}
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
	})
	if err != nil {
		return nil, err
	}
	return &pb.PrepareResult{Ok: res.OK, Reason: res.Reason}, nil
}

// Commit applies a prepared debit or credit and releases the lock.
func (s *Server) Commit(ctx context.Context, req *pb.TxnAccount) (*pb.TxnAck, error) {
	if s.mode != "2pc" {
		return nil, status.Error(codes.FailedPrecondition, "Commit requires 2pc mode")
	}
	res, err := s.submitOp(ctx, twopcOp{kind: twopcCommit, txn: req.GetTxnId(), account: req.GetAccount()})
	if err != nil {
		return nil, err
	}
	return &pb.TxnAck{Ok: res.OK, Reason: res.Reason}, nil
}

// Abort releases a prepared lock without changing the balance.
func (s *Server) Abort(ctx context.Context, req *pb.TxnAccount) (*pb.TxnAck, error) {
	if s.mode != "2pc" {
		return nil, status.Error(codes.FailedPrecondition, "Abort requires 2pc mode")
	}
	res, err := s.submitOp(ctx, twopcOp{kind: twopcAbort, txn: req.GetTxnId(), account: req.GetAccount()})
	if err != nil {
		return nil, err
	}
	return &pb.TxnAck{Ok: res.OK, Reason: res.Reason}, nil
}

func (s *Server) transfer2PC(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: exec.ReasonInvalidAmount}, nil
	}
	res, err := s.submitOp(ctx, twopcOp{
		kind:   twopcTransfer,
		from:   req.GetFrom(),
		to:     req.GetTo(),
		amount: req.GetAmountCents(),
		txn:    req.GetIdempotencyKey(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.TransferResult{Ok: res.OK, Reason: res.Reason}, nil
}
