package shard

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// Prepare rejection reasons specific to 2PC.
const (
	ReasonCanceled = "canceled"
	ReasonAborted  = "aborted"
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
	ctx     context.Context
	kind    twopcKind
	txn     string
	account string
	amount  int64
	debit   bool
	from    string
	to      string
	read    exec.Command
	reply   chan exec.Result
}

type prepared struct {
	account string
	debit   bool
	amount  int64
}

type twopcState struct {
	state     *exec.State
	locks     *exec.Locks
	preps     map[string]prepared // txn -> prepared account on this shard
	committed map[string]struct{} // txn ids whose Commit already applied
	// aborted holds txns aborted before their Prepare ran here, so a late
	// Prepare cannot lock an account for a transaction that already ended.
	aborted map[string]struct{}
}

// Start2PC seeds the shard and runs the lock-aware executor.
func Start2PC(shardID, numShards, accountsPerShard int, startingBalance int64) (*Runtime, error) {
	return Start2PCWith(shardID, numShards, accountsPerShard, startingBalance, nil)
}

// Start2PCWith is Start2PC with per-account starting balances. Hot-account
// sizing uses this so a Zipf payer does not drain a hot account to zero
// during a 2PC run.
func Start2PCWith(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64) (*Runtime, error) {
	st, err := exec.SeedWith(shardID, numShards, accountsPerShard, startingBalance, overrides)
	if err != nil {
		return nil, err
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
	go run2PC(rt.stop, st, ops, rt.cmds)
	return rt, nil
}

func run2PC(stop <-chan struct{}, state *exec.State, ops <-chan twopcOp, reads <-chan exec.Command) {
	ex := &twopcState{
		state:     state,
		locks:     exec.NewLocks(),
		preps:     make(map[string]prepared),
		committed: make(map[string]struct{}),
		aborted:   make(map[string]struct{}),
	}
	for {
		select {
		case <-stop:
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
	accounts := opAccounts(op)
	if account, held := ex.locks.FirstHeld(accounts); held {
		// A commit or abort from the lock holder must proceed. Everyone
		// else waits in that account's queue.
		holder, _ := ex.locks.Holder(account)
		if !(op.kind == twopcCommit || op.kind == twopcAbort) || holder != op.txn {
			ex.locks.Park(account, exec.Waiter{
				Accounts: accounts,
				Run:      func() { ex.handle(op) },
			})
			return
		}
	}
	ex.reply(op, ex.apply(op))
}

func (ex *twopcState) reply(op twopcOp, res exec.Result) {
	if op.reply != nil {
		op.reply <- res
	}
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
		if ex.state.Balances[op.account] < op.amount {
			return exec.Result{OK: false, Reason: exec.ReasonInsufficientFunds}
		}
	}
	if !ex.locks.Acquire(op.account, op.txn) {
		return exec.Result{OK: false, Reason: "locked"}
	}
	ex.preps[op.txn] = prepared{account: op.account, debit: op.debit, amount: op.amount}
	return exec.Result{OK: true}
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
	delete(ex.preps, op.txn)
	ex.committed[op.txn] = struct{}{}
	ex.release(prep.account, op.txn)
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
	delete(ex.preps, op.txn)
	ex.release(prep.account, op.txn)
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
		kind:    twopcPrepare,
		txn:     req.GetTxnId(),
		account: req.GetAccount(),
		amount:  req.GetAmountCents(),
		debit:   req.GetDebit(),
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
