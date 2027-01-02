package shard

import (
	"fmt"
	"sync"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Payment is one operation inside an epoch. Order inside the epoch is the
// order the sequencer received it. Kind is OP_TRANSFER (the zero value) for a
// payment; the other kinds are the sequencer's own escrow operations and use
// Account and the fields after it.
type Payment struct {
	Key    string
	From   string
	To     string
	Amount int64

	Kind      pb.OpKind
	Account   string
	Slices    int
	Donor     int
	Recipient int
	Divisor   int
}

// Epoch is a numbered batch. Numbers increase by one with no gaps.
// ClosedUnixNano is the sequencer close time written into the log.
type Epoch struct {
	Number         int64
	Term           uint64
	ClosedUnixNano int64
	Payments       []Payment
}

// PayResult is the outcome of one payment, reported by the payer's shard.
// Duplicate is true when the payer shard had already applied the payment's
// idempotency key and returned the stored result.
type PayResult struct {
	// Balance is the amount a READ reports: this shard's slice of the
	// account, or the whole balance of a plain account.
	Balance   int64
	Index     int32
	OK        bool
	Reason    string
	Duplicate bool
}

// Decision is the payer shard's verdict for one cross-shard payment.
// Duplicate tells the payee shard to skip the credit: the payer shard already
// applied this idempotency key.
type Decision struct {
	Epoch     int64
	Index     int32
	OK        bool
	Duplicate bool
	Reason    string
	From      string
	To        string
	Amount    int64
}

type decisionKey struct {
	epoch int64
	index int32
}

// decisionBox buffers decisions that arrive before the payee shard reaches
// that payment, and wakes the executor when it is waiting.
type decisionBox struct {
	mu      sync.Mutex
	ready   map[decisionKey]Decision
	waiters map[decisionKey]chan Decision
	seen    map[decisionKey]struct{}
}

func newDecisionBox() *decisionBox {
	return &decisionBox{
		ready:   make(map[decisionKey]Decision),
		waiters: make(map[decisionKey]chan Decision),
		seen:    make(map[decisionKey]struct{}),
	}
}

func (b *decisionBox) deliver(d Decision) {
	key := decisionKey{epoch: d.Epoch, index: d.Index}
	b.mu.Lock()
	if _, dup := b.seen[key]; dup {
		b.mu.Unlock()
		return
	}
	b.seen[key] = struct{}{}
	if ch, ok := b.waiters[key]; ok {
		delete(b.waiters, key)
		b.mu.Unlock()
		ch <- d
		return
	}
	b.ready[key] = d
	b.mu.Unlock()
}

func (b *decisionBox) wait(epoch int64, index int32) Decision {
	return <-b.watch(epoch, index)
}

func (e *Engine) waitDecision(ch <-chan Decision) Decision {
	if e.Yield != nil {
		for {
			select {
			case d := <-ch:
				return d
			default:
				e.Yield()
			}
		}
	}
	if e.FetchMissing == nil {
		return <-ch
	}
	for {
		select {
		case d := <-ch:
			return d
		case <-time.After(20 * time.Millisecond):
			e.FetchMissing()
		}
	}
}

// watch registers for one decision and returns a channel that receives it.
// Several watches can be outstanding at once, so an epoch can wait for every
// pending decision together instead of one after another.
func (b *decisionBox) watch(epoch int64, index int32) <-chan Decision {
	key := decisionKey{epoch: epoch, index: index}
	b.mu.Lock()
	defer b.mu.Unlock()
	if d, ok := b.ready[key]; ok {
		delete(b.ready, key)
		ch := make(chan Decision, 1)
		ch <- d
		return ch
	}
	if ch, ok := b.waiters[key]; ok {
		return ch
	}
	ch := make(chan Decision, 1)
	b.waiters[key] = ch
	return ch
}

// epochGate releases epochs only in number order. An epoch that arrives
// early stays buffered until every earlier epoch has been released.
type epochGate struct {
	next int64
	buf  map[int64]Epoch
}

func newEpochGate() *epochGate {
	return &epochGate{next: 1, buf: make(map[int64]Epoch)}
}

func (g *epochGate) push(ep Epoch) []Epoch {
	if ep.Number < g.next {
		return nil
	}
	g.buf[ep.Number] = ep
	var ready []Epoch
	for {
		ep, ok := g.buf[g.next]
		if !ok {
			return ready
		}
		delete(g.buf, g.next)
		ready = append(ready, ep)
		g.next++
	}
}

// Engine applies epochs on one shard. Only the shard executor calls
// ApplyEpoch. DeliverDecision may be called from the ExchangeChecks handler.
type Engine struct {
	ShardID   int
	NumShards int
	State     *exec.State
	// Table says which accounts are escrowed. It is built only from PROMOTE
	// operations in the log, so every shard and the sequencer agree on it.
	Table *escrow.Table
	// RebalanceThreshold, when above zero, makes this shard ask for a
	// rebalance of any slice that falls below this fraction of its initial
	// size. Zero disables requests. The shard only asks; the sequencer decides
	// and logs the REBALANCE, so the log stays the one source of truth.
	RebalanceThreshold float64
	// RebalanceCooldown is the least number of epochs between two requests for
	// the same account.
	RebalanceCooldown int64
	sliceInit         map[string]int64 // account -> slice size at promotion
	rebalPending      map[string]bool  // account -> a request is outstanding
	drawn             map[string]bool  // account -> a debit touched this slice since the last request
	lastAsk           map[string]int64 // account -> epoch of the last request
	lastEpoch         int64
	// DedupeEpochs is the fallback window for epochs with no close time.
	// DedupeWindow is the retention used when the epoch log carries a close
	// timestamp. Both are driven by the log, so every replica agrees.
	DedupeEpochs int64
	DedupeWindow time.Duration
	epochTime    int64
	decisions    *decisionBox
	pending      map[int][]Decision
	// WaitMode is "shard" or "account". Shard mode waits for a missing
	// decision before the next payment. Account mode records a pending
	// credit and continues, and waits only before an operation that needs
	// that account.
	WaitMode string
	held     map[string][]heldOp
	waitDir  int
	// WaitStats turns on per-epoch wait counters. Off by default.
	WaitStats bool
	lastWait  WaitStats
	// SendBatch delivers every buffered decision for one destination shard.
	// It must not perform the RPC itself; the executor does no network I/O.
	SendBatch func(toShard int, decisions []Decision)
	// FetchMissing reloads decisions from a live replica when a wait does not
	// finish. A restarted replica can miss ExchangeChecks sent while it was down.
	FetchMissing func()
	// Yield is called when a decision wait cannot finish yet. Production
	// leaves it nil and blocks on the decision channel. Simulation sets it
	// so the driver can run the other shards and deliver decisions.
	Yield func()
}

// Options tunes an Engine beyond the seed arguments.
type Options struct {
	// Overrides replaces the starting balance of the named accounts.
	Overrides map[string]int64
	// DedupeEpochs is the fallback idempotency-key window; zero uses the default.
	DedupeEpochs int64
	// DedupeWindow is how long a timestamped epoch log remembers a key.
	// Zero uses exec.DefaultDedupeWindow.
	DedupeWindow time.Duration
	// RebalanceThreshold enables on-demand rebalance requests; see Engine.
	RebalanceThreshold float64
	// RebalanceCooldownEpochs is the least number of epochs between requests
	// for one account; zero uses DefaultRebalanceCooldown.
	RebalanceCooldownEpochs int64
	// WaitMode is "shard" or "account". Empty means "shard".
	WaitMode string
	// WaitStats records per-epoch wait counters when true.
	WaitStats bool
	// SequencerAddrs are the Raft sequencer replicas. A shard that misses
	// epochs fetches them from the current leader.
	SequencerAddrs []string
	// Replicas is the number of processes per shard. Zero or one keeps the
	// unreplicated layout: shardAddrs has one address per shard.
	Replicas int
	// ReplicaID is this process's replica index within its shard.
	ReplicaID int
	// CatchUp replays the committed log from epoch 1 before joining.
	CatchUp bool
}

// DefaultRebalanceCooldown is 50ms at the 1ms minimum epoch gap.
const DefaultRebalanceCooldown int64 = 50

// NewEngine seeds one shard's balances.
func NewEngine(shardID, numShards, accountsPerShard int, startingBalance int64) (*Engine, error) {
	return NewEngineWith(shardID, numShards, accountsPerShard, startingBalance, Options{})
}

// NewEngineWith is NewEngine with options.
func NewEngineWith(shardID, numShards, accountsPerShard int, startingBalance int64, opts Options) (*Engine, error) {
	st, err := exec.SeedWith(shardID, numShards, accountsPerShard, startingBalance, opts.Overrides)
	if err != nil {
		return nil, err
	}
	st.Applied = exec.NewAppliedTable()
	window := opts.DedupeEpochs
	if window <= 0 {
		window = exec.DefaultDedupeEpochs
	}
	dedupeWindow := opts.DedupeWindow
	if dedupeWindow <= 0 {
		dedupeWindow = exec.DefaultDedupeWindow
	}
	cooldown := opts.RebalanceCooldownEpochs
	if cooldown <= 0 {
		cooldown = DefaultRebalanceCooldown
	}
	waitMode := opts.WaitMode
	if waitMode == "" {
		waitMode = WaitModeShard
	}
	return &Engine{
		ShardID:      shardID,
		NumShards:    numShards,
		State:        st,
		Table:        escrow.NewTable(numShards),
		DedupeEpochs: window,
		DedupeWindow: dedupeWindow,

		RebalanceThreshold: opts.RebalanceThreshold,
		RebalanceCooldown:  cooldown,
		sliceInit:          make(map[string]int64),
		rebalPending:       make(map[string]bool),
		drawn:              make(map[string]bool),
		lastAsk:            make(map[string]int64),
		decisions:          newDecisionBox(),
		pending:            make(map[int][]Decision),
		WaitMode:           waitMode,
		WaitStats:          opts.WaitStats,
		held:               make(map[string][]heldOp),
	}, nil
}

// Wait modes for cross-shard decisions.
const (
	WaitModeShard   = "shard"
	WaitModeAccount = "account"
)

type heldKind int

const (
	heldCredit heldKind = iota + 1
	heldPromote
	heldRebalance
)

// heldOp is a decision this shard has not applied yet. Account mode keeps
// these per account, in log order.
type heldOp struct {
	kind  heldKind
	epoch int64
	index int32
	pay   Payment
}

// WaitStats counts waits inside one epoch.
type WaitStats struct {
	BlockingWaits   int   `json:"blocking_waits"`
	BlockedNanos    int64 `json:"blocked_nanos"`
	PendingAccounts int   `json:"pending_accounts"`
	DirectionFlips  int   `json:"direction_flips"`
}

// LastWaitStats returns the counters from the epoch ApplyEpoch just finished.
func (e *Engine) LastWaitStats() WaitStats {
	return e.lastWait
}

func (e *Engine) noteDir(dir int) {
	if !e.WaitStats {
		return
	}
	if e.waitDir != 0 && e.waitDir != dir {
		e.lastWait.DirectionFlips++
	}
	e.waitDir = dir
}

func (e *Engine) noteWait(start time.Time) {
	if !e.WaitStats {
		return
	}
	e.lastWait.BlockingWaits++
	e.lastWait.BlockedNanos += time.Since(start).Nanoseconds()
}

// bufferDecision queues a decision for one destination shard.
func (e *Engine) bufferDecision(to int, d Decision) {
	e.pending[to] = append(e.pending[to], d)
}

// flushDecisions sends every buffered outgoing decision, grouped by
// destination shard. The executor calls this before waiting for an incoming
// decision and again at the end of each epoch. Without the flush-before-wait
// rule, two shards can each wait for a decision the other is still holding.
func (e *Engine) flushDecisions() {
	if e.SendBatch == nil {
		panic(fmt.Sprintf("shard %d: SendBatch is nil", e.ShardID))
	}
	for dest := 0; dest < e.NumShards; dest++ {
		batch := e.pending[dest]
		if len(batch) == 0 {
			continue
		}
		delete(e.pending, dest)
		e.SendBatch(dest, batch)
	}
}

// DeliverDecision hands a payer decision to this shard. Safe to call from
// the RPC handler while the executor is inside ApplyEpoch.
func (e *Engine) DeliverDecision(d Decision) {
	e.decisions.deliver(d)
}

// ApplyEpoch executes every operation in order. It returns results only for
// operations this shard reports: transfers whose debit this shard executes.
//
// Where a transfer executes comes from the escrow table (Table.Route): the
// debit shard decides the outcome and the credit shard applies the credit.
// With no escrowed accounts these are simply the payer's and payee's home
// shards. A credit-only shard waits until the decision arrives. That wait is
// on an in-memory channel. Before any wait, and again at the end of the epoch,
// the executor flushes every buffered outgoing decision so two shards cannot
// deadlock holding each other's verdicts.
//
// The debit shard is the authority for idempotency. Before debiting it looks
// the payment's key up in the applied table. A known key returns the stored
// result, applies nothing, and sends the credit shard a duplicate decision so
// the credit is skipped.
func (e *Engine) ApplyEpoch(ep Epoch) []PayResult {
	e.epochTime = ep.ClosedUnixNano
	if ep.ClosedUnixNano != 0 {
		e.State.Applied.ExpireBefore(ep.ClosedUnixNano, e.DedupeWindow)
	} else {
		e.State.Applied.Expire(ep.Number, e.DedupeEpochs)
	}
	e.lastEpoch = ep.Number
	e.lastWait = WaitStats{}
	e.waitDir = 0
	var out []PayResult
	for i, p := range ep.Payments {
		idx := int32(i)
		switch p.Kind {
		case pb.OpKind_OP_PROMOTE:
			e.applyPromote(ep.Number, idx, p)
		case pb.OpKind_OP_REBALANCE:
			e.applyRebalance(ep.Number, idx, p)
		case pb.OpKind_OP_READ:
			if r, ok := e.applyRead(idx, p); ok {
				out = append(out, r)
			}
		default:
			if r, ok := e.applyTransfer(ep.Number, idx, p); ok {
				out = append(out, r)
			}
		}
	}
	e.resolveAll()
	e.flushDecisions()
	return out
}

func (e *Engine) accountWaits() bool {
	return e.WaitMode == WaitModeAccount
}

// resolve applies every held decision for account, in log order. Callers use
// it before an operation that reads or debits an account with pending credits.
func (e *Engine) resolve(account string) {
	queue := e.held[account]
	if len(queue) == 0 {
		return
	}
	e.flushDecisions()
	for _, op := range queue {
		start := time.Now()
		d := e.waitDecision(e.decisions.watch(op.epoch, op.index))
		e.noteWait(start)
		e.applyHeld(op, d)
	}
	delete(e.held, account)
}

// resolveAll finishes the epoch. Decisions are watched together, so the epoch
// waits about one decision round trip rather than one wait per pending credit.
// Each account's held operations are then applied in log order.
func (e *Engine) resolveAll() {
	if len(e.held) == 0 {
		return
	}
	e.flushDecisions()
	type watch struct {
		op heldOp
		ch <-chan Decision
	}
	var watches []watch
	for _, queue := range e.held {
		for _, op := range queue {
			watches = append(watches, watch{op: op, ch: e.decisions.watch(op.epoch, op.index)})
		}
	}
	if e.WaitStats {
		e.lastWait.PendingAccounts = len(e.held)
	}
	got := make(map[decisionKey]Decision, len(watches))
	start := time.Now()
	for _, w := range watches {
		got[decisionKey{epoch: w.op.epoch, index: w.op.index}] = e.waitDecision(w.ch)
	}
	if len(watches) > 0 {
		e.noteWait(start)
	}
	for account, queue := range e.held {
		for _, op := range queue {
			e.applyHeld(op, got[decisionKey{epoch: op.epoch, index: op.index}])
		}
		delete(e.held, account)
	}
}

func (e *Engine) hold(account string, op heldOp) {
	e.held[account] = append(e.held[account], op)
}

func (e *Engine) applyHeld(op heldOp, d Decision) {
	switch op.kind {
	case heldCredit:
		if d.OK && !d.Duplicate {
			_ = escrow.Credit(e.State, e.Table, op.pay.To, op.pay.Amount)
		}
	case heldPromote:
		exec.InstallSlice(e.State, op.pay.Account, d.Amount)
		e.sliceInit[op.pay.Account] = d.Amount
	case heldRebalance:
		_ = exec.RebalanceGive(e.State, op.pay.Account, d.Amount)
		delete(e.rebalPending, op.pay.Account)
	}
}

func (e *Engine) applyTransfer(epoch int64, idx int32, p Payment) (PayResult, bool) {
	r := e.Table.Route(p.From, p.To)
	if e.accountWaits() && (r.Debit == e.ShardID || r.Credit == e.ShardID) {
		// A debit, and the idempotency check in front of it, must see every
		// earlier credit to that account. A local credit waits too when the
		// payee still has pending credits, so credits stay in log order.
		if r.Debit == e.ShardID {
			e.resolve(p.From)
		}
		if r.Credit == e.ShardID && r.Debit == e.ShardID {
			e.resolve(p.To)
		}
	}
	switch {
	case r.Debit == e.ShardID && r.Credit == e.ShardID:
		if prev, ok := e.State.Applied.Lookup(p.Key); ok {
			return PayResult{Index: idx, OK: prev.OK, Reason: prev.Reason, Duplicate: true}, true
		}
		res := escrow.ApplyLocal(e.State, e.Table, p.From, p.To, p.Amount)
		e.noteDraw(p.From)
		e.State.Applied.RecordAt(p.Key, res.OK, res.Reason, epoch, e.epochTime)
		return PayResult{Index: idx, OK: res.OK, Reason: res.Reason}, true
	case r.Debit == e.ShardID:
		d := Decision{Epoch: epoch, Index: idx, From: p.From, To: p.To, Amount: p.Amount}
		if prev, ok := e.State.Applied.Lookup(p.Key); ok {
			d.Duplicate = true
			d.Reason = prev.Reason
			e.bufferDecision(r.Credit, d)
			return PayResult{Index: idx, OK: prev.OK, Reason: prev.Reason, Duplicate: true}, true
		}
		res := escrow.Debit(e.State, e.Table, p.From, p.Amount)
		e.noteDraw(p.From)
		e.State.Applied.RecordAt(p.Key, res.OK, res.Reason, epoch, e.epochTime)
		d.OK, d.Reason = res.OK, res.Reason
		e.bufferDecision(r.Credit, d)
		e.noteDir(1)
		return PayResult{Index: idx, OK: res.OK, Reason: res.Reason}, true
	case r.Credit == e.ShardID:
		if e.accountWaits() {
			// The decision may still be in flight. Record the credit and
			// keep going; a later reader or debit of this account waits.
			e.hold(p.To, heldOp{kind: heldCredit, epoch: epoch, index: idx, pay: p})
			e.noteDir(2)
			return PayResult{}, false
		}
		e.flushDecisions()
		start := time.Now()
		d := e.waitDecision(e.decisions.watch(epoch, idx))
		e.noteWait(start)
		e.noteDir(2)
		if d.OK && !d.Duplicate {
			// Credit the epoch amount. The decision only says whether
			// the debit succeeded.
			_ = escrow.Credit(e.State, e.Table, p.To, p.Amount)
		}
	}
	return PayResult{}, false
}

// noteDraw records that a payment tried to debit this shard's slice of an
// account, whether or not it succeeded. A slice that is low but that nothing is
// drawing on needs no top-up.
func (e *Engine) noteDraw(account string) {
	if _, ok := e.Table.Escrowed(account); ok {
		e.drawn[account] = true
	}
}

// applyPromote splits a hot account into slices. The home shard keeps its
// part and sends every other slice shard the amount of its slice. Every shard
// records the account in its table, whether or not it holds a slice, because
// Route needs the table everywhere.
func (e *Engine) applyPromote(epoch int64, idx int32, p Payment) {
	if e.accountWaits() {
		e.resolve(p.Account)
	}
	info, fresh := e.Table.Promote(p.Account, p.Slices)
	if !fresh {
		return
	}
	switch {
	case e.ShardID == info.Home:
		each, _ := exec.PromoteOwner(e.State, p.Account, len(info.Shards))
		e.sliceInit[p.Account] = each
		for _, s := range info.Shards[1:] {
			e.bufferDecision(s, Decision{Epoch: epoch, Index: idx, OK: true, From: p.Account, To: p.Account, Amount: each})
		}
	case info.HasSlice(e.ShardID):
		if e.accountWaits() {
			e.hold(p.Account, heldOp{kind: heldPromote, epoch: epoch, index: idx, pay: p})
			return
		}
		e.flushDecisions()
		start := time.Now()
		d := e.waitDecision(e.decisions.watch(epoch, idx))
		e.noteWait(start)
		exec.InstallSlice(e.State, p.Account, d.Amount)
		e.sliceInit[p.Account] = d.Amount
	}
}

// applyRebalance moves floor(slice/divisor) of an account's slice from the
// donor shard to the recipient shard. The donor and recipient are named in the
// operation, so no shard consults its own state to choose them. Every shard
// evaluates the guard the same way; an operation naming a shard without a
// slice moves nothing anywhere.
func (e *Engine) applyRebalance(epoch int64, idx int32, p Payment) {
	donor, recipient := p.Donor, p.Recipient
	if e.accountWaits() {
		e.resolve(p.Account)
	}
	info, escrowed := e.Table.Escrowed(p.Account)
	valid := escrowed && donor != recipient && info.HasSlice(donor) && info.HasSlice(recipient)
	if e.ShardID == recipient && !(e.accountWaits() && valid) {
		// Whatever happens to the operation, this shard's request is answered.
		// Account mode clears the request when the held rebalance is applied.
		defer delete(e.rebalPending, p.Account)
	}
	if !valid {
		return
	}
	switch e.ShardID {
	case donor:
		amt := exec.RebalanceTake(e.State, p.Account, p.Divisor)
		e.bufferDecision(recipient, Decision{Epoch: epoch, Index: idx, OK: true, From: p.Account, To: p.Account, Amount: amt})
	case recipient:
		if e.accountWaits() {
			e.hold(p.Account, heldOp{kind: heldRebalance, epoch: epoch, index: idx, pay: p})
			return
		}
		e.flushDecisions()
		start := time.Now()
		d := e.waitDecision(e.decisions.watch(epoch, idx))
		e.noteWait(start)
		_ = exec.RebalanceGive(e.State, p.Account, d.Amount)
	}
}

// applyRead reports this shard's part of an account's balance at this point in
// the log. An escrowed account is reported by every shard holding a slice and
// the sequencer adds the parts; a plain account is reported by its home shard.
// Nothing changes.
func (e *Engine) applyRead(idx int32, p Payment) (PayResult, bool) {
	if e.accountWaits() {
		e.resolve(p.Account)
	}
	if info, ok := e.Table.Escrowed(p.Account); ok {
		if !info.HasSlice(e.ShardID) {
			return PayResult{}, false
		}
		bal, _ := exec.SliceBalance(e.State, p.Account)
		return PayResult{Index: idx, OK: true, Balance: bal}, true
	}
	bal, ok := e.State.Balances[p.Account]
	if ok {
		return PayResult{Index: idx, OK: true, Balance: bal}, true
	}
	if shardmap.ShardOf(p.Account, e.NumShards) == e.ShardID {
		return PayResult{Index: idx, OK: false, Reason: exec.ReasonUnknownAccount}, true
	}
	return PayResult{}, false
}

// RebalanceRequest asks the sequencer to top up this shard's slice.
type RebalanceRequest struct {
	Account string
	Shard   int
}

// RebalanceRequests lists the slices on this shard that have fallen below the
// threshold, have been drawn on since the last request, have no request
// outstanding, and were last asked for at least RebalanceCooldown epochs ago.
// The executor calls it after each epoch. A request stays outstanding until a
// REBALANCE naming this shard as recipient is applied, so a shard asks at most
// once at a time per account.
//
// The draw condition is what lets a quiet cluster settle: without it a slice
// that is low merely because the account is nearly empty would ask again after
// every answer, and the sequencer would keep cutting epochs that only shuffle
// money between slices.
func (e *Engine) RebalanceRequests() []RebalanceRequest {
	if e.RebalanceThreshold <= 0 {
		return nil
	}
	var out []RebalanceRequest
	for _, acct := range e.Table.Accounts() {
		init := e.sliceInit[acct]
		if init <= 0 || e.rebalPending[acct] || !e.drawn[acct] {
			continue
		}
		if last, asked := e.lastAsk[acct]; asked && e.lastEpoch-last < e.RebalanceCooldown {
			continue
		}
		bal, ok := exec.SliceBalance(e.State, acct)
		if !ok || float64(bal) >= e.RebalanceThreshold*float64(init) {
			continue
		}
		e.rebalPending[acct] = true
		e.drawn[acct] = false
		e.lastAsk[acct] = e.lastEpoch
		out = append(out, RebalanceRequest{Account: acct, Shard: e.ShardID})
	}
	return out
}

// Snapshot copies balances. The caller must be the executor, or must call
// this only when the executor is stopped.
func (e *Engine) Snapshot() map[string]int64 {
	cp := make(map[string]int64, len(e.State.Balances))
	for k, v := range e.State.Balances {
		cp[k] = v
	}
	return cp
}
