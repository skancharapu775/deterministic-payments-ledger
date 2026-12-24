package shard

import (
	"fmt"
	"sync"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Payment is one transfer inside an epoch. Order inside the epoch is the
// order the sequencer received the payments.
type Payment struct {
	Key    string
	From   string
	To     string
	Amount int64
}

// Epoch is a numbered batch. Numbers increase by one with no gaps.
type Epoch struct {
	Number   int64
	Payments []Payment
}

// PayResult is the outcome of one payment, reported by the payer's shard.
type PayResult struct {
	Index  int32
	OK     bool
	Reason string
}

// Decision is the payer shard's verdict for one cross-shard payment.
type Decision struct {
	Epoch  int64
	Index  int32
	OK     bool
	Reason string
	From   string
	To     string
	Amount int64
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
}

func newDecisionBox() *decisionBox {
	return &decisionBox{
		ready:   make(map[decisionKey]Decision),
		waiters: make(map[decisionKey]chan Decision),
	}
}

func (b *decisionBox) deliver(d Decision) {
	key := decisionKey{epoch: d.Epoch, index: d.Index}
	b.mu.Lock()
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
	key := decisionKey{epoch: epoch, index: index}
	b.mu.Lock()
	if d, ok := b.ready[key]; ok {
		delete(b.ready, key)
		b.mu.Unlock()
		return d
	}
	ch := make(chan Decision, 1)
	b.waiters[key] = ch
	b.mu.Unlock()
	return <-ch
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
	decisions *decisionBox
	// Send queues a decision for the payee shard. It must not perform the
	// RPC itself; the executor does no network I/O.
	Send func(Decision)
}

// NewEngine seeds one shard's balances.
func NewEngine(shardID, numShards, accountsPerShard int, startingBalance int64) (*Engine, error) {
	st, err := exec.Seed(shardID, numShards, accountsPerShard, startingBalance)
	if err != nil {
		return nil, err
	}
	return &Engine{
		ShardID:   shardID,
		NumShards: numShards,
		State:     st,
		decisions: newDecisionBox(),
	}, nil
}

// DeliverDecision hands a payer decision to this shard. Safe to call from
// the RPC handler while the executor is inside ApplyEpoch.
func (e *Engine) DeliverDecision(d Decision) {
	e.decisions.deliver(d)
}

// ApplyEpoch executes every payment in order. It returns results only for
// payments this shard reports: same-shard payments, and cross-shard payments
// whose payer this shard owns.
//
// A payee-only payment waits until its decision arrives. That wait is on an
// in-memory channel. The payer shard does not wait for the payee, so the
// epoch cannot deadlock.
func (e *Engine) ApplyEpoch(ep Epoch) []PayResult {
	var out []PayResult
	for i, p := range ep.Payments {
		fromShard := shardmap.ShardOf(p.From, e.NumShards)
		toShard := shardmap.ShardOf(p.To, e.NumShards)
		idx := int32(i)
		switch {
		case fromShard == e.ShardID && toShard == e.ShardID:
			res := exec.Apply(e.State, exec.Command{
				Kind:           exec.KindTransfer,
				IdempotencyKey: p.Key,
				From:           p.From,
				To:             p.To,
				AmountCents:    p.Amount,
			})
			out = append(out, PayResult{Index: idx, OK: res.OK, Reason: res.Reason})
		case fromShard == e.ShardID:
			res := exec.Debit(e.State, p.From, p.Amount)
			if e.Send == nil {
				panic(fmt.Sprintf("shard %d: Send is nil for cross-shard payment", e.ShardID))
			}
			e.Send(Decision{
				Epoch:  ep.Number,
				Index:  idx,
				OK:     res.OK,
				Reason: res.Reason,
				From:   p.From,
				To:     p.To,
				Amount: p.Amount,
			})
			out = append(out, PayResult{Index: idx, OK: res.OK, Reason: res.Reason})
		case toShard == e.ShardID:
			d := e.decisions.wait(ep.Number, idx)
			if d.OK {
				// Credit the epoch amount. The decision only says whether
				// the payer debit succeeded.
				_ = exec.Credit(e.State, p.To, p.Amount)
			}
		default:
			// Neither account lives here.
		}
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
