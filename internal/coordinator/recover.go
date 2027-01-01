package coordinator

import (
	"context"
	"sort"
	"strconv"
	"strings"
	stdsync "sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// recoverTimeout bounds resend and presumed-abort during Recover.
// Tests shorten it.
var recoverTimeout = 30 * time.Second

type decisionRec struct {
	kind string
	txn  string
	from string
	to   string
	ack  bool
}

// Recover reads the decision log, resends unacked commits, and presumed-aborts
// prepares that never received a durable commit decision.
func (c *Coordinator) Recover(path string, sync bool, maxDelay, simLatency time.Duration) error {
	if err := c.LoadDecisions(path, sync, maxDelay, simLatency); err != nil {
		return err
	}
	return c.FinishRecovery()
}

// LoadDecisions restores the decided map, the txn sequence, and the decision
// log writer. Call it before listening so QueryTxn can answer during recovery.
func (c *Coordinator) LoadDecisions(path string, sync bool, maxDelay, simLatency time.Duration) error {
	recs, err := durablelog.ReadAll(path)
	if err != nil {
		return err
	}
	byTxn := map[string]*decisionRec{}
	var order []string
	maxSeq := uint64(0)
	for _, rec := range recs {
		kind, _ := rec["kind"].(string)
		txn, _ := rec["txn"].(string)
		if txn == "" {
			continue
		}
		if _, ok := byTxn[txn]; !ok {
			byTxn[txn] = &decisionRec{txn: txn}
			order = append(order, txn)
		}
		d := byTxn[txn]
		if kind == "ack" {
			d.ack = true
		} else if kind != "" {
			d.kind = kind
		}
		if from, _ := rec["from"].(string); from != "" {
			d.from = from
		}
		if to, _ := rec["to"].(string); to != "" {
			d.to = to
		}
		if i := strings.LastIndex(txn, "-"); i >= 0 {
			if n, err := strconv.ParseUint(txn[i+1:], 10, 64); err == nil && n > maxSeq {
				maxSeq = n
			}
		}
	}
	c.seq.Store(maxSeq)
	c.mu.Lock()
	if c.decided == nil {
		c.decided = map[string]string{}
	}
	for _, txn := range order {
		c.decided[txn] = byTxn[txn].kind
	}
	c.mu.Unlock()
	w, err := durablelog.Open(path, sync, maxDelay, simLatency)
	if err != nil {
		return err
	}
	c.decision = w
	c.recoverOrder = order
	c.recoverByTxn = byTxn
	c.beginRecovery()
	return nil
}

// beginRecovery holds new transfers until FinishRecovery completes.
// QueryTxn stays available so prepared shards can inquire while the
// coordinator is already listening.
func (c *Coordinator) beginRecovery() {
	c.recoverMu.Lock()
	defer c.recoverMu.Unlock()
	if c.recoverDone == nil {
		c.recoverDone = make(chan struct{})
	}
}

func (c *Coordinator) endRecovery() {
	c.recoverMu.Lock()
	defer c.recoverMu.Unlock()
	if c.recoverDone != nil {
		close(c.recoverDone)
		c.recoverDone = nil
	}
}

func (c *Coordinator) waitRecovery(ctx context.Context) error {
	c.recoverMu.Lock()
	done := c.recoverDone
	c.recoverMu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

// FinishRecovery resends durable commits, then presumed-aborts prepares that
// have no commit decision. Prepare records are not required: a crash before
// the commit decision is durable is an abort, and the shards still hold the
// prepared locks.
func (c *Coordinator) FinishRecovery() error {
	defer c.endRecovery()
	ctx, cancel := context.WithTimeout(context.Background(), recoverTimeout)
	defer cancel()
	var wg stdsync.WaitGroup
	sem := make(chan struct{}, 32)
	committed := map[string]struct{}{}
	for _, txn := range c.recoverOrder {
		d := c.recoverByTxn[txn]
		if d.kind != "commit" && d.kind != "ack" {
			continue
		}
		if !c.owns(txn) {
			continue
		}
		committed[txn] = struct{}{}
		if d.ack {
			continue
		}
		wg.Add(1)
		go func(d *decisionRec) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			c.resendCommit(ctx, d)
		}(d)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Older logs may still contain prepare records. Abort those too when
	// no commit decision followed.
	for _, txn := range c.recoverOrder {
		d := c.recoverByTxn[txn]
		if d.kind != "prepare" {
			continue
		}
		if !c.owns(txn) {
			continue
		}
		if _, ok := committed[txn]; ok {
			continue
		}
		c.presumedAbort(ctx, d)
	}
	return c.presumedAbortPrepared(ctx, committed)
}

// presumedAbortPrepared asks every shard for locks that voted yes and have
// no durable commit decision, then aborts those transactions on every shard.
func (c *Coordinator) presumedAbortPrepared(ctx context.Context, committed map[string]struct{}) error {
	orphans := map[string]string{}
	for _, shard := range c.shards {
		list, err := shard.ListPrepared(ctx, &pb.Empty{})
		if err != nil {
			return err
		}
		for _, prep := range list.GetTxns() {
			txn := prep.GetTxnId()
			if txn == "" {
				continue
			}
			if _, ok := committed[txn]; ok {
				continue
			}
			// Another coordinator owns this prepare. Its live process or
			// its own recovery resolves it. Aborting it here can undo a
			// commit that coordinator is still sending.
			if !c.owns(txn) {
				continue
			}
			orphans[txn] = prep.GetAccount()
		}
	}
	txns := make([]string, 0, len(orphans))
	for txn := range orphans {
		txns = append(txns, txn)
	}
	sort.Strings(txns)
	var wg stdsync.WaitGroup
	sem := make(chan struct{}, 32)
	for _, txn := range txns {
		account := orphans[txn]
		wg.Add(1)
		go func(txn, account string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			c.presumedAbortTxn(ctx, txn, account)
		}(txn, account)
	}
	wg.Wait()
	return ctx.Err()
}

func (c *Coordinator) resendCommit(ctx context.Context, d *decisionRec) {
	fromShard := shardmap.ShardOf(d.from, c.numShards)
	toShard := shardmap.ShardOf(d.to, c.numShards)
	a1 := commitUntilDone(ctx, c.shards[fromShard], d.txn, d.from)
	a2 := commitUntilDone(ctx, c.shards[toShard], d.txn, d.to)
	if !a1.GetOk() || !a2.GetOk() {
		return
	}
	c.remember(d.txn, "commit")
	if c.decision != nil {
		_ = c.decision.AppendNoSync(map[string]any{"kind": "ack", "txn": d.txn, "from": d.from, "to": d.to})
	}
}

func (c *Coordinator) presumedAbort(ctx context.Context, d *decisionRec) {
	fromShard := shardmap.ShardOf(d.from, c.numShards)
	toShard := shardmap.ShardOf(d.to, c.numShards)
	abortUntilDone(ctx, c.shards[fromShard], d.txn, d.from)
	abortUntilDone(ctx, c.shards[toShard], d.txn, d.to)
	c.remember(d.txn, "abort")
}

func (c *Coordinator) presumedAbortTxn(ctx context.Context, txn, account string) {
	for _, shard := range c.shards {
		abortUntilDone(ctx, shard, txn, account)
	}
	c.remember(txn, "abort")
}

// QueryTxn reports the coordinator's decision for a prepared transaction.
func (c *Coordinator) QueryTxn(ctx context.Context, req *pb.TxnAccount) (*pb.TxnAck, error) {
	_ = ctx
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing txn")
	}
	c.mu.Lock()
	kind := c.decided[req.GetTxnId()]
	c.mu.Unlock()
	switch kind {
	case "commit", "ack":
		return &pb.TxnAck{Ok: true, Reason: "commit"}, nil
	case "abort":
		return &pb.TxnAck{Ok: false, Reason: "abort"}, nil
	default:
		return &pb.TxnAck{Ok: false, Reason: "unknown"}, nil
	}
}

// txnOwner is the coordinator id tagged on the transaction id ("c0-17").
func txnOwner(txn string) string {
	i := strings.LastIndex(txn, "-")
	if i <= 0 {
		return ""
	}
	return txn[:i]
}

func (c *Coordinator) owns(txn string) bool {
	return txnOwner(txn) == c.id
}

func (c *Coordinator) remember(txn, kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.decided == nil {
		c.decided = map[string]string{}
	}
	c.decided[txn] = kind
}
