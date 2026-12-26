package coordinator

import (
	"context"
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

// Recover reads the decision log, resends unacked commits, and aborts any
// prepare that never received a decision.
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
	return nil
}

// FinishRecovery resends unacked commits and presumed-aborts undecided prepares.
func (c *Coordinator) FinishRecovery() error {
	ctx, cancel := context.WithTimeout(context.Background(), recoverTimeout)
	defer cancel()
	var wg stdsync.WaitGroup
	sem := make(chan struct{}, 32)
	for _, txn := range c.recoverOrder {
		d := c.recoverByTxn[txn]
		switch d.kind {
		case "commit":
			if d.ack {
				continue
			}
		case "prepare":
		default:
			continue
		}
		wg.Add(1)
		go func(d *decisionRec) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if d.kind == "commit" {
				c.resendCommit(ctx, d)
				return
			}
			c.presumedAbort(ctx, d)
		}(d)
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
		_ = c.decision.Append(map[string]any{"kind": "ack", "txn": d.txn, "from": d.from, "to": d.to})
	}
}

func (c *Coordinator) presumedAbort(ctx context.Context, d *decisionRec) {
	fromShard := shardmap.ShardOf(d.from, c.numShards)
	toShard := shardmap.ShardOf(d.to, c.numShards)
	abortUntilDone(ctx, c.shards[fromShard], d.txn, d.from)
	abortUntilDone(ctx, c.shards[toShard], d.txn, d.to)
	c.remember(d.txn, "abort")
	if c.decision != nil {
		_ = c.decision.Append(map[string]any{"kind": "abort", "txn": d.txn, "from": d.from, "to": d.to})
	}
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

func (c *Coordinator) remember(txn, kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.decided == nil {
		c.decided = map[string]string{}
	}
	c.decided[txn] = kind
}
