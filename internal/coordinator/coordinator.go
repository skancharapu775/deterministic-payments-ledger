// Package coordinator runs the 2PC baseline. Same-shard transfers take one
// hop. Cross-shard transfers prepare both accounts in account-ID order, then
// commit or abort both. A crash before the commit decision is durable is an
// abort. Recovery resends durable commits and presumed-aborts leftover prepares.
package coordinator

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/durablelog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/env"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Prepare modes and lock policies.
const (
	PrepareSequential = "sequential"
	PrepareParallel   = "parallel"
	PolicyWaitSorted  = "wait-sorted"
	PolicyNoWait      = "no-wait"
	PolicyWaitDie     = "wait-die"

	ReasonLockConflict = "lock_conflict"
	ReasonWaitDie      = "wait_die"
)

// Coordinator implements the Coordinator gRPC service.
type Coordinator struct {
	pb.UnimplementedCoordinatorServer
	id           string
	numShards    int
	shards       []pb.LedgerClient
	conns        []*grpc.ClientConn
	seq          atomic.Uint64
	clock        atomic.Uint64
	prepare      string
	policy       string
	stampBase    int64
	rng          env.Rand
	decision     *durablelog.Writer
	restarts     atomic.Uint64
	attempts     atomic.Uint64
	mu           sync.Mutex
	decided      map[string]string
	recoverOrder []string
	recoverByTxn map[string]*decisionRec
	recoverMu    sync.Mutex
	recoverDone  chan struct{}
}

// OpenDecisionLog records each commit decision before commits are sent.
// fsync true waits for the disk before the commit decision is sent.
func (c *Coordinator) OpenDecisionLog(path string, fsync bool) error {
	return c.OpenDecisionLogDelayed(path, fsync, 0)
}

// OpenDecisionLogDelayed is OpenDecisionLog with a group-commit gathering delay.
func (c *Coordinator) OpenDecisionLogDelayed(path string, fsync bool, maxDelay time.Duration) error {
	return c.OpenDecisionLogSimulated(path, fsync, maxDelay, 0)
}

// OpenDecisionLogSimulated is OpenDecisionLogDelayed with an optional simulated sync latency.
func (c *Coordinator) OpenDecisionLogSimulated(path string, fsync bool, maxDelay, simLatency time.Duration) error {
	if path == "" {
		return nil
	}
	w, err := durablelog.CreateSimulated(path, fsync, maxDelay, simLatency)
	if err != nil {
		return err
	}
	c.decision = w
	return nil
}

// Dial connects to every shard. The default 2PC mode is sequential prepares
// in account-ID order, waiting for a held lock.
func Dial(id string, shardAddrs []string, injectDelay time.Duration) (*Coordinator, error) {
	return DialWith(id, shardAddrs, injectDelay, PrepareSequential, PolicyWaitSorted)
}

// DialWith connects to every shard and sets the prepare mode and lock policy.
func DialWith(id string, shardAddrs []string, injectDelay time.Duration, prepare, policy string) (*Coordinator, error) {
	if len(shardAddrs) == 0 {
		return nil, fmt.Errorf("coordinator: shard addresses required")
	}
	if err := checkMode(prepare, policy); err != nil {
		return nil, err
	}
	c := &Coordinator{
		id:        id,
		numShards: len(shardAddrs),
		prepare:   prepare,
		policy:    policy,
		stampBase: coordinatorStamp(id),
		rng:       env.NewLockedRand(env.Seed(uint64(coordinatorStamp(id)), time.Now())),
	}
	for i, addr := range shardAddrs {
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		opts = append(opts, rpcdelay.DialOptions(injectDelay)...)
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("coordinator: dial shard %d: %w", i, err)
		}
		c.conns = append(c.conns, conn)
		c.shards = append(c.shards, pb.NewLedgerClient(conn))
	}
	return c, nil
}

func checkMode(prepare, policy string) error {
	switch prepare {
	case PrepareSequential:
		if policy != PolicyWaitSorted {
			return fmt.Errorf("coordinator: sequential prepares require policy %s", PolicyWaitSorted)
		}
	case PrepareParallel:
		if policy != PolicyNoWait && policy != PolicyWaitDie {
			return fmt.Errorf("coordinator: parallel prepares require policy %s or %s", PolicyNoWait, PolicyWaitDie)
		}
	default:
		return fmt.Errorf("coordinator: prepare mode must be %s or %s", PrepareSequential, PrepareParallel)
	}
	return nil
}

// coordinatorStamp puts each coordinator in its own timestamp band so two
// processes can issue wait-die timestamps without sharing a clock.
func coordinatorStamp(id string) int64 {
	var h uint64 = 1469598103934665603
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= 1099511628211
	}
	// Keep the sign bit clear so timestamp order matches numeric order.
	return int64((h>>17)<<32) & 0x7fffffffffffffff
}

func (c *Coordinator) nextTimestamp() int64 {
	return c.stampBase | int64(c.clock.Add(1))
}

func (c *Coordinator) lockPolicy() string {
	switch c.policy {
	case PolicyNoWait:
		return "no-wait"
	case PolicyWaitDie:
		return "wait-die"
	default:
		return "wait"
	}
}

// Close closes shard connections and the decision log.
func (c *Coordinator) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	_ = c.decision.Close()
}

// RestartStats reports wait-die restarts. Attempts counts client transfers
// that entered the wait-die retry loop.
func (c *Coordinator) RestartStats() (attempts, restarts uint64) {
	return c.attempts.Load(), c.restarts.Load()
}

// Transfer executes one payment.
func (c *Coordinator) Transfer(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if err := c.waitRecovery(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: "invalid_amount"}, nil
	}
	fromShard := shardmap.ShardOf(req.GetFrom(), c.numShards)
	toShard := shardmap.ShardOf(req.GetTo(), c.numShards)
	if fromShard == toShard {
		return c.shards[fromShard].Transfer(ctx, req)
	}
	if c.policy != PolicyWaitDie {
		res, _, err := c.crossShard(ctx, req, fromShard, toShard, c.nextTimestamp())
		return res, err
	}
	// Wait-die keeps the timestamp assigned to this client request. A younger
	// prepare that is refused retries the whole transaction after a short
	// randomized backoff, until the request deadline.
	ts := c.nextTimestamp()
	c.attempts.Add(1)
	for {
		res, retry, err := c.crossShard(ctx, req, fromShard, toShard, ts)
		if err != nil || !retry {
			return res, err
		}
		c.restarts.Add(1)
		backoff := time.Duration(500+c.rng.IntN(1500)) * time.Microsecond
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
}

func (c *Coordinator) crossShard(ctx context.Context, req *pb.TransferRequest, fromShard, toShard int, ts int64) (*pb.TransferResult, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, status.FromContextError(err).Err()
	}
	txn := fmt.Sprintf("%s-%d", c.id, c.seq.Add(1))
	// Presumed abort: a crash before the commit decision is durable is an
	// abort. Recovery finds in-doubt prepares on the shards, so this path
	// does not force a prepare record.
	c.remember(txn, "prepare")
	// Until the commit phase starts, any exit (failed prepare, RPC error,
	// or the client giving up) aborts both sides so no lock is left held.
	committing := false
	defer func() {
		if !committing {
			// Record abort before the Abort RPCs so a concurrent inquiry
			// cannot see "unknown" and later observe a commit of this txn.
			c.remember(txn, "abort")
			// Live abort retries until the shard answers. A 10s cutoff
			// left locks held after wait-die death or a canceled prepare.
			abortCtx := context.WithoutCancel(ctx)
			var aborts sync.WaitGroup
			aborts.Add(2)
			go func() {
				defer aborts.Done()
				abortUntilDone(abortCtx, c.shards[fromShard], txn, req.GetFrom())
			}()
			go func() {
				defer aborts.Done()
				abortUntilDone(abortCtx, c.shards[toShard], txn, req.GetTo())
			}()
			aborts.Wait()
		}
	}()
	first, second := req.GetFrom(), req.GetTo()
	firstShard, secondShard := fromShard, toShard
	firstDebit, secondDebit := true, false
	if second < first {
		first, second = second, first
		firstShard, secondShard = secondShard, firstShard
		firstDebit, secondDebit = false, true
	}

	prep := func(account string, shard int, debit bool) (*pb.PrepareResult, error) {
		return c.shards[shard].Prepare(ctx, &pb.PrepareRequest{
			TxnId:          txn,
			Account:        account,
			AmountCents:    req.GetAmountCents(),
			Debit:          debit,
			LockPolicy:     c.lockPolicy(),
			Timestamp:      ts,
			IdempotencyKey: req.GetIdempotencyKey(),
		})
	}
	var r1, r2 *pb.PrepareResult
	var err1, err2 error
	if c.prepare == PrepareParallel {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			r1, err1 = prep(req.GetFrom(), fromShard, true)
		}()
		go func() {
			defer wg.Done()
			r2, err2 = prep(req.GetTo(), toShard, false)
		}()
		wg.Wait()
	} else {
		r1, err1 = prep(first, firstShard, firstDebit)
		if err1 == nil && r1.GetOk() {
			r2, err2 = prep(second, secondShard, secondDebit)
		}
	}
	if err1 != nil {
		return nil, false, err1
	}
	if err2 != nil {
		return nil, false, err2
	}
	if r1 != nil && r1.GetDuplicate() {
		return &pb.TransferResult{Ok: r1.GetOk(), Reason: r1.GetReason(), Duplicate: true}, false, nil
	}
	if r2 != nil && r2.GetDuplicate() {
		return &pb.TransferResult{Ok: r2.GetOk(), Reason: r2.GetReason(), Duplicate: true}, false, nil
	}
	if r1 != nil && !r1.GetOk() {
		return c.prepareFailed(r1.GetReason())
	}
	if r2 != nil && !r2.GetOk() {
		return c.prepareFailed(r2.GetReason())
	}
	if r1 == nil || r2 == nil {
		return &pb.TransferResult{Ok: false, Reason: "prepare_failed"}, false, nil
	}
	if err := ctx.Err(); err != nil {
		// The client gave up while we held both locks. Release them
		// rather than commit a transfer nobody is waiting for.
		return nil, false, status.FromContextError(err).Err()
	}
	c.mu.Lock()
	decided := c.decided[txn]
	c.mu.Unlock()
	if decided == "abort" {
		return &pb.TransferResult{Ok: false, Reason: "aborted"}, false, nil
	}

	// Both prepares succeeded, so the transfer is decided. Finish both
	// commits no matter how long it takes or whether the client is still
	// waiting: Abort cannot undo a debit that already committed, and a
	// commit that might have applied cannot be treated as failed.
	if c.decision != nil {
		err := c.decision.Append(map[string]any{
			"kind": "commit",
			"txn":  txn,
			"from": req.GetFrom(),
			"to":   req.GetTo(),
		})
		if err != nil {
			return nil, false, err
		}
	}
	c.remember(txn, "commit")
	committing = true
	commitCtx := context.WithoutCancel(ctx)
	decisionNS := time.Now().UnixNano()
	// Both shards already voted yes. Send the two commits together; each
	// one is still retried until that shard answers.
	commitSentNS := time.Now().UnixNano()
	var c1, c2 *pb.TxnAck
	var commits sync.WaitGroup
	commits.Add(2)
	go func() {
		defer commits.Done()
		c1 = commitUntilDone(commitCtx, c.shards[fromShard], txn, req.GetFrom())
	}()
	go func() {
		defer commits.Done()
		c2 = commitUntilDone(commitCtx, c.shards[toShard], txn, req.GetTo())
	}()
	commits.Wait()
	if c.decision != nil {
		// The ack rides the next group-commit batch. Recovery treats a
		// missing ack as an unacked commit and resends; Commit is idempotent.
		_ = c.decision.AppendNoSync(map[string]any{
			"kind": "ack", "txn": txn, "from": req.GetFrom(), "to": req.GetTo(),
			"decision_ns": decisionNS, "commit_sent_ns": commitSentNS,
		})
	}
	if !c1.GetOk() || !c2.GetOk() {
		// Commit is idempotent and both sides hold the lock, so this
		// should not happen; if it does, I2 is at risk.
		log.Printf("coordinator: txn %s commit refused: payer=%v/%s payee=%v/%s", txn, c1.GetOk(), c1.GetReason(), c2.GetOk(), c2.GetReason())
		reason := c1.GetReason()
		if reason == "" {
			reason = c2.GetReason()
		}
		return &pb.TransferResult{Ok: false, Reason: reason}, false, nil
	}
	return &pb.TransferResult{Ok: true}, false, nil
}

func (c *Coordinator) prepareFailed(reason string) (*pb.TransferResult, bool, error) {
	if c.policy == PolicyWaitDie && reason == ReasonWaitDie {
		return nil, true, nil
	}
	if reason == "" {
		reason = "prepare_failed"
	}
	return &pb.TransferResult{Ok: false, Reason: reason}, false, nil
}

// Commit retry timing. Variables so tests can shorten them.
var (
	commitAttemptTimeout = 10 * time.Second
	commitBackoffMin     = 10 * time.Millisecond
	commitBackoffMax     = time.Second
)

// commitUntilDone retries Commit until the shard answers or ctx ends.
// Live commits pass a context that is never canceled, so a decided
// transaction still moves forward after the client gives up. Recover
// passes a deadline so a restarted coordinator can listen.
func commitUntilDone(ctx context.Context, shard pb.LedgerClient, txn, account string) *pb.TxnAck {
	backoff := commitBackoffMin
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return &pb.TxnAck{Ok: false, Reason: "canceled"}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, commitAttemptTimeout)
		ack, err := shard.Commit(attemptCtx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
		if err == nil {
			return ack
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("coordinator: txn %s commit on %s attempt %d failed, retrying: %v", txn, account, attempt, err)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return &pb.TxnAck{Ok: false, Reason: "canceled"}
		case <-timer.C:
		}
		backoff = min(2*backoff, commitBackoffMax)
	}
}

// abortUntilDone retries Abort until the shard answers or ctx ends.
// A lost abort would leave a lock held, so the coordinator keeps trying.
func abortUntilDone(ctx context.Context, shard pb.LedgerClient, txn, account string) {
	backoff := commitBackoffMin
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, commitAttemptTimeout)
		_, err := shard.Abort(attemptCtx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(2*backoff, commitBackoffMax)
	}
}
