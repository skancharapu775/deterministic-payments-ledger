// Package coordinator runs the 2PC baseline. Same-shard transfers take one
// hop. Cross-shard transfers prepare both accounts in account-ID order, then
// commit or abort both. Coordinator crash recovery is out of scope.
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

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/rpcdelay"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Coordinator implements the Coordinator gRPC service.
type Coordinator struct {
	pb.UnimplementedCoordinatorServer
	id        string
	numShards int
	shards    []pb.LedgerClient
	conns     []*grpc.ClientConn
	seq       atomic.Uint64
}

// Dial connects to every shard.
func Dial(id string, shardAddrs []string, injectDelay time.Duration) (*Coordinator, error) {
	if len(shardAddrs) == 0 {
		return nil, fmt.Errorf("coordinator: shard addresses required")
	}
	c := &Coordinator{id: id, numShards: len(shardAddrs)}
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

// Close closes shard connections.
func (c *Coordinator) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

// Transfer executes one payment.
func (c *Coordinator) Transfer(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResult, error) {
	if req == nil {
		return &pb.TransferResult{Ok: false, Reason: "invalid_amount"}, nil
	}
	fromShard := shardmap.ShardOf(req.GetFrom(), c.numShards)
	toShard := shardmap.ShardOf(req.GetTo(), c.numShards)
	if fromShard == toShard {
		return c.shards[fromShard].Transfer(ctx, req)
	}
	return c.crossShard(ctx, req, fromShard, toShard)
}

func (c *Coordinator) crossShard(ctx context.Context, req *pb.TransferRequest, fromShard, toShard int) (*pb.TransferResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	txn := fmt.Sprintf("%s-%d", c.id, c.seq.Add(1))
	// Until the commit phase starts, any exit (failed prepare, RPC error,
	// or the client giving up) aborts both sides so no lock is left held.
	committing := false
	defer func() {
		if !committing {
			abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, _ = c.shards[fromShard].Abort(abortCtx, &pb.TxnAccount{TxnId: txn, Account: req.GetFrom()})
			_, _ = c.shards[toShard].Abort(abortCtx, &pb.TxnAccount{TxnId: txn, Account: req.GetTo()})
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
			TxnId:       txn,
			Account:     account,
			AmountCents: req.GetAmountCents(),
			Debit:       debit,
		})
	}
	r1, err := prep(first, firstShard, firstDebit)
	if err != nil {
		return nil, err
	}
	if !r1.GetOk() {
		return &pb.TransferResult{Ok: false, Reason: r1.GetReason()}, nil
	}
	r2, err := prep(second, secondShard, secondDebit)
	if err != nil {
		return nil, err
	}
	if !r2.GetOk() {
		return &pb.TransferResult{Ok: false, Reason: r2.GetReason()}, nil
	}
	if err := ctx.Err(); err != nil {
		// The client gave up while we held both locks. Release them
		// rather than commit a transfer nobody is waiting for.
		return nil, status.FromContextError(err).Err()
	}

	// Both prepares succeeded, so the transfer is decided. Finish both
	// commits no matter how long it takes or whether the client is still
	// waiting: Abort cannot undo a debit that already committed, and a
	// commit that might have applied cannot be treated as failed.
	committing = true
	commitCtx := context.WithoutCancel(ctx)
	// Both shards already voted yes. Send the two commits together; each
	// one is still retried until that shard answers.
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
	if !c1.GetOk() || !c2.GetOk() {
		// Commit is idempotent and both sides hold the lock, so this
		// should not happen; if it does, I2 is at risk.
		log.Printf("coordinator: txn %s commit refused: payer=%v/%s payee=%v/%s", txn, c1.GetOk(), c1.GetReason(), c2.GetOk(), c2.GetReason())
		reason := c1.GetReason()
		if reason == "" {
			reason = c2.GetReason()
		}
		return &pb.TransferResult{Ok: false, Reason: reason}, nil
	}
	return &pb.TransferResult{Ok: true}, nil
}

// Commit retry timing. Variables so tests can shorten them.
var (
	commitAttemptTimeout = 10 * time.Second
	commitBackoffMin     = 10 * time.Millisecond
	commitBackoffMax     = time.Second
)

// commitUntilDone retries Commit until the shard answers. There is no
// overall deadline: a decided transaction may only move forward.
func commitUntilDone(ctx context.Context, shard pb.LedgerClient, txn, account string) *pb.TxnAck {
	backoff := commitBackoffMin
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, commitAttemptTimeout)
		ack, err := shard.Commit(attemptCtx, &pb.TxnAccount{TxnId: txn, Account: account})
		cancel()
		if err == nil {
			return ack
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("coordinator: txn %s commit on %s attempt %d failed, retrying: %v", txn, account, attempt, err)
		}
		time.Sleep(backoff)
		backoff = min(2*backoff, commitBackoffMax)
	}
}
