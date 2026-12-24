// Package coordinator runs the 2PC baseline. Same-shard transfers take one
// hop. Cross-shard transfers prepare both accounts in account-ID order, then
// commit or abort both. Coordinator crash recovery is out of scope.
package coordinator

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"time"

	"google.golang.org/grpc/credentials/insecure"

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
	txn := fmt.Sprintf("%s-%d", c.id, c.seq.Add(1))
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
	abortBoth := func() {
		bg := context.WithoutCancel(ctx)
		_, _ = c.shards[fromShard].Abort(bg, &pb.TxnAccount{TxnId: txn, Account: req.GetFrom()})
		_, _ = c.shards[toShard].Abort(bg, &pb.TxnAccount{TxnId: txn, Account: req.GetTo()})
	}

	r1, err := prep(first, firstShard, firstDebit)
	if err != nil {
		abortBoth()
		return nil, err
	}
	if !r1.GetOk() {
		abortBoth()
		return &pb.TransferResult{Ok: false, Reason: r1.GetReason()}, nil
	}
	r2, err := prep(second, secondShard, secondDebit)
	if err != nil {
		abortBoth()
		return nil, err
	}
	if !r2.GetOk() {
		abortBoth()
		return &pb.TransferResult{Ok: false, Reason: r2.GetReason()}, nil
	}

	c1, err := c.shards[fromShard].Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: req.GetFrom()})
	if err != nil {
		abortBoth()
		return nil, err
	}
	c2, err := c.shards[toShard].Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: req.GetTo()})
	if err != nil {
		abortBoth()
		return nil, err
	}
	if !c1.GetOk() || !c2.GetOk() {
		reason := c1.GetReason()
		if reason == "" {
			reason = c2.GetReason()
		}
		return &pb.TransferResult{Ok: false, Reason: reason}, nil
	}
	return &pb.TransferResult{Ok: true}, nil
}
