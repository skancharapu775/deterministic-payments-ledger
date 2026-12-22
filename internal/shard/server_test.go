package shard

import (
	"context"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func startShard(t *testing.T, shardID, numShards, per int, balance int64) pb.LedgerClient {
	t.Helper()
	srv, cmds, err := Launch(shardID, numShards, per, balance, 64)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanup runs last-in first-out: close the client, stop the server, then the executor.
	t.Cleanup(func() { close(cmds) })
	t.Cleanup(func() { gs.GracefulStop() })
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewLedgerClient(conn)
}

func TestSameShardTransfer(t *testing.T) {
	const (
		shards = 4
		per    = 20
		start  = int64(1000)
	)
	client := startShard(t, 0, shards, per, start)
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[0][1]
	ctx := context.Background()

	res, err := client.Transfer(ctx, &pb.TransferRequest{
		IdempotencyKey: "t1",
		From:           from,
		To:             to,
		AmountCents:    100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Ok || res.Reason != "" {
		t.Fatalf("transfer = %+v", res)
	}

	// The key is not enforced yet: a repeat moves money again.
	res, err = client.Transfer(ctx, &pb.TransferRequest{
		IdempotencyKey: "t1",
		From:           from,
		To:             to,
		AmountCents:    50,
	})
	if err != nil || !res.Ok {
		t.Fatalf("repeat transfer = %+v %v", res, err)
	}

	bal, err := client.Balance(ctx, &pb.BalanceRequest{Account: from})
	if err != nil {
		t.Fatal(err)
	}
	if bal.BalanceCents != start-150 {
		t.Fatalf("payer balance = %d", bal.BalanceCents)
	}

	over, err := client.Transfer(ctx, &pb.TransferRequest{
		IdempotencyKey: "over",
		From:           from,
		To:             to,
		AmountCents:    start,
	})
	if err != nil {
		t.Fatal(err)
	}
	if over.Ok || over.Reason != exec.ReasonInsufficientFunds {
		t.Fatalf("overdraft = %+v", over)
	}

	cross, err := client.Transfer(ctx, &pb.TransferRequest{
		IdempotencyKey: "cross",
		From:           from,
		To:             groups[1][0],
		AmountCents:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cross.Ok || cross.Reason != exec.ReasonWrongShard {
		t.Fatalf("cross-shard = %+v", cross)
	}

	dump, err := client.DumpState(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for id, v := range dump.Balances {
		if v < 0 {
			t.Fatalf("negative balance %s=%d", id, v)
		}
		total += v
	}
	if total != int64(per)*start {
		t.Fatalf("total = %d, want %d", total, int64(per)*start)
	}
	if dump.Balances[from] != start-150 || dump.Balances[to] != start+150 {
		t.Fatalf("from=%d to=%d", dump.Balances[from], dump.Balances[to])
	}
}

func TestConcurrentRPCTransfers(t *testing.T) {
	const (
		shards = 2
		per    = 8
		start  = int64(500)
		n      = 200
	)
	client := startShard(t, 0, shards, per, start)
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[0][1]
	var wg sync.WaitGroup
	wg.Add(n)
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			res, err := client.Transfer(context.Background(), &pb.TransferRequest{
				IdempotencyKey: "c",
				From:           from,
				To:             to,
				AmountCents:    1,
			})
			if err != nil {
				errCh <- err
				return
			}
			if !res.Ok {
				errCh <- errString(res.Reason)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("transfer: %v", err)
	}
	bal, err := client.Balance(context.Background(), &pb.BalanceRequest{Account: from})
	if err != nil {
		t.Fatal(err)
	}
	if bal.BalanceCents != start-n {
		t.Fatalf("payer balance = %d, want %d", bal.BalanceCents, start-n)
	}
}

type errString string

func (e errString) Error() string { return string(e) }
