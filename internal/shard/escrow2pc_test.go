package shard

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestHotEscrowConcurrentDebitsKeepReservationsCovered(t *testing.T) {
	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	hot := groups[0][0]
	cold := groups[0][1]
	const start int64 = 1000
	rt, err := Start2PCEscrow(0, 1, 4, start, map[string]int64{hot: start}, "", false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	client := dialShard(t, rt)

	const workers = 32
	const each int64 = 100
	var okCount atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			res, err := client.Prepare(ctx, &pb.PrepareRequest{
				TxnId: "debit-" + itoa(i), Account: hot, AmountCents: each, Debit: true, LockPolicy: "no-wait",
			})
			if err != nil {
				t.Errorf("prepare %d: %v", i, err)
				return
			}
			if res.GetOk() {
				okCount.Add(1)
			} else if res.GetReason() != "insufficient_funds" {
				t.Errorf("prepare %d: %s", i, res.GetReason())
			}
		}(i)
	}
	wg.Wait()

	got := okCount.Load()
	if got != start/each {
		t.Fatalf("successful debit prepares = %d, want %d", got, start/each)
	}
	bal := escrowBalance(t, client, hot)
	// Reservations are not yet debited, and balance minus reservations must
	// stay non-negative: every accepted prepare reserved `each`.
	if bal-got*each < 0 {
		t.Fatalf("balance %d minus reservations %d is negative", bal, got*each)
	}
	if bal != start {
		t.Fatalf("prepare changed balance to %d", bal)
	}

	// A credit to the hot account does not wait on those reservations.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	credit, err := client.Prepare(ctx, &pb.PrepareRequest{
		TxnId: "credit-1", Account: hot, AmountCents: 50, Debit: false,
	})
	if err != nil || !credit.GetOk() {
		t.Fatalf("hot credit prepare: %v %+v", err, credit)
	}

	// Non-hot accounts still take an exclusive lock.
	first, err := client.Prepare(ctx, &pb.PrepareRequest{
		TxnId: "cold-1", Account: cold, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil || !first.GetOk() {
		t.Fatalf("cold prepare: %v %+v", err, first)
	}
	second, err := client.Prepare(ctx, &pb.PrepareRequest{
		TxnId: "cold-2", Account: cold, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.GetOk() || second.GetReason() != ReasonLockConflict {
		t.Fatalf("second cold prepare = %+v, want lock_conflict", second)
	}

	// Commit every successful debit and abort the credit. The invariant is
	// checked again on the committed balance, which must equal the debits.
	for i := 0; i < workers; i++ {
		txn := "debit-" + itoa(i)
		// Only the prepares that succeeded are committed; a failed prepare
		// has nothing to commit. Abort is harmless for those.
		ack, err := client.Commit(ctx, &pb.TxnAccount{TxnId: txn, Account: hot})
		if err != nil {
			t.Fatal(err)
		}
		if !ack.GetOk() {
			if _, err := client.Abort(ctx, &pb.TxnAccount{TxnId: txn, Account: hot}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := client.Abort(ctx, &pb.TxnAccount{TxnId: "credit-1", Account: hot}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Abort(ctx, &pb.TxnAccount{TxnId: "cold-1", Account: cold}); err != nil {
		t.Fatal(err)
	}
	final := escrowBalance(t, client, hot)
	if final != start-got*each {
		t.Fatalf("committed hot balance %d, want %d", final, start-got*each)
	}
	if final < 0 {
		t.Fatalf("hot balance %d is negative", final)
	}
}

func dialShard(t *testing.T, rt *Runtime) pb.LedgerClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, rt.Server)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.GracefulStop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewLedgerClient(conn)
}

func escrowBalance(t *testing.T, client pb.LedgerClient, account string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := client.Balance(ctx, &pb.BalanceRequest{Account: account})
	if err != nil {
		t.Fatal(err)
	}
	return got.GetBalanceCents()
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [12]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
