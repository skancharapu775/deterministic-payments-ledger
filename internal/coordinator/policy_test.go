package coordinator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestConflictingPairsDoNotDeadlock(t *testing.T) {
	modes := [][2]string{
		{PrepareSequential, PolicyWaitSorted},
		{PrepareParallel, PolicyNoWait},
		{PrepareParallel, PolicyWaitDie},
	}
	for _, mode := range modes {
		t.Run(mode[0]+"/"+mode[1], func(t *testing.T) {
			const (
				shards = 2
				per    = 4
				start  = int64(10_000)
			)
			addrs, clients, stop := start2PCShardsWithClients(t, shards, per, start)
			defer stop()
			co, err := DialWith("t", addrs, 0, mode[0], mode[1])
			if err != nil {
				t.Fatal(err)
			}
			defer co.Close()
			groups, err := shardmap.Accounts(shards, per)
			if err != nil {
				t.Fatal(err)
			}
			a, b := groups[0][0], groups[1][0]
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			errCh := make(chan error, 40)
			for i := 0; i < 20; i++ {
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, err := co.Transfer(ctx, &pb.TransferRequest{From: a, To: b, AmountCents: 1})
					if err != nil {
						errCh <- err
					}
				}()
				go func() {
					defer wg.Done()
					_, err := co.Transfer(ctx, &pb.TransferRequest{From: b, To: a, AmountCents: 1})
					if err != nil {
						errCh <- err
					}
				}()
			}
			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("conflicting A->B and B->A transfers did not finish")
			}
			close(errCh)
			for err := range errCh {
				t.Errorf("transfer error: %v", err)
			}
			states := make([]map[string]int64, shards)
			for i, c := range clients {
				dump, err := c.DumpState(context.Background(), &pb.Empty{})
				if err != nil {
					t.Fatal(err)
				}
				states[i] = dump.GetBalances()
			}
			if rep := check.Evaluate(states, shards, per, start); !rep.Pass {
				t.Fatalf("checker: %+v", rep)
			}
		})
	}
}

func TestNoWaitReportsLockConflict(t *testing.T) {
	addrs, clients, stop := start2PCShardsWithClients(t, 2, 4, 100)
	defer stop()
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	ctx := context.Background()
	held, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: "holder", Account: from, AmountCents: 1, Debit: true, LockPolicy: "wait",
	})
	if err != nil || !held.GetOk() {
		t.Fatalf("hold = %+v %v", held, err)
	}
	co, err := DialWith("t", addrs, 0, PrepareParallel, PolicyNoWait)
	if err != nil {
		t.Fatal(err)
	}
	defer co.Close()
	res, err := co.Transfer(ctx, &pb.TransferRequest{From: from, To: to, AmountCents: 1})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetOk() || res.GetReason() != ReasonLockConflict {
		t.Fatalf("no-wait result = %+v, want lock_conflict", res)
	}
	if _, err := clients[0].Abort(ctx, &pb.TxnAccount{TxnId: "holder", Account: from}); err != nil {
		t.Fatal(err)
	}
}

func TestStrictTwoPLReleasesOnlyAtCommitOrAbort(t *testing.T) {
	_, clients, stop := start2PCShardsWithClients(t, 2, 4, 100)
	defer stop()
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	acct := groups[0][0]
	ctx := context.Background()
	prep, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: "t1", Account: acct, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("prepare = %+v %v", prep, err)
	}
	blocked, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: "t2", Account: acct, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil {
		t.Fatal(err)
	}
	if blocked.GetOk() || blocked.GetReason() != "lock_conflict" {
		t.Fatalf("second prepare while held = %+v, want lock_conflict", blocked)
	}
	if _, err := clients[0].Abort(ctx, &pb.TxnAccount{TxnId: "t1", Account: acct}); err != nil {
		t.Fatal(err)
	}
	after, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: "t2", Account: acct, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil || !after.GetOk() {
		t.Fatalf("prepare after abort = %+v %v", after, err)
	}
	if _, err := clients[0].Commit(ctx, &pb.TxnAccount{TxnId: "t2", Account: acct}); err != nil {
		t.Fatal(err)
	}
	third, err := clients[0].Prepare(ctx, &pb.PrepareRequest{
		TxnId: "t3", Account: acct, AmountCents: 1, Debit: true, LockPolicy: "no-wait",
	})
	if err != nil || !third.GetOk() {
		t.Fatalf("prepare after commit = %+v %v", third, err)
	}
}
