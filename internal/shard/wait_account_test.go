package shard

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func startEnginesMode(t *testing.T, shards, per int, bal int64, mode string) []*Engine {
	t.Helper()
	engines := make([]*Engine, shards)
	for i := 0; i < shards; i++ {
		eng, err := NewEngineWith(i, shards, per, bal, Options{WaitMode: mode, DedupeEpochs: 100})
		if err != nil {
			t.Fatal(err)
		}
		engines[i] = eng
	}
	for i := range engines {
		eng := engines[i]
		eng.SendBatch = func(dest int, decisions []Decision) {
			for _, d := range decisions {
				engines[dest].DeliverDecision(d)
			}
		}
	}
	return engines
}

func TestAccountWaitMatchesShardWait(t *testing.T) {
	const shards, per = 4, 6
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	for seed := uint64(1); seed <= 8; seed++ {
		epochs := randomWaitEpochs(groups, seed)
		shardEngines := startEnginesMode(t, shards, per, 5000, WaitModeShard)
		accountEngines := startEnginesMode(t, shards, per, 5000, WaitModeAccount)
		var shardResults, accountResults [][][]PayResult
		for _, ep := range epochs {
			shardResults = append(shardResults, applyAllResults(shardEngines, ep))
			accountResults = append(accountResults, applyAllResults(accountEngines, ep))
		}
		if !reflect.DeepEqual(shardResults, accountResults) {
			t.Fatalf("seed %d results diverged\nshard %+v\naccount %+v", seed, shardResults, accountResults)
		}
		for i := range shardEngines {
			if !reflect.DeepEqual(shardEngines[i].State.Balances, accountEngines[i].State.Balances) {
				t.Fatalf("seed %d shard %d balances diverged", seed, i)
			}
			if !reflect.DeepEqual(shardEngines[i].State.Slices, accountEngines[i].State.Slices) {
				t.Fatalf("seed %d shard %d slices diverged", seed, i)
			}
			if !reflect.DeepEqual(shardEngines[i].State.Applied.Snapshot(), accountEngines[i].State.Applied.Snapshot()) {
				t.Fatalf("seed %d shard %d applied keys diverged", seed, i)
			}
		}
		replayed, err := check.ReplayLog(protoEpochs(epochs), check.Params{
			NumShards: shards, AccountsPerShard: per, StartingBalance: 5000, DedupeEpochs: 100,
		}, false)
		if err != nil {
			t.Fatal(err)
		}
		if inv := check.CompareState(replayed, dumpsOf(accountEngines)); !inv.Pass {
			t.Fatalf("seed %d I3 replay = %+v", seed, inv)
		}
	}
}

func dumpsOf(engines []*Engine) []check.Dump {
	out := make([]check.Dump, len(engines))
	for i, eng := range engines {
		out[i] = check.Dump{
			Balances: eng.State.Balances,
			Slices:   eng.State.Slices,
			Applied:  eng.State.Applied.Snapshot(),
		}
	}
	return out
}

func protoEpochs(epochs []Epoch) []*pb.Epoch {
	out := make([]*pb.Epoch, len(epochs))
	for i, ep := range epochs {
		pe := &pb.Epoch{Number: ep.Number}
		for _, p := range ep.Payments {
			pe.Payments = append(pe.Payments, &pb.Payment{
				IdempotencyKey: p.Key,
				From:           p.From,
				To:             p.To,
				AmountCents:    p.Amount,
				Kind:           p.Kind,
				Account:        p.Account,
				Slices:         int32(p.Slices),
				Donor:          int32(p.Donor),
				Recipient:      int32(p.Recipient),
				Divisor:        int32(p.Divisor),
			})
		}
		out[i] = pe
	}
	return out
}

func randomWaitEpochs(groups [][]string, seed uint64) []Epoch {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	accounts := make([]string, 0, len(groups)*len(groups[0]))
	for _, g := range groups {
		accounts = append(accounts, g...)
	}
	hot := accounts[rng.IntN(len(accounts))]
	epochs := []Epoch{{Number: 1, Payments: []Payment{promoteOp(hot, len(groups))}}}
	key := 0
	for n := int64(2); n <= 12; n++ {
		var pays []Payment
		for i := 0; i < 8; i++ {
			key++
			from := accounts[rng.IntN(len(accounts))]
			to := accounts[rng.IntN(len(accounts))]
			if from == to {
				to = accounts[(rng.IntN(len(accounts)-1)+1)%len(accounts)]
				if to == from {
					to = accounts[0]
					if to == from {
						to = accounts[1]
					}
				}
			}
			k := fmt.Sprintf("s%d-k%d", seed, key)
			if i == 3 {
				k = fmt.Sprintf("s%d-k%d", seed, key-1) // duplicate of the previous key
			}
			pays = append(pays, Payment{Key: k, From: from, To: to, Amount: int64(1 + rng.IntN(40))})
		}
		if n%3 == 0 {
			pays = append(pays, Payment{Kind: pb.OpKind_OP_READ, Account: hot})
		}
		if n%4 == 0 {
			pays = append(pays, Payment{
				Kind: pb.OpKind_OP_REBALANCE, Account: hot,
				Donor: 0, Recipient: 1, Divisor: 2,
			})
		}
		epochs = append(epochs, Epoch{Number: n, Payments: pays})
	}
	return epochs
}

func TestAccountWaitPingPongDoesNotDeadlock(t *testing.T) {
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	ep := Epoch{Number: 1, Payments: []Payment{
		{Key: "a", From: groups[0][0], To: groups[1][0], Amount: 10},
		{Key: "b", From: groups[1][1], To: groups[0][1], Amount: 7},
	}}
	engines := startEnginesMode(t, 2, 8, 1000, WaitModeAccount)
	done := make(chan struct{})
	go func() {
		applyAll(engines, ep)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("account-mode ping-pong deadlocked")
	}
	got := mergeSnapshots(engines)
	if got[groups[0][0]] != 990 || got[groups[1][0]] != 1010 || got[groups[1][1]] != 993 || got[groups[0][1]] != 1007 {
		t.Fatalf("balances = %v", got)
	}
}

func TestAccountWaitReadSeesPendingCredit(t *testing.T) {
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	from, to := groups[0][0], groups[1][0]
	engines := startEnginesMode(t, 2, 4, 1000, WaitModeAccount)
	ep := Epoch{Number: 1, Payments: []Payment{
		{Key: "pay", From: from, To: to, Amount: 25},
		{Kind: pb.OpKind_OP_READ, Account: to},
	}}
	results := applyAllResults(engines, ep)
	var saw bool
	for _, rs := range results {
		for _, r := range rs {
			if r.Balance == 1025 {
				saw = true
			}
		}
	}
	if !saw {
		t.Fatalf("read did not observe the pending credit: %+v", results)
	}
}
