package shard

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

const (
	escShards = 4
	escPer    = 8
	escBal    = int64(1000)
)

func promoteOp(account string, slices int) Payment {
	return Payment{Kind: pb.OpKind_OP_PROMOTE, Account: account, Slices: slices}
}

// applyAllResults applies ep on every engine at once and returns each shard's
// results.
func applyAllResults(engines []*Engine, ep Epoch) [][]PayResult {
	out := make([][]PayResult, len(engines))
	var wg sync.WaitGroup
	wg.Add(len(engines))
	for i, eng := range engines {
		go func() {
			defer wg.Done()
			out[i] = eng.ApplyEpoch(ep)
		}()
	}
	wg.Wait()
	return out
}

// total is every cent on every shard, slices included.
func total(engines []*Engine) int64 {
	var sum int64
	for _, e := range engines {
		for _, v := range e.State.Balances {
			sum += v
		}
		for _, v := range e.State.Slices {
			sum += v
		}
	}
	return sum
}

func escrowSetup(t *testing.T, slices int) (engines []*Engine, groups [][]string, hot string) {
	t.Helper()
	engines = startEngines(t, escShards, escPer, escBal)
	var err error
	groups, err = shardmap.Accounts(escShards, escPer)
	if err != nil {
		t.Fatal(err)
	}
	hot = groups[0][0]
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{promoteOp(hot, slices)}})
	return engines, groups, hot
}

func TestPromoteSplitsTheBalanceAcrossSliceShards(t *testing.T) {
	engines, _, hot := escrowSetup(t, escShards)
	for s, e := range engines {
		got, ok := exec.SliceBalance(e.State, hot)
		if !ok || got != escBal/escShards {
			t.Fatalf("shard %d slice = %d (present %v), want %d", s, got, ok, escBal/escShards)
		}
		if _, known := e.Table.Escrowed(hot); !known {
			t.Fatalf("shard %d did not record the promotion", s)
		}
	}
	if got, want := total(engines), int64(escShards*escPer)*escBal; got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
}

func TestPromoteKeepsTheRemainderAtHome(t *testing.T) {
	engines := startEngines(t, 3, 4, 1000) // 1000 over 3 slices: 334 + 333 + 333
	groups, _ := shardmap.Accounts(3, 4)
	hot := groups[1][0]
	applyAll(engines, Epoch{Number: 1, Payments: []Payment{promoteOp(hot, 3)}})
	if got, _ := exec.SliceBalance(engines[1].State, hot); got != 334 {
		t.Fatalf("home slice = %d, want 334", got)
	}
	for _, s := range []int{2, 0} {
		if got, _ := exec.SliceBalance(engines[s].State, hot); got != 333 {
			t.Fatalf("shard %d slice = %d, want 333", s, got)
		}
	}
}

func TestHotDebitExecutesOnThePayeesShardAlone(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	payee := groups[2][3]
	ep := Epoch{Number: 2, Payments: []Payment{{Key: "k", From: hot, To: payee, Amount: 100}}}
	results := applyAllResults(engines, ep)

	for s, rs := range results {
		switch {
		case s == 2 && (len(rs) != 1 || !rs[0].OK):
			t.Fatalf("shard 2 results = %+v, want one OK", rs)
		case s != 2 && len(rs) != 0:
			t.Fatalf("shard %d reported %+v; only the payee's shard executes", s, rs)
		}
	}
	// The sequencer waits for the shard that actually reported.
	if got := sequencer.ReporterShard(engines[0].Table, hot, payee); got != 2 {
		t.Fatalf("ReporterShard = %d, want 2", got)
	}
	if got, _ := exec.SliceBalance(engines[2].State, hot); got != 150 {
		t.Fatalf("payee shard's slice = %d, want 150", got)
	}
	if got, _ := exec.SliceBalance(engines[0].State, hot); got != 250 {
		t.Fatalf("home slice moved to %d; the debit should not touch it", got)
	}
	if engines[2].State.Balances[payee] != escBal+100 {
		t.Fatalf("payee = %d", engines[2].State.Balances[payee])
	}
	if got, want := total(engines), int64(escShards*escPer)*escBal; got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
}

func TestHotDebitFallsBackToHomeWithoutASliceOnThePayeesShard(t *testing.T) {
	engines, groups, hot := escrowSetup(t, 2) // slices on shards 0 and 1
	payee := groups[3][0]
	results := applyAllResults(engines, Epoch{Number: 2, Payments: []Payment{{Key: "k", From: hot, To: payee, Amount: 100}}})
	if len(results[0]) != 1 || !results[0][0].OK {
		t.Fatalf("home results = %+v", results[0])
	}
	for s := 1; s < escShards; s++ {
		if len(results[s]) != 0 {
			t.Fatalf("shard %d reported %+v", s, results[s])
		}
	}
	if got, _ := exec.SliceBalance(engines[0].State, hot); got != 400 {
		t.Fatalf("home slice = %d, want 400", got)
	}
	if engines[3].State.Balances[payee] != escBal+100 {
		t.Fatalf("payee = %d", engines[3].State.Balances[payee])
	}
}

func TestSliceInsufficientRejectsWhatTheWholeAccountCouldCover(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	payee := groups[1][0]
	// The account holds 1000 in total but shard 1's slice holds 250.
	results := applyAllResults(engines, Epoch{Number: 2, Payments: []Payment{{Key: "k", From: hot, To: payee, Amount: 300}}})
	if len(results[1]) != 1 || results[1][0].OK || results[1][0].Reason != exec.ReasonSliceInsufficient {
		t.Fatalf("results = %+v, want slice_insufficient", results[1])
	}
	if got, want := total(engines), int64(escShards*escPer)*escBal; got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
	if engines[1].State.Balances[payee] != escBal {
		t.Fatalf("payee was credited despite the rejection: %d", engines[1].State.Balances[payee])
	}
}

func TestCreditToAHotAccountLandsInThePayersShardSlice(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	payer := groups[3][1]
	results := applyAllResults(engines, Epoch{Number: 2, Payments: []Payment{{Key: "k", From: payer, To: hot, Amount: 40}}})
	if len(results[3]) != 1 || !results[3][0].OK {
		t.Fatalf("results = %+v", results[3])
	}
	for s := 0; s < 3; s++ {
		if len(results[s]) != 0 {
			t.Fatalf("shard %d reported %+v", s, results[s])
		}
	}
	if got, _ := exec.SliceBalance(engines[3].State, hot); got != 290 {
		t.Fatalf("payer shard's slice = %d, want 290", got)
	}
	if got, _ := exec.SliceBalance(engines[0].State, hot); got != 250 {
		t.Fatalf("home slice = %d, want 250", got)
	}
}

// A random workload through hot accounts, retries included, must conserve
// money and leave identical state on a second run.
func TestEscrowWorkloadConservesMoneyAndIsDeterministic(t *testing.T) {
	run := func() (map[string]int64, map[string]int64) {
		engines := startEngines(t, escShards, escPer, escBal)
		groups, _ := shardmap.Accounts(escShards, escPer)
		hot := shardmap.Hottest
		hots, _ := hot(escShards, escPer, 3)
		var promotes []Payment
		for _, h := range hots {
			promotes = append(promotes, promoteOp(h, escShards))
		}
		applyAll(engines, Epoch{Number: 1, Payments: promotes})

		rng := rand.New(rand.NewPCG(7, 7))
		pick := func() string {
			if rng.IntN(2) == 0 {
				return hots[rng.IntN(len(hots))]
			}
			return groups[rng.IntN(escShards)][rng.IntN(escPer)]
		}
		var keys []string
		for n := int64(2); n < 60; n++ {
			var ps []Payment
			for i := 0; i < 20; i++ {
				from, to := pick(), pick()
				if from == to {
					continue
				}
				key := fmt.Sprintf("k%d-%d", n, i)
				if len(keys) > 0 && rng.IntN(5) == 0 {
					key = keys[rng.IntN(len(keys))] // a retry
				} else {
					keys = append(keys, key)
				}
				ps = append(ps, Payment{Key: key, From: from, To: to, Amount: int64(1 + rng.IntN(120))})
			}
			applyAll(engines, Epoch{Number: n, Payments: ps})
		}
		if got, want := total(engines), int64(escShards*escPer)*escBal; got != want {
			t.Fatalf("total = %d, want %d", got, want)
		}
		slices := make(map[string]int64)
		for s, e := range engines {
			for a, v := range e.State.Slices {
				slices[fmt.Sprintf("%s@%d", a, s)] = v
			}
		}
		return mergeSnapshots(engines), slices
	}
	b1, s1 := run()
	b2, s2 := run()
	if !reflect.DeepEqual(b1, b2) || !reflect.DeepEqual(s1, s2) {
		t.Fatal("two runs of the same log diverged")
	}
}
