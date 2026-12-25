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

func rebalanceOp(account string, donor, recipient, divisor int) Payment {
	return Payment{Kind: pb.OpKind_OP_REBALANCE, Account: account, Donor: donor, Recipient: recipient, Divisor: divisor}
}

func sliceAt(t *testing.T, e *Engine, account string) int64 {
	t.Helper()
	v, ok := exec.SliceBalance(e.State, account)
	if !ok {
		t.Fatalf("shard %d has no slice of %s", e.ShardID, account)
	}
	return v
}

func TestRebalanceMovesAFractionOfTheDonorsSlice(t *testing.T) {
	engines, _, hot := escrowSetup(t, escShards)
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{rebalanceOp(hot, 1, 3, 2)}})
	if got := sliceAt(t, engines[1], hot); got != 125 {
		t.Fatalf("donor slice = %d, want 125", got)
	}
	if got := sliceAt(t, engines[3], hot); got != 375 {
		t.Fatalf("recipient slice = %d, want 375", got)
	}
	if got := sliceAt(t, engines[0], hot); got != 250 {
		t.Fatalf("bystander slice = %d, want 250", got)
	}
	if got, want := total(engines), int64(escShards*escPer)*escBal; got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
	// Divisor 1 gives the whole slice.
	applyAll(engines, Epoch{Number: 3, Payments: []Payment{rebalanceOp(hot, 3, 0, 1)}})
	if sliceAt(t, engines[3], hot) != 0 || sliceAt(t, engines[0], hot) != 625 {
		t.Fatalf("divisor 1: %d %d", sliceAt(t, engines[3], hot), sliceAt(t, engines[0], hot))
	}
}

func TestRebalanceNamingAShardWithoutASliceMovesNothing(t *testing.T) {
	engines, _, hot := escrowSetup(t, 2) // slices on shards 0 and 1
	before := total(engines)
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{
		rebalanceOp(hot, 0, 3, 2), // recipient has no slice
		rebalanceOp(hot, 3, 1, 2), // donor has no slice
		rebalanceOp(hot, 1, 1, 2), // donor is recipient
		rebalanceOp("nobody", 0, 1, 2),
	}})
	if sliceAt(t, engines[0], hot) != 500 || sliceAt(t, engines[1], hot) != 500 {
		t.Fatalf("an invalid rebalance moved money: %d %d", sliceAt(t, engines[0], hot), sliceAt(t, engines[1], hot))
	}
	if total(engines) != before {
		t.Fatal("money changed")
	}
}

func TestShardAsksOnceUntilTheRebalanceIsApplied(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	for _, e := range engines {
		e.RebalanceThreshold = 0.5
		e.RebalanceCooldown = 0
	}
	// Shard 2's slice is 250; draw it down to 100, below half of 250.
	payee := groups[2][1]
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{{Key: "a", From: hot, To: payee, Amount: 150}}})
	for s, e := range engines {
		reqs := e.RebalanceRequests()
		if s == 2 {
			if len(reqs) != 1 || reqs[0] != (RebalanceRequest{Account: hot, Shard: 2}) {
				t.Fatalf("shard 2 requests = %+v", reqs)
			}
		} else if len(reqs) != 0 {
			t.Fatalf("shard %d asked without being short: %+v", s, reqs)
		}
	}
	// Still short, but a request is outstanding.
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 0 {
		t.Fatalf("asked twice: %+v", reqs)
	}
	// The sequencer logs the rebalance. Once applied, the shard is topped up
	// and answered, and asks again only if it falls short again.
	applyAll(engines, Epoch{Number: 3, Payments: []Payment{rebalanceOp(hot, 0, 2, 2)}})
	if got := sliceAt(t, engines[2], hot); got != 225 {
		t.Fatalf("slice after top-up = %d, want 225", got)
	}
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 0 {
		t.Fatalf("asked although topped up: %+v", reqs)
	}
	applyAll(engines, Epoch{Number: 4, Payments: []Payment{{Key: "b", From: hot, To: payee, Amount: 200}}})
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 1 {
		t.Fatalf("did not ask again after falling short: %+v", reqs)
	}
}

func TestNoRequestsWhenThresholdIsZero(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{{Key: "a", From: hot, To: groups[2][1], Amount: 249}}})
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 0 {
		t.Fatalf("requests = %+v with the threshold off", reqs)
	}
}

func TestNoRequestWithoutADrawOnTheSlice(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	for _, e := range engines {
		e.RebalanceThreshold = 0.5
		e.RebalanceCooldown = 0
	}
	// Move shard 2's slice below the threshold by rebalance alone, with no
	// payment touching it: nothing is short, so nothing asks.
	applyAll(engines, Epoch{Number: 2, Payments: []Payment{rebalanceOp(hot, 2, 0, 1)}})
	if sliceAt(t, engines[2], hot) != 0 {
		t.Fatal("setup: slice not emptied")
	}
	for s, e := range engines {
		if reqs := e.RebalanceRequests(); len(reqs) != 0 {
			t.Fatalf("shard %d asked with no draw on its slice: %+v", s, reqs)
		}
	}
	// A rejected payment is a draw: the shard now has a reason to ask.
	applyAll(engines, Epoch{Number: 3, Payments: []Payment{{Key: "a", From: hot, To: groups[2][1], Amount: 5}}})
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 1 {
		t.Fatalf("no request after a rejected draw: %+v", reqs)
	}
}

func TestRequestsWaitOutTheCooldown(t *testing.T) {
	engines, groups, hot := escrowSetup(t, escShards)
	for _, e := range engines {
		e.RebalanceThreshold = 0.5
		e.RebalanceCooldown = 5
	}
	draw := func(n int64) {
		applyAll(engines, Epoch{Number: n, Payments: []Payment{{Key: fmt.Sprint("k", n), From: hot, To: groups[2][1], Amount: 200}}})
	}
	draw(2)
	if len(engines[2].RebalanceRequests()) != 1 {
		t.Fatal("no first request")
	}
	applyAll(engines, Epoch{Number: 3, Payments: []Payment{rebalanceOp(hot, 0, 2, 1000000)}}) // answers it with nothing
	draw(4)
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 0 {
		t.Fatalf("asked again 2 epochs after the last request: %+v", reqs)
	}
	draw(8)
	if reqs := engines[2].RebalanceRequests(); len(reqs) != 1 {
		t.Fatalf("did not ask once the cooldown passed: %+v", reqs)
	}
}
