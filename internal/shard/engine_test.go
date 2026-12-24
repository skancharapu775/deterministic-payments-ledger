package shard

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestEpochGateHoldsGap(t *testing.T) {
	g := newEpochGate()
	if got := g.push(Epoch{Number: 2}); len(got) != 0 {
		t.Fatalf("released %v before epoch 1", got)
	}
	got := g.push(Epoch{Number: 1})
	if len(got) != 2 || got[0].Number != 1 || got[1].Number != 2 {
		t.Fatalf("ready = %+v", got)
	}
	if got := g.push(Epoch{Number: 3}); len(got) != 1 || got[0].Number != 3 {
		t.Fatalf("ready = %+v", got)
	}
	if got := g.push(Epoch{Number: 2}); len(got) != 0 {
		t.Fatalf("duplicate released: %+v", got)
	}
}

func TestEnginesDeterministicAcrossShards(t *testing.T) {
	epochs := sampleEpochs(t)
	a := runEngines(t, epochs)
	b := runEngines(t, epochs)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("two runs diverged\n%v\n%v", a, b)
	}
	rep := check.Evaluate(splitByShard(t, a, 2), 2, 8, 1000)
	if !rep.Pass {
		t.Fatalf("checker = %+v", rep)
	}
}

func TestFlushBeforeWaitAvoidsCrossShardDeadlock(t *testing.T) {
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	// Each shard is the payer in one payment and the payee in the other.
	// If either executor waits without first flushing its buffered decision,
	// both sides stall holding the verdict the other needs.
	ep := Epoch{Number: 1, Payments: []Payment{
		{Key: "a", From: groups[0][0], To: groups[1][0], Amount: 10},
		{Key: "b", From: groups[1][1], To: groups[0][1], Amount: 7},
	}}
	engines := startEngines(t, 2, 8, 1000)
	done := make(chan struct{})
	go func() {
		applyAll(engines, ep)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cross-shard epoch deadlocked; flush-before-wait is required")
	}
	got := mergeSnapshots(engines)
	if got[groups[0][0]] != 990 || got[groups[1][0]] != 1010 {
		t.Fatalf("first payment balances = %d %d", got[groups[0][0]], got[groups[1][0]])
	}
	if got[groups[1][1]] != 993 || got[groups[0][1]] != 1007 {
		t.Fatalf("second payment balances = %d %d", got[groups[1][1]], got[groups[0][1]])
	}
}

func TestOutOfOrderEpochsMatchInOrder(t *testing.T) {
	epochs := sampleEpochs(t)
	ordered := runEngines(t, epochs)
	reversedFeed := []Epoch{epochs[1], epochs[0], epochs[2]}
	// Feeding the gate out of order, then applying whatever it releases,
	// must match applying the epochs in number order.
	got := runEnginesGated(t, reversedFeed)
	if !reflect.DeepEqual(ordered, got) {
		t.Fatalf("gap buffering changed the result\nordered %v\ngated %v", ordered, got)
	}
}

func sampleEpochs(t *testing.T) []Epoch {
	t.Helper()
	groups, err := shardmap.Accounts(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	a0, a1 := groups[0][0], groups[0][1]
	b0, b1 := groups[1][0], groups[1][1]
	return []Epoch{
		{Number: 1, Payments: []Payment{
			{Key: "1", From: a0, To: a1, Amount: 10},
			{Key: "2", From: a0, To: b0, Amount: 7},
			{Key: "3", From: b1, To: a1, Amount: 3},
		}},
		{Number: 2, Payments: []Payment{
			{Key: "4", From: a1, To: b1, Amount: 4},
			{Key: "5", From: b0, To: b1, Amount: 2},
			{Key: "6", From: a0, To: b0, Amount: 100000}, // insufficient
		}},
		{Number: 3, Payments: []Payment{
			{Key: "7", From: b0, To: a0, Amount: 5},
		}},
	}
}

func runEngines(t *testing.T, epochs []Epoch) map[string]int64 {
	t.Helper()
	engines := startEngines(t, 2, 8, 1000)
	for _, ep := range epochs {
		applyAll(engines, ep)
	}
	return mergeSnapshots(engines)
}

func runEnginesGated(t *testing.T, feed []Epoch) map[string]int64 {
	t.Helper()
	engines := startEngines(t, 2, 8, 1000)
	gates := make([]*epochGate, len(engines))
	for i := range gates {
		gates[i] = newEpochGate()
	}
	for _, ep := range feed {
		// Every shard sees the same arrival order.
		var ready []Epoch
		for i := range engines {
			ready = gates[i].push(ep)
		}
		for _, ep := range ready {
			applyAll(engines, ep)
		}
	}
	return mergeSnapshots(engines)
}

func startEngines(t *testing.T, shards, per int, bal int64) []*Engine {
	t.Helper()
	engines := make([]*Engine, shards)
	for i := 0; i < shards; i++ {
		eng, err := NewEngine(i, shards, per, bal)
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

func applyAll(engines []*Engine, ep Epoch) {
	var wg sync.WaitGroup
	wg.Add(len(engines))
	for _, eng := range engines {
		go func(eng *Engine) {
			defer wg.Done()
			eng.ApplyEpoch(ep)
		}(eng)
	}
	wg.Wait()
}

func mergeSnapshots(engines []*Engine) map[string]int64 {
	out := make(map[string]int64)
	for _, eng := range engines {
		for k, v := range eng.Snapshot() {
			out[k] = v
		}
	}
	return out
}

func splitByShard(t *testing.T, all map[string]int64, shards int) []map[string]int64 {
	t.Helper()
	out := make([]map[string]int64, shards)
	for i := range out {
		out[i] = make(map[string]int64)
	}
	for id, bal := range all {
		out[shardmap.ShardOf(id, shards)][id] = bal
	}
	return out
}
