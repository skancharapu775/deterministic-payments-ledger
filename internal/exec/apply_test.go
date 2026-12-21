package exec

import (
	"math"
	"reflect"
	"sync"
	"testing"

	"math/rand/v2"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestApplyTransferSuccess(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 25, IdempotencyKey: "k1"})
	if !res.OK || res.Reason != "" {
		t.Fatalf("result = %+v, want ok", res)
	}
	if st.Balances["alice"] != 75 || st.Balances["bob"] != 65 {
		t.Fatalf("balances = %v", st.Balances)
	}
}

func TestApplyInsufficientFunds(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 101})
	if res.OK || res.Reason != ReasonInsufficientFunds {
		t.Fatalf("result = %+v", res)
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != 40 {
		t.Fatalf("state changed on rejection: %v", st.Balances)
	}
}

func TestApplyExactBalanceToZero(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 100})
	if !res.OK {
		t.Fatalf("result = %+v", res)
	}
	if st.Balances["alice"] != 0 || st.Balances["bob"] != 140 {
		t.Fatalf("balances = %v", st.Balances)
	}
}

func TestApplyWrongShard(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	cases := []Command{
		{Kind: KindTransfer, From: "alice", To: "carol", AmountCents: 10},
		{Kind: KindTransfer, From: "carol", To: "alice", AmountCents: 10},
		{Kind: KindTransfer, From: "carol", To: "dave", AmountCents: 10},
	}
	for _, cmd := range cases {
		res := Apply(st, cmd)
		if res.OK || res.Reason != ReasonWrongShard {
			t.Fatalf("cmd %+v result = %+v", cmd, res)
		}
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != 40 {
		t.Fatalf("state changed on wrong_shard: %v", st.Balances)
	}
}

func TestApplySelfTransferConservesMoney(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "alice", AmountCents: 30})
	if !res.OK {
		t.Fatalf("result = %+v", res)
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != 40 {
		t.Fatalf("self-transfer minted or moved money: %v", st.Balances)
	}
	res = Apply(st, Command{Kind: KindTransfer, From: "alice", To: "alice", AmountCents: 101})
	if res.OK || res.Reason != ReasonInsufficientFunds {
		t.Fatalf("result = %+v", res)
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != 40 {
		t.Fatalf("rejected self-transfer changed state: %v", st.Balances)
	}
}

func TestApplyInvalidAmountDoesNotMoveMoney(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	for _, amt := range []int64{0, -5} {
		res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: amt})
		if res.OK || res.Reason != ReasonInvalidAmount {
			t.Fatalf("amount %d result = %+v", amt, res)
		}
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != 40 {
		t.Fatalf("balances = %v", st.Balances)
	}
}

func TestApplyOverflow(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": math.MaxInt64 - 5}}
	res := Apply(st, Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 10})
	if res.OK || res.Reason != ReasonOverflow {
		t.Fatalf("result = %+v", res)
	}
	if st.Balances["alice"] != 100 || st.Balances["bob"] != math.MaxInt64-5 {
		t.Fatalf("state changed on overflow: %v", st.Balances)
	}
}

func TestApplyIdempotencyKeyNotEnforced(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 0}}
	cmd := Command{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 10, IdempotencyKey: "same"}
	if res := Apply(st, cmd); !res.OK {
		t.Fatal(res)
	}
	if res := Apply(st, cmd); !res.OK {
		t.Fatal(res)
	}
	if st.Balances["alice"] != 80 || st.Balances["bob"] != 20 {
		t.Fatalf("duplicate key was deduped: %v", st.Balances)
	}
}

func TestApplyBalanceAndDump(t *testing.T) {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40}}
	bal := Apply(st, Command{Kind: KindBalance, Account: "bob"})
	if !bal.OK || bal.BalanceCents != 40 {
		t.Fatalf("balance = %+v", bal)
	}
	missing := Apply(st, Command{Kind: KindBalance, Account: "carol"})
	if missing.OK || missing.Reason != ReasonWrongShard {
		t.Fatalf("missing = %+v", missing)
	}
	dump := Apply(st, Command{Kind: KindDumpState})
	if !dump.OK || !reflect.DeepEqual(dump.Balances, st.Balances) {
		t.Fatalf("dump = %v, state = %v", dump.Balances, st.Balances)
	}
	dump.Balances["alice"] = 0
	if st.Balances["alice"] != 100 {
		t.Fatal("dump shared the live map")
	}
}

func TestApplyDeterministicReplay(t *testing.T) {
	cmds := []Command{
		{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 30, IdempotencyKey: "a"},
		{Kind: KindTransfer, From: "alice", To: "bob", AmountCents: 1000, IdempotencyKey: "b"},
		{Kind: KindTransfer, From: "bob", To: "carol", AmountCents: 5, IdempotencyKey: "c"},
		{Kind: KindBalance, Account: "alice"},
		{Kind: KindDumpState},
		{Kind: KindTransfer, From: "bob", To: "alice", AmountCents: 10, IdempotencyKey: "d"},
	}
	left := replay(cmds)
	right := replay(cmds)
	if !reflect.DeepEqual(left.results, right.results) || !reflect.DeepEqual(left.final, right.final) {
		t.Fatalf("replay diverged\n left  %+v %v\n right %+v %v", left.results, left.final, right.results, right.final)
	}
	// 100-30, then a rejected overdraft, then bob pays carol 5 and alice 10.
	if left.final["alice"] != 80 || left.final["bob"] != 55 || left.final["carol"] != 15 {
		t.Fatalf("final = %v", left.final)
	}
}

type replayed struct {
	results []Result
	final   map[string]int64
}

func replay(cmds []Command) replayed {
	st := &State{Balances: map[string]int64{"alice": 100, "bob": 40, "carol": 10}}
	out := replayed{}
	for _, cmd := range cmds {
		res := Apply(st, cmd)
		// Drop the dump map from the comparison input by cloning so later
		// mutations cannot alias across replays.
		if res.Balances != nil {
			res.Balances = cloneBalances(res.Balances)
		}
		out.results = append(out.results, res)
	}
	out.final = cloneBalances(st.Balances)
	return out
}

func TestApplyRandomTransfersConserveMoney(t *testing.T) {
	const seed = 42
	final1 := runRandom(t, seed)
	final2 := runRandom(t, seed)
	if !reflect.DeepEqual(final1, final2) {
		t.Fatalf("same command sequence diverged\n%v\n%v", final1, final2)
	}
}

func runRandom(t *testing.T, seed uint64) map[string]int64 {
	t.Helper()
	const (
		shards = 4
		per    = 40
		start  = int64(1000)
	)
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	owned := groups[0]
	st := &State{Balances: make(map[string]int64, len(owned))}
	for _, id := range owned {
		st.Balances[id] = start
	}
	initial := sumBalances(st.Balances)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	foreign := groups[1][0]

	for i := 0; i < 5000; i++ {
		before := cloneBalances(st.Balances)
		cmd := Command{Kind: KindTransfer, IdempotencyKey: "n"}
		switch {
		case i%11 == 0:
			cmd.From = owned[rng.IntN(len(owned))]
			cmd.To = foreign
			cmd.AmountCents = 1 + rng.Int64N(50)
		case i%13 == 0:
			cmd.From = owned[rng.IntN(len(owned))]
			cmd.To = owned[rng.IntN(len(owned))]
			cmd.AmountCents = 0
		default:
			cmd.From = owned[rng.IntN(len(owned))]
			cmd.To = owned[rng.IntN(len(owned))]
			cmd.AmountCents = 1 + rng.Int64N(400)
		}
		res := Apply(st, cmd)
		if sumBalances(st.Balances) != initial {
			t.Fatalf("op %d conserved total changed: %d -> %d (%+v)", i, initial, sumBalances(st.Balances), cmd)
		}
		for id, bal := range st.Balances {
			if bal < 0 {
				t.Fatalf("op %d account %s balance %d", i, id, bal)
			}
		}
		if !res.OK && !reflect.DeepEqual(before, st.Balances) {
			t.Fatalf("op %d rejection %s mutated state", i, res.Reason)
		}
		if res.OK {
			if cmd.From != cmd.To {
				if st.Balances[cmd.From] != before[cmd.From]-cmd.AmountCents || st.Balances[cmd.To] != before[cmd.To]+cmd.AmountCents {
					t.Fatalf("op %d bad delta: before %v after %v cmd %+v", i, before, st.Balances, cmd)
				}
			} else if st.Balances[cmd.From] != before[cmd.From] {
				t.Fatalf("op %d self-transfer moved money", i)
			}
		}
	}
	return cloneBalances(st.Balances)
}

func TestExecutorSerializesConcurrentTransfers(t *testing.T) {
	st := &State{Balances: map[string]int64{"a": 1000, "b": 0}}
	cmds := make(chan Command, 128)
	done := make(chan struct{})
	go func() {
		Run(st, cmds)
		close(done)
	}()

	const n = 1000
	var wg sync.WaitGroup
	wg.Add(n)
	errCh := make(chan string, n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			reply := make(chan Result, 1)
			cmds <- Command{Kind: KindTransfer, From: "a", To: "b", AmountCents: 1, Reply: reply}
			res := <-reply
			if !res.OK {
				errCh <- res.Reason
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for reason := range errCh {
		t.Errorf("transfer failed: %s", reason)
	}
	close(cmds)
	<-done
	if st.Balances["a"] != 0 || st.Balances["b"] != 1000 {
		t.Fatalf("lost update: %+v", st.Balances)
	}
}

func TestSeedOwnership(t *testing.T) {
	const (
		shards = 4
		per    = 30
		start  = int64(25)
	)
	st, err := Seed(0, shards, per, start)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Balances) != per {
		t.Fatalf("seeded %d accounts, want %d", len(st.Balances), per)
	}
	var total int64
	for _, id := range groups[0] {
		if st.Balances[id] != start {
			t.Fatalf("account %s balance %d", id, st.Balances[id])
		}
		total += st.Balances[id]
	}
	if total != int64(per)*start {
		t.Fatalf("total %d", total)
	}
	for s := 1; s < shards; s++ {
		for _, id := range groups[s] {
			if _, ok := st.Balances[id]; ok {
				t.Fatalf("shard 0 holds %s owned by shard %d", id, s)
			}
		}
	}
	if _, err := Seed(-1, shards, per, start); err == nil {
		t.Fatal("expected error for bad shard id")
	}
	if _, err := Seed(0, shards, per, -1); err == nil {
		t.Fatal("expected error for negative balance")
	}
}

func cloneBalances(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func sumBalances(m map[string]int64) int64 {
	var s int64
	for _, v := range m {
		s += v
	}
	return s
}
