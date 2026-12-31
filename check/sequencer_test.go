package check

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

const (
	nShards = 4
	nPer    = 8
	nStart  = int64(1000)
)

func params(window int64) Params {
	return Params{NumShards: nShards, AccountsPerShard: nPer, StartingBalance: nStart, DedupeEpochs: window}
}

func transfer(key, from, to string, amt int64) *pb.Payment {
	return &pb.Payment{IdempotencyKey: key, From: from, To: to, AmountCents: amt}
}

func promote(account string) *pb.Payment {
	return &pb.Payment{Kind: pb.OpKind_OP_PROMOTE, Account: account, Slices: nShards}
}

func rebalance(account string, donor, recipient, divisor int32) *pb.Payment {
	return &pb.Payment{Kind: pb.OpKind_OP_REBALANCE, Account: account, Donor: donor, Recipient: recipient, Divisor: divisor}
}

func epoch(n int64, ops ...*pb.Payment) *pb.Epoch { return &pb.Epoch{Number: n, Payments: ops} }

// runEngines applies the log on real shard engines wired together in memory and
// returns their dumps.
func runEngines(t *testing.T, epochs []*pb.Epoch, window int64) []Dump {
	t.Helper()
	engines := make([]*shard.Engine, nShards)
	for i := range engines {
		eng, err := shard.NewEngineWith(i, nShards, nPer, nStart, shard.Options{DedupeEpochs: window})
		if err != nil {
			t.Fatal(err)
		}
		engines[i] = eng
	}
	for _, eng := range engines {
		eng.SendBatch = func(dest int, ds []shard.Decision) {
			for _, d := range ds {
				engines[dest].DeliverDecision(d)
			}
		}
	}
	for _, ep := range epochs {
		var wg sync.WaitGroup
		for _, eng := range engines {
			wg.Add(1)
			go func() { defer wg.Done(); eng.ApplyEpoch(shard.EpochFromProto(ep)) }()
		}
		wg.Wait()
	}
	dumps := make([]Dump, nShards)
	for i, eng := range engines {
		d := Dump{Balances: map[string]int64{}, Slices: map[string]int64{}, Applied: eng.State.Applied.Snapshot()}
		for k, v := range eng.State.Balances {
			d.Balances[k] = v
		}
		for k, v := range eng.State.Slices {
			d.Slices[k] = v
		}
		if d.Applied == nil {
			d.Applied = map[string]exec.AppliedEntry{}
		}
		dumps[i] = d
	}
	return dumps
}

func workload(t *testing.T) []*pb.Epoch {
	t.Helper()
	groups, _ := shardmap.Accounts(nShards, nPer)
	hots, _ := shardmap.Hottest(nShards, nPer, 3)
	epochs := []*pb.Epoch{epoch(1, promote(hots[0]), promote(hots[1]), promote(hots[2]))}
	rng := rand.New(rand.NewPCG(3, 4))
	pick := func() string {
		if rng.IntN(2) == 0 {
			return hots[rng.IntN(len(hots))]
		}
		return groups[rng.IntN(nShards)][rng.IntN(nPer)]
	}
	var sent []*pb.Payment
	for n := int64(2); n < 80; n++ {
		var ops []*pb.Payment
		if n%9 == 0 {
			ops = append(ops, rebalance(hots[rng.IntN(3)], int32(rng.IntN(nShards)), int32(rng.IntN(nShards)), int32(1+rng.IntN(3))))
		}
		if n%11 == 0 {
			ops = append(ops, &pb.Payment{Kind: pb.OpKind_OP_READ, Account: hots[0]})
		}
		for i := 0; i < 25; i++ {
			from, to := pick(), pick()
			if from == to {
				continue
			}
			// A retry repeats the whole payment under its key.
			if len(sent) > 0 && rng.IntN(5) == 0 {
				ops = append(ops, sent[rng.IntN(len(sent))])
				continue
			}
			p := transfer(fmt.Sprintf("k%d-%d", n, i), from, to, int64(1+rng.IntN(150)))
			sent = append(sent, p)
			ops = append(ops, p)
		}
		epochs = append(epochs, epoch(n, ops...))
	}
	return epochs
}

func invariant(rep Report, id string) *Invariant {
	for i := range rep.Invariants {
		if rep.Invariants[i].ID == id {
			return &rep.Invariants[i]
		}
	}
	return nil
}

func TestReplayMatchesRealEngines(t *testing.T) {
	epochs := workload(t)
	const window = 20
	dumps := runEngines(t, epochs, window)
	rep := EvaluateSequencer(dumps, epochs, params(window))
	if !rep.Pass {
		t.Fatalf("report = %+v", rep.Invariants)
	}
	for _, id := range []string{"I1", "I2", "ACCOUNTS", "I3", "I5"} {
		if inv := invariant(rep, id); inv == nil || !inv.Pass {
			t.Fatalf("%s = %+v", id, inv)
		}
	}
	e := rep.Escrow
	if e == nil || e.Promotes != 3 || e.Rebalances == 0 || e.Reads == 0 || e.Duplicates == 0 || e.Applied+e.Duplicates != e.Transfers {
		t.Fatalf("stats = %+v", e)
	}
}

func TestI3CatchesADivergedShard(t *testing.T) {
	epochs := workload(t)
	for name, tamper := range map[string]func([]Dump){
		"balance": func(d []Dump) {
			for k := range d[1].Balances {
				d[1].Balances[k]++
				return
			}
		},
		"slice": func(d []Dump) {
			for k := range d[2].Slices {
				d[2].Slices[k]--
				return
			}
		},
		"applied": func(d []Dump) {
			for k := range d[0].Applied {
				delete(d[0].Applied, k)
				return
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dumps := runEngines(t, epochs, 20)
			tamper(dumps)
			rep := EvaluateSequencer(dumps, epochs, params(20))
			if inv := invariant(rep, "I3"); rep.Pass || inv == nil || inv.Pass {
				t.Fatalf("I3 passed a tampered %s: %+v", name, rep.Invariants)
			}
		})
	}
}

func TestI5WindowEdges(t *testing.T) {
	groups, _ := shardmap.Accounts(nShards, nPer)
	a, b := groups[0][0], groups[1][0]
	const window = 3
	// Applied in epoch 1. Epoch 4 = 1+window is still a duplicate; epoch 5 is
	// outside the window and applies again.
	epochs := []*pb.Epoch{
		epoch(1, transfer("k", a, b, 10)),
		epoch(2, transfer("k", a, b, 10)),
		epoch(4, transfer("k", a, b, 10)),
		epoch(5, transfer("k", a, b, 10)),
		epoch(6, transfer("k", a, b, 10)), // duplicate of the epoch-5 application
	}
	dumps := runEngines(t, epochs, window)
	rep := EvaluateSequencer(dumps, epochs, params(window))
	if !rep.Pass {
		t.Fatalf("report = %+v", rep.Invariants)
	}
	if got := dumps[0].Balances[a]; got != nStart-20 {
		t.Fatalf("payer = %d, want two applications (epochs 1 and 5): %d", got, nStart-20)
	}
	if rep.Escrow.Duplicates != 3 {
		t.Fatalf("duplicates = %d, want 3", rep.Escrow.Duplicates)
	}
}

func TestI5CatchesATooShortDedupeWindow(t *testing.T) {
	groups, _ := shardmap.Accounts(nShards, nPer)
	a, b := groups[0][0], groups[1][0]
	epochs := []*pb.Epoch{
		epoch(1, transfer("k", a, b, 10)),
		epoch(9, transfer("k", a, b, 10)), // a retry eight epochs later
	}
	// Shards run with window 3 but the operator believes 10: the retry
	// applies a second time, which I5 flags.
	dumps := runEngines(t, epochs, 3)
	rep := EvaluateSequencer(dumps, epochs, Params{NumShards: nShards, AccountsPerShard: nPer, StartingBalance: nStart, DedupeEpochs: 3})
	if !rep.Pass {
		t.Fatalf("self-consistent window should pass: %+v", rep.Invariants)
	}
	replayed, _ := ReplayLog(epochs, params(3), false)
	inv, _ := checkI5(epochs, replayed, Params{DedupeEpochs: 10})
	if inv.Pass || !strings.Contains(inv.Detail, `key "k"`) {
		t.Fatalf("I5 = %+v, want a double-application violation", inv)
	}
}

func TestFalseRejectionsCountOnlyWhatWholeBalancesWouldAccept(t *testing.T) {
	groups, _ := shardmap.Accounts(nShards, nPer)
	hot, _ := shardmap.Hottest(nShards, nPer, 1)
	epochs := []*pb.Epoch{
		epoch(1, promote(hot[0])),
		epoch(2,
			// Slice on shard 1 holds 250 of the 1000. 300 fits the account
			// but not the slice: a false rejection.
			transfer("a", hot[0], groups[1][1], 300),
			// 2000 fits nowhere: rejected either way, not false.
			transfer("b", hot[0], groups[2][1], 2000),
			// 100 fits the slice: accepted.
			transfer("c", hot[0], groups[3][1], 100),
		),
	}
	dumps := runEngines(t, epochs, 100)
	rep := EvaluateSequencer(dumps, epochs, params(100))
	if !rep.Pass {
		t.Fatalf("report = %+v", rep.Invariants)
	}
	e := rep.Escrow
	if e.SliceInsufficient != 2 || e.FalseRejections != 1 || e.Applied != 3 {
		t.Fatalf("stats = %+v, want 2 slice_insufficient, 1 false, 3 applied", e)
	}
	if e.FalseRejectionRate < 0.33 || e.FalseRejectionRate > 0.34 {
		t.Fatalf("rate = %v", e.FalseRejectionRate)
	}
}

func TestEvaluateDumpsCountsSlicesAndOverrides(t *testing.T) {
	groups, _ := shardmap.Accounts(2, 2)
	hot, _ := shardmap.Hottest(2, 2, 1)
	dumps := []Dump{
		{Balances: map[string]int64{groups[0][0]: 600, groups[0][1]: 10}},
		{Balances: map[string]int64{groups[1][0]: 10, groups[1][1]: 10}, Slices: map[string]int64{hot[0]: 400}},
	}
	p := Params{NumShards: 2, AccountsPerShard: 2, StartingBalance: 10, Overrides: map[string]int64{hot[0]: 1000}}
	if rep := EvaluateDumps(dumps, p); !rep.Pass || rep.ExpectedTotalCents != 1030 {
		t.Fatalf("report = %+v (expected total 3*10 + 1000)", rep)
	}
	dumps[1].Slices[hot[0]] = -1
	if rep := EvaluateDumps(dumps, p); rep.Pass || invariant(rep, "I1").Pass {
		t.Fatalf("a negative slice passed: %+v", rep.Invariants)
	}
}

func TestReplayPlainTransfersWithoutEscrow(t *testing.T) {
	groups, _ := shardmap.Accounts(nShards, nPer)
	epochs := []*pb.Epoch{epoch(1,
		transfer("1", groups[0][0], groups[1][0], 10),
		transfer("2", groups[0][0], groups[0][1], 5),
		transfer("3", groups[1][1], groups[0][2], 100000),
	)}
	r, err := ReplayLog(epochs, params(10), false)
	if err != nil {
		t.Fatal(err)
	}
	bal := MergeDumps([]map[string]int64{r.States[0].Balances, r.States[1].Balances})
	if bal[groups[0][0]] != nStart-15 || bal[groups[1][0]] != nStart+10 || bal[groups[0][1]] != nStart+5 {
		t.Fatalf("balances = %v", bal)
	}
	if bal[groups[1][1]] != nStart {
		t.Fatalf("a rejected transfer moved the payer: %d", bal[groups[1][1]])
	}
	if inv := CompareI3(bal, bal); !inv.Pass {
		t.Fatalf("identical maps failed: %+v", inv)
	}
	bad := MergeDumps([]map[string]int64{bal})
	bad[groups[0][0]] = 0
	if inv := CompareI3(bal, bad); inv.Pass {
		t.Fatal("expected I3 failure")
	}
}

func TestI4RejectsShortDumpList(t *testing.T) {
	inv := CheckI4([]Dump{{}, {}, {}, {}}, Params{NumShards: 4, Replicas: 3})
	if inv.Pass {
		t.Fatal("I4 passed a dump list that is not shards x replicas")
	}
}
