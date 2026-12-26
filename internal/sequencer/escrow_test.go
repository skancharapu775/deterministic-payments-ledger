package sequencer

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func dumpTotals(t *testing.T, clients []pb.LedgerClient) (balances, slices int64) {
	t.Helper()
	for _, c := range clients {
		st, err := c.DumpState(context.Background(), &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range st.GetBalances() {
			balances += v
		}
		for _, v := range st.GetSlices() {
			slices += v
		}
	}
	return balances, slices
}

func TestEscrowPromotesAtStartAndSinglesOutHotPayments(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	hot, err := shardmap.Hottest(shards, per, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{EscrowStatic, EscrowStaticPeriodic, EscrowOn} {
		t.Run(mode, func(t *testing.T) {
			seq, clients := startSeq(t, shards, per, start, Config{Escrow: mode, HotAccounts: hot})
			groups, _ := shardmap.Accounts(shards, per)
			submit := func(key, from, to string, amt int64) *pb.TransferResult {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				res, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: key, From: from, To: to, AmountCents: amt})
				if err != nil {
					t.Fatalf("%s: %v", key, err)
				}
				return res
			}

			// The promote epoch ran before any payment: the hot account is
			// split 500/500 across the two shards.
			if res := submit("a", hot[0], groups[1][1], 200); !res.GetOk() {
				t.Fatalf("hot to shard 1 = %+v", res)
			}
			if res := submit("b", hot[0], groups[0][1], 200); !res.GetOk() {
				t.Fatalf("hot to shard 0 = %+v", res)
			}
			// 500 held on shard 1's slice, 200 already drawn: 400 > 300.
			if res := submit("c", hot[0], groups[1][2], 400); res.GetOk() || res.GetReason() != "slice_insufficient" {
				t.Fatalf("overdraw of the slice = %+v, want slice_insufficient", res)
			}
			// A payment into the hot account lands on the payer's shard.
			if res := submit("d", groups[1][3], hot[0], 50); !res.GetOk() {
				t.Fatalf("into hot = %+v", res)
			}
			// Retry the first payment: same key, no second debit.
			if res := submit("a", hot[0], groups[1][1], 200); !res.GetOk() || !res.GetDuplicate() {
				t.Fatalf("retry = %+v, want duplicate ok", res)
			}

			// Every cent is somewhere: the hot account is 1000 in slices, the
			// rest are plain balances.
			bal, sl := dumpTotals(t, clients)
			if bal+sl != int64(shards*per)*start {
				t.Fatalf("balances %d + slices %d != %d", bal, sl, int64(shards*per)*start)
			}
			// One slice is not on the home shard.
			if sl == 0 {
				t.Fatal("no slices on any shard: the promotion did not happen")
			}
		})
	}
}

func TestOffModeNeverPromotes(t *testing.T) {
	_, clients := startSeq(t, 2, 8, 1000, Config{Escrow: EscrowOff})
	if _, sl := dumpTotals(t, clients); sl != 0 {
		t.Fatalf("slices = %d with escrow off", sl)
	}
}

func TestUnknownEscrowModeIsRejected(t *testing.T) {
	if _, err := Start(Config{ShardAddrs: []string{"a"}, NumShards: 1, LogPath: t.TempDir() + "/l", Escrow: "bogus"}); err == nil {
		t.Fatal("bogus escrow mode accepted")
	}
}

// A shard that runs short of a hot account's slice asks; the sequencer logs a
// REBALANCE choosing the donor and amount; replaying the log from scratch
// rebuilds exactly the state the live shards reached.
func TestOnModeRebalancesAndTheLogReplaysToTheSameState(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	hot, _ := shardmap.Hottest(shards, per, 1)
	seq, clients := startSeqWith(t, shards, per, start,
		Config{Escrow: EscrowOn, HotAccounts: hot},
		shard.Options{RebalanceThreshold: 0.5})
	logPath := seq.cfg.LogPath
	groups, _ := shardmap.Accounts(shards, per)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Shard 1's slice starts at 500; drawing 300 leaves 200 < 250.
	res, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: "a", From: hot[0], To: groups[1][1], AmountCents: 300})
	if err != nil || !res.GetOk() {
		t.Fatalf("payment = %+v %v", res, err)
	}
	sliceOn1 := func() int64 {
		st, err := clients[1].DumpState(context.Background(), &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		return st.GetSlices()[hot[0]]
	}
	deadline := time.Now().Add(3 * time.Second)
	for sliceOn1() <= 200 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := sliceOn1(); got != 450 {
		t.Fatalf("shard 1 slice = %d after the rebalance, want 450 (200 + half of shard 0's 500)", got)
	}

	epochs, err := epochlog.ReadAll(logPath)
	if err != nil {
		t.Fatal(err)
	}
	var rebalances int
	for _, ep := range epochs {
		for _, p := range ep.GetPayments() {
			if p.GetKind() == pb.OpKind_OP_REBALANCE {
				rebalances++
				if p.GetRecipient() != 1 || p.GetDonor() != 0 || p.GetDivisor() != 2 {
					t.Fatalf("logged rebalance = %+v", p)
				}
			}
		}
	}
	if rebalances != 1 {
		t.Fatalf("log holds %d rebalances, want 1", rebalances)
	}

	// Replay the log on fresh engines.
	engines := wiredEngines(t, shards, per, start)
	for _, ep := range epochs {
		var wg sync.WaitGroup
		for _, eng := range engines {
			wg.Add(1)
			go func() { defer wg.Done(); eng.ApplyEpoch(shard.EpochFromProto(ep)) }()
		}
		wg.Wait()
	}
	for i, eng := range engines {
		live, err := clients[i].DumpState(context.Background(), &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(eng.State.Balances, live.GetBalances()) {
			t.Fatalf("shard %d balances differ after replay", i)
		}
		if len(eng.State.Slices) != len(live.GetSlices()) || (len(live.GetSlices()) > 0 && !reflect.DeepEqual(eng.State.Slices, live.GetSlices())) {
			t.Fatalf("shard %d slices differ after replay: %v vs %v", i, eng.State.Slices, live.GetSlices())
		}
	}
}

func TestRebalanceRequestsAreIgnoredOutsideOnMode(t *testing.T) {
	for _, mode := range []string{EscrowStatic, EscrowStaticPeriodic} {
		s := &Sequencer{cfg: Config{Escrow: mode}, donorTurn: map[string]int{}}
		s.queueRebalance("x", 0)
		if len(s.sysOps) != 0 {
			t.Fatalf("%s queued a rebalance", mode)
		}
	}
}

func wiredEngines(t *testing.T, shards, per int, start int64) []*shard.Engine {
	t.Helper()
	engines := make([]*shard.Engine, shards)
	for i := range engines {
		eng, err := shard.NewEngine(i, shards, per, start)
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
	return engines
}

func applyOn(engines []*shard.Engine, ep shard.Epoch) {
	var wg sync.WaitGroup
	for _, eng := range engines {
		wg.Add(1)
		go func() { defer wg.Done(); eng.ApplyEpoch(ep) }()
	}
	wg.Wait()
}

func TestEvenOutOpsEqualiseSkewedSlices(t *testing.T) {
	for _, shards := range []int{2, 3, 4, 5} {
		const per, start = 8, int64(1000)
		engines := wiredEngines(t, shards, per, start)
		hot, _ := shardmap.Hottest(shards, per, 1)
		groups, _ := shardmap.Accounts(shards, per)
		tab := escrow.NewTable(shards)
		tab.Promote(hot[0], shards)

		applyOn(engines, shard.Epoch{Number: 1, Payments: []shard.Payment{{Kind: pb.OpKind_OP_PROMOTE, Account: hot[0], Slices: shards}}})
		// Skew the slices: every shard but the last is drawn down by a
		// different amount.
		var skew []shard.Payment
		for s := 0; s < shards-1; s++ {
			skew = append(skew, shard.Payment{Key: fmt.Sprint(s), From: hot[0], To: groups[s][1], Amount: int64(30 * (s + 1))})
		}
		applyOn(engines, shard.Epoch{Number: 2, Payments: skew})

		var ops []shard.Payment
		for _, p := range evenOutOps(tab) {
			ops = append(ops, shard.EpochFromProto(&pb.Epoch{Payments: []*pb.Payment{p.op}}).Payments[0])
		}
		applyOn(engines, shard.Epoch{Number: 3, Payments: ops})

		var sum, lo, hi int64
		lo = 1 << 62
		for _, e := range engines {
			v, _ := exec.SliceBalance(e.State, hot[0])
			sum += v
			lo, hi = min(lo, v), max(hi, v)
		}
		want := start - int64(30*(shards-1)*shards/2)
		if sum != want {
			t.Fatalf("%d shards: slices sum to %d, want %d", shards, sum, want)
		}
		if hi-lo > int64(shards) {
			t.Fatalf("%d shards: slices span %d..%d, not even", shards, lo, hi)
		}
	}
}

func TestStaticPeriodicFiresEveryNthEpoch(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	hot, _ := shardmap.Hottest(shards, per, 1)
	seq, _ := startSeq(t, shards, per, start, Config{Escrow: EscrowStaticPeriodic, HotAccounts: hot, RebalanceEveryEpochs: 5})
	groups, _ := shardmap.Accounts(shards, per)
	// Keep epochs closing so the counter passes a few multiples of five.
	for i := 0; i < 40; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: fmt.Sprint(i), From: groups[0][1], To: groups[1][1], AmountCents: 1})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	epochs, err := epochlog.ReadAll(seq.cfg.LogPath)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, ep := range epochs {
		has := false
		for _, p := range ep.GetPayments() {
			if p.GetKind() == pb.OpKind_OP_REBALANCE {
				has = true
			}
		}
		if has != (ep.GetNumber()%5 == 0) {
			t.Fatalf("epoch %d: rebalance ops present = %v", ep.GetNumber(), has)
		}
		if has {
			seen++
		}
	}
	if seen == 0 {
		t.Fatal("no periodic rebalance was logged")
	}
}

func TestReadSumsSlicesAndSeesEarlierOperations(t *testing.T) {
	const shards, per, start = 3, 8, int64(1000)
	hot, _ := shardmap.Hottest(shards, per, 1)
	seq, _ := startSeq(t, shards, per, start, Config{Escrow: EscrowStatic, HotAccounts: hot})
	groups, _ := shardmap.Accounts(shards, per)
	read := func(account string) int64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := seq.Read(ctx, &pb.BalanceRequest{Account: account})
		if err != nil {
			t.Fatalf("read %s: %v", account, err)
		}
		return res.GetBalanceCents()
	}
	pay := func(key, from, to string, amt int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if res, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: key, From: from, To: to, AmountCents: amt}); err != nil || !res.GetOk() {
			t.Fatalf("pay %s = %+v %v", key, res, err)
		}
	}
	if got := read(hot[0]); got != start {
		t.Fatalf("hot account = %d, want %d: three slices should sum to the whole", got, start)
	}
	pay("a", hot[0], groups[1][1], 100)
	pay("b", groups[2][1], hot[0], 40)
	if got := read(hot[0]); got != start-100+40 {
		t.Fatalf("hot account = %d, want %d", got, start-60)
	}
	if got := read(groups[1][1]); got != start+100 {
		t.Fatalf("plain account = %d, want %d", got, start+100)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := seq.Read(ctx, &pb.BalanceRequest{Account: "nobody"}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown account err = %v, want NotFound", err)
	}
}

// Rebalancing keeps the sequencer closing epochs even when no client is
// sending. Stopping it must not leave an epoch in the log that the shards were
// never sent: a replay of the log would then disagree with the live state.
func TestCloseNeverLeavesALoggedEpochUnsent(t *testing.T) {
	const shards, per, start = 3, 8, int64(1000)
	hot, _ := shardmap.Hottest(shards, per, 2)
	groups, _ := shardmap.Accounts(shards, per)
	for i := 0; i < 12; i++ {
		seq, clients := startSeqWith(t, shards, per, start,
			Config{Escrow: EscrowOn, HotAccounts: hot},
			shard.Options{RebalanceThreshold: 0.99})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// Draw a slice below the threshold so shards keep asking for top-ups.
		if _, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: "a", From: hot[0], To: groups[1][1], AmountCents: 50}); err != nil {
			t.Fatal(err)
		}
		cancel()
		time.Sleep(time.Duration(3+i*3) * time.Millisecond)
		seq.Close()

		p := check.Params{NumShards: shards, AccountsPerShard: per, StartingBalance: start, DedupeEpochs: exec.DefaultDedupeEpochs}
		deadline := time.Now().Add(3 * time.Second)
		var rep check.Report
		for time.Now().Before(deadline) {
			epochs, err := epochlog.ReadAll(seq.cfg.LogPath)
			if err != nil {
				t.Fatal(err)
			}
			dumps := make([]check.Dump, shards)
			for s, c := range clients {
				st, err := c.DumpState(context.Background(), &pb.Empty{})
				if err != nil {
					t.Fatal(err)
				}
				dumps[s] = check.DumpFromProto(st)
			}
			rep = check.EvaluateSequencer(dumps, epochs, p)
			if rep.Pass {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !rep.Pass {
			t.Fatalf("iteration %d: after Close the log and the shards disagree: %+v", i, rep.Invariants)
		}
	}
}

// With nobody sending, rebalancing must settle. A slice below the threshold
// that nothing is drawing on has no reason to ask again, and top-ups that
// merely shuffle money between slices must not keep the sequencer cutting
// epochs forever.
func TestIdleClusterStopsRebalancing(t *testing.T) {
	const shards, per, start = 3, 8, int64(1000)
	hot, _ := shardmap.Hottest(shards, per, 2)
	groups, _ := shardmap.Accounts(shards, per)
	seq, _ := startSeqWith(t, shards, per, start,
		Config{Escrow: EscrowOn, HotAccounts: hot},
		shard.Options{RebalanceThreshold: 0.99})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: "a", From: hot[0], To: groups[1][1], AmountCents: 50}); err != nil {
		t.Fatal(err)
	}
	epochCount := func() int64 {
		seq.mu.Lock()
		defer seq.mu.Unlock()
		return seq.next
	}
	time.Sleep(500 * time.Millisecond) // let the top-ups finish
	before := epochCount()
	time.Sleep(500 * time.Millisecond)
	if after := epochCount(); after != before {
		t.Fatalf("an idle cluster closed %d more epochs in 500ms: rebalancing never settles", after-before)
	}
}
