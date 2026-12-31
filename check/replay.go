package check

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// Params describe the run being checked. They must match what the shards and
// the sequencer ran with.
type Params struct {
	NumShards        int
	AccountsPerShard int
	StartingBalance  int64
	// Overrides are the per-account starting balances (the sized hot accounts).
	Overrides map[string]int64
	// DedupeEpochs is the fallback window for logs with no close time.
	DedupeEpochs int64
	// DedupeWindow is the shards' idempotency-key retention when the log
	// carries epoch close times. Zero uses exec.DefaultDedupeWindow.
	DedupeWindow time.Duration
	// Replicas is the number of processes per shard. I4 compares their digests.
	Replicas int
}

// Dump is one shard's state as returned by DumpState.
type Dump struct {
	Balances map[string]int64
	// Slices are the shard's non-owner escrow slices.
	Slices map[string]int64
	// Applied is the shard's idempotency table.
	Applied map[string]exec.AppliedEntry
	// TermLog is the term recorded with each applied epoch (I6).
	TermLog     []*pb.TermApply
	Digest      string
	DigestEpoch int64
}

// DumpFromProto converts a DumpState response.
func DumpFromProto(st *pb.State) Dump {
	d := Dump{
		Balances: st.GetBalances(),
		Slices:   st.GetSlices(),
		Applied:  make(map[string]exec.AppliedEntry, len(st.GetApplied())),
	}
	if d.Balances == nil {
		d.Balances = map[string]int64{}
	}
	for k, v := range st.GetApplied() {
		d.Applied[k] = exec.AppliedEntry{OK: v.GetOk(), Reason: v.GetReason(), Epoch: v.GetEpoch(), AppliedAt: v.GetAppliedUnixNano()}
	}
	d.TermLog = append([]*pb.TermApply(nil), st.GetTermLog()...)
	d.Digest = st.GetDigest()
	d.DigestEpoch = st.GetDigestEpoch()
	return d
}

// OpID names one operation in the log.
type OpID struct {
	Epoch int64
	Index int
}

// Outcome is what the reference replay decided for one transfer.
type Outcome struct {
	OK        bool
	Reason    string
	Duplicate bool
}

// Counts tally the operations in a log.
type Counts struct {
	Epochs     int
	Promotes   int
	Rebalances int
	Reads      int
	Transfers  int // transfer occurrences, retries included
}

// Replayed is the result of replaying a log on the reference ledger.
type Replayed struct {
	// States holds one reference state per shard, in the same shape the shards
	// keep: owner slices in Balances, other slices in Slices.
	States   []*exec.State
	Outcomes map[OpID]Outcome
	Counts   Counts
}

// ReplayLog applies the epoch log to N reference shard states, one after
// another, with no goroutines and no RPC. It uses the same routing rule
// (escrow.Table.Route) and the same pure debit, credit and slice steps as the
// shard engines, so any difference from the live dump is a difference in
// ordering or messaging, not in arithmetic.
//
// With noEscrow set, PROMOTE and REBALANCE do nothing: the same transfers run
// against whole balances. Comparing that run with the escrow run is how false
// rejections are counted.
func ReplayLog(epochs []*pb.Epoch, p Params, noEscrow bool) (*Replayed, error) {
	n := p.NumShards
	states := make([]*exec.State, n)
	for i := range states {
		st, err := exec.SeedWith(i, n, p.AccountsPerShard, p.StartingBalance, p.Overrides)
		if err != nil {
			return nil, err
		}
		st.Applied = exec.NewAppliedTable()
		states[i] = st
	}
	table := escrow.NewTable(n)
	r := &Replayed{States: states, Outcomes: make(map[OpID]Outcome)}
	window := p.DedupeWindow
	if window <= 0 {
		window = exec.DefaultDedupeWindow
	}
	for _, ep := range epochs {
		r.Counts.Epochs++
		for _, st := range states {
			if ep.GetClosedUnixNano() != 0 {
				st.Applied.ExpireBefore(ep.GetClosedUnixNano(), window)
			} else {
				st.Applied.Expire(ep.GetNumber(), p.DedupeEpochs)
			}
		}
		for i, op := range ep.GetPayments() {
			id := OpID{Epoch: ep.GetNumber(), Index: i}
			switch op.GetKind() {
			case pb.OpKind_OP_PROMOTE:
				r.Counts.Promotes++
				if !noEscrow {
					replayPromote(states, table, op)
				}
			case pb.OpKind_OP_REBALANCE:
				r.Counts.Rebalances++
				if !noEscrow {
					replayRebalance(states, table, op)
				}
			case pb.OpKind_OP_READ:
				r.Counts.Reads++
			default:
				r.Counts.Transfers++
				r.Outcomes[id] = replayTransfer(states, table, op, ep.GetNumber(), ep.GetClosedUnixNano())
			}
		}
	}
	return r, nil
}

func replayPromote(states []*exec.State, t *escrow.Table, op *pb.Payment) {
	info, fresh := t.Promote(op.GetAccount(), int(op.GetSlices()))
	if !fresh {
		return
	}
	each, _ := exec.PromoteOwner(states[info.Home], op.GetAccount(), len(info.Shards))
	for _, s := range info.Shards[1:] {
		exec.InstallSlice(states[s], op.GetAccount(), each)
	}
}

func replayRebalance(states []*exec.State, t *escrow.Table, op *pb.Payment) {
	donor, recipient := int(op.GetDonor()), int(op.GetRecipient())
	info, ok := t.Escrowed(op.GetAccount())
	if !ok || donor == recipient || !info.HasSlice(donor) || !info.HasSlice(recipient) {
		return
	}
	amt := exec.RebalanceTake(states[donor], op.GetAccount(), int(op.GetDivisor()))
	_ = exec.RebalanceGive(states[recipient], op.GetAccount(), amt)
}

func replayTransfer(states []*exec.State, t *escrow.Table, op *pb.Payment, epoch, appliedAt int64) Outcome {
	route := t.Route(op.GetFrom(), op.GetTo())
	debit := states[route.Debit]
	key := op.GetIdempotencyKey()
	if prev, ok := debit.Applied.Lookup(key); ok {
		return Outcome{OK: prev.OK, Reason: prev.Reason, Duplicate: true}
	}
	var res exec.Result
	if route.Debit == route.Credit {
		res = escrow.ApplyLocal(debit, t, op.GetFrom(), op.GetTo(), op.GetAmountCents())
	} else {
		res = escrow.Debit(debit, t, op.GetFrom(), op.GetAmountCents())
		if res.OK {
			_ = escrow.Credit(states[route.Credit], t, op.GetTo(), op.GetAmountCents())
		}
	}
	debit.Applied.RecordAt(key, res.OK, res.Reason, epoch, appliedAt)
	return Outcome{OK: res.OK, Reason: res.Reason}
}

// CompareI3 checks that replayed balances match the merged shard dump.
func CompareI3(replayed, dumped map[string]int64) Invariant {
	diffs := diffInts("", replayed, dumped)
	inv := Invariant{ID: "I3"}
	if len(diffs) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("replay matches dump for %d accounts", len(replayed))
		return inv
	}
	inv.Detail = formatDiffs(diffs)
	return inv
}

// CompareState is I3 for the full shard state: balances, escrow slices and the
// idempotency tables must all equal what a replay of the log produces.
func CompareState(r *Replayed, dumps []Dump) Invariant {
	var diffs []string
	var balances, slices, applied int
	for i, st := range r.States {
		if i >= len(dumps) {
			diffs = append(diffs, fmt.Sprintf("shard %d missing from dump", i))
			continue
		}
		d := dumps[i]
		balances += len(st.Balances)
		slices += len(st.Slices)
		applied += st.Applied.Len()
		diffs = append(diffs, diffInts(fmt.Sprintf("shard %d balance ", i), st.Balances, d.Balances)...)
		diffs = append(diffs, diffInts(fmt.Sprintf("shard %d slice ", i), st.Slices, d.Slices)...)
		want := st.Applied.Snapshot()
		for k, w := range want {
			g, ok := d.Applied[k]
			switch {
			case !ok:
				diffs = append(diffs, fmt.Sprintf("shard %d key %q missing from dump", i, k))
			case g != w:
				diffs = append(diffs, fmt.Sprintf("shard %d key %q dump %+v replay %+v", i, k, g, w))
			}
		}
		for k := range d.Applied {
			if _, ok := want[k]; !ok {
				diffs = append(diffs, fmt.Sprintf("shard %d key %q in dump but not in replay", i, k))
			}
		}
	}
	inv := Invariant{ID: "I3"}
	if len(diffs) == 0 {
		inv.Pass = true
		inv.Detail = fmt.Sprintf("replay matches dump: %d balances, %d slices, %d idempotency keys", balances, slices, applied)
		return inv
	}
	inv.Detail = formatDiffs(diffs)
	return inv
}

func diffInts(label string, replayed, dumped map[string]int64) []string {
	var diffs []string
	for id, want := range replayed {
		got, ok := dumped[id]
		switch {
		case !ok:
			diffs = append(diffs, fmt.Sprintf("%s%s missing from dump, replay %d", label, id, want))
		case got != want:
			diffs = append(diffs, fmt.Sprintf("%s%s dump %d replay %d", label, id, got, want))
		}
	}
	for id, got := range dumped {
		if _, ok := replayed[id]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s%s in dump but not in replay, balance %d", label, id, got))
		}
	}
	return diffs
}

func formatDiffs(diffs []string) string {
	sort.Strings(diffs)
	shown := diffs
	if len(shown) > 20 {
		shown = shown[:20]
	}
	msg := fmt.Sprintf("%d differences: %s", len(diffs), strings.Join(shown, "; "))
	if len(diffs) > 20 {
		msg += fmt.Sprintf(", and %d more", len(diffs)-20)
	}
	return msg
}

// MergeDumps combines per-shard dumps into one account map.
func MergeDumps(states []map[string]int64) map[string]int64 {
	out := make(map[string]int64)
	for _, st := range states {
		for id, bal := range st {
			out[id] = bal
		}
	}
	return out
}
