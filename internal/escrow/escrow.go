// Package escrow is the deterministic routing rule for escrowed (hot)
// accounts. A hot account is promoted into slices, one per slice shard, and a
// payment that touches it executes on the slice shard the rule below picks.
//
// Every process that needs the rule builds a Table by replaying the same
// PROMOTE operations from the epoch log and calls the same Route. The shards
// use it to decide who executes, the sequencer uses it to decide which shard
// reports, and the checker uses it to replay. Nothing here reads a clock or a
// random source, so the rule is a function of the log alone.
package escrow

import (
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Info describes one escrowed account.
type Info struct {
	// Home is the shard that owns the account and keeps the remainder slice.
	Home int
	// Shards lists the shards holding a slice. Shards[0] is Home.
	Shards []int
}

// HasSlice reports whether shard holds a slice of the account.
func (i Info) HasSlice(shard int) bool {
	for _, s := range i.Shards {
		if s == shard {
			return true
		}
	}
	return false
}

// SliceShards returns the shards that hold slices of an account homed on
// home: home first, then the following shards in order, wrapping. slices is
// clamped to 1..numShards, so the default of one slice per shard puts a slice
// on every shard.
func SliceShards(home, slices, numShards int) []int {
	if slices < 1 {
		slices = 1
	}
	if slices > numShards {
		slices = numShards
	}
	out := make([]int, slices)
	for i := range out {
		out[i] = (home + i) % numShards
	}
	return out
}

// Table records which accounts are escrowed. Only the goroutine that applies
// the log writes it.
type Table struct {
	numShards int
	m         map[string]Info
	order     []string
}

// NewTable returns an empty table: nothing is escrowed, so Route is the plain
// payer-shard/payee-shard rule.
func NewTable(numShards int) *Table {
	return &Table{numShards: numShards, m: make(map[string]Info)}
}

// Promote marks account as escrowed with the given number of slices. It
// returns false, changing nothing, if the account is already escrowed.
func (t *Table) Promote(account string, slices int) (Info, bool) {
	if info, ok := t.m[account]; ok {
		return info, false
	}
	home := shardmap.ShardOf(account, t.numShards)
	info := Info{Home: home, Shards: SliceShards(home, slices, t.numShards)}
	t.m[account] = info
	t.order = append(t.order, account)
	return info, true
}

// Escrowed returns the account's slice layout.
func (t *Table) Escrowed(account string) (Info, bool) {
	if t == nil {
		return Info{}, false
	}
	info, ok := t.m[account]
	return info, ok
}

// Accounts lists escrowed accounts in promotion order.
func (t *Table) Accounts() []string {
	if t == nil {
		return nil
	}
	return t.order
}

// Route says where a transfer executes.
type Route struct {
	// Debit is the shard that debits the payer and decides the outcome. It
	// is also the shard that reports the result to the sequencer.
	Debit int
	// Credit is the shard that credits the payee. When it equals Debit the
	// transfer runs on that one shard alone.
	Credit int
}

// Route applies the slice-choice rule.
//
//   - A debit of an escrowed account draws from the slice on the PAYEE's home
//     shard when the account has a slice there, so the transfer becomes
//     single-shard. Otherwise it draws from the home slice.
//   - A credit to an escrowed account goes to the slice on the shard that
//     executes the debit when the account has a slice there, otherwise to
//     the home slice.
//   - Plain accounts execute on their home shard.
//
// Shards that are neither Debit nor Credit skip the payment.
func (t *Table) Route(from, to string) Route {
	fromHome := shardmap.ShardOf(from, t.numShards)
	toHome := shardmap.ShardOf(to, t.numShards)
	debit := fromHome
	if fi, ok := t.Escrowed(from); ok && fi.HasSlice(toHome) {
		debit = toHome
	}
	credit := toHome
	if ti, ok := t.Escrowed(to); ok && ti.HasSlice(debit) {
		credit = debit
	}
	return Route{Debit: debit, Credit: credit}
}

// Debit debits account on st, from its slice if the account is escrowed.
func Debit(st *exec.State, t *Table, account string, amountCents int64) exec.Result {
	if _, ok := t.Escrowed(account); ok {
		return exec.DebitSlice(st, account, amountCents)
	}
	return exec.Debit(st, account, amountCents)
}

// Credit credits account on st, to its slice if the account is escrowed.
func Credit(st *exec.State, t *Table, account string, amountCents int64) exec.Result {
	if _, ok := t.Escrowed(account); ok {
		return exec.CreditSlice(st, account, amountCents)
	}
	return exec.Credit(st, account, amountCents)
}

// ApplyLocal applies a transfer whose debit and credit both execute on st.
// It is atomic: a failed credit puts the debit back.
func ApplyLocal(st *exec.State, t *Table, from, to string, amountCents int64) exec.Result {
	_, fromHot := t.Escrowed(from)
	_, toHot := t.Escrowed(to)
	if !fromHot && !toHot {
		return exec.Apply(st, exec.Command{
			Kind:        exec.KindTransfer,
			From:        from,
			To:          to,
			AmountCents: amountCents,
		})
	}
	if res := Debit(st, t, from, amountCents); !res.OK {
		return res
	}
	if res := Credit(st, t, to, amountCents); !res.OK {
		// Restoring the payer's own container cannot overflow.
		_ = Credit(st, t, from, amountCents)
		return res
	}
	return exec.Result{OK: true}
}
