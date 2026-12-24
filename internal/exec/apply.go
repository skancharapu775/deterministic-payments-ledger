package exec

import (
	"fmt"
	"math"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

// Seed builds the balances this shard owns. Every shard process that is
// started with the same arguments produces the same account set and the
// same starting balances. Money is integer cents.
func Seed(shardID, numShards, accountsPerShard int, startingBalance int64) (*State, error) {
	return SeedWith(shardID, numShards, accountsPerShard, startingBalance, nil)
}

// SeedWith is Seed with per-account starting balances that replace the
// default for the accounts this shard owns. Overrides for other shards'
// accounts are ignored.
func SeedWith(shardID, numShards, accountsPerShard int, startingBalance int64, overrides map[string]int64) (*State, error) {
	if startingBalance < 0 {
		return nil, fmt.Errorf("exec: starting balance must be >= 0")
	}
	if numShards <= 0 || shardID < 0 || shardID >= numShards {
		return nil, fmt.Errorf("exec: shard id %d out of range for %d shards", shardID, numShards)
	}
	groups, err := shardmap.Accounts(numShards, accountsPerShard)
	if err != nil {
		return nil, err
	}
	bals := make(map[string]int64, len(groups[shardID]))
	for _, id := range groups[shardID] {
		bals[id] = startingBalance
		if v, ok := overrides[id]; ok {
			if v < 0 {
				return nil, fmt.Errorf("exec: override for %s must be >= 0", id)
			}
			bals[id] = v
		}
	}
	return &State{Balances: bals}, nil
}

// Apply mutates state according to cmd and returns the result.
//
// Apply is a pure function of (state, cmd): it does not read the clock, draw
// randomness, or branch on map iteration order. The same state plus the same
// command sequence always yields the same balances and the same results.
// A later sequencer can call Apply on a replicated log; the executor loop is
// only one producer of that sequence.
//
// IdempotencyKey is not consulted. Deduping belongs in front of Apply, in a
// later milestone, so replay stays a function of the log alone.
func Apply(state *State, cmd Command) Result {
	switch cmd.Kind {
	case KindTransfer:
		return applyTransfer(state, cmd)
	case KindBalance:
		return applyBalance(state, cmd)
	case KindDumpState:
		return applyDump(state)
	default:
		return Result{OK: false, Reason: ReasonUnknownCommand}
	}
}

func applyTransfer(state *State, cmd Command) Result {
	if cmd.AmountCents <= 0 {
		return Result{OK: false, Reason: ReasonInvalidAmount}
	}
	fromBal, fromOK := state.Balances[cmd.From]
	toBal, toOK := state.Balances[cmd.To]
	if !fromOK || !toOK {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	if fromBal < cmd.AmountCents {
		return Result{OK: false, Reason: ReasonInsufficientFunds}
	}
	// Check the credit before debiting so a same-shard transfer cannot leave
	// the payer short if the payee would overflow. A self-transfer credits
	// the post-debit balance, which cannot overflow.
	if cmd.From != cmd.To && toBal > math.MaxInt64-cmd.AmountCents {
		return Result{OK: false, Reason: ReasonOverflow}
	}
	if res := Debit(state, cmd.From, cmd.AmountCents); !res.OK {
		return res
	}
	if res := Credit(state, cmd.To, cmd.AmountCents); !res.OK {
		// The overflow precheck makes this unreachable for a well-formed
		// same-shard transfer. Put the debit back so Apply stays atomic.
		state.Balances[cmd.From] += cmd.AmountCents
		return res
	}
	return Result{OK: true}
}

func applyBalance(state *State, cmd Command) Result {
	bal, ok := state.Balances[cmd.Account]
	if !ok {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	return Result{OK: true, BalanceCents: bal}
}

func applyDump(state *State) Result {
	// Copy every entry. The copy's contents do not depend on visit order.
	cp := make(map[string]int64, len(state.Balances))
	for k, v := range state.Balances {
		cp[k] = v
	}
	res := Result{OK: true, Balances: cp}
	if len(state.Slices) > 0 {
		res.Slices = make(map[string]int64, len(state.Slices))
		for k, v := range state.Slices {
			res.Slices[k] = v
		}
	}
	res.Applied = state.Applied.Snapshot()
	return res
}
