package exec

import "math"

// Debit subtracts amountCents from account when this state owns it and the
// balance covers the amount. It does not credit any other account.
//
// Debit is pure: no clock, no randomness, and no dependence on map order.
// Cross-shard execution uses it on the payer shard; the matching Credit runs
// on the payee shard only after the debit decision is known.
func Debit(state *State, account string, amountCents int64) Result {
	if amountCents <= 0 {
		return Result{OK: false, Reason: ReasonInvalidAmount}
	}
	bal, ok := state.Balances[account]
	if !ok {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	if bal < amountCents {
		return Result{OK: false, Reason: ReasonInsufficientFunds}
	}
	state.Balances[account] = bal - amountCents
	return Result{OK: true}
}

// Credit adds amountCents to account when this state owns it.
// Credit is pure under the same rules as Debit.
func Credit(state *State, account string, amountCents int64) Result {
	if amountCents <= 0 {
		return Result{OK: false, Reason: ReasonInvalidAmount}
	}
	bal, ok := state.Balances[account]
	if !ok {
		return Result{OK: false, Reason: ReasonWrongShard}
	}
	if bal > math.MaxInt64-amountCents {
		return Result{OK: false, Reason: ReasonOverflow}
	}
	state.Balances[account] = bal + amountCents
	return Result{OK: true}
}
