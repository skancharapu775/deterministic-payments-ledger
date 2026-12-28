package exec

// Kind identifies a command the executor can apply.
type Kind int

const (
	KindTransfer Kind = iota + 1
	KindBalance
	KindDumpState
)

// Rejection reasons returned on TransferResult.reason.
const (
	ReasonInsufficientFunds = "insufficient_funds"
	ReasonWrongShard        = "wrong_shard"
	ReasonInvalidAmount     = "invalid_amount"
	ReasonOverflow          = "overflow"
	ReasonUnknownCommand    = "unknown_command"
	ReasonUnknownAccount    = "unknown_account"
	// ReasonSliceInsufficient rejects a debit of an escrowed account whose
	// chosen slice cannot cover it, even if the account's total could.
	ReasonSliceInsufficient = "slice_insufficient"
)

// Command is one ordered operation against a shard's balances.
// A later sequencer can log commands and replay them through Apply.
//
// Reply is optional. When set it must be buffered (capacity at least 1):
// the executor sends exactly one result and must not block in its loop.
type Command struct {
	Kind           Kind
	IdempotencyKey string
	From           string
	To             string
	AmountCents    int64
	Account        string
	Reply          chan Result
}

// Result is the outcome of one command.
// Balances is set by a dump. It is a copy, safe to read after Apply returns.
type Result struct {
	OK           bool
	Reason       string
	Duplicate    bool
	BalanceCents int64
	Balances     map[string]int64
	// Slices and Applied are set by a dump, as copies.
	Slices  map[string]int64
	Applied map[string]AppliedEntry
}

// State holds one shard's balances in integer cents.
// After Run starts, only the executor goroutine reads or writes Balances.
// There is no mutex: callers talk to the executor through Command.
//
// Slices holds this shard's slice of each escrowed account it does not own.
// The owner's slice stays in Balances, so every account still appears in
// exactly one Balances map. Applied is the idempotency-key table; it is nil
// in modes that do not dedupe, and its methods tolerate nil.
type State struct {
	Balances map[string]int64
	Slices   map[string]int64
	Applied  *AppliedTable
}
