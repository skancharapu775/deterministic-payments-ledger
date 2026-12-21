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
	BalanceCents int64
	Balances     map[string]int64
}

// State holds one shard's balances in integer cents.
// After Run starts, only the executor goroutine reads or writes Balances.
// There is no mutex: callers talk to the executor through Command.
type State struct {
	Balances map[string]int64
}
