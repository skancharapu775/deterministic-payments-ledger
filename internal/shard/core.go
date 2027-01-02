package shard

import (
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// ExecutorCore is the step-driven shard executor. Production drives it from
// runEpochs. Simulation steps Apply and CatchUp on the same engine.
type ExecutorCore struct {
	Engine   *Engine
	Server   *Server
	recorded []Decision
}

// Recorded returns the decisions this core has delivered.
func (c *ExecutorCore) Recorded() []Decision {
	return append([]Decision(nil), c.recorded...)
}

// Apply executes one epoch and publishes the digest. The caller owns ordering.
func (c *ExecutorCore) Apply(ep Epoch) []PayResult {
	if c.Server != nil {
		c.Server.noteTerm(ep)
	}
	results := c.Engine.ApplyEpoch(ep)
	if c.Server != nil {
		c.Server.publishDigest(ep.Number, c.Engine)
	}
	return results
}

// Deliver hands one payer decision to this replica.
func (c *ExecutorCore) Deliver(d Decision) {
	if c.Server != nil {
		c.Server.recordDecision(d)
	}
	c.Engine.DeliverDecision(d)
	c.recorded = append(c.recorded, d)
}

// Digest is the replica digest of the engine state.
func Digest(eng *Engine) string {
	return stateDigest(eng)
}

// CatchUp applies a committed prefix and the decisions recorded for it.
// Production catchUp fetches those inputs, then calls this step.
func (c *ExecutorCore) CatchUp(epochs []Epoch, decisions []Decision) {
	for _, d := range decisions {
		c.Deliver(d)
	}
	for _, ep := range epochs {
		c.Apply(ep)
	}
}

// DecisionCore is the step-driven decision exchange. Production outbound
// workers pack a batch and send it. Simulation delivers the same batch.
type DecisionCore struct{}

// Pack turns one destination batch into the ExchangeChecks message.
func (DecisionCore) Pack(decisions []Decision) *pb.DecisionBatch {
	msg := &pb.DecisionBatch{Decisions: make([]*pb.Decision, 0, len(decisions))}
	for _, d := range decisions {
		msg.Decisions = append(msg.Decisions, &pb.Decision{
			Epoch:       d.Epoch,
			Index:       d.Index,
			Ok:          d.OK,
			Duplicate:   d.Duplicate,
			Reason:      d.Reason,
			From:        d.From,
			To:          d.To,
			AmountCents: d.Amount,
		})
	}
	return msg
}

// Unpack turns an ExchangeChecks message back into engine decisions.
func (DecisionCore) Unpack(msg *pb.DecisionBatch) []Decision {
	var out []Decision
	for _, d := range msg.GetDecisions() {
		out = append(out, Decision{
			Epoch:     d.GetEpoch(),
			Index:     d.GetIndex(),
			OK:        d.GetOk(),
			Duplicate: d.GetDuplicate(),
			Reason:    d.GetReason(),
			From:      d.GetFrom(),
			To:        d.GetTo(),
			Amount:    d.GetAmountCents(),
		})
	}
	return out
}

// ResultBatch is the epoch result the stream returns to the sequencer.
func ResultBatch(ep Epoch, eng *Engine, results []PayResult) *pb.EpochResult {
	batch := &pb.EpochResult{Epoch: ep.Number}
	for _, rq := range eng.RebalanceRequests() {
		batch.RebalanceRequests = append(batch.RebalanceRequests, &pb.RebalanceRequest{
			Account: rq.Account,
			Shard:   int32(rq.Shard),
		})
	}
	for _, r := range results {
		batch.Results = append(batch.Results, &pb.PaymentResult{
			Index:        r.Index,
			Ok:           r.OK,
			Reason:       r.Reason,
			Duplicate:    r.Duplicate,
			BalanceCents: r.Balance,
		})
	}
	return batch
}
