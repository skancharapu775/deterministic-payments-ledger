package sim

import (
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"
)

const (
	calvinShards     = 2
	calvinAccounts   = 4
	calvinStartBal   = 1_000_000
	calvinReplicas   = 2
	calvinFaultTicks = 180
	calvinHealTicks  = 500
)

// CalvinResult is one Calvin seed's outcome.
type CalvinResult struct {
	Seed   uint64
	Trace  string
	Faults FaultCounts
	Err    error
}

type calvinPay struct {
	key    string
	from   string
	to     string
	amount int64
	acked  bool
	ok     bool
	reason string
}

type calvinReplica struct {
	shard     int
	replica   int
	up        bool
	eng       *shard.Engine
	core      *shard.ExecutorCore
	terms     []*pb.TermApply
	applied   int64
	decisions []shard.Decision
}

type pendingDecision struct {
	from    int
	to      int
	d       shard.Decision
	delayed bool
}

type applyRun struct {
	rep      *calvinReplica
	yielded  chan struct{}
	resume   chan struct{}
	done     chan []shard.PayResult
	started  bool
	finished bool
	blocked  bool
	results  []shard.PayResult
}

// Calvin is the Raft sequencer plus shard executors, decision exchange, and
// replica catch-up on the simulated network.
type Calvin struct {
	Cluster
	accounts [][]string
	inbox    []*calvinPay
	pays     map[string]*calvinPay
	epochs   []*pb.Epoch
	replicas [][]*calvinReplica
	queued   []pendingDecision
	held     []pendingDecision
	dropDec  bool
	nextPay  int
	applied  map[uint64]int64
	proposed []*calvinPay
}

// RunCalvin executes one Calvin seed.
func RunCalvin(seed uint64) CalvinResult {
	raft.SetElectionRand(electionRNG{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))})
	c := &Calvin{
		Cluster: Cluster{
			seed:          seed,
			rng:           rand.New(rand.NewPCG(seed^0x51, seed^0xa5a5)),
			part:          map[uint64]int{1: 0, 2: 0, 3: 0},
			leadersByTerm: map[uint64]uint64{},
			committedAt:   map[uint64]committedRec{},
			durable:       map[string]uint64{},
			leaderHas:     map[uint64]map[uint64]committedRec{},
		},
		pays:    map[string]*calvinPay{},
		applied: map[uint64]int64{},
	}
	if err := c.bootCalvin(); err != nil {
		return CalvinResult{Seed: seed, Err: err}
	}
	if err := c.loopCalvin(calvinFaultTicks); err != nil {
		return CalvinResult{Seed: seed, Trace: c.trace.String(), Faults: c.faults, Err: err}
	}
	if err := c.healCalvin(); err != nil {
		return CalvinResult{Seed: seed, Trace: c.trace.String(), Faults: c.faults, Err: err}
	}
	if err := c.checkCalvin(); err != nil {
		return CalvinResult{Seed: seed, Trace: c.trace.String(), Faults: c.faults, Err: err}
	}
	return CalvinResult{Seed: seed, Trace: c.trace.String(), Faults: c.faults}
}

func (c *Calvin) bootCalvin() error {
	if err := c.boot(); err != nil {
		return err
	}
	groups, err := shardmap.Accounts(calvinShards, calvinAccounts)
	if err != nil {
		return err
	}
	c.accounts = groups
	c.replicas = make([][]*calvinReplica, calvinShards)
	for s := 0; s < calvinShards; s++ {
		for r := 0; r < calvinReplicas; r++ {
			rep, err := c.newReplica(s, r)
			if err != nil {
				return err
			}
			c.replicas[s] = append(c.replicas[s], rep)
		}
	}
	c.logf("boot calvin shards=%d replicas=%d", calvinShards, calvinReplicas)
	return nil
}

func (c *Calvin) newReplica(shardID, replicaID int) (*calvinReplica, error) {
	eng, err := shard.NewEngineWith(shardID, calvinShards, calvinAccounts, calvinStartBal, shard.Options{
		WaitMode: shard.WaitModeAccount,
	})
	if err != nil {
		return nil, err
	}
	rep := &calvinReplica{shard: shardID, replica: replicaID, up: true, eng: eng}
	rep.core = &shard.ExecutorCore{Engine: eng}
	eng.SendBatch = func(dest int, decisions []shard.Decision) {
		for _, d := range decisions {
			c.queued = append(c.queued, pendingDecision{from: shardID, to: dest, d: d})
			c.logf("tick=%d decision shard=%d replica=%d to=%d epoch=%d index=%d ok=%v", c.tick, shardID, replicaID, dest, d.Epoch, d.Index, d.OK)
		}
	}
	return rep, nil
}

func (c *Calvin) loopCalvin(steps int) error {
	for i := 0; i < steps; i++ {
		c.tick++
		c.maybeFault()
		c.maybeShardFault()
		c.deliverDue()
		for _, n := range c.nodes {
			if !n.up {
				if n.paused > 0 {
					n.paused--
					continue
				}
				if err := c.restart(n); err != nil {
					return err
				}
			}
		}
		for _, id := range c.liveIDs() {
			n := c.node(id)
			if n.paused > 0 {
				n.paused--
				c.logf("tick=%d pause node=%d left=%d", c.tick, id, n.paused)
				continue
			}
			n.core.Tick()
			if err := c.drain(n); err != nil {
				return err
			}
		}
		c.offer()
		if c.tick%5 == 0 {
			if err := c.proposeCalvin(); err != nil {
				return err
			}
		}
		if err := c.drainAll(); err != nil {
			return err
		}
		if err := c.applyCommitted(); err != nil {
			return err
		}
		if err := c.observe(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Calvin) healCalvin() error {
	c.part = map[uint64]int{1: 0, 2: 0, 3: 0}
	c.healed = true
	c.dropDec = false
	c.held = nil
	for _, n := range c.nodes {
		if !n.up {
			if err := c.restart(n); err != nil {
				return err
			}
		}
		n.paused = 0
		n.disk.SetSlow(0)
	}
	for s := range c.replicas {
		for _, rep := range c.replicas[s] {
			if !rep.up {
				if err := c.restartReplica(rep); err != nil {
					return err
				}
			}
		}
	}
	c.healTick = c.tick
	c.healCommitted = c.longestCommitted()
	for i := 0; i < calvinHealTicks-20; i++ {
		c.tick++
		c.deliverDue()
		for _, id := range c.liveIDs() {
			n := c.node(id)
			n.core.Tick()
			if err := c.drain(n); err != nil {
				return err
			}
		}
		c.offer()
		if i%5 == 0 {
			if err := c.proposeCalvin(); err != nil {
				return err
			}
		}
		if err := c.drainAll(); err != nil {
			return err
		}
		if err := c.applyCommitted(); err != nil {
			return err
		}
		if err := c.observe(); err != nil {
			return err
		}
	}
	if err := c.checkProperties(); err != nil {
		return err
	}
	c.requeueUncommitted()
	for i := 0; i < 200 && (len(c.inbox) > 0 || len(c.proposed) > 0); i++ {
		c.tick++
		c.deliverDue()
		for _, id := range c.liveIDs() {
			n := c.node(id)
			n.core.Tick()
			if err := c.drain(n); err != nil {
				return err
			}
		}
		if err := c.proposeCalvin(); err != nil {
			return err
		}
		if err := c.drainAll(); err != nil {
			return err
		}
		if err := c.applyCommitted(); err != nil {
			return err
		}
		c.requeueUncommitted()
	}
	return nil
}

func (c *Calvin) dropProposed(ep *pb.Epoch) {
	done := map[string]struct{}{}
	for _, p := range ep.GetPayments() {
		done[p.GetIdempotencyKey()] = struct{}{}
	}
	live := c.proposed[:0]
	for _, p := range c.proposed {
		if _, ok := done[p.key]; !ok {
			live = append(live, p)
		}
	}
	c.proposed = live
}

func (c *Calvin) requeueUncommitted() {
	if len(c.proposed) == 0 {
		return
	}
	c.inbox = append(c.proposed, c.inbox...)
	c.proposed = nil
}

func (c *Calvin) offer() {
	if c.rng.Float64() > 0.7 {
		return
	}
	n := 1 + c.rng.IntN(3)
	for i := 0; i < n; i++ {
		fromShard := c.rng.IntN(calvinShards)
		toShard := c.rng.IntN(calvinShards)
		from := c.accounts[fromShard][c.rng.IntN(len(c.accounts[fromShard]))]
		to := c.accounts[toShard][c.rng.IntN(len(c.accounts[toShard]))]
		if from == to {
			continue
		}
		c.nextPay++
		p := &calvinPay{
			key:    fmt.Sprintf("s%d-p%d", c.seed, c.nextPay),
			from:   from,
			to:     to,
			amount: int64(1 + c.rng.IntN(25)),
		}
		c.inbox = append(c.inbox, p)
		c.pays[p.key] = p
		c.logf("tick=%d offer key=%s from=%s to=%s amount=%d", c.tick, p.key, p.from, p.to, p.amount)
	}
}

func (c *Calvin) proposeCalvin() error {
	leader := c.leader()
	if leader == nil {
		c.logf("tick=%d propose skip=no-leader", c.tick)
		return nil
	}
	if len(c.inbox) == 0 {
		return nil
	}
	batch := c.inbox
	if len(batch) > 32 {
		batch = batch[:32]
	}
	ep := &pb.Epoch{ClosedUnixNano: int64(c.tick) * 1_000_000, ProposalId: uint64(c.tick)}
	for _, p := range batch {
		ep.Payments = append(ep.Payments, &pb.Payment{
			IdempotencyKey: p.key,
			From:           p.from,
			To:             p.to,
			AmountCents:    p.amount,
		})
	}
	c.proposed = append(c.proposed, batch...)
	c.inbox = c.inbox[len(batch):]
	payload, err := proto.Marshal(ep)
	if err != nil {
		return err
	}
	if err := leader.core.Propose(payload); err != nil {
		c.logf("tick=%d propose err=%v", c.tick, err)
		return nil
	}
	c.logf("tick=%d propose node=%d payments=%d", c.tick, leader.id, len(ep.Payments))
	return c.drain(leader)
}

func (c *Calvin) applyCommitted() error {
	leader := c.leader()
	if leader == nil {
		return nil
	}
	for _, ent := range leader.committed {
		if _, ok := c.applied[ent.GetIndex()]; ok {
			continue
		}
		ep := &pb.Epoch{}
		if err := proto.Unmarshal(ent.GetData(), ep); err != nil {
			return err
		}
		ep.Number = int64(len(c.epochs) + 1)
		ep.Term = ent.GetTerm()
		c.epochs = append(c.epochs, proto.Clone(ep).(*pb.Epoch))
		c.applied[ent.GetIndex()] = ep.Number
		if err := c.applyEpoch(shard.EpochFromProto(ep)); err != nil {
			return err
		}
		c.ackEpoch(ep)
		c.dropProposed(ep)
		c.logf("tick=%d epoch=%d term=%d payments=%d", c.tick, ep.Number, ep.Term, len(ep.Payments))
	}
	return nil
}

func (c *Calvin) applyEpoch(ep shard.Epoch) error {
	var runs []*applyRun
	for s := 0; s < calvinShards; s++ {
		for _, rep := range c.replicas[s] {
			if !rep.up {
				continue
			}
			runs = append(runs, &applyRun{
				rep:     rep,
				yielded: make(chan struct{}),
				resume:  make(chan struct{}),
				done:    make(chan []shard.PayResult, 1),
			})
		}
	}
	for _, run := range runs {
		c.startApply(run, ep)
		c.waitApply(run)
	}
	for round := 0; round < 4096; round++ {
		c.deliverDecisions()
		pending := 0
		for _, run := range runs {
			if run.finished {
				continue
			}
			pending++
			run.blocked = false
			run.resume <- struct{}{}
			c.waitApply(run)
		}
		if pending == 0 {
			c.deliverDecisions()
			for _, run := range runs {
				c.noteApply(run, ep)
			}
			return nil
		}
		// A delayed decision is delivered on the next round so a wait cannot
		// stall the epoch.
		c.dropDec = false
	}
	return fmt.Errorf("epoch %d decision exchange did not finish", ep.Number)
}

func (c *Calvin) startApply(run *applyRun, ep shard.Epoch) {
	run.rep.eng.Yield = func() {
		run.yielded <- struct{}{}
		<-run.resume
	}
	run.started = true
	go func() {
		run.done <- run.rep.core.Apply(ep)
	}()
}

func (c *Calvin) waitApply(run *applyRun) {
	select {
	case res := <-run.done:
		run.finished = true
		run.results = res
		run.rep.eng.Yield = nil
	case <-run.yielded:
		run.blocked = true
	}
}

func (c *Calvin) noteApply(run *applyRun, ep shard.Epoch) {
	run.rep.applied = ep.Number
	run.rep.terms = append(run.rep.terms, &pb.TermApply{Epoch: ep.Number, Term: ep.Term})
	for _, r := range run.results {
		if int(r.Index) < 0 || int(r.Index) >= len(ep.Payments) {
			continue
		}
		p := ep.Payments[r.Index]
		if pay := c.pays[p.Key]; pay != nil {
			pay.acked = true
			pay.ok = r.OK
			pay.reason = r.Reason
		}
	}
}

func (c *Calvin) deliverDecisions() {
	if len(c.queued) == 0 && len(c.held) == 0 {
		return
	}
	batch := append(c.held, c.queued...)
	c.queued = nil
	c.held = nil
	sort.Slice(batch, func(i, j int) bool {
		if batch[i].to != batch[j].to {
			return batch[i].to < batch[j].to
		}
		if batch[i].d.Epoch != batch[j].d.Epoch {
			return batch[i].d.Epoch < batch[j].d.Epoch
		}
		if batch[i].d.Index != batch[j].d.Index {
			return batch[i].d.Index < batch[j].d.Index
		}
		return batch[i].from < batch[j].from
	})
	for _, item := range batch {
		if c.dropDec && !c.healed && !item.delayed && c.rng.Float64() < 0.15 {
			item.delayed = true
			c.held = append(c.held, item)
			c.logf("tick=%d drop-decision to=%d epoch=%d index=%d", c.tick, item.to, item.d.Epoch, item.d.Index)
			continue
		}
		for _, rep := range c.replicas[item.to] {
			if !rep.up {
				continue
			}
			rep.core.Deliver(item.d)
			rep.decisions = append(rep.decisions, item.d)
		}
	}
}

func (c *Calvin) ackEpoch(ep *pb.Epoch) {
	for _, p := range ep.GetPayments() {
		if pay := c.pays[p.GetIdempotencyKey()]; pay != nil && pay.acked {
			c.logf("tick=%d ack key=%s ok=%v reason=%s", c.tick, pay.key, pay.ok, pay.reason)
		}
	}
}

func (c *Calvin) maybeShardFault() {
	if c.healed || c.tick < 40 || c.tick > 160 {
		return
	}
	if c.rng.Float64() > 0.04 {
		return
	}
	if c.rng.Float64() < 0.5 {
		c.dropDec = true
		c.logf("tick=%d fault=drop-decision", c.tick)
		return
	}
	s := c.rng.IntN(calvinShards)
	r := c.rng.IntN(calvinReplicas)
	rep := c.replicas[s][r]
	if !rep.up {
		return
	}
	live := 0
	for _, other := range c.replicas[s] {
		if other.up {
			live++
		}
	}
	if live <= 1 {
		return
	}
	rep.up = false
	c.faults.Crash++
	c.logf("tick=%d fault=crash-shard shard=%d replica=%d", c.tick, s, r)
}

func (c *Calvin) restartReplica(rep *calvinReplica) error {
	fresh, err := c.newReplica(rep.shard, rep.replica)
	if err != nil {
		return err
	}
	var epochs []shard.Epoch
	for _, ep := range c.epochs {
		epochs = append(epochs, shard.EpochFromProto(ep))
	}
	var decisions []shard.Decision
	for _, other := range c.replicas[rep.shard] {
		if other.up && other != rep {
			decisions = append(decisions, other.decisions...)
			break
		}
	}
	fresh.core.CatchUp(epochs, decisions)
	fresh.decisions = append([]shard.Decision(nil), decisions...)
	fresh.applied = int64(len(epochs))
	for _, ep := range epochs {
		fresh.terms = append(fresh.terms, &pb.TermApply{Epoch: ep.Number, Term: ep.Term})
	}
	*rep = *fresh
	c.logf("tick=%d restart-shard shard=%d replica=%d epochs=%d", c.tick, rep.shard, rep.replica, len(epochs))
	return nil
}

func (c *Calvin) checkCalvin() error {
	if err := c.observe(); err != nil {
		return err
	}
	if len(c.epochs) == 0 {
		return fmt.Errorf("no committed epochs")
	}
	dumps := c.dumps()
	params := check.Params{
		NumShards:        calvinShards,
		AccountsPerShard: calvinAccounts,
		StartingBalance:  calvinStartBal,
		Replicas:         1,
		DedupeWindow:     exec.DefaultDedupeWindow,
	}
	for r := 0; r < calvinReplicas; r++ {
		var one []check.Dump
		for s := 0; s < calvinShards; s++ {
			one = append(one, dumps[s*calvinReplicas+r])
		}
		rep := check.EvaluateSequencer(one, c.epochs, params)
		if !rep.Pass {
			return fmt.Errorf("checker replica %d: %s", r, checkerDetail(rep))
		}
	}
	if inv := check.CheckI4(dumps, check.Params{NumShards: calvinShards, Replicas: calvinReplicas}); !inv.Pass {
		return fmt.Errorf("checker: I4: %s", inv.Detail)
	}
	for _, pay := range c.pays {
		if !pay.acked {
			return fmt.Errorf("unknown outcome: %s", pay.key)
		}
	}
	for _, ep := range c.epochs {
		for _, p := range ep.GetPayments() {
			pay := c.pays[p.GetIdempotencyKey()]
			if pay == nil || !pay.acked {
				return fmt.Errorf("durability: committed payment %s missing ack", p.GetIdempotencyKey())
			}
		}
	}
	if err := c.checkReplicaDumps(dumps); err != nil {
		return err
	}
	return nil
}

func (c *Calvin) dumps() []check.Dump {
	var dumps []check.Dump
	for s := 0; s < calvinShards; s++ {
		for _, rep := range c.replicas[s] {
			dumps = append(dumps, check.Dump{
				Balances:    copyI64(rep.eng.State.Balances),
				Slices:      copyI64(rep.eng.State.Slices),
				Applied:     rep.eng.State.Applied.Snapshot(),
				TermLog:     append([]*pb.TermApply(nil), rep.terms...),
				Digest:      shard.Digest(rep.eng),
				DigestEpoch: rep.applied,
			})
		}
	}
	return dumps
}

func (c *Calvin) checkReplicaDumps(dumps []check.Dump) error {
	for s := 0; s < calvinShards; s++ {
		base := dumps[s*calvinReplicas]
		for r := 1; r < calvinReplicas; r++ {
			got := dumps[s*calvinReplicas+r]
			if got.Digest != base.Digest || got.DigestEpoch != base.DigestEpoch {
				return fmt.Errorf("replica digest shard %d replica %d %s/%d != %s/%d", s, r, got.Digest, got.DigestEpoch, base.Digest, base.DigestEpoch)
			}
			if !sameI64(got.Balances, base.Balances) || !sameI64(got.Slices, base.Slices) {
				return fmt.Errorf("replica dump shard %d replica %d differs", s, r)
			}
		}
	}
	return nil
}

func checkerDetail(rep check.Report) string {
	for _, inv := range rep.Invariants {
		if !inv.Pass {
			return inv.ID + ": " + inv.Detail
		}
	}
	return "failed"
}

func copyI64(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func sameI64(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
