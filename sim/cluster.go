package sim

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/raftseq"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const nodeCount = 3

// Cluster is three Raft sequencer cores on a simulated network and disk.
type Cluster struct {
	seed   uint64
	rng    *rand.Rand
	tick   int
	nodes  []*node
	net    []packet
	trace  bytes.Buffer
	faults FaultCounts
	part   map[uint64]int
	healed bool

	leadersByTerm map[uint64]uint64
	committedAt   map[uint64]committedRec
	durable       map[string]uint64
	leaderHas     map[uint64]map[uint64]committedRec
	healCommitted int
	healTick      int
}

type node struct {
	id        uint64
	disk      *Disk
	core      *raftseq.Core
	up        bool
	paused    int
	committed []*raftpb.Entry
	leader    bool
	localQ    []*raftpb.Message
}

type packet struct {
	deliver int
	msg     *raftpb.Message
}

// FaultCounts records how many times each fault fired.
type FaultCounts struct {
	Crash, Pause, Partition, Loss, Dup, Reorder, SlowDisk, Torn int
}

// Result is one seed's outcome.
type Result struct {
	Seed   uint64
	Trace  string
	Faults FaultCounts
	Err    error
}

type electionRNG struct{ rng *rand.Rand }

func (e electionRNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return e.rng.IntN(n)
}

// Run executes one seed and returns the event trace.
func Run(seed uint64) Result {
	raft.SetElectionRand(electionRNG{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))})
	c := &Cluster{
		seed:          seed,
		rng:           rand.New(rand.NewPCG(seed^0x51, seed^0xa5a5)),
		part:          map[uint64]int{1: 0, 2: 0, 3: 0},
		leadersByTerm: map[uint64]uint64{},
		committedAt:   map[uint64]committedRec{},
		durable:       map[string]uint64{},
		leaderHas:     map[uint64]map[uint64]committedRec{},
	}
	if err := c.boot(); err != nil {
		return Result{Seed: seed, Err: err}
	}
	if err := c.loop(400); err != nil {
		return Result{Seed: seed, Trace: c.trace.String(), Faults: c.faults, Err: err}
	}
	if err := c.check(); err != nil {
		return Result{Seed: seed, Trace: c.trace.String(), Faults: c.faults, Err: err}
	}
	return Result{Seed: seed, Trace: c.trace.String(), Faults: c.faults}
}

func (c *Cluster) boot() error {
	c.nodes = make([]*node, nodeCount)
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	for i := 0; i < nodeCount; i++ {
		id := uint64(i + 1)
		d := NewDisk()
		core, err := raftseq.NewCore(raftseq.CoreConfig{ID: id, Storage: d, Peers: peers})
		if err != nil {
			return err
		}
		c.nodes[i] = &node{id: id, disk: d, core: core, up: true}
		c.logf("boot node=%d", id)
	}
	return c.drainAll()
}

func (c *Cluster) loop(steps int) error {
	for c.tick = 1; c.tick <= steps; c.tick++ {
		c.maybeFault()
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
		ids := c.liveIDs()
		for _, id := range ids {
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
		if c.tick%7 == 0 {
			if err := c.propose(); err != nil {
				return err
			}
		}
		if err := c.drainAll(); err != nil {
			return err
		}
		if err := c.observe(); err != nil {
			return err
		}
	}
	// Heal and let the group quiesce so the checker sees a stable log.
	c.part = map[uint64]int{1: 0, 2: 0, 3: 0}
	c.healed = true
	for _, n := range c.nodes {
		if !n.up {
			if err := c.restart(n); err != nil {
				return err
			}
		}
		n.paused = 0
		n.disk.SetSlow(0)
	}
	c.healTick = c.tick
	c.healCommitted = c.longestCommitted()
	// ElectionTick is 100, so a healed group may need a few hundred ticks
	// to elect and commit. 500 ticks is the liveness bound.
	for i := 0; i < 500; i++ {
		c.tick++
		c.deliverDue()
		for _, id := range c.liveIDs() {
			n := c.node(id)
			n.core.Tick()
			if err := c.drain(n); err != nil {
				return err
			}
		}
		if i%7 == 0 {
			if err := c.propose(); err != nil {
				return err
			}
		}
		if err := c.drainAll(); err != nil {
			return err
		}
		if err := c.observe(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) maybeFault() {
	if c.tick < 40 || c.tick > 320 {
		return
	}
	if c.rng.Float64() > 0.08 {
		return
	}
	switch c.rng.IntN(8) {
	case 0:
		c.faultCrash()
	case 1:
		c.faultPause()
	case 2:
		c.faultPartition()
	case 3:
		c.faults.Loss++
		c.logf("tick=%d fault=loss", c.tick)
	case 4:
		c.faults.Dup++
		c.logf("tick=%d fault=dup", c.tick)
	case 5:
		c.faults.Reorder++
		c.logf("tick=%d fault=reorder", c.tick)
	case 6:
		c.faultSlow()
	case 7:
		c.faults.Torn++
		c.logf("tick=%d fault=torn-armed", c.tick)
	}
}

func (c *Cluster) faultCrash() {
	live := c.liveIDs()
	if len(live) <= 1 {
		return
	}
	id := live[c.rng.IntN(len(live))]
	n := c.node(id)
	tear := c.rng.Float64() < 0.5
	n.disk.Crash(tear)
	n.up = false
	n.core = nil
	n.committed = nil
	n.paused = 20
	c.faults.Crash++
	if tear {
		c.faults.Torn++
	}
	c.logf("tick=%d fault=crash node=%d tear=%v", c.tick, id, tear)
}

func (c *Cluster) faultPause() {
	live := c.liveIDs()
	if len(live) == 0 {
		return
	}
	id := live[c.rng.IntN(len(live))]
	c.node(id).paused = 5 + c.rng.IntN(10)
	c.faults.Pause++
	c.logf("tick=%d fault=pause node=%d", c.tick, id)
}

func (c *Cluster) faultPartition() {
	// Isolate one node from the other two.
	id := uint64(1 + c.rng.IntN(3))
	c.part = map[uint64]int{1: 0, 2: 0, 3: 0}
	c.part[id] = 1
	c.faults.Partition++
	c.logf("tick=%d fault=partition isolate=%d", c.tick, id)
}

func (c *Cluster) faultSlow() {
	live := c.liveIDs()
	if len(live) == 0 {
		return
	}
	id := live[c.rng.IntN(len(live))]
	c.node(id).disk.SetSlow(2)
	c.faults.SlowDisk++
	c.logf("tick=%d fault=slow-disk node=%d", c.tick, id)
}

func (c *Cluster) restart(n *node) error {
	if err := n.disk.Recover(); err != nil {
		return err
	}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	core, err := raftseq.NewCore(raftseq.CoreConfig{ID: n.id, Storage: n.disk, Peers: peers})
	if err != nil {
		return err
	}
	n.core = core
	n.up = true
	n.committed = nil
	n.leader = false
	if err := c.restoreCommitted(n); err != nil {
		return err
	}
	c.logf("tick=%d restart node=%d", c.tick, n.id)
	return c.drain(n)
}

func (c *Cluster) restoreCommitted(n *node) error {
	hs, _, err := n.disk.InitialState()
	if err != nil {
		return err
	}
	commit := hs.GetCommit()
	if commit == 0 {
		return nil
	}
	first, err := n.disk.FirstIndex()
	if err != nil {
		return err
	}
	ents, err := n.disk.Entries(first, commit+1, 1<<20)
	if err != nil {
		return err
	}
	for _, ent := range ents {
		if ent.GetType() == raftpb.EntryNormal && len(ent.GetData()) > 0 {
			n.committed = append(n.committed, proto.Clone(ent).(*raftpb.Entry))
		}
	}
	return nil
}

func (c *Cluster) propose() error {
	leader := c.leader()
	if leader == nil {
		c.logf("tick=%d propose skip=no-leader", c.tick)
		return nil
	}
	payload := []byte(fmt.Sprintf("epoch-%d", c.tick))
	if err := leader.core.Propose(payload); err != nil {
		c.logf("tick=%d propose err=%v", c.tick, err)
		return nil
	}
	c.logf("tick=%d propose node=%d payload=%s", c.tick, leader.id, payload)
	return c.drain(leader)
}

func (c *Cluster) drainAll() error {
	for _, id := range c.liveIDs() {
		if err := c.drain(c.node(id)); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) drain(n *node) error {
	if n == nil || !n.up || n.core == nil {
		return nil
	}
	for n.core.HasReady() {
		rd := n.core.Ready()
		if rd.SoftState != nil {
			n.leader = rd.SoftState.RaftState == raft.StateLeader
		}
		out, err := n.core.HandleReady(rd, n.leader, false, func(msgs []*raftpb.Message) {
			c.send(n.id, msgs)
		})
		if err != nil {
			n.core.Advance()
			return err
		}
		var conf []raftpb.ConfChangeI
		for _, ent := range out.Committed {
			if ent.GetType() == raftpb.EntryConfChange || ent.GetType() == raftpb.EntryConfChangeV2 {
				cc, err := entryConfChange(ent)
				if err != nil {
					n.core.Advance()
					return err
				}
				conf = append(conf, cc)
			}
			if ent.GetType() == raftpb.EntryNormal && len(ent.GetData()) > 0 {
				n.committed = append(n.committed, proto.Clone(ent).(*raftpb.Entry))
				if n.leader {
					c.durable[string(ent.GetData())] = ent.GetIndex()
				}
			}
			c.logf("tick=%d apply node=%d index=%d term=%d type=%s", c.tick, n.id, ent.GetIndex(), ent.GetTerm(), ent.GetType())
		}
		n.core.Advance()
		for _, cc := range conf {
			n.core.ApplyConfChange(cc)
		}
		c.flushLocal(n)
		c.logf("tick=%d ready node=%d msgs=%d committed=%d", c.tick, n.id, len(rd.Messages), len(out.Committed))
	}
	return nil
}

func (c *Cluster) flushLocal(n *node) {
	msgs := n.localQ
	n.localQ = nil
	for _, msg := range msgs {
		_ = n.core.Step(msg)
	}
}

func (c *Cluster) send(from uint64, msgs []*raftpb.Message) {
	for _, msg := range msgs {
		if msg.GetTo() == from {
			n := c.node(from)
			n.localQ = append(n.localQ, msg)
			continue
		}
		if c.dropOrDelay(from, msg) {
			continue
		}
		cp := proto.Clone(msg).(*raftpb.Message)
		delay := 1 + c.rng.IntN(3)
		if !c.healed && c.faults.Reorder > 0 && c.rng.Float64() < 0.2 {
			delay = 1 + c.rng.IntN(6)
		}
		c.net = append(c.net, packet{deliver: c.tick + delay, msg: cp})
		if c.rng.Float64() < 0.05 || (!c.healed && c.faults.Dup > 0 && c.rng.Float64() < 0.15) {
			dup := proto.Clone(msg).(*raftpb.Message)
			c.net = append(c.net, packet{deliver: c.tick + delay + 1, msg: dup})
			c.logf("tick=%d dup from=%d to=%d type=%s", c.tick, from, msg.GetTo(), msg.GetType())
		}
		c.logf("tick=%d send from=%d to=%d type=%s delay=%d", c.tick, from, msg.GetTo(), msg.GetType(), delay)
	}
}

func (c *Cluster) dropOrDelay(from uint64, msg *raftpb.Message) bool {
	to := msg.GetTo()
	if c.part[from] != c.part[to] {
		c.logf("tick=%d drop partition from=%d to=%d", c.tick, from, to)
		return true
	}
	dst := c.node(to)
	if dst == nil || !dst.up {
		return true
	}
	lossP := 0.02
	if !c.healed && c.faults.Loss > 0 {
		lossP = 0.12
	}
	if c.rng.Float64() < lossP {
		c.logf("tick=%d drop loss from=%d to=%d type=%s", c.tick, from, to, msg.GetType())
		return true
	}
	return false
}

func (c *Cluster) deliverDue() {
	if len(c.net) == 0 {
		return
	}
	sort.SliceStable(c.net, func(i, j int) bool {
		if c.net[i].deliver != c.net[j].deliver {
			return c.net[i].deliver < c.net[j].deliver
		}
		if c.net[i].msg.GetTo() != c.net[j].msg.GetTo() {
			return c.net[i].msg.GetTo() < c.net[j].msg.GetTo()
		}
		return c.net[i].msg.GetFrom() < c.net[j].msg.GetFrom()
	})
	remain := c.net[:0]
	for _, p := range c.net {
		if p.deliver > c.tick {
			remain = append(remain, p)
			continue
		}
		dst := c.node(p.msg.GetTo())
		if dst == nil || !dst.up || dst.paused > 0 {
			c.logf("tick=%d drop down from=%d to=%d", c.tick, p.msg.GetFrom(), p.msg.GetTo())
			continue
		}
		if c.part[p.msg.GetFrom()] != c.part[p.msg.GetTo()] {
			c.logf("tick=%d drop partition from=%d to=%d", c.tick, p.msg.GetFrom(), p.msg.GetTo())
			continue
		}
		_ = dst.core.Step(p.msg)
		c.logf("tick=%d recv node=%d from=%d type=%s", c.tick, dst.id, p.msg.GetFrom(), p.msg.GetType())
	}
	c.net = remain
}

func (c *Cluster) check() error {
	if err := c.observe(); err != nil {
		return err
	}
	return c.checkProperties()
}

func (c *Cluster) liveIDs() []uint64 {
	var ids []uint64
	for _, n := range c.nodes {
		if n.up {
			ids = append(ids, n.id)
		}
	}
	return ids
}

func (c *Cluster) node(id uint64) *node {
	for _, n := range c.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

func (c *Cluster) leader() *node {
	for _, id := range c.liveIDs() {
		n := c.node(id)
		if n.paused > 0 {
			continue
		}
		if n.core.Status().RaftState == raft.StateLeader {
			return n
		}
	}
	return nil
}

func (c *Cluster) logf(format string, args ...any) {
	fmt.Fprintf(&c.trace, format+"\n", args...)
}

func entryConfChange(ent *raftpb.Entry) (raftpb.ConfChangeI, error) {
	if ent.GetType() == raftpb.EntryConfChange {
		cc := &raftpb.ConfChange{}
		if err := proto.Unmarshal(ent.GetData(), cc); err != nil {
			return nil, err
		}
		return cc, nil
	}
	cc := &raftpb.ConfChangeV2{}
	if err := proto.Unmarshal(ent.GetData(), cc); err != nil {
		return nil, err
	}
	return cc, nil
}
