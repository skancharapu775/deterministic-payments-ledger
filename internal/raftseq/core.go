package raftseq

import (
	"fmt"
	"os"
	"sync"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Storage is the Raft log the core persists through. Production uses
// raftstore.Store. Simulation uses a disk that can crash, tear, and delay.
type Storage interface {
	raft.Storage
	PersistReady(entries []*raftpb.Entry, hs *raftpb.HardState, mustSync bool) error
	Empty() bool
}

// Core is the step-driven Raft node. Production drives it from tickLoop,
// readyLoop and applyLoop. Simulation steps the same methods.
type Core struct {
	id    uint64
	store Storage
	mu    sync.Mutex
	rn    *raft.RawNode
}

// CoreConfig starts one RawNode.
type CoreConfig struct {
	ID          uint64
	Storage     Storage
	Peers       []raft.Peer
	CheckQuorum bool
}

// NewCore opens a RawNode. An empty store is bootstrapped with peers.
func NewCore(cfg CoreConfig) (*Core, error) {
	if cfg.ID == 0 || cfg.Storage == nil {
		return nil, fmt.Errorf("raftseq: core id and storage are required")
	}
	applied := uint64(0)
	if !cfg.Storage.Empty() {
		if hs, _, err := cfg.Storage.InitialState(); err == nil {
			applied = hs.GetCommit()
		}
	}
	rc := &raft.Config{
		ID:              cfg.ID,
		ElectionTick:    electionTick,
		HeartbeatTick:   heartbeatTick,
		Storage:         cfg.Storage,
		Applied:         applied,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		PreVote:         true,
		CheckQuorum:     cfg.CheckQuorum,
		Logger:          quietLogger{},
	}
	rn, err := raft.NewRawNode(rc)
	if err != nil {
		return nil, err
	}
	if cfg.Storage.Empty() {
		if len(cfg.Peers) == 0 {
			return nil, fmt.Errorf("raftseq: bootstrap peers are required")
		}
		if err := rn.Bootstrap(cfg.Peers); err != nil {
			return nil, err
		}
	}
	return &Core{id: cfg.ID, store: cfg.Storage, rn: rn}, nil
}

// Tick advances the Raft clock by one heartbeat interval.
func (c *Core) Tick() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rn.Tick()
}

// Step delivers one Raft message.
func (c *Core) Step(msg *raftpb.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.Step(msg)
}

// Propose appends data to the Raft log.
func (c *Core) Propose(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.Propose(data)
}

// Campaign starts an election. Simulation uses it only after a restart
// when the group has no leader; production elections come from Tick.
func (c *Core) Campaign() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.Campaign()
}

// HasReady reports whether Ready has work.
func (c *Core) HasReady() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.HasReady()
}

// Ready returns the next Ready. The core stays locked until Advance so
// Tick, Step and Propose cannot run while this Ready is outstanding.
func (c *Core) Ready() raft.Ready {
	c.mu.Lock()
	return c.rn.Ready()
}

// Advance acknowledges the last Ready and releases the core lock.
func (c *Core) Advance() {
	c.rn.Advance(raft.Ready{})
	c.mu.Unlock()
}

// Persist writes one Ready's entries and hard state.
func (c *Core) Persist(rd raft.Ready) error {
	return c.store.PersistReady(rd.Entries, rd.HardState, rd.MustSync)
}

// ReadyOut is the application work from one HandleReady call.
type ReadyOut struct {
	Committed      []*raftpb.Entry
	BecameLeader   bool
	BecameFollower bool
	Lead           uint64
	Term           uint64
	Leader         bool
}

// HandleReady persists one Ready and sends its messages. The leader sends
// while persist is in flight. A follower sends only after persist returns.
// Committed entries are returned only after persist succeeds.
func (c *Core) HandleReady(rd raft.Ready, leader, paused bool, send func([]*raftpb.Message)) (ReadyOut, error) {
	var out ReadyOut
	if rd.HardState != nil {
		out.Term = rd.HardState.GetTerm()
	}
	if rd.SoftState != nil {
		out.Lead = rd.SoftState.Lead
		out.Leader = rd.SoftState.RaftState == raft.StateLeader
		leader = out.Leader
	}
	leader = leader && !paused
	persistErrCh := make(chan error, 1)
	go func() {
		persistErrCh <- c.Persist(rd)
	}()
	if leader && send != nil {
		send(rd.Messages)
	}
	persistErr := <-persistErrCh
	if persistErr == nil && !leader && !paused && send != nil {
		send(rd.Messages)
	}
	if persistErr != nil {
		return out, persistErr
	}
	if len(rd.CommittedEntries) == 0 {
		return out, nil
	}
	out.Committed = make([]*raftpb.Entry, len(rd.CommittedEntries))
	for i, ent := range rd.CommittedEntries {
		out.Committed[i] = ent
	}
	return out, nil
}

// Status is the current Raft status.
func (c *Core) Status() raft.Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.Status()
}

// ApplyConfChange records a committed configuration change.
func (c *Core) ApplyConfChange(cc raftpb.ConfChangeI) *raftpb.ConfState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rn.ApplyConfChange(cc)
}

func checkQuorumFromEnv() bool {
	return os.Getenv("RAFT_CHECK_QUORUM") == "1"
}
