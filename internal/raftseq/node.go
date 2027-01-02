// Package raftseq runs one Raft-backed sequencer node.
// Three processes form the sequencer group. One Raft entry holds one epoch.
// The leader releases an epoch to shards only after the entry is committed.
package raftseq

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/env"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/raftstore"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/sequencer"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	tickInterval  = 10 * time.Millisecond
	electionTick  = 100 // 1s, 100x the 10ms heartbeat
	heartbeatTick = 1
)

// Config starts one sequencer replica.
type Config struct {
	ID         uint64
	Addr       string
	Peers      map[uint64]string
	RaftLog    string
	EpochLog   string
	Sequencer  sequencer.Config
	Sync       bool
	SimLatency time.Duration
	MaxDelay   time.Duration
	// Env is the clock, rand, transport and disk for this node. A zero
	// Env is filled with the production clock and a seed from the node id
	// and start time.
	Env env.Env
}

// Node is one Raft replica and the sequencer state machine in front of it.
type Node struct {
	pb.UnimplementedRaftTransportServer
	cfg     Config
	env     env.Env
	store   *raftstore.Store
	core    *Core
	seq     *sequencer.Sequencer
	readyCh chan struct{}

	mu          sync.Mutex
	committed   []*pb.Epoch
	waiters     map[uint64]chan proposeResult
	lastCloseNs int64
	nextProp    atomic.Uint64
	lead        atomic.Uint64
	term        atomic.Uint64
	leader      atomic.Bool
	paused      atomic.Bool

	peerMu sync.Mutex
	peers  map[uint64]pb.RaftTransportClient
	conns  []*grpc.ClientConn

	stop       chan struct{}
	applyMu    sync.Mutex
	applyQ     [][]*raftpb.Entry
	applyWake  chan struct{}
	applyClose chan struct{}
	wg         sync.WaitGroup
	localMu    sync.Mutex
	localQ     []*raftpb.Message

	diag         bool
	lastHB       atomic.Int64
	hbGapMax     atomic.Int64
	persistMax   atomic.Int64
	applyWaitMax atomic.Int64
	applyFull    atomic.Int64
}

type proposeResult struct {
	ep  *pb.Epoch
	err error
}

// Start opens storage, joins the Raft group, and starts the sequencer.
func Start(cfg Config) (*Node, error) {
	if cfg.ID == 0 || cfg.Addr == "" || len(cfg.Peers) == 0 {
		return nil, fmt.Errorf("raftseq: id, addr and peers are required")
	}
	if cfg.RaftLog == "" || cfg.EpochLog == "" {
		return nil, fmt.Errorf("raftseq: raft log and epoch log paths are required")
	}
	store, err := raftstore.Open(cfg.RaftLog, cfg.Sync, cfg.MaxDelay, cfg.SimLatency)
	if err != nil {
		return nil, err
	}
	if cfg.Env.Clock == nil {
		cfg.Env = env.Production(env.Seed(cfg.ID, time.Now()))
	}
	n := &Node{
		cfg:        cfg,
		env:        cfg.Env,
		store:      store,
		peers:      make(map[uint64]pb.RaftTransportClient),
		waiters:    make(map[uint64]chan proposeResult),
		stop:       make(chan struct{}),
		applyWake:  make(chan struct{}, 1),
		applyClose: make(chan struct{}),
		readyCh:    make(chan struct{}, 1),
	}
	// CheckQuorum turns a leader that cannot hear followers into a
	// follower. It is off unless RAFT_CHECK_QUORUM=1; the overload runs
	// compare both settings. PreVote stays on either way.
	core, err := NewCore(CoreConfig{
		ID:          cfg.ID,
		Storage:     store,
		Peers:       bootstrapPeers(cfg.Peers),
		CheckQuorum: checkQuorumFromEnv(),
	})
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	n.core = core

	seqCfg := cfg.Sequencer
	seqCfg.LogPath = cfg.EpochLog
	seqCfg.NoFsync = !cfg.Sync
	seqCfg.FsyncSimLatency = cfg.SimLatency
	seqCfg.GroupCommitMaxDelay = cfg.MaxDelay
	seqCfg.Replica = n
	seq, err := sequencer.Start(seqCfg)
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	n.seq = seq
	if !store.Empty() {
		if err := n.restoreCommitted(); err != nil {
			_ = store.Close()
			return nil, err
		}
	}

	n.diag = os.Getenv("RAFT_DIAG") == "1"
	n.wg.Add(3)
	go n.tickLoop()
	go n.readyLoop()
	go n.applyLoop()
	if n.diag {
		n.wg.Add(1)
		go n.diagLoop()
	}
	return n, nil
}

// Sequencer returns the local sequencer service.
func (n *Node) Sequencer() *sequencer.Sequencer { return n.seq }

// Pause drops outbound Raft messages and epoch releases, as a frozen leader would.
func (n *Node) Pause() { n.paused.Store(true) }

// Resume continues after Pause.
func (n *Node) Resume() { n.paused.Store(false) }

// Stop shuts the replica down.
// The Raft loop stays up until the sequencer has finished the epoch in
// progress and the shards have acknowledged every epoch already logged.
// Stopping Raft first leaves a committed epoch on followers that the leader
// never delivered.
func (n *Node) Stop() {
	n.seq.Close()
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	n.wg.Wait()
	n.peerMu.Lock()
	for _, c := range n.conns {
		_ = c.Close()
	}
	n.peerMu.Unlock()
	_ = n.store.Close()
}

// Propose replicates one epoch and waits until it is committed.
func (n *Node) Propose(payments []*pb.Payment) (*pb.Epoch, error) {
	_, ch, err := n.propose(payments, true)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case res := <-ch:
		return res.ep, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stop:
		return nil, fmt.Errorf("raftseq: stopped")
	}
}

// ProposeAsync replicates one epoch and returns as soon as Raft accepts the
// proposal. Apply and shard release happen later, in log order.
func (n *Node) ProposeAsync(payments []*pb.Payment) (uint64, error) {
	id, _, err := n.propose(payments, false)
	return id, err
}

func (n *Node) propose(payments []*pb.Payment, wait bool) (uint64, chan proposeResult, error) {
	if !n.leader.Load() {
		return 0, nil, sequencer.ErrNotLeader
	}
	id := n.nextProp.Add(1)
	closed := n.env.Clock.Now().UnixNano()
	n.mu.Lock()
	if closed <= n.lastCloseNs {
		closed = n.lastCloseNs + 1
	}
	n.lastCloseNs = closed
	n.mu.Unlock()
	payload, err := proto.Marshal(&pb.Epoch{Payments: payments, ProposalId: id, ClosedUnixNano: closed})
	if err != nil {
		return 0, nil, err
	}
	var ch chan proposeResult
	if wait {
		ch = make(chan proposeResult, 1)
		n.mu.Lock()
		n.waiters[id] = ch
		n.mu.Unlock()
	}
	if err := n.core.Propose(payload); err != nil {
		if wait {
			n.mu.Lock()
			delete(n.waiters, id)
			n.mu.Unlock()
		}
		return 0, nil, err
	}
	n.notifyReady()
	return id, ch, nil
}

// LeaderAddr is the current leader's client address, or empty.
func (n *Node) LeaderAddr() string {
	id := n.lead.Load()
	if id == 0 {
		return ""
	}
	return n.cfg.Peers[id]
}

// Term is the node's current Raft term.
func (n *Node) Term() uint64 { return n.term.Load() }

// IsLeader reports whether this node currently leads.
func (n *Node) IsLeader() bool { return n.leader.Load() && !n.paused.Load() }

// CommittedFrom returns committed epochs numbered fromSeq and later.
func (n *Node) CommittedFrom(from int64) []*pb.Epoch {
	n.mu.Lock()
	defer n.mu.Unlock()
	if from < 1 {
		from = 1
	}
	var out []*pb.Epoch
	for _, ep := range n.committed {
		if ep.GetNumber() >= from {
			cp := proto.Clone(ep).(*pb.Epoch)
			cp.Term = n.term.Load()
			out = append(out, cp)
		}
	}
	return out
}

// Deliver receives a Raft message from a peer.
func (n *Node) Deliver(ctx context.Context, env *pb.RaftEnvelope) (*pb.Empty, error) {
	msg := &raftpb.Message{}
	if err := proto.Unmarshal(env.GetMessage(), msg); err != nil {
		return nil, err
	}
	if err := n.core.Step(msg); err != nil {
		return nil, err
	}
	n.notifyReady()
	return &pb.Empty{}, nil
}

func (n *Node) flushLocal() {
	n.localMu.Lock()
	msgs := n.localQ
	n.localQ = nil
	n.localMu.Unlock()
	for _, msg := range msgs {
		_ = n.core.Step(msg)
	}
	if len(msgs) > 0 {
		n.notifyReady()
	}
}

func (n *Node) notifyReady() {
	select {
	case n.readyCh <- struct{}{}:
	default:
	}
}

func (n *Node) tickLoop() {
	defer n.wg.Done()
	ticker := n.env.Clock.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C():
			if !n.paused.Load() {
				n.core.Tick()
				n.notifyReady()
			}
		}
	}
}

func (n *Node) readyLoop() {
	defer n.wg.Done()
	defer close(n.applyClose)
	n.drainReady()
	for {
		select {
		case <-n.stop:
			return
		case <-n.readyCh:
			n.drainReady()
		}
	}
}

func (n *Node) drainReady() {
	for n.core.HasReady() {
		rd := n.core.Ready()
		n.handleReady(rd)
		n.core.Advance()
		n.flushLocal()
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		n.drainApply()
		select {
		case <-n.applyClose:
			n.drainApply()
			return
		case <-n.applyWake:
		}
	}
}

// ApplyBacklog is committed entries waiting to be applied. The sequencer
// uses it as an admission signal. Ready handling never blocks on it.
func (n *Node) ApplyBacklog() int {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	return len(n.applyQ)
}

func (n *Node) enqueueApply(ents []*raftpb.Entry) {
	n.applyMu.Lock()
	n.applyQ = append(n.applyQ, ents)
	n.applyMu.Unlock()
	select {
	case n.applyWake <- struct{}{}:
	default:
	}
}

func (n *Node) drainApply() {
	for {
		n.applyMu.Lock()
		if len(n.applyQ) == 0 {
			n.applyMu.Unlock()
			return
		}
		batch := n.applyQ
		n.applyQ = nil
		n.applyMu.Unlock()
		for _, ents := range batch {
			for _, ent := range ents {
				n.apply(ent)
			}
		}
	}
}

func (n *Node) handleReady(rd raft.Ready) {
	if rd.HardState != nil {
		n.term.Store(rd.HardState.GetTerm())
	}
	if rd.SoftState != nil {
		n.lead.Store(rd.SoftState.Lead)
		was := n.leader.Load()
		now := rd.SoftState.RaftState == raft.StateLeader
		n.leader.Store(now)
		if now && !was {
			log.Printf("raftseq: node %d became leader term=%d unix_nano=%d", n.cfg.ID, n.term.Load(), n.env.Clock.Now().UnixNano())
			go n.seq.BecomeLeader()
		}
		if !now && was {
			n.seq.BecomeFollower()
			n.failWaiters(sequencer.ErrNotLeader)
		}
	}
	persistStart := n.env.Clock.Now()
	out, persistErr := n.core.HandleReady(rd, n.leader.Load(), n.paused.Load(), n.sendReady)
	if n.diag {
		n.noteMax(&n.persistMax, n.env.Clock.Since(persistStart).Nanoseconds())
	}
	if persistErr != nil {
		n.failWaiters(persistErr)
		return
	}
	if len(out.Committed) == 0 {
		return
	}
	ents := make([]*raftpb.Entry, len(out.Committed))
	for i, ent := range out.Committed {
		ents[i] = proto.Clone(ent).(*raftpb.Entry)
	}
	n.enqueueApply(ents)
}

func (n *Node) sendReady(msgs []*raftpb.Message) {
	for _, msg := range msgs {
		if n.diag && msg.GetType() == raftpb.MsgHeartbeat {
			n.noteHeartbeat()
		}
		n.send(msg)
	}
}

func (n *Node) noteHeartbeat() {
	now := n.env.Clock.Now().UnixNano()
	prev := n.lastHB.Swap(now)
	if prev == 0 {
		return
	}
	gap := now - prev
	n.noteMax(&n.hbGapMax, gap)
	if gap > int64(50*time.Millisecond) {
		log.Printf("raftseq diag: node %d heartbeat gap %dms unix_nano=%d", n.cfg.ID, gap/int64(time.Millisecond), now)
	}
}

func (n *Node) noteMax(dst *atomic.Int64, v int64) {
	for {
		old := dst.Load()
		if v <= old || dst.CompareAndSwap(old, v) {
			return
		}
	}
}

func (n *Node) diagLoop() {
	defer n.wg.Done()
	tick := n.env.Clock.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-n.stop:
			log.Printf("raftseq diag: node %d summary hb_gap_max_ms=%d persist_max_ms=%d apply_wait_max_ms=%d apply_full=%d",
				n.cfg.ID, n.hbGapMax.Load()/int64(time.Millisecond), n.persistMax.Load()/int64(time.Millisecond), n.applyWaitMax.Load()/int64(time.Millisecond), n.applyFull.Load())
			return
		case <-tick.C():
			log.Printf("raftseq diag: node %d applyQ=%d hb_gap_max_ms=%d persist_max_ms=%d",
				n.cfg.ID, n.ApplyBacklog(), n.hbGapMax.Load()/int64(time.Millisecond), n.persistMax.Load()/int64(time.Millisecond))
		}
	}
}

func (n *Node) restoreCommitted() error {
	hs, _, err := n.store.InitialState()
	if err != nil {
		return err
	}
	if hs != nil {
		n.term.Store(hs.GetTerm())
	}
	commit := hs.GetCommit()
	if commit == 0 {
		return nil
	}
	first, err := n.store.FirstIndex()
	if err != nil {
		return err
	}
	ents, err := n.store.Entries(first, commit+1, 1<<20)
	if err != nil {
		return err
	}
	var restored []*pb.Epoch
	for _, ent := range ents {
		if ent.GetType() != raftpb.EntryNormal || len(ent.GetData()) == 0 {
			continue
		}
		ep := &pb.Epoch{}
		if err := proto.Unmarshal(ent.GetData(), ep); err != nil {
			return err
		}
		ep.Number = int64(len(restored) + 1)
		if ent.GetTerm() > 0 {
			ep.Term = ent.GetTerm()
		}
		restored = append(restored, ep)
	}
	n.mu.Lock()
	n.committed = restored
	n.mu.Unlock()
	n.seq.RestoreCommitted(restored)
	return nil
}

func (n *Node) apply(ent *raftpb.Entry) {
	if ent.GetType() == raftpb.EntryConfChange || ent.GetType() == raftpb.EntryConfChangeV2 {
		cc, err := entryConfChange(ent)
		if err != nil {
			n.failWaiters(err)
			return
		}
		n.core.ApplyConfChange(cc)
		return
	}
	if ent.GetType() != raftpb.EntryNormal || len(ent.GetData()) == 0 {
		return
	}
	ep := &pb.Epoch{}
	if err := proto.Unmarshal(ent.GetData(), ep); err != nil {
		n.failWaiters(err)
		return
	}
	n.mu.Lock()
	ep.Number = int64(len(n.committed) + 1)
	// The entry term is the term that proposed the epoch. Stamping the
	// node’s current term makes a follower that applies after an election
	// disagree with a node that applied the same entry earlier.
	if ent.GetTerm() > 0 {
		ep.Term = ent.GetTerm()
	} else {
		ep.Term = n.term.Load()
	}
	n.committed = append(n.committed, ep)
	waiter := n.waiters[ep.GetProposalId()]
	delete(n.waiters, ep.GetProposalId())
	n.mu.Unlock()

	if err := n.seq.RecordCommitted(ep); err != nil {
		if waiter != nil {
			waiter <- proposeResult{err: err}
		}
		return
	}
	n.seq.ReleaseCommitted(ep)
	if waiter != nil {
		waiter <- proposeResult{ep: ep}
	}
}

func (n *Node) failWaiters(err error) {
	n.mu.Lock()
	waiters := n.waiters
	n.waiters = make(map[uint64]chan proposeResult)
	n.mu.Unlock()
	ids := make([]uint64, 0, len(waiters))
	for id := range waiters {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		waiters[id] <- proposeResult{err: err}
	}
}

func (n *Node) send(msg *raftpb.Message) {
	if msg.GetTo() == n.cfg.ID {
		n.localMu.Lock()
		n.localQ = append(n.localQ, msg)
		n.localMu.Unlock()
		return
	}
	client, err := n.peerClient(msg.GetTo())
	if err != nil {
		return
	}
	b, err := proto.Marshal(msg)
	if err != nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, _ = client.Deliver(ctx, &pb.RaftEnvelope{Message: b})
	}()
}

func (n *Node) peerClient(id uint64) (pb.RaftTransportClient, error) {
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	if c, ok := n.peers[id]; ok {
		return c, nil
	}
	addr, ok := n.cfg.Peers[id]
	if !ok {
		return nil, fmt.Errorf("raftseq: unknown peer %d", id)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	n.conns = append(n.conns, conn)
	client := pb.NewRaftTransportClient(conn)
	n.peers[id] = client
	return client, nil
}

// WriteEpochLog rewrites the checker epoch log from the committed list.
func (n *Node) WriteEpochLog() error {
	return epochlog.Rewrite(n.cfg.EpochLog, n.CommittedFrom(1))
}

// bootstrapPeers returns Raft peers in id order. etcd Bootstrap writes one
// conf-change entry per peer in slice order, so the order must not follow
// map iteration.
func bootstrapPeers(peers map[uint64]string) []raft.Peer {
	ids := make([]uint64, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]raft.Peer, len(ids))
	for i, id := range ids {
		out[i] = raft.Peer{ID: id}
	}
	return out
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

type quietLogger struct{}

func (quietLogger) Debug(...interface{})            {}
func (quietLogger) Debugf(string, ...interface{})   {}
func (quietLogger) Error(...interface{})            {}
func (quietLogger) Errorf(string, ...interface{})   {}
func (quietLogger) Info(...interface{})             {}
func (quietLogger) Infof(string, ...interface{})    {}
func (quietLogger) Warning(...interface{})          {}
func (quietLogger) Warningf(string, ...interface{}) {}
func (quietLogger) Fatal(...interface{})            {}
func (quietLogger) Fatalf(string, ...interface{})   {}
func (quietLogger) Panic(v ...interface{})          { panic(fmt.Sprint(v...)) }
func (quietLogger) Panicf(format string, v ...interface{}) {
	panic(fmt.Sprintf(format, v...))
}
