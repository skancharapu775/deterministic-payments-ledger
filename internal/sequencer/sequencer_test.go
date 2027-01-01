package sequencer

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/epochlog"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/escrow"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shard"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestSubmitSameAndCrossShard(t *testing.T) {
	const (
		shards = 2
		per    = 8
		start  = int64(500)
	)
	shardAddrs, shardClients, stopShards := startShards(t, shards, per, start)
	defer stopShards()

	logPath := filepath.Join(t.TempDir(), "epochs.log")
	seq, err := Start(Config{
		ShardAddrs: shardAddrs,
		NumShards:  shards,
		EpochMs:    5,
		EpochMax:   100,
		LogPath:    logPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterSequencerServer(gs, seq)
	go func() { _ = gs.Serve(lis) }()
	defer gs.GracefulStop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewSequencerClient(conn)

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	same, err := client.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "same",
		From:           groups[0][0],
		To:             groups[0][1],
		AmountCents:    10,
	})
	if err != nil || !same.GetOk() {
		t.Fatalf("same-shard = %+v %v", same, err)
	}
	cross, err := client.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "cross",
		From:           groups[0][0],
		To:             groups[1][0],
		AmountCents:    15,
	})
	if err != nil || !cross.GetOk() {
		t.Fatalf("cross-shard = %+v %v", cross, err)
	}
	poor, err := client.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "poor",
		From:           groups[1][1],
		To:             groups[0][1],
		AmountCents:    start + 1,
	})
	if err != nil || poor.GetOk() || poor.GetReason() != "insufficient_funds" {
		t.Fatalf("insufficient = %+v %v", poor, err)
	}

	payer, err := shardClients[0].Balance(ctx, &pb.BalanceRequest{Account: groups[0][0]})
	if err != nil {
		t.Fatal(err)
	}
	if payer.GetBalanceCents() != start-25 {
		t.Fatalf("payer balance %d", payer.GetBalanceCents())
	}
	payee, err := shardClients[1].Balance(ctx, &pb.BalanceRequest{Account: groups[1][0]})
	if err != nil {
		t.Fatal(err)
	}
	if payee.GetBalanceCents() != start+15 {
		t.Fatalf("payee balance %d", payee.GetBalanceCents())
	}

	epochs, err := epochlog.ReadAll(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(epochs) == 0 {
		t.Fatal("epoch log is empty")
	}
	var n int64 = 1
	for _, ep := range epochs {
		if ep.GetNumber() != n {
			t.Fatalf("epoch number %d, want %d", ep.GetNumber(), n)
		}
		n++
	}
}

func TestAsyncSendDoesNotBlockTheNextEpoch(t *testing.T) {
	const shards, per, start = 2, 8, int64(500)
	shardAddrs, _, stopShards := startShards(t, shards, per, start)
	defer stopShards()

	logPath := filepath.Join(t.TempDir(), "epochs.log")
	seq, err := Start(Config{
		ShardAddrs: shardAddrs,
		NumShards:  shards,
		EpochMs:    5,
		EpochMax:   1,
		LogPath:    logPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	for i := 0; i < 8; i++ {
		res, err := seq.Submit(ctx, &pb.TransferRequest{
			IdempotencyKey: fmt.Sprintf("async-%d", i),
			From:           groups[0][0],
			To:             groups[1][0],
			AmountCents:    1,
		})
		if err != nil || !res.GetOk() {
			t.Fatalf("submit %d: %v %+v", i, err, res)
		}
	}
	if time.Since(started) > 3*time.Second {
		t.Fatal("pipelined submits stalled")
	}
}

func TestFullPeerQueueDoesNotBlockSendEpoch(t *testing.T) {
	s := &Sequencer{
		cfg:     Config{NumShards: 1, ShardReplicas: 1, ShardAddrs: []string{"127.0.0.1:1"}},
		stop:    make(chan struct{}),
		senders: []chan *pb.Epoch{make(chan *pb.Epoch, 1)},
	}
	s.senders[0] <- &pb.Epoch{Number: 1}
	done := make(chan error, 1)
	go func() { done <- s.sendEpoch(&pb.Epoch{Number: 2}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("sendEpoch blocked on a full peer queue")
	}
}

func TestCanceledBeforeEpochCloseIsNotLoggedOrApplied(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	addrs, shardClients, stop := startShards(t, shards, per, start)
	defer stop()

	logPath := filepath.Join(t.TempDir(), "epochs.log")
	seq, err := Start(Config{
		ShardAddrs: addrs,
		NumShards:  shards,
		EpochMs:    120,
		EpochMax:   4096,
		LogPath:    logPath,
	})
	if err != nil {
		t.Fatal(err)
	}

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = seq.Submit(ctx, &pb.TransferRequest{
		IdempotencyKey: "canceled-in-inbox",
		From:           groups[0][0],
		To:             groups[1][0],
		AmountCents:    50,
	})
	if err == nil {
		t.Fatal("expected canceled submit")
	}

	time.Sleep(180 * time.Millisecond)
	seq.Close()

	payer, err := shardClients[0].Balance(context.Background(), &pb.BalanceRequest{Account: groups[0][0]})
	if err != nil {
		t.Fatal(err)
	}
	if payer.GetBalanceCents() != start {
		t.Fatalf("payer = %d, want %d (unsequenced canceled op must not apply)", payer.GetBalanceCents(), start)
	}
	epochs, err := epochlog.ReadAll(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(epochs) != 0 {
		t.Fatalf("logged %d epochs for canceled op, want 0", len(epochs))
	}
}

func startShards(t *testing.T, shards, per int, bal int64) ([]string, []pb.LedgerClient, func()) {
	t.Helper()
	return startShardsWith(t, shards, per, bal, shard.Options{})
}

func startShardsWith(t *testing.T, shards, per int, bal int64, opts shard.Options) ([]string, []pb.LedgerClient, func()) {
	t.Helper()
	listeners := make([]net.Listener, shards)
	addrs := make([]string, shards)
	for i := 0; i < shards; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
	}
	var runtimes []*shard.Runtime
	var servers []*grpc.Server
	for i := 0; i < shards; i++ {
		rt, err := shard.StartSequencerWith(i, shards, per, bal, addrs, 0, opts)
		if err != nil {
			t.Fatal(err)
		}
		runtimes = append(runtimes, rt)
		gs := grpc.NewServer()
		pb.RegisterLedgerServer(gs, rt.Server)
		servers = append(servers, gs)
		go func(gs *grpc.Server, lis net.Listener) { _ = gs.Serve(lis) }(gs, listeners[i])
	}
	clients := make([]pb.LedgerClient, shards)
	var conns []*grpc.ClientConn
	for i, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
		clients[i] = pb.NewLedgerClient(conn)
	}
	stop := func() {
		for _, c := range conns {
			_ = c.Close()
		}
		for _, gs := range servers {
			gs.Stop()
		}
		for _, rt := range runtimes {
			rt.Close()
		}
	}
	return addrs, clients, stop
}

func TestRebuildEscrowFromLogRestoresPromote(t *testing.T) {
	s := &Sequencer{
		table: escrow.NewTable(4),
		committed: []*pb.Epoch{{
			Number: 1,
			Payments: []*pb.Payment{{
				Kind:    pb.OpKind_OP_PROMOTE,
				Account: "acct-000001",
				Slices:  4,
			}},
		}},
	}
	if _, ok := s.table.Escrowed("acct-000001"); ok {
		t.Fatal("table started escrowed")
	}
	s.rebuildEscrowFromLog()
	if _, ok := s.table.Escrowed("acct-000001"); !ok {
		t.Fatal("rebuild did not restore the promote")
	}
}

type backlogReplica struct{ n int }

func (backlogReplica) Propose([]*pb.Payment) (*pb.Epoch, error) { return nil, nil }
func (backlogReplica) ProposeAsync([]*pb.Payment) (uint64, error) {
	return 0, nil
}
func (backlogReplica) LeaderAddr() string              { return "" }
func (backlogReplica) Term() uint64                    { return 1 }
func (backlogReplica) IsLeader() bool                  { return true }
func (backlogReplica) CommittedFrom(int64) []*pb.Epoch { return nil }
func (b backlogReplica) ApplyBacklog() int             { return b.n }

func TestOverloadedRejectsBeforeEnqueue(t *testing.T) {
	s := &Sequencer{
		inbox:    make(chan pending, maxQueuedPayments),
		inflight: make(chan struct{}, maxInflightEpochs),
		stop:     make(chan struct{}),
	}
	for i := 0; i < maxQueuedPayments; i++ {
		s.inbox <- pending{}
	}
	out, err := s.await(context.Background(), &pb.Payment{IdempotencyKey: "full"})
	if err != nil || out.reason != "overloaded" {
		t.Fatalf("inbox full: err=%v reason=%q", err, out.reason)
	}
	if len(s.inbox) != maxQueuedPayments {
		t.Fatalf("queued a rejected payment: inbox=%d", len(s.inbox))
	}

	s.inbox = make(chan pending, maxQueuedPayments)
	for i := 0; i < maxInflightEpochs; i++ {
		s.inflight <- struct{}{}
	}
	out, err = s.await(context.Background(), &pb.Payment{IdempotencyKey: "inflight"})
	if err != nil || out.reason != "overloaded" {
		t.Fatalf("inflight full: err=%v reason=%q", err, out.reason)
	}
	if len(s.inbox) != 0 {
		t.Fatal("inflight rejection was queued")
	}

	s.inflight = make(chan struct{}, maxInflightEpochs)
	s.cfg.Replica = backlogReplica{n: maxApplyBacklog}
	out, err = s.await(context.Background(), &pb.Payment{IdempotencyKey: "apply"})
	if err != nil || out.reason != "overloaded" {
		t.Fatalf("apply backlog: err=%v reason=%q", err, out.reason)
	}
	if len(s.inbox) != 0 {
		t.Fatal("apply-backlog rejection was queued")
	}

	s.cfg.Replica = backlogReplica{n: 0}
	s.waiting = make(map[int64]*epochWait)
	for i := 0; i < maxInflightEpochs; i++ {
		s.waiting[int64(i+1)] = &epochWait{}
	}
	s.waitingN.Store(maxInflightEpochs)
	out, err = s.await(context.Background(), &pb.Payment{IdempotencyKey: "waiting"})
	if err != nil || out.reason != "overloaded" {
		t.Fatalf("shard wait: err=%v reason=%q", err, out.reason)
	}
	if len(s.inbox) != 0 {
		t.Fatal("shard-wait rejection was queued")
	}

	s.waiting = make(map[int64]*epochWait)
	s.waitingN.Store(0)
	s.outstanding.Store(maxOutstandingPayments)
	out, err = s.await(context.Background(), &pb.Payment{IdempotencyKey: "outstanding"})
	if err != nil || out.reason != "overloaded" {
		t.Fatalf("outstanding: err=%v reason=%q", err, out.reason)
	}
	if len(s.inbox) != 0 {
		t.Fatal("outstanding rejection was queued")
	}
}

func TestAdaptiveCloseRules(t *testing.T) {
	s := &Sequencer{cfg: Config{
		EpochMax:    4096,
		IdleGap:     200 * time.Microsecond,
		MinEpochGap: time.Millisecond,
	}}
	capDur := 5 * time.Millisecond
	now := time.Now()
	one := []pending{{op: &pb.Payment{}}}

	if s.shouldClose(nil, now, now, time.Time{}, 0, capDur, now) {
		t.Fatal("empty batch closed")
	}
	if s.shouldClose(one, now, now, now.Add(-200*time.Microsecond), 0, capDur, now) {
		t.Fatal("closed inside the minimum gap")
	}
	s.lastOfferNs.Store(now.Add(-300 * time.Microsecond).UnixNano())
	if !s.shouldClose(one, now.Add(-300*time.Microsecond), now.Add(-300*time.Microsecond), now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("idle gap did not close a quiet epoch")
	}
	s.lastOfferNs.Store(now.Add(-300 * time.Microsecond).UnixNano())
	if !s.shouldClose(one, now.Add(-300*time.Microsecond), now.Add(-300*time.Microsecond), now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("idle gap did not close after the last offer went quiet")
	}
	s.inbox = make(chan pending, 1)
	s.inbox <- pending{op: &pb.Payment{}}
	if s.shouldClose(one, now.Add(-300*time.Microsecond), now.Add(-300*time.Microsecond), now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("idle close fired while a payment was still queued")
	}
	s.inbox = nil
	s.lastOfferNs.Store(now.UnixNano())
	if s.shouldClose(one, now.Add(-300*time.Microsecond), now.Add(-300*time.Microsecond), now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("idle close fired while offers were still arriving")
	}
	if s.shouldClose(one, now, now, now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("closed before idle gap, size target, or cap")
	}
	if !s.shouldClose(one, now.Add(-5*time.Millisecond), now, now.Add(-2*time.Millisecond), 0, capDur, now) {
		t.Fatal("5ms cap did not close the epoch")
	}

	arrivals := make([]time.Time, 0, 40)
	start := now.Add(-10 * time.Millisecond)
	for i := 0; i < 40; i++ {
		arrivals = append(arrivals, start.Add(time.Duration(i)*250*time.Microsecond))
	}
	batch := make([]pending, 20)
	for i := range batch {
		batch[i] = pending{op: &pb.Payment{}}
	}
	if !s.shouldClose(batch, now.Add(-2*time.Millisecond), now, now.Add(-2*time.Millisecond), arrivalRate(arrivals, now), capDur, now) {
		t.Fatal("size target did not close a busy epoch")
	}

	s.lastOfferNs.Store(now.Add(-400 * time.Microsecond).UnixNano())
	if s.shouldClose(one, now.Add(-400*time.Microsecond), now.Add(-400*time.Microsecond), now.Add(-2*time.Millisecond), 27000, capDur, now) {
		t.Fatal("high-rate jitter closed the epoch as idle")
	}
	s.lastOfferNs.Store(now.Add(-2 * time.Millisecond).UnixNano())
	if s.shouldClose(one, now.Add(-2*time.Millisecond), now.Add(-2*time.Millisecond), now.Add(-3*time.Millisecond), 27000, capDur, now) {
		t.Fatal("high-load epoch closed on the idle gap before the 5ms cap")
	}
	s.lastCloseNs.Store(now.Add(-5 * time.Millisecond).UnixNano())
	if !s.shouldClose(one, now.Add(-4*time.Millisecond), now.Add(-2*time.Millisecond), now.Add(-4*time.Millisecond), 27000, capDur, now) {
		t.Fatal("high-load epoch did not close 5ms after the previous stamp")
	}
}

func TestHighLoadHysteresisKeepsCapOnlyClose(t *testing.T) {
	s := &Sequencer{cfg: Config{
		EpochMax:    4096,
		IdleGap:     200 * time.Microsecond,
		MinEpochGap: time.Millisecond,
	}}
	capDur := 5 * time.Millisecond
	now := time.Now()
	batch := make([]pending, 200)
	for i := range batch {
		batch[i] = pending{op: &pb.Payment{}}
	}
	opened := now.Add(-3 * time.Millisecond)
	lastClose := now.Add(-4 * time.Millisecond)
	s.lastCloseNs.Store(now.Add(-4 * time.Millisecond).UnixNano())
	if s.shouldClose(batch, opened, now, lastClose, 40000, capDur, now) {
		t.Fatal("high-load size target closed the epoch before the 5ms cap")
	}
	if s.shouldClose(batch, opened, now, lastClose, 13000, capDur, now) {
		t.Fatal("hysteresis left high-load mode before the exit threshold")
	}
	if !s.shouldClose(batch, opened, now, lastClose, 11000, capDur, now) {
		t.Fatal("low-load size target did not close after the rate fell through the exit threshold")
	}
	if !s.highLoad(16000) {
		t.Fatal("rate above the enter threshold did not enter high-load mode")
	}
}

func TestFixedEpochsCloseOnPreviousStamp(t *testing.T) {
	s := &Sequencer{cfg: Config{
		EpochMax:    4096,
		MinEpochGap: time.Millisecond,
		FixedEpochs: true,
	}}
	capDur := 5 * time.Millisecond
	now := time.Now()
	one := []pending{{op: &pb.Payment{}}}
	opened := now.Add(-4 * time.Millisecond)
	s.lastCloseNs.Store(now.Add(-4 * time.Millisecond).UnixNano())
	if s.shouldClose(one, opened, now, now.Add(-3*time.Millisecond), 40000, capDur, now) {
		t.Fatal("fixed epoch closed before 5ms from the previous stamp")
	}
	s.lastCloseNs.Store(now.Add(-5 * time.Millisecond).UnixNano())
	if !s.shouldClose(one, opened, now, now.Add(-4*time.Millisecond), 40000, capDur, now) {
		t.Fatal("fixed epoch did not close 5ms after the previous stamp")
	}
	s.lastOfferNs.Store(now.Add(-3 * time.Millisecond).UnixNano())
	s.lastCloseNs.Store(now.Add(-4 * time.Millisecond).UnixNano())
	if s.shouldClose(one, opened, now, now.Add(-3*time.Millisecond), 0, capDur, now) {
		t.Fatal("fixed epoch closed on the idle gap")
	}
	batch := make([]pending, 200)
	for i := range batch {
		batch[i] = pending{op: &pb.Payment{}}
	}
	if s.shouldClose(batch, opened, now, now.Add(-3*time.Millisecond), 40000, capDur, now) {
		t.Fatal("fixed epoch closed on the adaptive size target")
	}
}

func TestSizeTargetGrowsWithRate(t *testing.T) {
	capDur := 5 * time.Millisecond
	low := sizeTarget(1000, capDur, 4096)
	high := sizeTarget(40000, capDur, 4096)
	if low != 5 {
		t.Fatalf("low-load target = %d, want 5", low)
	}
	if high != 200 {
		t.Fatalf("high-load target = %d, want 200", high)
	}
	if high <= low {
		t.Fatal("size target did not grow with arrival rate")
	}
}

func TestIdleCloseBeatsFixedCap(t *testing.T) {
	const shards, per, start = 2, 8, int64(500)
	addrs, _, stopShards := startShards(t, shards, per, start)
	defer stopShards()

	seq, err := Start(Config{
		ShardAddrs:  addrs,
		NumShards:   shards,
		EpochMs:     5,
		EpochMax:    100,
		LogPath:     filepath.Join(t.TempDir(), "epochs.log"),
		IdleGap:     200 * time.Microsecond,
		MinEpochGap: time.Millisecond,
		NoFsync:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()

	groups, err := shardmap.Accounts(shards, per)
	if err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	res, err := seq.Submit(context.Background(), &pb.TransferRequest{
		IdempotencyKey: "idle-close",
		From:           groups[0][0],
		To:             groups[0][1],
		AmountCents:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.GetOk() {
		t.Fatalf("submit failed: %s", res.GetReason())
	}
	if elapsed := time.Since(begin); elapsed >= 5*time.Millisecond {
		t.Fatalf("idle close took %s, want under the 5ms cap", elapsed)
	}
}

func TestOfferedRateIgnoresRejectedArrivals(t *testing.T) {
	s := &Sequencer{}
	now := time.Now()
	for i := 0; i < 50; i++ {
		s.noteOffer(now.Add(time.Duration(i) * 500 * time.Microsecond))
	}
	rate := s.offeredRate()
	if rate < 1500 || rate > 2500 {
		t.Fatalf("offered rate = %.0f, want about 2000", rate)
	}
}

func TestAdmissionCapsCoverTheMinimumEpochGap(t *testing.T) {
	if inflightWindow != 60*time.Millisecond || applyBacklogWindow != 40*time.Millisecond {
		t.Fatalf("admission windows = %s/%s, want 60ms/40ms", inflightWindow, applyBacklogWindow)
	}
	if epochSlots(inflightWindow, 5*time.Millisecond) != maxInflightEpochs {
		t.Fatalf("5ms inflight slots = %d, want Milestone 4 value %d", epochSlots(inflightWindow, 5*time.Millisecond), maxInflightEpochs)
	}
	if epochSlots(applyBacklogWindow, 5*time.Millisecond) != maxApplyBacklog {
		t.Fatalf("5ms apply slots = %d, want Milestone 4 value %d", epochSlots(applyBacklogWindow, 5*time.Millisecond), maxApplyBacklog)
	}
	if maxQueuedPayments != 1024 || maxOutstandingPayments != 1024 {
		t.Fatalf("payment caps = %d/%d, want 1024/1024", maxQueuedPayments, maxOutstandingPayments)
	}

	s := &Sequencer{
		cfg:           Config{EpochMs: 5, MinEpochGap: time.Millisecond},
		inflightLimit: epochSlots(inflightWindow, time.Millisecond),
		applyLimit:    epochSlots(applyBacklogWindow, time.Millisecond),
		inflight:      make(chan struct{}, 60),
	}
	s.epochGapNs.Store(int64(time.Millisecond))
	if s.maxInflight() != 60 || s.maxApply() != 40 {
		t.Fatalf("1ms live slots = %d/%d, want 60/40", s.maxInflight(), s.maxApply())
	}
	s.waitingN.Store(59)
	if s.inflightBusy() {
		t.Fatal("59ms of queued work should still admit at a 1ms gap")
	}
	s.waitingN.Store(60)
	if !s.inflightBusy() {
		t.Fatal("60ms of queued work should reject")
	}
	s.epochGapNs.Store(int64(5 * time.Millisecond))
	if s.maxInflight() != 12 || s.maxApply() != 8 {
		t.Fatalf("5ms live slots = %d/%d, want 12/8", s.maxInflight(), s.maxApply())
	}
	s.waitingN.Store(11)
	if s.inflightBusy() {
		t.Fatal("11 epochs at 5ms should still admit")
	}
	s.waitingN.Store(12)
	if !s.inflightBusy() {
		t.Fatal("12 epochs at 5ms should reject, matching Milestone 4")
	}
}
