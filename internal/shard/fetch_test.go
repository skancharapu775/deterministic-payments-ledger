package shard

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

type countingSequencer struct {
	pb.UnimplementedSequencerServer
	fetches atomic.Int64
	epochs  []*pb.Epoch
}

func (c *countingSequencer) FetchEpochs(context.Context, *pb.FetchEpochsRequest) (*pb.FetchEpochsResponse, error) {
	c.fetches.Add(1)
	return &pb.FetchEpochsResponse{Epochs: c.epochs, Term: 1}, nil
}

func TestInOrderEpochsDoNotFetchWhenApplyLags(t *testing.T) {
	seqLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fake := &countingSequencer{}
	seqGS := grpc.NewServer()
	pb.RegisterSequencerServer(seqGS, fake)
	go func() { _ = seqGS.Serve(seqLis) }()
	defer seqGS.Stop()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rt, err := StartSequencerWith(0, 1, 4, 1000, []string{lis.Addr().String()}, 0, Options{
		SequencerAddrs: []string{seqLis.Addr().String()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	gs := grpc.NewServer()
	pb.RegisterLedgerServer(gs, rt.Server)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := pb.NewLedgerClient(conn).EpochStream(ctx)
	if err != nil {
		t.Fatal(err)
	}

	groups, err := shardmap.Accounts(1, 4)
	if err != nil {
		t.Fatal(err)
	}
	// Send a burst without reading results, so apply lags the stream.
	for n := int64(1); n <= 20; n++ {
		ep := &pb.Epoch{
			Number: n,
			Term:   1,
			Payments: []*pb.Payment{{
				IdempotencyKey: "k",
				From:           groups[0][0],
				To:             groups[0][1],
				AmountCents:    1,
			}},
		}
		if err := stream.Send(ep); err != nil {
			t.Fatal(err)
		}
	}
	for n := int64(1); n <= 20; n++ {
		if _, err := stream.Recv(); err != nil {
			t.Fatalf("epoch %d: %v", n, err)
		}
	}
	if got := fake.fetches.Load(); got != 0 {
		t.Fatalf("FetchEpochs called %d times for in-order epochs", got)
	}

	fake.epochs = []*pb.Epoch{{
		Number: 21,
		Term:   1,
		Payments: []*pb.Payment{{
			IdempotencyKey: "gap",
			From:           groups[0][0],
			To:             groups[0][1],
			AmountCents:    1,
		}},
	}}
	if err := stream.Send(&pb.Epoch{Number: 22, Term: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	if fake.fetches.Load() == 0 {
		t.Fatal("a skipped epoch number did not fetch the gap")
	}
}

type hangSequencer struct {
	pb.UnimplementedSequencerServer
}

func (h *hangSequencer) FetchEpochs(ctx context.Context, _ *pb.FetchEpochsRequest) (*pb.FetchEpochsResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestFetchEpochsSkipsAFrozenSequencer(t *testing.T) {
	hangLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hangGS := grpc.NewServer()
	pb.RegisterSequencerServer(hangGS, &hangSequencer{})
	go func() { _ = hangGS.Serve(hangLis) }()
	defer hangGS.Stop()

	liveLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	live := &countingSequencer{epochs: []*pb.Epoch{{
		Number: 1,
		Term:   2,
		Payments: []*pb.Payment{{
			IdempotencyKey: "gap",
			From:           "a",
			To:             "b",
			AmountCents:    1,
		}},
	}}}
	liveGS := grpc.NewServer()
	pb.RegisterSequencerServer(liveGS, live)
	go func() { _ = liveGS.Serve(liveLis) }()
	defer liveGS.Stop()

	s := &Server{
		epochs:         make(chan Epoch, 4),
		stop:           make(chan struct{}),
		sequencerAddrs: []string{hangLis.Addr().String(), liveLis.Addr().String()},
	}
	done := make(chan struct{})
	go func() {
		s.fetchFrom(2)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("fetch stayed blocked on the frozen sequencer")
	}
	select {
	case ep := <-s.epochs:
		if ep.Number != 1 {
			t.Fatalf("fetched epoch %d, want 1", ep.Number)
		}
	default:
		t.Fatal("gap epoch was not queued")
	}
	if live.fetches.Load() == 0 {
		t.Fatal("live sequencer was never asked for the gap")
	}
}
