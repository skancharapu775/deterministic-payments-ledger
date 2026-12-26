package sequencer

import (
	"testing"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func TestRecvLoopCountsOnePerShardBatch(t *testing.T) {
	s := &Sequencer{
		cfg:     Config{NumShards: 4},
		waiting: make(map[int64]*epochWait),
	}
	ch0 := make(chan outcome, 1)
	ch1 := make(chan outcome, 1)
	s.waiting[1] = &epochWait{ops: []*opWait{{reply: ch0, expect: 1, reporters: []int{0}, seen: make([]bool, 4)}, {reply: ch1, expect: 1, reporters: []int{0}, seen: make([]bool, 4)}}, left: 4}

	for shard := range 4 {
		s.noteShardBatch(shard, &pb.EpochResult{Epoch: 1})
	}
	if _, ok := s.waiting[1]; ok {
		t.Fatal("epoch wait entry not removed after all shard batches")
	}

	s.waiting[2] = &epochWait{ops: []*opWait{{reply: make(chan outcome, 1), expect: 1, reporters: []int{0}, seen: make([]bool, 4)}}, left: 4}
	s.noteShardBatch(0, &pb.EpochResult{
		Epoch: 2,
		Results: []*pb.PaymentResult{
			{Index: 0, Ok: true},
		},
	})
	for shard := 1; shard < 4; shard++ {
		s.noteShardBatch(shard, &pb.EpochResult{Epoch: 2})
	}
	if _, ok := s.waiting[2]; ok {
		t.Fatal("epoch 2 not removed")
	}
}

// Only the reporter shard's result answers a payment. A result for the same
// index from any other shard is ignored.
func TestOnlyTheReporterShardAnswers(t *testing.T) {
	s := &Sequencer{cfg: Config{NumShards: 3}, waiting: make(map[int64]*epochWait)}
	ch := make(chan outcome, 1)
	s.waiting[1] = &epochWait{ops: []*opWait{{reply: ch, reporters: []int{2}, seen: make([]bool, 3), ok: true, expect: 1}}, left: 3}

	s.noteShardBatch(0, &pb.EpochResult{Epoch: 1, Results: []*pb.PaymentResult{{Index: 0, Ok: false, Reason: "wrong"}}})
	select {
	case out := <-ch:
		t.Fatalf("a non-reporter answered: %+v", out)
	default:
	}
	s.noteShardBatch(2, &pb.EpochResult{Epoch: 1, Results: []*pb.PaymentResult{{Index: 0, Ok: true}}})
	select {
	case out := <-ch:
		if !out.ok {
			t.Fatalf("reporter outcome = %+v", out)
		}
	default:
		t.Fatal("the reporter's result was not delivered")
	}
}

// A READ of an escrowed account is answered only when every slice shard has
// reported, with the sum of the slices. A shard that holds no slice is not
// counted.
func TestReadSumsEverySliceReport(t *testing.T) {
	s := &Sequencer{cfg: Config{NumShards: 4}, waiting: make(map[int64]*epochWait)}
	ch := make(chan outcome, 1)
	s.waiting[1] = &epochWait{ops: []*opWait{{
		reply: ch, kind: pb.OpKind_OP_READ, reporters: []int{3, 0, 1}, seen: make([]bool, 4), ok: true, expect: 3,
	}}, left: 8} // the repeat below is a second batch from one shard
	report := func(shard int, bal int64) {
		s.noteShardBatch(shard, &pb.EpochResult{Epoch: 1, Results: []*pb.PaymentResult{{Index: 0, Ok: true, BalanceCents: bal}}})
	}
	report(3, 100)
	report(0, 20)
	report(2, 9999) // holds no slice: ignored
	report(0, 20)   // a repeat is ignored
	select {
	case out := <-ch:
		t.Fatalf("answered after two of three slices: %+v", out)
	default:
	}
	report(1, 3)
	select {
	case out := <-ch:
		if !out.ok || out.balance != 123 {
			t.Fatalf("read = %+v, want ok balance 123", out)
		}
	default:
		t.Fatal("no answer after every slice reported")
	}
}
