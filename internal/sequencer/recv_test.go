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
	s.waiting[1] = &epochWait{ops: []*opWait{{reply: ch0, expect: 1}, {reply: ch1, expect: 1}}, left: 4}

	for shard := range 4 {
		s.noteShardBatch(shard, &pb.EpochResult{Epoch: 1})
	}
	if _, ok := s.waiting[1]; ok {
		t.Fatal("epoch wait entry not removed after all shard batches")
	}

	s.waiting[2] = &epochWait{ops: []*opWait{{reply: make(chan outcome, 1), expect: 1}}, left: 4}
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
	s.waiting[1] = &epochWait{ops: []*opWait{{reply: ch, reporter: 2, expect: 1}}, left: 3}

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
