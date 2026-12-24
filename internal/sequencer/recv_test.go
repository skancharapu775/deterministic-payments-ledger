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
	s.waiting[1] = &epochWait{replies: []chan outcome{ch0, ch1}, left: 4}

	empty := &pb.EpochResult{Epoch: 1}
	for range 4 {
		s.noteShardBatch(empty)
	}
	if _, ok := s.waiting[1]; ok {
		t.Fatal("epoch wait entry not removed after all shard batches")
	}

	s.waiting[2] = &epochWait{replies: []chan outcome{make(chan outcome, 1)}, left: 4}
	withResult := &pb.EpochResult{
		Epoch: 2,
		Results: []*pb.PaymentResult{
			{Index: 0, Ok: true},
		},
	}
	s.noteShardBatch(withResult)
	for range 3 {
		s.noteShardBatch(&pb.EpochResult{Epoch: 2})
	}
	if _, ok := s.waiting[2]; ok {
		t.Fatal("epoch 2 not removed")
	}
}
