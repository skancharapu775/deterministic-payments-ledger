package check

import (
	"testing"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestReplayAndCompare(t *testing.T) {
	groups, err := shardmap.Accounts(2, 4)
	if err != nil {
		t.Fatal(err)
	}
	epochs := []*pb.Epoch{{
		Number: 1,
		Payments: []*pb.Payment{
			{From: groups[0][0], To: groups[1][0], AmountCents: 10},
			{From: groups[0][0], To: groups[0][1], AmountCents: 5},
			{From: groups[1][1], To: groups[0][2], AmountCents: 100000},
		},
	}}
	got, err := Replay(epochs, 2, 4, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got[groups[0][0]] != 85 || got[groups[1][0]] != 110 || got[groups[0][1]] != 105 {
		t.Fatalf("balances = %v", got)
	}
	if got[groups[1][1]] != 100 {
		t.Fatalf("failed debit changed payer: %d", got[groups[1][1]])
	}
	if inv := CompareI3(got, got); !inv.Pass {
		t.Fatalf("identical maps failed: %+v", inv)
	}
	bad := MergeDumps([]map[string]int64{got})
	bad[groups[0][0]] = 0
	if inv := CompareI3(got, bad); inv.Pass {
		t.Fatal("expected I3 failure")
	}
}
