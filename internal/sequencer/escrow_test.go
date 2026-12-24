package sequencer

import (
	"context"
	"testing"
	"time"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func dumpTotals(t *testing.T, clients []pb.LedgerClient) (balances, slices int64) {
	t.Helper()
	for _, c := range clients {
		st, err := c.DumpState(context.Background(), &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range st.GetBalances() {
			balances += v
		}
		for _, v := range st.GetSlices() {
			slices += v
		}
	}
	return balances, slices
}

func TestEscrowPromotesAtStartAndSinglesOutHotPayments(t *testing.T) {
	const shards, per, start = 2, 8, int64(1000)
	hot, err := shardmap.Hottest(shards, per, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{EscrowStatic, EscrowStaticPeriodic, EscrowOn} {
		t.Run(mode, func(t *testing.T) {
			seq, clients := startSeq(t, shards, per, start, Config{Escrow: mode, HotAccounts: hot})
			groups, _ := shardmap.Accounts(shards, per)
			submit := func(key, from, to string, amt int64) *pb.TransferResult {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				res, err := seq.Submit(ctx, &pb.TransferRequest{IdempotencyKey: key, From: from, To: to, AmountCents: amt})
				if err != nil {
					t.Fatalf("%s: %v", key, err)
				}
				return res
			}

			// The promote epoch ran before any payment: the hot account is
			// split 500/500 across the two shards.
			if res := submit("a", hot[0], groups[1][1], 200); !res.GetOk() {
				t.Fatalf("hot to shard 1 = %+v", res)
			}
			if res := submit("b", hot[0], groups[0][1], 200); !res.GetOk() {
				t.Fatalf("hot to shard 0 = %+v", res)
			}
			// 500 held on shard 1's slice, 200 already drawn: 400 > 300.
			if res := submit("c", hot[0], groups[1][2], 400); res.GetOk() || res.GetReason() != "slice_insufficient" {
				t.Fatalf("overdraw of the slice = %+v, want slice_insufficient", res)
			}
			// A payment into the hot account lands on the payer's shard.
			if res := submit("d", groups[1][3], hot[0], 50); !res.GetOk() {
				t.Fatalf("into hot = %+v", res)
			}
			// Retry the first payment: same key, no second debit.
			if res := submit("a", hot[0], groups[1][1], 200); !res.GetOk() || !res.GetDuplicate() {
				t.Fatalf("retry = %+v, want duplicate ok", res)
			}

			// Every cent is somewhere: the hot account is 1000 in slices, the
			// rest are plain balances.
			bal, sl := dumpTotals(t, clients)
			if bal+sl != int64(shards*per)*start {
				t.Fatalf("balances %d + slices %d != %d", bal, sl, int64(shards*per)*start)
			}
			// One slice is not on the home shard.
			if sl == 0 {
				t.Fatal("no slices on any shard: the promotion did not happen")
			}
		})
	}
}

func TestOffModeNeverPromotes(t *testing.T) {
	_, clients := startSeq(t, 2, 8, 1000, Config{Escrow: EscrowOff})
	if _, sl := dumpTotals(t, clients); sl != 0 {
		t.Fatalf("slices = %d with escrow off", sl)
	}
}

func TestUnknownEscrowModeIsRejected(t *testing.T) {
	if _, err := Start(Config{ShardAddrs: []string{"a"}, NumShards: 1, LogPath: t.TempDir() + "/l", Escrow: "bogus"}); err == nil {
		t.Fatal("bogus escrow mode accepted")
	}
}
