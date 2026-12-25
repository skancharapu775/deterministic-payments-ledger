package exec

import "testing"

func TestSplitEqualConservesAndKeepsRemainderHome(t *testing.T) {
	for _, bal := range []int64{0, 1, 3, 100, 101, 102, 103} {
		for slices := 1; slices <= 5; slices++ {
			home, each := SplitEqual(bal, slices)
			if got := home + each*int64(slices-1); got != bal {
				t.Fatalf("bal %d slices %d: %d + %d*%d = %d", bal, slices, home, each, slices-1, got)
			}
			if home < each {
				t.Fatalf("bal %d slices %d: home %d < each %d", bal, slices, home, each)
			}
		}
	}
}

func TestPromoteAndSliceDebitCredit(t *testing.T) {
	owner := &State{Balances: map[string]int64{"h": 103}}
	other := &State{Balances: map[string]int64{}}
	each, res := PromoteOwner(owner, "h", 4)
	if !res.OK || each != 25 || owner.Balances["h"] != 28 {
		t.Fatalf("promote: each=%d home=%d res=%+v", each, owner.Balances["h"], res)
	}
	InstallSlice(other, "h", each)

	if res := DebitSlice(other, "h", 26); res.OK || res.Reason != ReasonSliceInsufficient {
		t.Fatalf("overdraw of a slice = %+v", res)
	}
	if res := DebitSlice(other, "h", 25); !res.OK || other.Slices["h"] != 0 {
		t.Fatalf("debit slice = %+v slice=%d", res, other.Slices["h"])
	}
	if res := CreditSlice(owner, "h", 2); !res.OK || owner.Balances["h"] != 30 {
		t.Fatalf("credit home slice = %+v bal=%d", res, owner.Balances["h"])
	}
	if res := DebitSlice(other, "x", 1); res.Reason != ReasonWrongShard {
		t.Fatalf("unknown account = %+v", res)
	}
	if res := DebitSlice(other, "h", 0); res.Reason != ReasonInvalidAmount {
		t.Fatalf("zero amount = %+v", res)
	}
}

func TestRebalanceTakeGiveConserves(t *testing.T) {
	donor := &State{Balances: map[string]int64{"h": 101}}
	recip := &State{Balances: map[string]int64{}, Slices: map[string]int64{"h": 7}}
	amt := RebalanceTake(donor, "h", 2)
	if amt != 50 || donor.Balances["h"] != 51 {
		t.Fatalf("half of 101 = %d, left %d", amt, donor.Balances["h"])
	}
	if res := RebalanceGive(recip, "h", amt); !res.OK || recip.Slices["h"] != 57 {
		t.Fatalf("give = %+v slice=%d", res, recip.Slices["h"])
	}
	if amt := RebalanceTake(donor, "h", 1); amt != 51 || donor.Balances["h"] != 0 {
		t.Fatalf("take all = %d left %d", amt, donor.Balances["h"])
	}
	if res := RebalanceGive(recip, "h", 0); !res.OK || recip.Slices["h"] != 57 {
		t.Fatalf("zero give changed the slice: %+v %d", res, recip.Slices["h"])
	}
}

func TestSeedWithOverridesAndParseHotBalances(t *testing.T) {
	hot, err := ParseHotBalances(2, 4, "500, 600")
	if err != nil {
		t.Fatal(err)
	}
	if len(hot) != 2 {
		t.Fatalf("overrides = %v", hot)
	}
	var total int64
	for shard := 0; shard < 2; shard++ {
		st, err := SeedWith(shard, 2, 4, 1000, hot)
		if err != nil {
			t.Fatal(err)
		}
		for id, bal := range st.Balances {
			if v, ok := hot[id]; ok && bal != v {
				t.Fatalf("%s = %d, want override %d", id, bal, v)
			}
			total += bal
		}
	}
	if want := ExpectedTotal(2, 4, 1000, hot); total != want {
		t.Fatalf("seeded total %d, ExpectedTotal %d", total, want)
	}
	if _, err := ParseHotBalances(2, 4, "5,x"); err == nil {
		t.Fatal("bad balance accepted")
	}
	if none, err := ParseHotBalances(2, 4, ""); err != nil || none != nil {
		t.Fatalf("empty = %v %v", none, err)
	}
	// Hashed placement and explicit account=cents pairs must name the same accounts.
	byRank, err := ParseHotBalancesWith(2, 4, "700,800", "hashed", 3)
	if err != nil || len(byRank) != 2 {
		t.Fatalf("hashed ParseHotBalancesWith = %v, %v", byRank, err)
	}
	var pairs string
	for acct, bal := range byRank {
		if pairs != "" {
			pairs += ","
		}
		if bal == 700 {
			pairs += acct + "=700"
		} else {
			pairs += acct + "=800"
		}
	}
	byName, err := ParseHotBalancesWith(2, 4, pairs, "shard0", 99)
	if err != nil || len(byName) != 2 {
		t.Fatalf("named ParseHotBalancesWith = %v, %v", byName, err)
	}
	for k, v := range byRank {
		if byName[k] != v {
			t.Fatalf("mismatch for %s: %d vs %d", k, byName[k], v)
		}
	}
	if _, err := ParseHotBalancesWith(2, 4, "acct-999999=100", "hashed", 1); err == nil {
		t.Fatal("accepted unknown account in hot-balances")
	}
}

func TestDumpIncludesSlicesAndApplied(t *testing.T) {
	st := &State{Balances: map[string]int64{"a": 1}, Slices: map[string]int64{"h": 9}, Applied: NewAppliedTable()}
	st.Applied.Record("k", true, "", 3)
	res := Apply(st, Command{Kind: KindDumpState})
	if res.Slices["h"] != 9 || res.Applied["k"].Epoch != 3 || res.Balances["a"] != 1 {
		t.Fatalf("dump = %+v", res)
	}
	res.Slices["h"] = 0
	if st.Slices["h"] != 9 {
		t.Fatal("dump aliased the live slices")
	}
}
