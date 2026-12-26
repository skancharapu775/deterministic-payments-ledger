package escrow

import (
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/exec"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func TestSliceShardsStartAtHomeAndWrap(t *testing.T) {
	if got := SliceShards(2, 4, 4); len(got) != 4 || got[0] != 2 || got[1] != 3 || got[2] != 0 || got[3] != 1 {
		t.Fatalf("one slice per shard = %v", got)
	}
	if got := SliceShards(3, 2, 4); len(got) != 2 || got[0] != 3 || got[1] != 0 {
		t.Fatalf("two slices = %v", got)
	}
	if got := SliceShards(1, 99, 3); len(got) != 3 {
		t.Fatalf("slices clamp to the shard count: %v", got)
	}
	if got := SliceShards(1, 0, 3); len(got) != 1 || got[0] != 1 {
		t.Fatalf("slices clamp up to home only: %v", got)
	}
}

// accountOn returns an account homed on shard, skipping any in skip.
func accountOn(t *testing.T, shards, shard int, skip ...string) string {
	t.Helper()
	groups, err := shardmap.Accounts(shards, 8)
	if err != nil {
		t.Fatal(err)
	}
outer:
	for _, id := range groups[shard] {
		for _, s := range skip {
			if s == id {
				continue outer
			}
		}
		return id
	}
	t.Fatal("no account")
	return ""
}

func TestRoutePlainAccountsUseTheirHomeShards(t *testing.T) {
	tab := NewTable(4)
	a, b := accountOn(t, 4, 1), accountOn(t, 4, 3)
	if r := tab.Route(a, b); r != (Route{Debit: 1, Credit: 3}) {
		t.Fatalf("route = %+v", r)
	}
	if r := tab.Route(a, a); r != (Route{Debit: 1, Credit: 1}) {
		t.Fatalf("self route = %+v", r)
	}
}

func TestRouteHotDebitDrawsFromThePayeesShard(t *testing.T) {
	tab := NewTable(4)
	hot := accountOn(t, 4, 0)
	tab.Promote(hot, 4)
	for payeeShard := 0; payeeShard < 4; payeeShard++ {
		payee := accountOn(t, 4, payeeShard, hot)
		r := tab.Route(hot, payee)
		if r.Debit != payeeShard || r.Credit != payeeShard {
			t.Fatalf("payee on shard %d routed %+v, want single-shard there", payeeShard, r)
		}
	}
}

func TestRouteFallsBackToHomeWhenPayeeShardHasNoSlice(t *testing.T) {
	tab := NewTable(4)
	hot := accountOn(t, 4, 0)
	tab.Promote(hot, 2) // slices on shards 0 and 1 only
	payee := accountOn(t, 4, 3)
	if r := tab.Route(hot, payee); r.Debit != 0 || r.Credit != 3 {
		t.Fatalf("route = %+v, want debit at home 0 and credit at 3", r)
	}
}

func TestRouteHotCreditGoesToThePayersShardSlice(t *testing.T) {
	tab := NewTable(4)
	hot := accountOn(t, 4, 0)
	tab.Promote(hot, 4)
	payer := accountOn(t, 4, 2)
	if r := tab.Route(payer, hot); r.Debit != 2 || r.Credit != 2 {
		t.Fatalf("route = %+v, want the credit on the payer's shard", r)
	}
	// Without a slice on the payer's shard the credit goes home.
	tab2 := NewTable(4)
	tab2.Promote(hot, 2)
	if r := tab2.Route(payer, hot); r.Debit != 2 || r.Credit != 0 {
		t.Fatalf("route = %+v, want credit at home", r)
	}
}

func TestRouteTwoHotAccountsStaysSingleShard(t *testing.T) {
	tab := NewTable(4)
	h1, h2 := accountOn(t, 4, 0), accountOn(t, 4, 1)
	tab.Promote(h1, 4)
	tab.Promote(h2, 4)
	if r := tab.Route(h1, h2); r.Debit != r.Credit {
		t.Fatalf("hot to hot = %+v, want one shard", r)
	}
}

func TestPromoteIsIdempotent(t *testing.T) {
	tab := NewTable(3)
	a := accountOn(t, 3, 0)
	if _, fresh := tab.Promote(a, 3); !fresh {
		t.Fatal("first promote reported not fresh")
	}
	if _, fresh := tab.Promote(a, 2); fresh {
		t.Fatal("second promote changed the table")
	}
	if info, _ := tab.Escrowed(a); len(info.Shards) != 3 {
		t.Fatalf("layout changed: %+v", info)
	}
	if got := tab.Accounts(); len(got) != 1 || got[0] != a {
		t.Fatalf("accounts = %v", got)
	}
}

func TestApplyLocalIsAtomicOnEscrowedAccounts(t *testing.T) {
	tab := NewTable(1)
	hot := accountOn(t, 1, 0)
	other := accountOn(t, 1, 0, hot)
	tab.Promote(hot, 1)
	st := &exec.State{Balances: map[string]int64{hot: 100, other: 5}}

	if res := ApplyLocal(st, tab, hot, other, 30); !res.OK || st.Balances[hot] != 70 || st.Balances[other] != 35 {
		t.Fatalf("local transfer = %+v %v", res, st.Balances)
	}
	if res := ApplyLocal(st, tab, hot, other, 71); res.OK || res.Reason != exec.ReasonSliceInsufficient {
		t.Fatalf("overdraw = %+v", res)
	}
	if st.Balances[hot] != 70 || st.Balances[other] != 35 {
		t.Fatalf("a rejected transfer moved money: %v", st.Balances)
	}
}
