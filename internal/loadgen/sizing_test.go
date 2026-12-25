package loadgen

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func TestPayerProbabilitySumsToOne(t *testing.T) {
	for _, s := range []float64{1.1, 1.2, 1.5, 2.0} {
		var sum float64
		for r := 0; r < 500; r++ {
			sum += PayerProbability(PayerZipf, r, 500, s)
		}
		if math.Abs(sum-1) > 1e-9 {
			t.Fatalf("s=%v: probabilities sum to %v", s, sum)
		}
	}
	if got := PayerProbability(PayerUniform, 3, 4000, 0); got != 1.0/4000 {
		t.Fatalf("uniform = %v", got)
	}
}

// The formula must describe the sampler the load generator really uses.
func TestPayerProbabilityMatchesTheZipfSampler(t *testing.T) {
	const n, draws, s = 200, 400_000, 1.2
	rng := rand.New(rand.NewPCG(1, 2))
	z := rand.NewZipf(rng, s, 1, n-1)
	counts := make([]int, 5)
	for i := 0; i < draws; i++ {
		if k := z.Uint64(); k < uint64(len(counts)) {
			counts[k]++
		}
	}
	for r, c := range counts {
		got := float64(c) / draws
		want := PayerProbability(PayerZipf, r, n, s)
		if math.Abs(got-want) > 0.01*math.Max(want, 0.05)+0.003 {
			t.Fatalf("rank %d: sampled %.4f, formula %.4f", r, got, want)
		}
	}
}

func TestHotBalancesSizeToExpectedDebits(t *testing.T) {
	sz := Sizing{K: 3, NumAccounts: 4000, PayerMode: PayerZipf, ZipfS: 1.2, Rate: 20000, Duration: 30 * time.Second, MeanAmountCents: 50.5, Headroom: 1.2}
	got, err := HotBalances(sz)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || !(got[0] > got[1] && got[1] > got[2]) {
		t.Fatalf("balances = %v, want decreasing by rank", got)
	}
	want := math.Ceil(1.2 * 20000 * 30 * 50.5 * PayerProbability(PayerZipf, 0, 4000, 1.2))
	if float64(got[0]) != want {
		t.Fatalf("rank 0 = %d, want %v", got[0], want)
	}
	if got, _ := HotBalances(Sizing{K: 2, NumAccounts: 4000, PayerMode: PayerUniform, Rate: 20000, Duration: 30 * time.Second, MeanAmountCents: 50.5, Headroom: 1.2}); got[0] != got[1] || got[0] != 9090 {
		t.Fatalf("uniform balances = %v, want 9090 each", got)
	}
}

func TestHotBalancesRejectNonsense(t *testing.T) {
	ok := Sizing{K: 1, NumAccounts: 10, PayerMode: PayerUniform, Rate: 1, Duration: time.Second, MeanAmountCents: 1, Headroom: 1}
	for name, mutate := range map[string]func(*Sizing){
		"k too large": func(s *Sizing) { s.K = 11 },
		"no headroom": func(s *Sizing) { s.Headroom = 0 },
		"no rate":     func(s *Sizing) { s.Rate = 0 },
		"bad zipf":    func(s *Sizing) { s.PayerMode = PayerZipf; s.ZipfS = 1 },
		"no mean":     func(s *Sizing) { s.MeanAmountCents = 0 },
		"no duration": func(s *Sizing) { s.Duration = 0 },
		"negative k":  func(s *Sizing) { s.K = -1 },
	} {
		s := ok
		mutate(&s)
		if _, err := HotBalances(s); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if FormatCSV([]int64{5, 7, 9}) != "5,7,9" {
		t.Fatal("csv")
	}
}
