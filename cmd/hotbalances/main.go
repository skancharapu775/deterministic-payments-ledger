// Command hotbalances prints the starting balances, as a --hot-balances list,
// for the hottest accounts of a run. See loadgen.HotBalances for the formula.
package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/loadgen"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/shardmap"
)

func main() {
	k := flag.Int("hot-accounts", 10, "how many of the hottest accounts to size")
	shards := flag.Int("num-shards", 4, "number of shards")
	per := flag.Int("accounts-per-shard", 1000, "accounts per shard")
	payer := flag.String("payer", "zipf", "payer selection: uniform or zipf")
	zipfS := flag.Float64("zipf-s", 1.2, "Zipf exponent")
	hotPlacement := flag.String("hot-placement", shardmap.PlacementHashed, "Zipf rank-to-account mapping: hashed or shard0")
	seed := flag.Uint64("seed", 1, "RNG seed used when --hot-placement=hashed")
	rate := flag.Float64("rate", 20000, "transfers per second")
	duration := flag.Duration("duration", 30*time.Second, "load duration")
	minAmt := flag.Int64("min-amount", 1, "minimum transfer amount in cents")
	maxAmt := flag.Int64("max-amount", 100, "maximum transfer amount in cents")
	headroom := flag.Float64("headroom", 1.2, "multiple of the expected debits each hot account starts with")
	flag.Parse()

	hot, err := shardmap.HottestWith(*shards, *per, *k, *hotPlacement, *seed)
	if err != nil {
		log.Fatal(err)
	}
	bal, err := loadgen.HotBalances(loadgen.Sizing{
		K:               *k,
		NumAccounts:     *shards * *per,
		PayerMode:       *payer,
		ZipfS:           *zipfS,
		Rate:            *rate,
		Duration:        *duration,
		MeanAmountCents: float64(*minAmt+*maxAmt) / 2,
		Headroom:        *headroom,
	})
	if err != nil {
		log.Fatal(err)
	}
	csv, err := loadgen.FormatNamedCSV(hot, bal)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(csv)
}
