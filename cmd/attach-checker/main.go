// Command attach-checker merges a checker report into a run result JSON
// and appends bench/results/index.csv.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/runrec"
)

func main() {
	result := flag.String("result", "", "path to bench/results/<timestamp>.json")
	reportFile := flag.String("checker-json", "", "JSON file with check.Report")
	fail := flag.Bool("fail", false, "checker exited non-zero")
	flag.Parse()
	if *result == "" {
		log.Fatal("attach-checker: --result is required")
	}
	var rep check.Report
	if *reportFile != "" {
		b, err := os.ReadFile(*reportFile)
		if err != nil {
			log.Fatal(err)
		}
		if err := json.Unmarshal(b, &rep); err != nil {
			log.Fatal(err)
		}
	} else if *fail {
		rep = check.Report{
			Pass: false,
			Invariants: []check.Invariant{
				{ID: "I1", Pass: false, Detail: "checker exited non-zero"},
				{ID: "I2", Pass: false, Detail: "checker exited non-zero"},
			},
		}
	}
	if err := runrec.AttachChecker(*result, rep); err != nil {
		log.Fatal(err)
	}
}
