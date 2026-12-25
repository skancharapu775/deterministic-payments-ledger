// Command attach-checker merges a checker report into a run result JSON
// and appends bench/results/index.csv.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
	"github.com/skancharapu775/deterministic-payments-ledger/internal/runrec"
)

func main() {
	result := flag.String("result", "", "path to bench/results/<timestamp>.json")
	reportFile := flag.String("checker-json", "", "JSON file with check.Report")
	fail := flag.Bool("fail", false, "checker exited non-zero")
	cpu := flag.String("cpu", "", "per-process CPU seconds as name=seconds,name=seconds")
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
	if *cpu != "" {
		m, err := parseCPU(*cpu)
		if err != nil {
			log.Fatal(err)
		}
		if err := runrec.AttachCPU(*result, m); err != nil {
			log.Fatal(err)
		}
	}
	if err := runrec.AttachChecker(*result, rep); err != nil {
		log.Fatal(err)
	}
}

func parseCPU(s string) (map[string]float64, error) {
	out := make(map[string]float64)
	for _, part := range strings.Split(s, ",") {
		name, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("attach-checker: --cpu entry %q is not name=seconds", part)
		}
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return nil, fmt.Errorf("attach-checker: --cpu entry %q: %w", part, err)
		}
		out[name] = f
	}
	return out, nil
}
