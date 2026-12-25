package runrec

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"

	"github.com/skancharapu775/deterministic-payments-ledger/check"
)

func result(label string) Result {
	return Result{
		Timestamp: "20260101T000000Z",
		Label:     label,
		Config:    LoadConfig{NumShards: 4, Rate: 20000, DurationSec: 30, PayerMode: "zipf", ZipfS: 1.2, HotPlacement: "hashed", Mode: "sequencer", Escrow: "on", HotAccounts: 10},
		Metrics:   Metrics{Retries: 7, DuplicatesDetected: 5, UnknownOutcomes: 1},
		Checker: &check.Report{Pass: true, Escrow: &check.EscrowStats{
			Rebalances: 300, FalseRejectionRate: 0.0125,
		}},
	}
}

func TestIndexRowCarriesEscrowAndRetryColumns(t *testing.T) {
	row := indexRow(result("escrow-idempotency on zipf1.2"))
	if len(row) != len(indexHeader) {
		t.Fatalf("row has %d fields, header %d", len(row), len(indexHeader))
	}
	got := map[string]string{}
	for i, h := range indexHeader {
		got[h] = row[i]
	}
	want := map[string]string{
		"escrow": "on", "hot_accounts": "10", "retries": "7", "duplicates": "5", "unknown": "1",
		"false_rejection_rate": "0.012500", "rebalances_per_sec": "10.00", "hot_placement": "hashed",
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s = %q, want %q", k, got[k], v)
		}
	}
}

func TestOldIndexIsMigratedWithoutLosingRows(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, IndexFile)
	old := "timestamp,commit,label,shards,rate,skew,throughput,drain_seconds,p50_micros,p99_micros,p999_micros,checker,mode,cross_shard_pct,epoch_ms,inject_delay,status,in_flight\n" +
		"t1,c1,old run,4,100,zipf:1.2,99,0.1,1,2,3,PASS,direct,0,5,0s,drained,0\n"
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := appendIndex(dir, result("new run")); err != nil {
		t.Fatal(err)
	}
	f, _ := os.Open(path)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("%d rows, want header + 2", len(rows))
	}
	for i, row := range rows {
		if len(row) != len(indexHeader) {
			t.Fatalf("row %d has %d fields, want %d", i, len(row), len(indexHeader))
		}
	}
	if rows[1][2] != "old run" || rows[1][len(indexHeader)-1] != "" {
		t.Fatalf("old row = %v", rows[1])
	}
}

func TestAttachCPUWritesPerProcessSeconds(t *testing.T) {
	dir := t.TempDir()
	path, err := WriteJSON(dir, "20260101T000000Z", result("x"))
	if err != nil {
		t.Fatal(err)
	}
	if err := AttachCPU(path, map[string]float64{"shard0": 12.5, "sequencer": 3}); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(path)
	if !contains(string(b), `"shard0": 12.5`) {
		t.Fatalf("cpu not recorded:\n%s", b)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
