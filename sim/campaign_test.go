package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCampaignThousandSeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("campaign")
	}
	var crashes, pauses, parts, loss, dup, reorder, slow, torn int
	for seed := uint64(1); seed <= 1000; seed++ {
		res := Run(seed)
		crashes += res.Faults.Crash
		pauses += res.Faults.Pause
		parts += res.Faults.Partition
		loss += res.Faults.Loss
		dup += res.Faults.Dup
		reorder += res.Faults.Reorder
		slow += res.Faults.SlowDisk
		torn += res.Faults.Torn
		if res.Err != nil {
			saveFailure(t, res)
			t.Fatalf("seed %d: %v", seed, res.Err)
		}
	}
	t.Logf("campaign seeds=1000 crash=%d pause=%d partition=%d loss=%d dup=%d reorder=%d slow=%d torn=%d",
		crashes, pauses, parts, loss, dup, reorder, slow, torn)
}

func TestSavedRegressions(t *testing.T) {
	dir := filepath.Join("testdata", "regressions")
	ents, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatal(err)
	}
	for _, ent := range ents {
		var seed uint64
		if _, err := fmt.Sscanf(ent.Name(), "seed-%d.txt", &seed); err != nil {
			continue
		}
		res := Run(seed)
		if res.Err != nil {
			t.Fatalf("regression seed %d: %v", seed, res.Err)
		}
	}
}

func saveFailure(t *testing.T, res Result) {
	t.Helper()
	dir := filepath.Join("testdata", "regressions")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fmt.Sprintf("seed-%d.txt", res.Seed))
	body := fmt.Sprintf("seed %d\nerr %v\n\n%s", res.Seed, res.Err, res.Trace)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}
