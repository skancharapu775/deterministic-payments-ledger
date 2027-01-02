package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCalvinSameSeedRepeatsTheSameTrace(t *testing.T) {
	a := RunCalvin(1)
	if a.Err != nil {
		t.Fatalf("first run: %v", a.Err)
	}
	b := RunCalvin(1)
	if b.Err != nil {
		t.Fatalf("second run: %v", b.Err)
	}
	if a.Trace != b.Trace {
		t.Fatalf("seed 1 traces differ")
	}
	if a.Trace == "" {
		t.Fatal("empty trace")
	}
	if !strings.Contains(a.Trace, "epoch=") {
		t.Fatal("seed 1 committed no Calvin epoch")
	}
}

func TestCalvinCampaignThousandSeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("campaign")
	}
	runCalvinCampaign(t, 1000)
}

func TestCalvinCampaignTenThousandSeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("campaign")
	}
	if os.Getenv("SIM_CALVIN_10K") == "" {
		t.Skip("set SIM_CALVIN_10K=1 to run 10000 Calvin seeds")
	}
	runCalvinCampaign(t, 10000)
}

func TestSavedCalvinRegressions(t *testing.T) {
	dir := filepath.Join("testdata", "regressions", "calvin")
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
		res := RunCalvin(seed)
		if res.Err != nil {
			t.Fatalf("calvin regression seed %d: %v", seed, res.Err)
		}
	}
}

func runCalvinCampaign(t *testing.T, seeds uint64) {
	t.Helper()
	var crashes, pauses, parts, loss, dup, reorder, slow, torn int
	for seed := uint64(1); seed <= seeds; seed++ {
		res := RunCalvin(seed)
		crashes += res.Faults.Crash
		pauses += res.Faults.Pause
		parts += res.Faults.Partition
		loss += res.Faults.Loss
		dup += res.Faults.Dup
		reorder += res.Faults.Reorder
		slow += res.Faults.SlowDisk
		torn += res.Faults.Torn
		if res.Err != nil {
			saveCalvinFailure(t, res)
			t.Fatalf("calvin seed %d: %v", seed, res.Err)
		}
	}
	t.Logf("calvin campaign seeds=%d crash=%d pause=%d partition=%d loss=%d dup=%d reorder=%d slow=%d torn=%d",
		seeds, crashes, pauses, parts, loss, dup, reorder, slow, torn)
}

func saveCalvinFailure(t *testing.T, res CalvinResult) {
	t.Helper()
	dir := filepath.Join("testdata", "regressions", "calvin")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fmt.Sprintf("seed-%d.txt", res.Seed))
	body := fmt.Sprintf("seed %d\nerr %v\n\n%s", res.Seed, res.Err, res.Trace)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}
