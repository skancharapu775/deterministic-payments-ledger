package sim

import (
	"strings"
	"testing"
)

func TestSameSeedRepeatsTheSameTrace(t *testing.T) {
	a := Run(1)
	if a.Err != nil {
		t.Fatalf("first run: %v", a.Err)
	}
	b := Run(1)
	if b.Err != nil {
		t.Fatalf("second run: %v", b.Err)
	}
	if a.Trace != b.Trace {
		t.Fatalf("seed 1 traces differ\nfirst:\n%s\nsecond:\n%s", a.Trace, b.Trace)
	}
	if a.Trace == "" {
		t.Fatal("empty trace")
	}
	if !strings.Contains(a.Trace, "payload=epoch-") {
		t.Fatal("seed 1 committed no epoch")
	}
}
