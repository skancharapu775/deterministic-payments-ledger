package durablelog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAppendSyncAndNoSyncAreReadable(t *testing.T) {
	for _, sync := range []bool{true, false} {
		path := filepath.Join(t.TempDir(), "log")
		w, err := Create(path, sync)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Append(map[string]string{"txn": "t1"}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"txn":"t1"`) {
			t.Fatalf("sync=%v log = %s", sync, b)
		}
	}
}
