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

func TestReadAllDiscardsTornLastRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	w, err := Create(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(map[string]string{"txn": "t1"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(`{"txn":"t2"`)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0]["txn"] != "t1" {
		t.Fatalf("got %+v, want the durable prefix", got)
	}
}
