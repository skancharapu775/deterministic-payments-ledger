package epochlog

import (
	"os"
	"path/filepath"
	"testing"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

func TestAppendAndRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epochs.log")
	w, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	ep := &pb.Epoch{Number: 1, Payments: []*pb.Payment{{From: "a", To: "b", AmountCents: 3}}}
	if err := w.Append(ep); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(&pb.Epoch{Number: 2}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].GetNumber() != 1 || got[0].GetPayments()[0].GetAmountCents() != 3 || got[1].GetNumber() != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestAppendWrittenSurvivesCloseWithoutPerEpochFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epochs.log")
	w, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 3; i++ {
		if err := w.AppendWritten(&pb.Epoch{Number: i}); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.Snapshot(); got.Fsyncs != 0 {
		t.Fatalf("fsyncs %d before close, want 0", got.Fsyncs)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[2].GetNumber() != 3 {
		t.Fatalf("got %+v", got)
	}
}

func TestReadAllDiscardsTornLastRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epochs.log")
	w, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(&pb.Epoch{Number: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 12, 1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].GetNumber() != 1 {
		t.Fatalf("got %+v, want the durable prefix", got)
	}
}
