package epochlog

import (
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
