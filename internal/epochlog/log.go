// Package epochlog appends sequencer epochs to a length-prefixed log.
// The checker replays this file for I3. The log is not replicated yet.
package epochlog

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/proto"

	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// Writer appends epochs. Append must be called from one goroutine.
type Writer struct {
	f    *os.File
	sync bool
}

// Create truncates path and opens it for append. Each append is fsynced.
func Create(path string) (*Writer, error) {
	return CreateSync(path, true)
}

// CreateSync is Create with fsync optional. sync false still writes the
// record; it does not wait for the disk.
func CreateSync(path string, sync bool) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, sync: sync}, nil
}

// Append writes one epoch and flushes it to the file.
func (w *Writer) Append(ep *pb.Epoch) error {
	b, err := proto.Marshal(ep)
	if err != nil {
		return err
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	if _, err := w.f.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.f.Write(b); err != nil {
		return err
	}
	if !w.sync {
		return nil
	}
	return w.f.Sync()
}

// Close closes the log file.
func (w *Writer) Close() error {
	if w == nil || w.f == nil {
		return nil
	}
	return w.f.Close()
}

// ReadAll loads every epoch in order.
func ReadAll(path string) ([]*pb.Epoch, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []*pb.Epoch
	for {
		var hdr [4]byte
		_, err := io.ReadFull(f, hdr[:])
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n == 0 || n > 64<<20 {
			return nil, fmt.Errorf("epochlog: bad record length %d", n)
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(f, buf); err != nil {
			return nil, err
		}
		ep := &pb.Epoch{}
		if err := proto.Unmarshal(buf, ep); err != nil {
			return nil, err
		}
		out = append(out, ep)
	}
}
