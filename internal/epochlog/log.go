// Package epochlog appends sequencer epochs to a length-prefixed log.
// The checker replays this file for I3. Writes go through groupcommit.
// The log is not replicated yet.
package epochlog

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/groupcommit"
	pb "github.com/skancharapu775/deterministic-payments-ledger/internal/proto"
)

// Writer appends epochs. One record is one epoch.
type Writer struct {
	log *groupcommit.Log
}

// Stats summarizes epoch-log durability cost.
type Stats = groupcommit.Stats

// Create truncates path and opens it for append. Each append is fsynced.
func Create(path string) (*Writer, error) {
	return CreateSync(path, true)
}

// CreateSync is Create with fsync optional. sync false still writes the
// record; it does not wait for the disk.
func CreateSync(path string, sync bool) (*Writer, error) {
	return CreateDelayed(path, sync, 0)
}

// CreateDelayed is CreateSync with a group-commit gathering delay.
func CreateDelayed(path string, sync bool, maxDelay time.Duration) (*Writer, error) {
	return CreateSimulated(path, sync, maxDelay, 0)
}

// CreateSimulated is CreateDelayed with an optional simulated sync latency.
func CreateSimulated(path string, sync bool, maxDelay, simLatency time.Duration) (*Writer, error) {
	l, err := groupcommit.Create(path, groupcommit.Options{Sync: sync, MaxDelay: maxDelay, SimLatency: simLatency})
	if err != nil {
		return nil, err
	}
	return &Writer{log: l}, nil
}

// Append writes one epoch and waits until it is durable.
func (w *Writer) Append(ep *pb.Epoch) error {
	return w.append(ep, true)
}

// AppendWritten writes one epoch and waits until it is in the file.
// It does not wait for that record's fsync. Close still syncs the file.
func (w *Writer) AppendWritten(ep *pb.Epoch) error {
	return w.append(ep, false)
}

func (w *Writer) append(ep *pb.Epoch, force bool) error {
	b, err := proto.Marshal(ep)
	if err != nil {
		return err
	}
	rec := make([]byte, 4+len(b))
	binary.BigEndian.PutUint32(rec[:4], uint32(len(b)))
	copy(rec[4:], b)
	if force {
		return w.log.Append(rec)
	}
	return w.log.AppendWritten(rec)
}

// Snapshot returns the durability counters collected so far.
func (w *Writer) Snapshot() Stats {
	if w == nil {
		return Stats{}
	}
	return w.log.Snapshot()
}

// Close writes durability stats and closes the log file.
func (w *Writer) Close() error {
	if w == nil || w.log == nil {
		return nil
	}
	err := w.log.Close()
	w.log = nil
	return err
}

// Rewrite replaces path with the given epochs. Used after Raft failover so
// the checker log matches the committed sequence.
func Rewrite(path string, epochs []*pb.Epoch) error {
	w, err := Create(path)
	if err != nil {
		return err
	}
	for _, ep := range epochs {
		if err := w.Append(ep); err != nil {
			_ = w.Close()
			return err
		}
	}
	return w.Close()
}

// ReadAll loads every epoch in order.
func ReadAll(path string) ([]*pb.Epoch, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []*pb.Epoch
	var good int64
	for {
		var hdr [4]byte
		_, err := io.ReadFull(f, hdr[:])
		if err == io.EOF {
			return out, nil
		}
		if err == io.ErrUnexpectedEOF {
			return out, os.Truncate(path, good)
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
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return out, os.Truncate(path, good)
			}
			return nil, err
		}
		ep := &pb.Epoch{}
		if err := proto.Unmarshal(buf, ep); err != nil {
			return nil, err
		}
		out = append(out, ep)
		good += 4 + int64(n)
	}
}
