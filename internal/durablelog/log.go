// Package durablelog appends JSON records for the 2PC prepare and decision logs.
// Every write goes through groupcommit.
package durablelog

import (
	"bytes"
	"encoding/json"
	"os"
	"time"

	"github.com/skancharapu775/deterministic-payments-ledger/internal/groupcommit"
)

// Writer appends one JSON record per line.
type Writer struct {
	log *groupcommit.Log
}

// Stats summarizes one log's durability cost.
type Stats = groupcommit.Stats

// Create truncates path. When sync is true, each forced append is durable before it returns.
func Create(path string, sync bool) (*Writer, error) {
	return CreateDelayed(path, sync, 0)
}

// CreateDelayed is Create with a group-commit gathering delay.
func CreateDelayed(path string, sync bool, maxDelay time.Duration) (*Writer, error) {
	return CreateSimulated(path, sync, maxDelay, 0)
}

// CreateSimulated is CreateDelayed with an optional simulated sync latency.
// A positive sim latency skips the disk sync and sleeps that long instead.
func CreateSimulated(path string, sync bool, maxDelay, simLatency time.Duration) (*Writer, error) {
	l, err := groupcommit.Create(path, groupcommit.Options{Sync: sync, MaxDelay: maxDelay, SimLatency: simLatency})
	if err != nil {
		return nil, err
	}
	return &Writer{log: l}, nil
}

// Append writes one record and waits until it is durable.
func (w *Writer) Append(v any) error {
	if w == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.log.Append(append(b, '\n'))
}

// AppendNoSync writes one record and waits until it is in the file.
// It does not wait for fsync.
func (w *Writer) AppendNoSync(v any) error {
	if w == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.log.AppendWritten(append(b, '\n'))
}

// Snapshot returns the durability counters collected so far.
func (w *Writer) Snapshot() Stats {
	if w == nil {
		return Stats{}
	}
	return w.log.Snapshot()
}

// Open appends to an existing log. Callers that recover earlier records read
// the file before Open.
func Open(path string, sync bool, maxDelay, simLatency time.Duration) (*Writer, error) {
	l, err := groupcommit.Open(path, groupcommit.Options{Sync: sync, MaxDelay: maxDelay, SimLatency: simLatency})
	if err != nil {
		return nil, err
	}
	return &Writer{log: l}, nil
}

// ReadAll loads every JSON object from a durable log.
func ReadAll(path string) ([]map[string]any, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []map[string]any
	lines := bytes.Split(b, []byte("\n"))
	for i, line := range lines {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			// A crash can tear the last write. Earlier lines stay durable.
			if i == len(lines)-1 || (i == len(lines)-2 && len(lines[len(lines)-1]) == 0) {
				good := tornDurablePrefix(b)
				if err := os.WriteFile(path, b[:good], 0o644); err != nil {
					return nil, err
				}
				return out, nil
			}
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func tornDurablePrefix(b []byte) int {
	i := bytes.LastIndexByte(b, '\n')
	if i < 0 {
		return 0
	}
	return i + 1
}

// Close writes durability stats and closes the log.
func (w *Writer) Close() error {
	if w == nil || w.log == nil {
		return nil
	}
	err := w.log.Close()
	w.log = nil
	return err
}
