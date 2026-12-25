// Package durablelog appends JSON records for the 2PC prepare and decision logs.
package durablelog

import (
	"encoding/json"
	"os"
)

// Writer appends one JSON record per line. Append must be called from one goroutine.
type Writer struct {
	f    *os.File
	sync bool
}

// Create truncates path. When sync is true, each append is fsynced before it returns.
func Create(path string, sync bool) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, sync: sync}, nil
}

// Append writes one record and, when fsync is on, waits until it is durable.
func (w *Writer) Append(v any) error {
	if w == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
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
