// Package groupcommit is the durability path for every log.
// One writer goroutine owns the file. Appenders enqueue a record and wait.
// The writer takes everything already queued, writes the batch, calls fsync
// once, then acknowledges every record in that batch. Records that arrive
// while an fsync is in progress form the next batch. With MaxDelay 0 the
// fsync itself is the batching window.
package groupcommit

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"sync"
	"time"
)

// Options configures one log.
type Options struct {
	// Sync fsyncs each batch before forced appends return.
	Sync bool
	// SimLatency, when greater than zero, replaces the disk sync with a
	// sleep of this duration. Each log sleeps on its own, so simulated
	// syncs on different logs overlap. Zero uses the real disk sync.
	SimLatency time.Duration
	// MaxDelay waits this long after the first record of a batch for more
	// records. Zero means no artificial delay.
	MaxDelay time.Duration
}

// Stats summarizes one log's durability cost.
type Stats struct {
	Records          int     `json:"records"`
	Fsyncs           int     `json:"fsyncs"`
	Seconds          float64 `json:"seconds"`
	FsyncsPerSec     float64 `json:"fsyncs_per_sec"`
	RecordsPerFsync  float64 `json:"records_per_fsync"`
	DurableP50Micros int64   `json:"durable_p50_micros"`
	DurableP99Micros int64   `json:"durable_p99_micros"`
}

type request struct {
	payload []byte
	force   bool
	queued  time.Time
	done    chan error
}

// Log is one append-only file with a single writer.
type Log struct {
	f    *os.File
	path string
	opt  Options

	reqs chan *request
	stop chan struct{}
	dead chan struct{}

	mu       sync.Mutex
	closed   bool
	inflight sync.WaitGroup
	records  int
	fsyncs   int
	durable  []int64
	first    time.Time
	last     time.Time
}

// syncFile is replaced in tests that need to observe fsync boundaries.
var syncFile = func(f *os.File) error { return f.Sync() }

// Create truncates path and starts the writer.
func Create(path string, opt Options) (*Log, error) {
	return open(path, opt, os.O_CREATE|os.O_TRUNC|os.O_WRONLY)
}

// Open appends to path, creating it if needed. Callers that must recover
// earlier records read the file before Open.
func Open(path string, opt Options) (*Log, error) {
	return open(path, opt, os.O_CREATE|os.O_WRONLY|os.O_APPEND)
}

func open(path string, opt Options, flags int) (*Log, error) {
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{
		f:    f,
		path: path,
		opt:  opt,
		reqs: make(chan *request, 4096),
		stop: make(chan struct{}),
		dead: make(chan struct{}),
	}
	go l.run()
	return l, nil
}

// Append writes payload and waits until the batch is durable.
// When Sync is false it waits until the batch is written.
func (l *Log) Append(payload []byte) error {
	return l.submit(payload, true)
}

// AppendWritten writes payload and waits until the batch is in the file.
// It does not wait for that batch's fsync. A later forced batch, or Close,
// fsyncs the file when Sync is on.
func (l *Log) AppendWritten(payload []byte) error {
	return l.submit(payload, false)
}

func (l *Log) submit(payload []byte, force bool) error {
	if l == nil {
		return nil
	}
	req := &request{
		payload: append([]byte(nil), payload...),
		force:   force,
		queued:  time.Now(),
		done:    make(chan error, 1),
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return errors.New("groupcommit: log closed")
	}
	l.inflight.Add(1)
	l.mu.Unlock()
	defer l.inflight.Done()
	select {
	case l.reqs <- req:
	case <-l.dead:
		return errors.New("groupcommit: log closed")
	}
	return <-req.done
}

func (l *Log) run() {
	defer close(l.dead)
	for {
		var first *request
		select {
		case <-l.stop:
			l.drain()
			return
		case first = <-l.reqs:
		}
		batch := l.collect(first)
		l.commit(batch)
	}
}

func (l *Log) collect(first *request) []*request {
	batch := []*request{first}
	if l.opt.MaxDelay > 0 {
		timer := time.NewTimer(l.opt.MaxDelay)
		defer timer.Stop()
		for {
			select {
			case req := <-l.reqs:
				batch = append(batch, req)
			case <-timer.C:
				return batch
			case <-l.stop:
				return batch
			}
		}
	}
	for {
		select {
		case req := <-l.reqs:
			batch = append(batch, req)
		default:
			return batch
		}
	}
}

func (l *Log) drain() {
	for {
		select {
		case req := <-l.reqs:
			batch := l.collect(req)
			l.commit(batch)
		default:
			if l.opt.Sync {
				_ = l.syncBatch()
			}
			return
		}
	}
}

func (l *Log) commit(batch []*request) {
	var err error
	for _, req := range batch {
		if _, werr := l.f.Write(req.payload); werr != nil {
			err = werr
			break
		}
	}
	// Unforced records are acknowledged once the batch is in the file.
	if err == nil {
		for _, req := range batch {
			if !req.force {
				req.done <- nil
			}
		}
	}
	forced := false
	for _, req := range batch {
		if req.force {
			forced = true
			break
		}
	}
	if err == nil && l.opt.Sync && forced {
		err = l.syncBatch()
		if err == nil {
			l.mu.Lock()
			l.fsyncs++
			l.mu.Unlock()
		}
	}
	now := time.Now()
	l.mu.Lock()
	for _, req := range batch {
		l.records++
		if l.first.IsZero() {
			l.first = req.queued
		}
		l.last = now
		l.durable = append(l.durable, now.Sub(req.queued).Microseconds())
	}
	l.mu.Unlock()
	for _, req := range batch {
		if req.force || err != nil {
			req.done <- err
		}
	}
}

// syncBatch makes the written batch durable. A simulated sync sleeps and
// does not touch the disk, so another log's sync can proceed at the same time.
func (l *Log) syncBatch() error {
	if l.opt.SimLatency > 0 {
		time.Sleep(l.opt.SimLatency)
		return nil
	}
	return syncFile(l.f)
}

// Snapshot returns durability counters collected so far.
func (l *Log) Snapshot() Stats {
	if l == nil {
		return Stats{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	sec := l.last.Sub(l.first).Seconds()
	st := Stats{Records: l.records, Fsyncs: l.fsyncs, Seconds: sec}
	if sec > 0 {
		st.FsyncsPerSec = float64(l.fsyncs) / sec
	}
	if l.fsyncs > 0 {
		st.RecordsPerFsync = float64(l.records) / float64(l.fsyncs)
	} else if l.records > 0 {
		st.RecordsPerFsync = float64(l.records)
	}
	st.DurableP50Micros = percentile(l.durable, 50)
	st.DurableP99Micros = percentile(l.durable, 99)
	return st
}

func percentile(samples []int64, p int) int64 {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]int64(nil), samples...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := (len(cp)*p + 99) / 100
	if idx < 1 {
		idx = 1
	}
	if idx > len(cp) {
		idx = len(cp)
	}
	return cp[idx-1]
}

// Close stops the writer, writes stats beside the log, and closes the file.
func (l *Log) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	l.mu.Unlock()
	l.inflight.Wait()
	close(l.stop)
	<-l.dead
	if l.path != "" {
		b, err := json.Marshal(l.Snapshot())
		if err == nil {
			_ = os.WriteFile(l.path+".stats.json", append(b, '\n'), 0o644)
		}
	}
	err := l.f.Close()
	l.f = nil
	return err
}
