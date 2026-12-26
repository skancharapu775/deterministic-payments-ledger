package groupcommit

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrentAppendsShareFsyncs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	var fsyncs atomic.Int64
	var inSync atomic.Bool
	prev := syncFile
	syncFile = func(f *os.File) error {
		inSync.Store(true)
		time.Sleep(15 * time.Millisecond)
		err := f.Sync()
		fsyncs.Add(1)
		inSync.Store(false)
		return err
	}
	defer func() { syncFile = prev }()

	l, err := Create(path, Options{Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	const n = 64
	var wg sync.WaitGroup
	wg.Add(n)
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if err := l.Append([]byte("record\n")); err != nil {
				errs <- err
				return
			}
			if inSync.Load() {
				errs <- errAckDuringFsync
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	got := fsyncs.Load()
	if got == 0 {
		t.Fatal("no fsync ran")
	}
	if got >= n/2 {
		t.Fatalf("fsyncs = %d, want far fewer than %d concurrent appends", got, n)
	}
	st := l.Snapshot()
	if st.Records != n {
		t.Fatalf("records = %d, want %d", st.Records, n)
	}
	if st.RecordsPerFsync <= 1 {
		t.Fatalf("records per fsync = %v, want batching", st.RecordsPerFsync)
	}
}

var errAckDuringFsync = errString("record acknowledged while its batch fsync was in progress")

type errString string

func (e errString) Error() string { return string(e) }

func TestForcedAppendWaitsForFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	release := make(chan struct{})
	started := make(chan struct{})
	prev := syncFile
	syncFile = func(f *os.File) error {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		return f.Sync()
	}
	defer func() { syncFile = prev }()

	l, err := Create(path, Options{Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	forcedDone := make(chan error, 1)
	go func() { forcedDone <- l.Append([]byte("forced\n")) }()
	<-started
	select {
	case <-forcedDone:
		t.Fatal("forced append returned before fsync")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err := <-forcedDone; err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSimulatedSyncsOnDifferentLogsOverlap(t *testing.T) {
	dir := t.TempDir()
	const latency = 80 * time.Millisecond
	a, err := Create(filepath.Join(dir, "a"), Options{Sync: true, SimLatency: latency})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Create(filepath.Join(dir, "b"), Options{Sync: true, SimLatency: latency})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	errCh := make(chan error, 2)
	go func() { errCh <- a.Append([]byte("a\n")) }()
	go func() { errCh <- b.Append([]byte("b\n")) }()
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	if elapsed < latency {
		t.Fatalf("simulated sync returned in %s, want at least %s", elapsed, latency)
	}
	if elapsed >= 2*latency {
		t.Fatalf("simulated syncs took %s, want them to overlap instead of summing to %s", elapsed, 2*latency)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUnforcedAppendReturnsWithoutFsync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	var fsyncs atomic.Int64
	prev := syncFile
	syncFile = func(f *os.File) error {
		fsyncs.Add(1)
		return f.Sync()
	}
	defer func() { syncFile = prev }()

	l, err := Create(path, Options{Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.AppendWritten([]byte("committed\n")); err != nil {
		t.Fatal(err)
	}
	if fsyncs.Load() != 0 {
		t.Fatalf("unforced append fsynced %d times", fsyncs.Load())
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}
