// Command measurelogfsync times os.File.Sync on an isolated append-only file.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"time"
)

func main() {
	samples := flag.Int("samples", 400, "number of append+sync rounds")
	path := flag.String("path", "", "file path (created/truncated)")
	flag.Parse()
	if *path == "" {
		*path = os.TempDir() + "/ledger-fsync-sample.bin"
	}
	f, err := os.OpenFile(*path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	// Warm the file and cache once.
	if _, err := f.Write([]byte("warm\n")); err != nil {
		log.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		log.Fatal(err)
	}

	lat := make([]time.Duration, 0, *samples)
	rec := []byte("x\n")
	for i := 0; i < *samples; i++ {
		if _, err := f.Write(rec); err != nil {
			log.Fatal(err)
		}
		start := time.Now()
		if err := f.Sync(); err != nil {
			log.Fatal(err)
		}
		lat = append(lat, time.Since(start))
	}
	us := make([]int64, len(lat))
	for i, d := range lat {
		us[i] = d.Microseconds()
	}
	sort.Slice(us, func(i, j int) bool { return us[i] < us[j] })
	p := func(q float64) int64 {
		if len(us) == 0 {
			return 0
		}
		idx := int(float64(len(us)-1) * q)
		return us[idx]
	}
	fmt.Printf("samples=%d path=%s\n", len(us), *path)
	fmt.Printf("sync_latency_micros p50=%d p99=%d min=%d max=%d\n", p(0.50), p(0.99), us[0], us[len(us)-1])
}