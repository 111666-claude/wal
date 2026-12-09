package wal

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

// TestConvertPerformance512MiB verifies the migration budget from the task
// acceptance: a ~512 MiB binary log converts in under 15 seconds and the
// converter's peak additional Go heap stays under 64 MiB. The test builds
// the fixture itself in a temp directory (the source is ~512 MiB of records
// with 64 KiB payloads and 16 MiB segments).
//
// Run with the full suite (default) or explicitly:
//
//	go test -run TestConvertPerformance512MiB -v .
func TestConvertPerformance512MiB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 512 MiB performance test in -short mode")
	}
	root := t.TempDir()
	src := root + "/src"
	dst := root + "/dst"

	const block = 64 << 10              // 64 KiB per record payload
	const records = (512 << 20) / block // 8192 records -> ~512 MiB of payload
	payload := make([]byte, block)
	pattern := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-")
	for i := range payload {
		payload[i] = pattern[i%len(pattern)]
	}

	buildStart := time.Now()
	opts := &Options{
		NoSync:      true,
		SegmentSize: 16 << 20,
		LogFormat:   Binary,
		DirPerms:    0750,
		FilePerms:   0640,
	}
	l, err := Open(src, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= records; i++ {
		// Vary one byte per record so payloads are not dedup-able and the
		// index framing is exercised.
		p := payload
		p[0] = pattern[i%uint64(len(pattern))]
		if err := l.Write(i, p); err != nil {
			t.Fatalf("build write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("built %d records (~512 MiB source) in %s", records, time.Since(buildStart))

	srcSegs, err := listWALSegments(src)
	if err != nil {
		t.Fatal(err)
	}
	var srcBytes int64
	for _, s := range srcSegs {
		srcBytes += s.size
	}
	t.Logf("source: %d segments, %.1f MiB on disk", len(srcSegs), float64(srcBytes)/(1<<20))
	if srcBytes < 512<<20 {
		t.Fatalf("fixture only %.1f MiB", float64(srcBytes)/(1<<20))
	}

	// Drop the builder's heap as much as possible before measuring the
	// converter's incremental footprint.
	runtime.GC()
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	var peakHeap uint64
	var mu sync.Mutex
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var ms runtime.MemStats
		for {
			select {
			case <-stop:
				return
			default:
			}
			runtime.ReadMemStats(&ms)
			mu.Lock()
			if ms.HeapAlloc > peakHeap {
				peakHeap = ms.HeapAlloc
			}
			mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()

	start := time.Now()
	res, cerr := Convert(context.Background(), src, dst, nil)
	elapsed := time.Since(start)
	close(stop)
	wg.Wait()

	runtime.GC()
	mu.Lock()
	peak := peakHeap
	mu.Unlock()
	extraHeap := int64(peak) - int64(base.HeapAlloc)
	if extraHeap < 0 {
		extraHeap = 0
	}

	t.Logf("convert: %s (budget 15s); records=%d segments=%d rewritten=%d",
		elapsed, res.Records, res.Segments, res.Rewritten)
	t.Logf("heap: baseline HeapAlloc=%.1f MiB peak=%.1f MiB extra=%.1f MiB (budget 64 MiB)",
		float64(base.HeapAlloc)/(1<<20), float64(peak)/(1<<20), float64(extraHeap)/(1<<20))

	if cerr != nil {
		t.Fatalf("Convert: %v", cerr)
	}
	if elapsed > 15*time.Second {
		t.Fatalf("conversion took %s, exceeds 15s budget", elapsed)
	}
	if extraHeap > 64<<20 {
		t.Fatalf("peak additional heap %.1f MiB exceeds 64 MiB", float64(extraHeap)/(1<<20))
	}
	if res.Records != records {
		t.Fatalf("records %d != %d", res.Records, records)
	}

	// Full read-back through the JSON log to prove payload fidelity at scale.
	rl, err := Open(dst, makeOpts(16<<20, true, JSON))
	if err != nil {
		t.Fatal(err)
	}
	defer rl.Close()
	if li, _ := rl.LastIndex(); li != records {
		t.Fatalf("converted LastIndex = %d, want %d", li, records)
	}
	checkStart := time.Now()
	for i := uint64(1); i <= records; i++ {
		got, err := rl.Read(i)
		if err != nil {
			t.Fatalf("read back %d: %v", i, err)
		}
		want := make([]byte, block)
		copy(want, payload)
		want[0] = pattern[i%uint64(len(pattern))]
		if len(got) != block {
			t.Fatalf("record %d len = %d", i, len(got))
		}
		if got[0] != want[0] || !convBytesEqual(got, want) {
			t.Fatalf("record %d payload mismatch", i)
		}
	}
	t.Logf("full read-back of %d records took %s", records, time.Since(checkStart))
}

func convBytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
