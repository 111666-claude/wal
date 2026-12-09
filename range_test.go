package wal

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"testing"
	"time"
)

func formatName(lf LogFormat) string {
	if lf == JSON {
		return "json"
	}
	return "binary"
}

// rangePayload is the deterministic payload used by the range tests.
func rangePayload(index uint64) []byte {
	return []byte(dataStr(index))
}

// readAllRange consumes the whole reader and returns the entries in order.
func readAllRange(rr *RangeReader) (map[uint64][]byte, uint64, uint64, error) {
	got := make(map[uint64][]byte)
	var first, last uint64
	n := 0
	for {
		index, data, err := rr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, 0, fmt.Errorf("unexpected error at entry %d: %w", n, err)
		}
		if n > 0 && index != last+1 {
			return nil, 0, 0, fmt.Errorf("non-contiguous index: %d after %d", index, last)
		}
		if n == 0 {
			first = index
		}
		cp := make([]byte, len(data))
		copy(cp, data)
		got[index] = cp
		last = index
		n++
	}
	return got, first, last, nil
}

// verifyRangeBytes checks that every in-range entry matches the payload that
// was written and no entry outside [start, end] is present.
func verifyRangeBytes(got map[uint64][]byte, start, end uint64) error {
	if uint64(len(got)) != end-start+1 {
		return fmt.Errorf("expected %d entries, got %d", end-start+1, len(got))
	}
	for i := start; i <= end; i++ {
		data, ok := got[i]
		if !ok {
			return fmt.Errorf("missing entry %d", i)
		}
		if string(data) != string(rangePayload(i)) {
			return fmt.Errorf("entry %d mismatch: %q != %q", i, data, rangePayload(i))
		}
	}
	return nil
}

func writeRangeLog(t *testing.T, path string, opts *Options, n uint64) *Log {
	t.Helper()
	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= n; i++ {
		if err := l.Write(i, rangePayload(i)); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

func TestRangeReaderBasic(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		lf := lf
		t.Run(formatName(lf), func(t *testing.T) {
			path := "testlog/range-basic-" + formatName(lf)
			os.RemoveAll(path)
			opts := makeOpts(1024, true, lf, false)
			l := writeRangeLog(t, path, opts, 300)
			defer func() {
				l.Close()
				os.RemoveAll(path)
			}()
			if len(l.segments) < 2 {
				t.Fatalf("expected multiple segments, got %d", len(l.segments))
			}

			// Full range, crossing many segment boundaries.
			rr, err := l.RangeReader(1, 300)
			if err != nil {
				t.Fatal(err)
			}
			if rr.StartIndex() != 1 || rr.EndIndex() != 300 {
				t.Fatalf("unexpected bounds %d/%d", rr.StartIndex(), rr.EndIndex())
			}
			got, first, last, err := readAllRange(rr)
			if err != nil {
				t.Fatal(err)
			}
			if first != 1 || last != 300 {
				t.Fatalf("expected 1..300, got %d..%d", first, last)
			}
			if err := verifyRangeBytes(got, 1, 300); err != nil {
				t.Fatal(err)
			}
			if _, _, err := rr.Next(); err != io.EOF {
				t.Fatalf("expected repeated EOF, got %v", err)
			}
			if err := rr.Close(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := rr.Next(); err != ErrRangeClosed {
				t.Fatalf("expected ErrRangeClosed, got %v", err)
			}
			if err := rr.Close(); err != nil {
				t.Fatalf("double close failed: %v", err)
			}

			// Partial range starting and ending mid-segment.
			rr, err = l.RangeReader(50, 220)
			if err != nil {
				t.Fatal(err)
			}
			got, first, last, err = readAllRange(rr)
			if err != nil {
				t.Fatal(err)
			}
			if first != 50 || last != 220 {
				t.Fatalf("expected 50..220, got %d..%d", first, last)
			}
			if err := verifyRangeBytes(got, 50, 220); err != nil {
				t.Fatal(err)
			}
			rr.Close()

			// Single entry.
			rr, err = l.RangeReader(137, 137)
			if err != nil {
				t.Fatal(err)
			}
			got, first, last, err = readAllRange(rr)
			if err != nil {
				t.Fatal(err)
			}
			if first != 137 || last != 137 {
				t.Fatalf("expected 137..137, got %d..%d", first, last)
			}
			if err := verifyRangeBytes(got, 137, 137); err != nil {
				t.Fatal(err)
			}
			rr.Close()

			// Results must match point reads exactly.
			rr, err = l.RangeReader(1, 300)
			if err != nil {
				t.Fatal(err)
			}
			for {
				index, data, err := rr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				want, err := l.Read(index)
				if err != nil {
					t.Fatal(err)
				}
				if string(data) != string(want) {
					t.Fatalf("entry %d differs from Read", index)
				}
			}
			rr.Close()
		})
	}
}

func TestRangeReaderLargeEntries(t *testing.T) {
	// Entries larger than the 256 KiB scratch buffer must still stream
	// correctly for both formats.
	for _, lf := range []LogFormat{Binary, JSON} {
		lf := lf
		t.Run(formatName(lf), func(t *testing.T) {
			path := "testlog/range-large-" + formatName(lf)
			os.RemoveAll(path)
			opts := makeOpts(4096, true, lf, false)
			l, err := Open(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				l.Close()
				os.RemoveAll(path)
			}()
			sizes := []int{rangeBufSize + 1, rangeBufSize * 2, 4096, rangeBufSize + 5000}
			payloads := make(map[uint64][]byte)
			for i, sz := range sizes {
				data := make([]byte, sz)
				for j := range data {
					data[j] = byte(i*31 + j)
				}
				idx := uint64(i + 1)
				if err := l.Write(idx, data); err != nil {
					t.Fatal(err)
				}
				payloads[idx] = data
			}
			rr, err := l.RangeReader(1, uint64(len(sizes)))
			if err != nil {
				t.Fatal(err)
			}
			defer rr.Close()
			for {
				index, data, err := rr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				want := payloads[index]
				if len(data) != len(want) || string(data) != string(want) {
					t.Fatalf("entry %d mismatch (len %d vs %d)", index,
						len(data), len(want))
				}
			}
		})
	}
}

func TestRangeReaderFixedAgainstTruncateAndAppend(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		lf := lf
		t.Run(formatName(lf), func(t *testing.T) {
			path := "testlog/range-fixed-" + formatName(lf)
			os.RemoveAll(path)
			opts := makeOpts(1024, true, lf, true)
			l := writeRangeLog(t, path, opts, 300)
			defer func() {
				l.Close()
				os.RemoveAll(path)
			}()

			// Reader created with an end beyond the current last index:
			// the effective end is clamped at creation time.
			rr, err := l.RangeReader(1, 500)
			if err != nil {
				t.Fatal(err)
			}
			if rr.EndIndex() != 300 {
				t.Fatalf("expected clamped end 300, got %d", rr.EndIndex())
			}

			// Consume the first 80 entries.
			for i := uint64(1); i <= 80; i++ {
				index, data, err := rr.Next()
				if err != nil {
					t.Fatal(err)
				}
				if index != i || string(data) != string(rangePayload(i)) {
					t.Fatalf("mismatch at %d", i)
				}
			}

			// Front cleanup lands in the middle of the in-flight scan:
			// point reads below 121 now fail, but the fixed reader must
			// keep serving 81..300 from its open segment handles.
			if err := l.TruncateFront(121); err != nil {
				t.Fatal(err)
			}
			if _, err := l.Read(100); err != ErrNotFound {
				t.Fatalf("expected ErrNotFound after truncation, got %v", err)
			}

			// Appends after range creation must stay invisible.
			for i := uint64(301); i <= 340; i++ {
				if err := l.Write(i, rangePayload(i)); err != nil {
					t.Fatal(err)
				}
			}

			for i := uint64(81); i <= 300; i++ {
				index, data, err := rr.Next()
				if err != nil {
					t.Fatalf("entry %d lost to truncation: %v", i, err)
				}
				if index != i {
					t.Fatalf("expected index %d, got %d", i, index)
				}
				if string(data) != string(rangePayload(i)) {
					t.Fatalf("entry %d data changed after truncation", i)
				}
			}
			if _, _, err := rr.Next(); err != io.EOF {
				t.Fatalf("appended entries leaked into fixed range: %v", err)
			}
			rr.Close()

			// A reader starting below the new front is rejected, matching
			// the semantics of Read on a deleted entry.
			if _, err := l.RangeReader(1, 10); err != ErrNotFound {
				t.Fatalf("expected ErrNotFound, got %v", err)
			}

			// Back truncation likewise cannot invalidate an active reader.
			rr2, err := l.RangeReader(200, 300)
			if err != nil {
				t.Fatal(err)
			}
			got, first, last, err := readAllRange(rr2)
			if err != nil {
				t.Fatal(err)
			}
			if first != 200 || last != 300 {
				t.Fatalf("expected 200..300, got %d..%d", first, last)
			}
			if err := verifyRangeBytes(got, 200, 300); err != nil {
				t.Fatal(err)
			}
			rr2.Close()
		})
	}
}

func TestRangeReaderEmpty(t *testing.T) {
	path := "testlog/range-empty"
	os.RemoveAll(path)
	opts := makeOpts(1024, true, Binary, true)
	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		l.Close()
		os.RemoveAll(path)
	}()

	// Empty log: every range is an empty reader.
	rr, err := l.RangeReader(1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rr.Next(); err != io.EOF {
		t.Fatalf("expected EOF on empty log, got %v", err)
	}
	rr.Close()

	for i := uint64(1); i <= 100; i++ {
		if err := l.Write(i, rangePayload(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Reversed bounds.
	rr, err = l.RangeReader(80, 70)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rr.Next(); err != io.EOF {
		t.Fatalf("expected EOF for reversed range, got %v", err)
	}
	rr.Close()

	// Start beyond the current last index.
	rr, err = l.RangeReader(101, 200)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rr.Next(); err != io.EOF {
		t.Fatalf("expected EOF for future range, got %v", err)
	}
	rr.Close()

	// Empty range stays empty even when entries are appended afterwards.
	rr, err = l.RangeReader(150, 200)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(101); i <= 160; i++ {
		if err := l.Write(i, rangePayload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := rr.Next(); err != io.EOF {
		t.Fatalf("empty range must stay fixed at creation, got %v", err)
	}
	rr.Close()
}

func TestRangeReaderCancel(t *testing.T) {
	path := "testlog/range-cancel"
	os.RemoveAll(path)
	opts := makeOpts(1024, true, Binary, false)
	l := writeRangeLog(t, path, opts, 200)
	defer func() {
		l.Close()
		os.RemoveAll(path)
	}()

	rr, err := l.RangeReader(1, 200)
	if err != nil {
		t.Fatal(err)
	}
	defer rr.Close()

	ctx, cancel := context.WithCancel(context.Background())
	// Read a few entries, then cancel mid-stream.
	for i := uint64(1); i <= 30; i++ {
		index, data, err := rr.NextContext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if index != i || string(data) != string(rangePayload(i)) {
			t.Fatalf("mismatch at %d", i)
		}
	}
	cancel()
	if _, _, err := rr.NextContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	// No entry was consumed: resuming with a live context repeats index 31.
	index, data, err := rr.NextContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if index != 31 || string(data) != string(rangePayload(31)) {
		t.Fatalf("scan did not resume at the canceled index, got %d", index)
	}
	got, first, last, err := readAllRange(rr)
	if err != nil {
		t.Fatal(err)
	}
	if first != 32 || last != 200 {
		t.Fatalf("expected 32..200, got %d..%d", first, last)
	}
	if err := verifyRangeBytes(got, 32, 200); err != nil {
		t.Fatal(err)
	}
}

func TestRangeReaderRestart(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		lf := lf
		t.Run(formatName(lf), func(t *testing.T) {
			path := "testlog/range-restart-" + formatName(lf)
			os.RemoveAll(path)
			opts := makeOpts(1024, true, lf, false)
			l := writeRangeLog(t, path, opts, 250)
			rr, err := l.RangeReader(40, 210)
			if err != nil {
				t.Fatal(err)
			}
			before, first, last, err := readAllRange(rr)
			if err != nil {
				t.Fatal(err)
			}
			if first != 40 || last != 210 {
				t.Fatalf("expected 40..210, got %d..%d", first, last)
			}
			rr.Close()
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen and rebuild a reader over the same fixed range.
			l2, err := Open(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				l2.Close()
				os.RemoveAll(path)
			}()
			rr2, err := l2.RangeReader(40, 210)
			if err != nil {
				t.Fatal(err)
			}
			after, first, last, err := readAllRange(rr2)
			if err != nil {
				t.Fatal(err)
			}
			if first != 40 || last != 210 {
				t.Fatalf("expected 40..210 after restart, got %d..%d", first, last)
			}
			rr2.Close()
			if len(before) != len(after) {
				t.Fatalf("entry count changed across restart: %d vs %d",
					len(before), len(after))
			}
			for idx, data := range before {
				if string(after[idx]) != string(data) {
					t.Fatalf("entry %d differs across restart", idx)
				}
			}
		})
	}
}

func TestRangeReaderConcurrent(t *testing.T) {
	path := "testlog/range-concurrent"
	os.RemoveAll(path)
	opts := makeOpts(8192, true, Binary, true)
	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		l.Close()
		os.RemoveAll(path)
	}()

	const total = 3000
	for i := uint64(1); i <= total; i++ {
		if err := l.Write(i, rangePayload(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Create every fixed-range reader before cleanup starts. The cleanup
	// frontier will move past all of their starts while scans are in flight.
	const numReaders = 8
	readers := make([]*RangeReader, numReaders)
	bounds := make([][2]uint64, numReaders)
	for r := 0; r < numReaders; r++ {
		start := uint64(10 + r*5)
		end := uint64(2500 - r*11)
		rr, err := l.RangeReader(start, end)
		if err != nil {
			t.Fatal(err)
		}
		readers[r] = rr
		bounds[r] = [2]uint64{start, end}
	}
	defer func() {
		for _, rr := range readers {
			rr.Close()
		}
	}()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	defer close(stop)

	// Continuous appends, all beyond the readers' fixed ends.
	wg.Add(1)
	go func() {
		defer wg.Done()
		idx := uint64(total + 1)
		for idx <= total+500 {
			select {
			case <-stop:
				return
			default:
				if err := l.Write(idx, rangePayload(idx)); err != nil {
					panic(err)
				}
				idx++
			}
		}
	}()

	// Front cleanup moves past every reader's start index, deleting the
	// underlying segment files while the scans are still reading them.
	wg.Add(1)
	go func() {
		defer wg.Done()
		front := uint64(1)
		for {
			select {
			case <-stop:
				return
			default:
				front += 37
				if front > 2000 {
					return
				}
				if err := l.TruncateFront(front); err != nil {
					panic(err)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Drain the pre-created readers concurrently with cleanup and appends.
	for r := 0; r < numReaders; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			start, end := bounds[r][0], bounds[r][1]
			got, first, last, err := readAllRange(readers[r])
			if err != nil {
				panic(err)
			}
			if first != start || last != end {
				panic(fmt.Sprintf("reader %d expected %d..%d got %d..%d",
					r, start, end, first, last))
			}
			if err := verifyRangeBytes(got, start, end); err != nil {
				panic(err)
			}
		}(r)
	}
	wg.Wait()
}

func TestRangeReaderBufferBoundary(t *testing.T) {
	// Entries sized so both the framing and the payload repeatedly straddle
	// the 256 KiB scratch-buffer boundary, in both formats.
	for _, lf := range []LogFormat{Binary, JSON} {
		lf := lf
		t.Run(formatName(lf), func(t *testing.T) {
			path := "testlog/range-boundary-" + formatName(lf)
			os.RemoveAll(path)
			opts := makeOpts(1<<20, true, lf, false)
			l, err := Open(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				l.Close()
				os.RemoveAll(path)
			}()
			const n = 400
			payloads := make(map[uint64][]byte)
			// Sizes chosen so entries do not align to the buffer size.
			sizes := []int{3000, 7000, rangeBufSize - 13, rangeBufSize + 13, 5000}
			for i := uint64(1); i <= n; i++ {
				sz := sizes[int(i)%len(sizes)]
				data := make([]byte, sz)
				for j := range data {
					data[j] = byte(int(i) + j)
				}
				if err := l.Write(i, data); err != nil {
					t.Fatal(err)
				}
				payloads[i] = data
			}
			rr, err := l.RangeReader(1, n)
			if err != nil {
				t.Fatal(err)
			}
			defer rr.Close()
			var count uint64
			for {
				index, data, err := rr.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				count++
				want := payloads[index]
				if len(data) != len(want) || string(data) != string(want) {
					t.Fatalf("entry %d mismatch across buffer boundary", index)
				}
			}
			if count != n {
				t.Fatalf("expected %d entries, got %d", n, count)
			}
		})
	}
}

func TestRangeReaderSurvivesLogClose(t *testing.T) {
	// The reader owns its own file handles, so closing the Log does not
	// interrupt an in-flight range scan.
	path := "testlog/range-log-close"
	os.RemoveAll(path)
	opts := makeOpts(1024, true, Binary, false)
	l := writeRangeLog(t, path, opts, 200)
	rr, err := l.RangeReader(20, 180)
	if err != nil {
		t.Fatal(err)
	}
	// Read a few entries, then close the underlying log.
	for i := uint64(20); i < 40; i++ {
		index, data, err := rr.Next()
		if err != nil {
			t.Fatal(err)
		}
		if index != i || string(data) != string(rangePayload(i)) {
			t.Fatalf("mismatch at %d", i)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	got, first, last, err := readAllRange(rr)
	if err != nil {
		t.Fatalf("scan failed after Log.Close: %v", err)
	}
	if first != 40 || last != 180 {
		t.Fatalf("expected 40..180, got %d..%d", first, last)
	}
	if err := verifyRangeBytes(got, 40, 180); err != nil {
		t.Fatal(err)
	}
	if err := rr.Close(); err != nil {
		t.Fatal(err)
	}
	os.RemoveAll(path)
}

func TestRangeReaderPerf(t *testing.T) {
	if testing.Short() {
		t.Skip("1 GiB performance scan skipped in short mode")
	}
	path := "testlog/range-perf"
	os.RemoveAll(path)
	opts := &Options{
		NoSync:      true,
		LogFormat:   Binary,
		SegmentSize: 20 << 20, // default 20 MiB segments
	}
	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	const entrySize = 4096
	const totalBytes = 1 << 30 // 1 GiB
	const n = totalBytes / entrySize
	for i := uint64(1); i <= n; i++ {
		// A fresh payload per entry: the WAL appends the bytes as-is, so
		// reusing one slice would overwrite earlier entries' headers.
		payload := make([]byte, entrySize)
		for j := range payload {
			payload[j] = byte(j)
		}
		payload[0] = byte(i)
		payload[1] = byte(i >> 8)
		payload[2] = byte(i >> 16)
		payload[3] = byte(i >> 24)
		if err := l.Write(i, payload); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		l.Close()
		os.RemoveAll(path)
	})

	debug.FreeOSMemory()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	// The reader is a streaming design: its live set is one scratch buffer
	// plus one entry at a time. To observe that live set rather than the
	// garbage that has not yet been reclaimed, force a GC at a fixed cadence
	// and track the largest post-GC in-use heap. A non-streaming reader that
	// retained history could not shrink below its retained data.
	const gcEvery = 1024
	var peak uint64
	samplePeak := func() {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapInuse > peak {
			peak = ms.HeapInuse
		}
	}

	rr, err := l.RangeReader(1, n)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var count uint64
	var checksum uint64
	for {
		index, data, err := rr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if index != count+1 {
			t.Fatalf("index gap: expected %d got %d", count+1, index)
		}
		if len(data) != entrySize {
			t.Fatalf("entry %d has size %d", index, len(data))
		}
		if binary.LittleEndian.Uint32(data[:4]) != uint32(index) {
			t.Fatalf("entry %d header corrupted", index)
		}
		if data[entrySize-1] != 255 {
			t.Fatalf("entry %d tail corrupted", index)
		}
		checksum += uint64(data[100])
		count++
		if count%gcEvery == 0 {
			runtime.GC()
			samplePeak()
		}
	}
	elapsed := time.Since(start)
	runtime.GC()
	samplePeak()
	if err := rr.Close(); err != nil {
		t.Fatal(err)
	}

	if count != n {
		t.Fatalf("expected %d entries, got %d", n, count)
	}
	if checksum == 0 {
		t.Fatal("zero checksum, payloads were not inspected")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("1 GiB scan took %v, want <= 10s", elapsed)
	}
	extra := peak - base.HeapInuse
	if peak < base.HeapInuse {
		extra = 0
	}
	t.Logf("scan: %d entries in %v, peak extra heap: %d KiB",
		count, elapsed, extra/1024)
	if extra > 4<<20 {
		t.Fatalf("peak extra memory %d bytes exceeds 4 MiB", extra)
	}
}
