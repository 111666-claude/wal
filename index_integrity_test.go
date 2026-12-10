package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

// UID252 acceptance tests: JSON WAL index integrity on reopen and the
// recovery boundaries around truncation, torn tails and START markers.
// All helpers/test names carry the UID252 prefix to avoid collisions with
// other suites dropped into the package.

func uid252JSONOpts(segSize int) *Options {
	return makeOpts(segSize, true, JSON, false)
}

// uid252Line builds one canonical JSON record frame with a simple,
// escape-free payload.
func uid252Line(index uint64, payload string) []byte {
	return []byte(fmt.Sprintf(`{"index":"%d","data":"+%s"}`+"\n", index, payload))
}

func uid252NumericLine(index uint64, payload string) []byte {
	return []byte(fmt.Sprintf(`{"index":%d,"data":"+%s"}`+"\n", index, payload))
}

func uid252WriteRawSegment(t *testing.T, dir string, base uint64, frames ...[]byte) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, segmentName(base))
	if err := os.WriteFile(path, bytes.Join(frames, nil), 0o640); err != nil {
		t.Fatal(err)
	}
	return path
}

func uid252BuildLog(t *testing.T, dir string, opts *Options, n uint64) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= n; i++ {
		if err := l.Write(i, []byte(dataStr(i))); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return l
}

// TestUID252TamperedDeclaredIndexRejected reproduces the reported incident:
// a migration tool rewrites the first row's declared index to 999. Reopen
// must fail with ErrCorrupt instead of accepting the row as position 1.
func TestUID252TamperedDeclaredIndexRejected(t *testing.T) {
	dir := t.TempDir()
	opts := uid252JSONOpts(1 << 20)
	uid252BuildLog(t, dir, opts, 10)

	path := filepath.Join(dir, segmentName(1))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Replace(raw, []byte(`{"index":"1",`),
		[]byte(`{"index":"999",`), 1)
	if bytes.Equal(raw, tampered) {
		t.Fatal("expected to rewrite the first declared index")
	}
	if err := os.WriteFile(path, tampered, 0o640); err != nil {
		t.Fatal(err)
	}

	l, err := Open(dir, opts)
	if !errors.Is(err, ErrCorrupt) {
		if l != nil {
			l.Close()
		}
		t.Fatalf("expected ErrCorrupt on reopen, got l=%v err=%v", l, err)
	}
	if l != nil {
		t.Fatalf("Open returned a non-nil log together with error %v", err)
	}

	// A failed validation must not mutate the segment.
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, tampered) {
		t.Fatal("failed Open modified the segment file")
	}
}

// TestUID252IndexSequenceFailures covers duplicate, gap, regression,
// malformed JSON, missing/wrong-typed fields and a torn tail. Every case
// must fail deterministically at the first bad row.
func TestUID252IndexSequenceFailures(t *testing.T) {
	const n = 12
	baseLines := func() [][]byte {
		lines := make([][]byte, n)
		for i := 0; i < n; i++ {
			lines[i] = uid252Line(uint64(i+1), fmt.Sprintf("payload-%02d", i+1))
		}
		return lines
	}

	cases := []struct {
		name   string
		modify func(lines [][]byte) [][]byte
	}{
		{
			name: "first-row-rewritten-to-999-string",
			modify: func(lines [][]byte) [][]byte {
				lines[0] = uid252Line(999, "payload-01")
				return lines
			},
		},
		{
			name: "first-row-rewritten-to-999-number",
			modify: func(lines [][]byte) [][]byte {
				lines[0] = uid252NumericLine(999, "payload-01")
				return lines
			},
		},
		{
			name: "duplicate-index",
			modify: func(lines [][]byte) [][]byte {
				// Ordinal 5 (expected index 6) repeats index 5.
				lines[5] = uid252Line(5, "payload-06")
				return lines
			},
		},
		{
			name: "gap-skip",
			modify: func(lines [][]byte) [][]byte {
				// Ordinal 5 declares 8, skipping 6 and 7.
				lines[5] = uid252Line(8, "payload-06")
				return lines
			},
		},
		{
			name: "regression-backward",
			modify: func(lines [][]byte) [][]byte {
				// Ordinal 5 declares 3, moving backwards.
				lines[5] = uid252Line(3, "payload-06")
				return lines
			},
		},
		{
			name: "invalid-json",
			modify: func(lines [][]byte) [][]byte {
				lines[5] = []byte("{this is not json\n")
				return lines
			},
		},
		{
			name: "missing-index-field",
			modify: func(lines [][]byte) [][]byte {
				lines[5] = []byte(`{"data":"+payload-06"}` + "\n")
				return lines
			},
		},
		{
			name: "index-wrong-type",
			modify: func(lines [][]byte) [][]byte {
				lines[5] = []byte(`{"index":true,"data":"+payload-06"}` + "\n")
				return lines
			},
		},
		{
			name: "data-wrong-type",
			modify: func(lines [][]byte) [][]byte {
				lines[5] = []byte(`{"index":"6","data":123}` + "\n")
				return lines
			},
		},
		{
			name: "empty-line",
			modify: func(lines [][]byte) [][]byte {
				lines[5] = []byte("\n")
				return lines
			},
		},
		{
			name: "torn-final-line",
			modify: func(lines [][]byte) [][]byte {
				// Drop the newline and the tail of the last record.
				last := lines[n-1]
				cut := len(last) - 12
				if cut < 1 {
					cut = 1
				}
				lines[n-1] = last[:cut]
				return lines
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			lines := tc.modify(baseLines())
			path := uid252WriteRawSegment(t, dir, 1, lines...)
			crafted, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, uid252JSONOpts(1<<20))
			if !errors.Is(err, ErrCorrupt) {
				if l != nil {
					l.Close()
				}
				t.Fatalf("expected ErrCorrupt, got l=%v err=%v", l, err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(after, crafted) {
				t.Fatal("failed Open modified the corrupt segment")
			}
		})
	}
}

// TestUID252VerifiedPrefixPreservedAndAppend proves that validation stops at
// the first bad row while the previously verified prefix stays intact and can
// be recovered by cutting the bad tail, after which appending resumes at the
// correct boundary.
func TestUID252VerifiedPrefixPreservedAndAppend(t *testing.T) {
	dir := t.TempDir()
	opts := uid252JSONOpts(1 << 20)
	uid252BuildLog(t, dir, opts, 20)

	path := filepath.Join(dir, segmentName(1))
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt row 10 (ordinal 9); rows 11..20 remain valid after it.
	corrupt := bytes.Replace(good, []byte(`{"index":"10",`),
		[]byte(`{"index":"999",`), 1)
	if bytes.Equal(good, corrupt) {
		t.Fatal("row 10 pattern not found")
	}
	if err := os.WriteFile(path, corrupt, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for bad row 10, got %v", err)
	}

	// Recovery boundary: keep the first nine verified frames (through the
	// newline ending row 9) and discard everything from row 10 onward.
	cut := 0
	for i := 0; i < 9; i++ {
		nl := bytes.IndexByte(good[cut:], '\n')
		if nl < 0 {
			t.Fatalf("missing newline for row %d", i+1)
		}
		cut += nl + 1
	}
	if err := os.WriteFile(path, good[:cut], 0o640); err != nil {
		t.Fatal(err)
	}

	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen after prefix repair: %v", err)
	}
	defer l.Close()
	if fi, _ := l.FirstIndex(); fi != 1 {
		t.Fatalf("FirstIndex = %d, want 1", fi)
	}
	if li, _ := l.LastIndex(); li != 9 {
		t.Fatalf("LastIndex = %d, want 9", li)
	}
	for i := uint64(1); i <= 9; i++ {
		got, rerr := l.Read(i)
		if rerr != nil {
			t.Fatalf("read prefix row %d: %v", i, rerr)
		}
		if string(got) != dataStr(i) {
			t.Fatalf("prefix row %d = %q, want %q", i, got, dataStr(i))
		}
	}
	// Append must continue exactly at the recovered boundary.
	if err := l.Write(10, []byte(dataStr(10))); err != nil {
		t.Fatalf("append at boundary: %v", err)
	}
	if got, err := l.Read(10); err != nil || string(got) != dataStr(10) {
		t.Fatalf("read appended row 10: %q err=%v", got, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l, err = Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen after append: %v", err)
	}
	defer l.Close()
	if li, _ := l.LastIndex(); li != 10 {
		t.Fatalf("LastIndex after reopen = %d, want 10", li)
	}
	for i := uint64(1); i <= 10; i++ {
		got, rerr := l.Read(i)
		if rerr != nil {
			t.Fatalf("read row %d after final reopen: %v", i, rerr)
		}
		if string(got) != dataStr(i) {
			t.Fatalf("row %d = %q, want %q", i, got, dataStr(i))
		}
	}
}

// TestUID252CombinedRecoveryBoundaries exercises the combination called out
// by the acceptance: clean and torn tail truncation, a bad row followed by
// valid rows, and the front-truncation (.START) marker.
func TestUID252CombinedRecoveryBoundaries(t *testing.T) {
	t.Run("clean-tail-truncation-boundary", func(t *testing.T) {
		dir := t.TempDir()
		opts := uid252JSONOpts(1 << 20)
		uid252BuildLog(t, dir, opts, 30)
		path := filepath.Join(dir, segmentName(1))
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Cut exactly at the newline ending row 25.
		cut := 0
		for i := 0; i < 25; i++ {
			nl := bytes.IndexByte(raw[cut:], '\n')
			cut += nl + 1
		}
		if err := os.WriteFile(path, raw[:cut], 0o640); err != nil {
			t.Fatal(err)
		}
		l, err := Open(dir, opts)
		if err != nil {
			t.Fatalf("reopen after clean tail cut: %v", err)
		}
		defer l.Close()
		if li, _ := l.LastIndex(); li != 25 {
			t.Fatalf("LastIndex = %d, want 25", li)
		}
		for i := uint64(1); i <= 25; i++ {
			if got, err := l.Read(i); err != nil || string(got) != dataStr(i) {
				t.Fatalf("row %d: %q err=%v", i, got, err)
			}
		}
		if err := l.Write(26, []byte(dataStr(26))); err != nil {
			t.Fatalf("append after tail cut: %v", err)
		}
		if li, _ := l.LastIndex(); li != 26 {
			t.Fatalf("LastIndex = %d, want 26", li)
		}
	})

	t.Run("torn-tail-fails", func(t *testing.T) {
		dir := t.TempDir()
		opts := uid252JSONOpts(1 << 20)
		uid252BuildLog(t, dir, opts, 30)
		path := filepath.Join(dir, segmentName(1))
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Remove the final newline plus part of the last record.
		truncated := raw[:len(raw)-18]
		if truncated[len(truncated)-1] == '\n' {
			truncated = truncated[:len(truncated)-1]
		}
		if err := os.WriteFile(path, truncated, 0o640); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt for torn tail, got %v", err)
		}
	})

	t.Run("bad-row-followed-by-valid-rows", func(t *testing.T) {
		dir := t.TempDir()
		frames := make([][]byte, 20)
		for i := range frames {
			frames[i] = uid252Line(uint64(i+1), fmt.Sprintf("ok-%02d", i+1))
		}
		// Row 7 is bad; rows 8..20 stay valid and would satisfy a naive
		// whole-file count check.
		frames[6] = uid252Line(4242, "bad-07")
		uid252WriteRawSegment(t, dir, 1, frames...)
		if _, err := Open(dir, uid252JSONOpts(1<<20)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt at first bad row, got %v", err)
		}
	})

	t.Run("start-marker-recovery", func(t *testing.T) {
		dir := t.TempDir()
		opts := makeOpts(512, true, JSON, false)
		l, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		for i := uint64(1); i <= 100; i++ {
			if err := l.Write(i, []byte(dataStr(i))); err != nil {
				t.Fatal(err)
			}
		}
		seg := l.segments[l.findSegment(35)]
		markerPath := seg.path + ".START"
		base := seg.index
		segData, err := os.ReadFile(seg.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		// Simulate a crash mid-TruncateFront: the truncated segment is
		// staged as <base>.START alongside the original files.
		if err := os.WriteFile(markerPath, segData, 0o640); err != nil {
			t.Fatal(err)
		}
		l2, err := Open(dir, opts)
		if err != nil {
			t.Fatalf("START marker recovery + index validation: %v", err)
		}
		defer l2.Close()
		testFirstLast(t, l2, base, 100, nil)
		if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
			t.Fatalf("START marker should be consumed, stat err=%v", err)
		}
		if err := l2.Write(101, []byte(dataStr(101))); err != nil {
			t.Fatal(err)
		}
		if err := l2.Close(); err != nil {
			t.Fatal(err)
		}
		l3, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer l3.Close()
		testFirstLast(t, l3, base, 101, nil)
	})

	t.Run("start-marker-with-bad-index-fails", func(t *testing.T) {
		dir := t.TempDir()
		opts := makeOpts(512, true, JSON, false)
		l, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		for i := uint64(1); i <= 100; i++ {
			if err := l.Write(i, []byte(dataStr(i))); err != nil {
				t.Fatal(err)
			}
		}
		seg := l.segments[l.findSegment(35)]
		markerPath := seg.path + ".START"
		base := seg.index
		segData, err := os.ReadFile(seg.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		bad := bytes.Replace(segData,
			[]byte(fmt.Sprintf(`{"index":"%d",`, base)),
			[]byte(`{"index":"9999",`), 1)
		if bytes.Equal(bad, segData) {
			t.Fatal("marker index pattern not found")
		}
		if err := os.WriteFile(markerPath, bad, 0o640); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from bad START marker, got %v", err)
		}
	})
}

// TestUID252BinaryFormatCompatibility verifies the unchanged binary framing
// path across many segments, reopen, append and both truncations after the
// recovery/Read refactor.
func TestUID252BinaryFormatCompatibility(t *testing.T) {
	dir := t.TempDir()
	opts := makeOpts(256, true, Binary, false)
	uid252BuildLog(t, dir, opts, 2000)

	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if fi, _ := l.FirstIndex(); fi != 1 {
		t.Fatalf("FirstIndex = %d, want 1", fi)
	}
	if li, _ := l.LastIndex(); li != 2000 {
		t.Fatalf("LastIndex = %d, want 2000", li)
	}
	for i := uint64(1); i <= 2000; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("binary read %d: %v", i, err)
		}
		if string(got) != dataStr(i) {
			t.Fatalf("binary row %d mismatch", i)
		}
	}
	if err := l.Write(2001, []byte(dataStr(2001))); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if li, _ := l.LastIndex(); li != 2001 {
		t.Fatalf("reopen LastIndex = %d, want 2001", li)
	}
	if got, err := l.Read(2001); err != nil || string(got) != dataStr(2001) {
		t.Fatalf("read appended binary row: %q err=%v", got, err)
	}
	if err := l.TruncateFront(1000); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateBack(1500); err != nil {
		t.Fatal(err)
	}
	if fi, _ := l.FirstIndex(); fi != 1000 {
		t.Fatalf("after TruncateFront FirstIndex = %d", fi)
	}
	if li, _ := l.LastIndex(); li != 1500 {
		t.Fatalf("after TruncateBack LastIndex = %d", li)
	}
	for i := uint64(1000); i <= 1500; i++ {
		if got, err := l.Read(i); err != nil || string(got) != dataStr(i) {
			t.Fatalf("truncated binary row %d: %q err=%v", i, got, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	testFirstLast(t, l, 1000, 1500, nil)
}

// TestUID252TamperInEarlySegmentRejected is the multi-segment form of the
// reported incident: with small segments the first rows live in the first
// segment file, which the old reopen path never loaded until a Read. The
// eager whole-log validation must still fail at the tampered first row.
func TestUID252TamperInEarlySegmentRejected(t *testing.T) {
	dir := t.TempDir()
	opts := makeOpts(128, true, JSON, false) // force many tiny segments
	uid252BuildLog(t, dir, opts, 100)

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var firstPath string
	for _, e := range entries {
		name := e.Name()
		if len(name) == 20 {
			firstPath = filepath.Join(dir, name)
			break
		}
	}
	if firstPath == "" {
		t.Fatal("no 20-byte segment file found")
	}
	raw, err := os.ReadFile(firstPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Replace(raw, []byte(`{"index":"1",`),
		[]byte(`{"index":"999",`), 1)
	if bytes.Equal(raw, tampered) {
		t.Fatalf("first segment %s did not contain row 1: %s", firstPath, raw)
	}
	if err := os.WriteFile(firstPath, tampered, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for tampered early segment, got %v", err)
	}
}

// TestUID252CRLFLinesAccepted ensures migration-produced CRLF JSON lines are
// still validated against recovery positions and readable.
func TestUID252CRLFLinesAccepted(t *testing.T) {
	dir := t.TempDir()
	var frames [][]byte
	for i := uint64(1); i <= 5; i++ {
		line := uid252Line(i, fmt.Sprintf("crlf-%d", i))
		line = bytes.TrimSuffix(line, []byte("\n"))
		line = append(line, '\r', '\n')
		frames = append(frames, line)
	}
	uid252WriteRawSegment(t, dir, 1, frames...)
	l, err := Open(dir, uid252JSONOpts(1<<20))
	if err != nil {
		t.Fatalf("CRLF log should validate: %v", err)
	}
	defer l.Close()
	if li, _ := l.LastIndex(); li != 5 {
		t.Fatalf("LastIndex = %d, want 5", li)
	}
	for i := uint64(1); i <= 5; i++ {
		got, rerr := l.Read(i)
		if rerr != nil {
			t.Fatalf("read CRLF row %d: %v", i, rerr)
		}
		if string(got) != fmt.Sprintf("crlf-%d", i) {
			t.Fatalf("CRLF row %d = %q", i, got)
		}
	}
}

// TestUID252JSONIndexParser checks the flexible declared-index parsing used by
// the recovery scanner.
func TestUID252JSONIndexParser(t *testing.T) {
	ok := []struct {
		line string
		want uint64
	}{
		{`{"index":"1","data":"+x"}`, 1},
		{`{"index":"2000000","data":"+x"}`, 2000000},
		{`{"index":999,"data":"+x"}`, 999},
		{`{"data":"+x","index":"42"}`, 42},
		{`{ "index" : "7" , "data" : "+x" }`, 7},
	}
	for _, tc := range ok {
		got, good := jsonDeclaredIndex(tc.line)
		if !good || got != tc.want {
			t.Fatalf("jsonDeclaredIndex(%q) = %d,%v want %d,true", tc.line, got, good, tc.want)
		}
	}
	bad := []string{
		`{"index":"","data":"+x"}`,
		`{"index":"abc","data":"+x"}`,
		`{"index":1.5,"data":"+x"}`,
		`{"index":-1,"data":"+x"}`,
		`{"index":1e3,"data":"+x"}`,
		`{"index":true,"data":"+x"}`,
		`{"data":"+x"}`,
	}
	for _, line := range bad {
		if _, good := jsonDeclaredIndex(line); good {
			t.Fatalf("jsonDeclaredIndex(%q) unexpectedly accepted", line)
		}
	}
}

// uid252CountDirBytes sums the regular file sizes under dir (non-recursive
// segment directory; the WAL dir contains only segment/marker files).
func uid252CountDirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	return total
}

// TestUID252JSONReopenPerformance1GiB verifies acceptance #2: 2M rows / ~1 GiB
// JSON WAL is integrity-checked on reopen and a new entry is appended within
// 10 seconds while peak additional Go heap stays under 64 MiB. The fixture
// is built by the library with the default 20 MiB segment target, matching a
// realistic multi-segment WAL. Run explicitly (skipped under -short):
//
//	go test -count=1 -run TestUID252JSONReopenPerformance1GiB -v .
func TestUID252JSONReopenPerformance1GiB(t *testing.T) {
	if testing.Short() {
		t.Skip("uid252: skipping 1GiB performance test in -short mode")
	}
	dir := filepath.Join("testlog", "uid252-perf-1gib")
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	const rows = uint64(2_000_000)
	const payloadLen = 490
	pattern := []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-")
	payload := make([]byte, payloadLen)
	for i := range payload {
		payload[i] = pattern[i%len(pattern)]
	}
	opts := &Options{
		NoSync:      true,
		SegmentSize: 20 << 20,
		LogFormat:   JSON,
		DirPerms:    0o750,
		FilePerms:   0o640,
	}

	buildStart := time.Now()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= rows; i++ {
		payload[0] = pattern[i%uint64(len(pattern))]
		if err := l.Write(i, payload); err != nil {
			t.Fatalf("build write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = nil
	buildElapsed := time.Since(buildStart)
	onDisk := uid252CountDirBytes(t, dir)
	t.Logf("built %d rows in %s; %.1f MiB on disk",
		rows, buildElapsed, float64(onDisk)/(1<<20))
	if onDisk < (1<<30)/2 {
		t.Fatalf("fixture only %.1f MiB", float64(onDisk)/(1<<20))
	}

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
	l2, err := Open(dir, opts)
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("reopen validation failed: %v", err)
	}
	openElapsed := time.Since(start)
	if li, _ := l2.LastIndex(); li != rows {
		t.Fatalf("LastIndex after validation = %d, want %d", li, rows)
	}
	if err := l2.Write(rows+1, payload); err != nil {
		t.Fatalf("append after validation: %v", err)
	}
	// Spot-check the position-only/disk frame path at scale.
	for _, idx := range []uint64{1, 2, rows / 2, rows, rows + 1} {
		got, rerr := l2.Read(idx)
		if rerr != nil {
			t.Fatalf("scale read %d: %v", idx, rerr)
		}
		if len(got) != payloadLen {
			t.Fatalf("scale read %d len = %d, want %d", idx, len(got), payloadLen)
		}
	}
	elapsed := time.Since(start)
	close(stop)
	wg.Wait()
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	mu.Lock()
	peak := peakHeap
	mu.Unlock()
	extraHeap := int64(peak) - int64(base.HeapAlloc)
	if extraHeap < 0 {
		extraHeap = 0
	}
	t.Logf("reopen+append: total=%s (open validation=%s); extra heap peak=%.1f MiB (budget 64 MiB)",
		elapsed, openElapsed, float64(extraHeap)/(1<<20))
	if elapsed > 10*time.Second {
		t.Fatalf("reopen validation + append took %s, exceeds 10s budget", elapsed)
	}
	if extraHeap > 64<<20 {
		t.Fatalf("peak additional heap %.1f MiB exceeds 64 MiB",
			float64(extraHeap)/(1<<20))
	}
}
