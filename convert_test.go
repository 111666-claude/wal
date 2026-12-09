package wal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"
)

// convPayload is the deterministic record payload used by conversion tests.
// It exercises ASCII quoting, UTF-8 text, raw invalid-UTF-8 bytes and empty
// payloads across the index cycle.
func convPayload(index uint64) []byte {
	switch index % 5 {
	case 0:
		return []byte(fmt.Sprintf("quote-\"%d\"-<>&-'x'", index))
	case 1:
		return []byte(fmt.Sprintf("utf8-中文-😀-%d", index))
	case 2:
		return append([]byte{0xff, 0xfe, 0x00, 0x01, 0x80},
			[]byte(fmt.Sprintf("-bin-%d", index))...)
	case 3:
		return nil
	default:
		return []byte(fmt.Sprintf("plain-data-%d", index))
	}
}

// buildConvLog creates and closes a WAL at dir with n records using the
// requested format and a tiny segment size to force segment switching.
func buildConvLog(t *testing.T, dir string, n uint64, segSize int, format LogFormat) {
	t.Helper()
	opts := makeOpts(segSize, true, format)
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open source %s: %v", dir, err)
	}
	for i := uint64(1); i <= n; i++ {
		if err := l.Write(i, convPayload(i)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close source: %v", err)
	}
}

type convFileHash struct {
	rel  string
	size int64
	sum  string
}

// snapshotConvDir hashes every regular file under dir (recursively).
func snapshotConvDir(t *testing.T, dir string) map[string]convFileHash {
	t.Helper()
	out := map[string]convFileHash{}
	err := filepath.Walk(dir, func(path string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if fi.IsDir() || !fi.Mode().IsRegular() {
			return nil
		}
		b, err := ioutil.ReadFile(path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		out[rel] = convFileHash{rel: rel, size: fi.Size(), sum: hex.EncodeToString(sum[:])}
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", dir, err)
	}
	return out
}

func assertConvSnapshotUnchanged(t *testing.T, before, after map[string]convFileHash) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("source file set changed: before=%d after=%d", len(before), len(after))
	}
	for rel, b := range before {
		a, ok := after[rel]
		if !ok {
			t.Fatalf("source file %s disappeared", rel)
		}
		if a.sum != b.sum || a.size != b.size {
			t.Fatalf("source file %s modified: before size=%d sha=%s; after size=%d sha=%s",
				rel, b.size, b.sum, a.size, a.sum)
		}
	}
}

// assertConvJSONLog opens dir as a JSON log and verifies every record in
// [first,last] against want, plus FirstIndex/LastIndex.
func assertConvJSONLog(t *testing.T, dir string, first, last uint64, want func(uint64) []byte, segSize int) *Log {
	t.Helper()
	l, err := Open(dir, makeOpts(segSize, true, JSON))
	if err != nil {
		t.Fatalf("open converted JSON log %s: %v", dir, err)
	}
	fi, err := l.FirstIndex()
	if err != nil {
		l.Close()
		t.Fatalf("FirstIndex: %v", err)
	}
	li, err := l.LastIndex()
	if err != nil {
		l.Close()
		t.Fatalf("LastIndex: %v", err)
	}
	if fi != first || li != last {
		l.Close()
		t.Fatalf("index range: expected [%d,%d], got [%d,%d]", first, last, fi, li)
	}
	for i := first; i <= last; i++ {
		if i == 0 {
			// Index zero is never a real record; the empty-log contract is
			// that FirstIndex/LastIndex report zero with AllowEmpty disabled.
			continue
		}
		got, err := l.Read(i)
		if err != nil {
			l.Close()
			t.Fatalf("read converted index %d: %v", i, err)
		}
		if want != nil && !bytes.Equal(got, want(i)) {
			l.Close()
			t.Fatalf("record %d payload mismatch:\n got %q\nwant %q", i, got, want(i))
		}
	}
	return l
}

func convSrcDst(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	return filepath.Join(root, "src"), filepath.Join(root, "dst")
}

func TestConvertBinaryToJSON(t *testing.T) {
	src, dst := convSrcDst(t)
	const n = uint64(500)
	buildConvLog(t, src, n, 256, Binary)
	srcBefore := snapshotConvDir(t, src)

	srcSegs, err := listWALSegments(src)
	if err != nil {
		t.Fatal(err)
	}
	if len(srcSegs) < 3 {
		t.Fatalf("expected many segments with tiny SegmentSize, got %d", len(srcSegs))
	}

	var lastProgress ConvertProgress
	var progressCalls int
	res, err := Convert(context.Background(), src, dst, &ConvertOptions{
		Progress: func(p ConvertProgress) {
			progressCalls++
			lastProgress = p
		},
	})
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	assertConvSnapshotUnchanged(t, srcBefore, snapshotConvDir(t, src))

	if res.Format != Binary {
		t.Fatalf("format = %v, want Binary", res.Format)
	}
	if res.Records != n {
		t.Fatalf("Records = %d, want %d", res.Records, n)
	}
	if res.Segments != len(srcSegs) {
		t.Fatalf("Segments = %d, want %d", res.Segments, len(srcSegs))
	}
	if res.Rewritten != len(srcSegs) {
		t.Fatalf("Rewritten = %d, want %d", res.Rewritten, len(srcSegs))
	}
	if res.AlreadyComplete {
		t.Fatal("fresh conversion should not be AlreadyComplete")
	}
	if progressCalls == 0 {
		t.Fatal("progress callback never called")
	}
	if lastProgress.CommittedRecords != n || lastProgress.Records != n {
		t.Fatalf("final progress = %+v", lastProgress)
	}

	// Target segment layout must mirror the source segment names.
	dstSegs, err := listWALSegments(dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(dstSegs) != len(srcSegs) {
		t.Fatalf("target segments %d != source %d", len(dstSegs), len(srcSegs))
	}
	for i := range srcSegs {
		if dstSegs[i].name != srcSegs[i].name || dstSegs[i].index != srcSegs[i].index {
			t.Fatalf("segment layout mismatch at %d: src=%+v dst=%+v", i, srcSegs[i], dstSegs[i])
		}
	}

	// The converted directory must open as a JSON log with identical records.
	l := assertConvJSONLog(t, dst, 1, n, convPayload, 4096)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// A second Convert of the same migration is a no-duplicate idempotent
	// retry: every checkpointed segment is reused and nothing is rewritten.
	res2, err := Convert(context.Background(), src, dst, nil)
	if err != nil {
		t.Fatalf("retry Convert: %v", err)
	}
	if res2.Records != n {
		t.Fatalf("retry Records = %d, want %d", res2.Records, n)
	}
	if res2.Rewritten != 0 || !res2.AlreadyComplete {
		t.Fatalf("retry should reuse checkpoint: %+v", res2)
	}
	assertConvJSONLog(t, dst, 1, n, convPayload, 4096).Close()

	// Only after the migration is complete does the target become the live
	// log: continue writing to it and reopen; read/write must be equivalent
	// to the original binary log.
	l = assertConvJSONLog(t, dst, 1, n, convPayload, 4096)
	const extra = uint64(20)
	for i := n + 1; i <= n+extra; i++ {
		if err := l.Write(i, convPayload(i)); err != nil {
			t.Fatalf("write after conversion %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = assertConvJSONLog(t, dst, 1, n+extra, convPayload, 4096)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConvertJSONSourceAutoDetect(t *testing.T) {
	src, dst := convSrcDst(t)
	const n = uint64(300)
	buildConvLog(t, src, n, 256, JSON)

	format, err := DetectLogFormat(src)
	if err != nil {
		t.Fatal(err)
	}
	if format != JSON {
		t.Fatalf("DetectLogFormat(json source) = %v, want JSON", format)
	}

	res, err := Convert(context.Background(), src, dst, &ConvertOptions{
		SourceFormat: FormatAuto,
	})
	if err != nil {
		t.Fatalf("Convert JSON source: %v", err)
	}
	if res.Format != JSON || res.Records != n {
		t.Fatalf("unexpected result: %+v", res)
	}
	l := assertConvJSONLog(t, dst, 1, n, convPayload, 4096)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Detect the converted target as JSON as well.
	got, err := DetectLogFormat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if got != JSON {
		t.Fatalf("DetectLogFormat(converted dst) = %v, want JSON", got)
	}
}

func TestDetectLogFormat(t *testing.T) {
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	jsonDir := filepath.Join(root, "json")
	emptyDir := filepath.Join(root, "empty")
	emptySegDir := filepath.Join(root, "emptyseg")

	buildConvLog(t, binDir, 20, 512, Binary)
	buildConvLog(t, jsonDir, 20, 512, JSON)
	if err := os.MkdirAll(emptyDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(emptySegDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(filepath.Join(emptySegDir, "00000000000000000001"), nil, 0640); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		dir  string
		want LogFormat
	}{
		{binDir, Binary},
		{jsonDir, JSON},
		{emptyDir, Binary},
		{emptySegDir, Binary},
	}
	for _, c := range cases {
		got, err := DetectLogFormat(c.dir)
		if err != nil {
			t.Fatalf("DetectLogFormat(%s): %v", c.dir, err)
		}
		if got != c.want {
			t.Fatalf("DetectLogFormat(%s) = %v, want %v", c.dir, got, c.want)
		}
	}
}

func TestConvertEmptyLog(t *testing.T) {
	t.Run("empty-leading-segment", func(t *testing.T) {
		src, dst := convSrcDst(t)
		// Open and close a fresh binary log without writing anything: this
		// leaves an empty canonical segment file.
		l, err := Open(src, makeOpts(256, true, Binary))
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		segs, _ := listWALSegments(src)
		if len(segs) != 1 || segs[0].size != 0 {
			t.Fatalf("setup: %+v", segs)
		}
		res, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatalf("Convert empty segment: %v", err)
		}
		if res.Records != 0 || res.Segments != 1 || res.Truncated {
			t.Fatalf("unexpected empty result: %+v", res)
		}
		// The target is a valid empty JSON log that accepts writes.
		l2 := assertConvJSONLog(t, dst, 0, 0, nil, 256)
		if err := l2.Write(1, []byte("first-after-migration")); err != nil {
			t.Fatal(err)
		}
		got, err := l2.Read(1)
		if err != nil || string(got) != "first-after-migration" {
			t.Fatalf("read after empty convert: %q %v", got, err)
		}
		if err := l2.Close(); err != nil {
			t.Fatal(err)
		}
		l3 := assertConvJSONLog(t, dst, 1, 1, func(uint64) []byte {
			return []byte("first-after-migration")
		}, 256)
		if err := l3.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("no-segment-directory", func(t *testing.T) {
		root := t.TempDir()
		src := filepath.Join(root, "src")
		dst := filepath.Join(root, "dst")
		if err := os.MkdirAll(src, 0755); err != nil {
			t.Fatal(err)
		}
		res, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatalf("Convert empty dir: %v", err)
		}
		if res.Records != 0 || res.Segments != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
		l := assertConvJSONLog(t, dst, 0, 0, nil, 256)
		if err := l.Write(1, []byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestConvertRejectsSamePathAndPreCanceled(t *testing.T) {
	src, _ := convSrcDst(t)
	buildConvLog(t, src, 10, 512, Binary)

	_, err := Convert(context.Background(), src, src, nil)
	if !errors.Is(err, ErrConvertSamePath) {
		t.Fatalf("same path: want ErrConvertSamePath, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dst := filepath.Join(t.TempDir(), "dst")
	_, err = Convert(ctx, src, dst, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled: want context.Canceled, got %v", err)
	}
	if _, statErr := os.Stat(dst); !os.IsNotExist(statErr) {
		t.Fatalf("canceled run must not create destination, stat err=%v", statErr)
	}
}

func TestConvertMethodOnLog(t *testing.T) {
	src, dst := convSrcDst(t)
	buildConvLog(t, src, 120, 256, Binary)

	l, err := Open(src, makeOpts(256, true, Binary))
	if err != nil {
		t.Fatal(err)
	}
	// Converting through the open Log convenience method.
	res, err := l.ConvertToJSON(dst, &ConvertOptions{})
	if err != nil {
		t.Fatalf("Log.ConvertToJSON: %v", err)
	}
	if res.Records != 120 {
		t.Fatalf("Records = %d", res.Records)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	assertConvJSONLog(t, dst, 1, 120, convPayload, 4096).Close()

	// The method also works on a closed log via the package-level entry.
	dst2 := filepath.Join(t.TempDir(), "dst2")
	res2, err := ConvertToJSON(src, dst2, &ConvertOptions{
		Context: context.Background(),
	})
	if err != nil {
		t.Fatalf("ConvertToJSON: %v", err)
	}
	if res2.Records != 120 {
		t.Fatalf("ConvertToJSON Records = %d", res2.Records)
	}
	assertConvJSONLog(t, dst2, 1, 120, convPayload, 4096).Close()
}

func TestConvertProgressThrottling(t *testing.T) {
	src, dst := convSrcDst(t)
	buildConvLog(t, src, 1000, 64, Binary)
	events := 0
	var last ConvertProgress
	_, err := Convert(context.Background(), src, dst, &ConvertOptions{
		Progress: func(p ConvertProgress) {
			events++
			last = p
			if p.SegmentCount <= 0 || p.Segment < 0 || p.Segment >= p.SegmentCount {
				t.Errorf("bad progress: %+v", p)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if events < 2 {
		t.Fatalf("expected multiple progress events, got %d", events)
	}
	if last.CommittedRecords != 1000 {
		t.Fatalf("last committed = %d, want 1000", last.CommittedRecords)
	}
}
