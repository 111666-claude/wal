package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// TestConvertCancelResumeCombo exercises the full acceptance combination:
// segment switching, cancellation mid-conversion, resume, a torn target tail,
// dual-format detection and restart read/write equivalence.
func TestConvertCancelResumeCombo(t *testing.T) {
	src, dst := convSrcDst(t)
	const n = uint64(4000)
	// Tiny segment size => well over a hundred source segments.
	buildConvLog(t, src, n, 96, Binary)

	srcBefore := snapshotConvDir(t, src)
	srcSegs, err := listWALSegments(src)
	if err != nil {
		t.Fatal(err)
	}
	if len(srcSegs) < 20 {
		t.Fatalf("setup did not produce enough segments: %d", len(srcSegs))
	}

	// Dual-format recognition of the source before conversion.
	if f, err := DetectLogFormat(src); err != nil || f != Binary {
		t.Fatalf("DetectLogFormat(src) = %v, %v", f, err)
	}

	// Cancel while the callback for segment index 4 starts. Segments 0..3
	// are already committed in the checkpoint.
	ctx, cancel := context.WithCancel(context.Background())
	var cancelOnce sync.Once
	_, err = Convert(ctx, src, dst, &ConvertOptions{
		SourceFormat: FormatAuto,
		Progress: func(p ConvertProgress) {
			if p.Segment == 4 {
				cancelOnce.Do(cancel)
			}
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel run: want context.Canceled, got %v", err)
	}
	assertConvSnapshotUnchanged(t, srcBefore, snapshotConvDir(t, src))

	// The checkpoint must record at least the completed prefix segments.
	state, ok := loadConvertState(filepath.Join(dst, convertStateDir))
	if !ok {
		t.Fatal("checkpoint missing after cancel")
	}
	doneSegs := 0
	for _, s := range state.Segments {
		if s.Done {
			doneSegs++
		}
	}
	if doneSegs < 4 {
		t.Fatalf("expected >=4 checkpointed segments after cancel, got %d", doneSegs)
	}

	// Resume with a fresh context; it must finish without duplicates.
	res, err := Convert(context.Background(), src, dst, nil)
	if err != nil {
		t.Fatalf("resume Convert: %v", err)
	}
	if !res.Resumed {
		t.Fatal("resume run should report Resumed")
	}
	if res.Records != n {
		t.Fatalf("resume Records = %d, want %d", res.Records, n)
	}
	l := assertConvJSONLog(t, dst, 1, n, convPayload, 4096)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a torn tail in the last target segment: append a partial JSON
	// line (crash mid-write of the final record).
	dstSegs, err := listWALSegments(dst)
	if err != nil {
		t.Fatal(err)
	}
	lastSeg := dstSegs[len(dstSegs)-1]
	torn := []byte(`{"index":"999999","data":"+partial-torn-line`)
	if err := os.WriteFile(lastSeg.path, append(convMustReadFile(t, lastSeg.path), torn...), 0640); err != nil {
		t.Fatal(err)
	}

	// Re-running conversion must detect the torn tail and rebuild that
	// segment from the source, then converge to the full log.
	res2, err := Convert(context.Background(), src, dst, nil)
	if err != nil {
		t.Fatalf("repair torn tail: %v", err)
	}
	if res2.Rewritten < 1 {
		t.Fatalf("torn segment should be rebuilt, result=%+v", res2)
	}
	l = assertConvJSONLog(t, dst, 1, n, convPayload, 4096)

	// The repaired log must accept new writes and survive another restart,
	// exactly like the original binary log would.
	const extra = uint64(25)
	for i := n + 1; i <= n+extra; i++ {
		if err := l.Write(i, convPayload(i)); err != nil {
			t.Fatalf("write after repair %d: %v", i, err)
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

// TestConvertCancelMidSegment verifies cancellation while a single large
// segment is in flight: the staging file is discarded and no partial final
// segment is published; a later run converts the whole log.
func TestConvertCancelMidSegment(t *testing.T) {
	src, dst := convSrcDst(t)
	const n = uint64(400)
	// One large segment with sizeable records so progress callbacks fire
	// inside the segment.
	opts := makeOpts(1<<30, true, Binary)
	l, err := Open(src, opts)
	if err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte("ABCDEFGH"), 512) // 4 KiB per record
	for i := uint64(1); i <= n; i++ {
		p := append(append([]byte{}, big...), []byte(fmt.Sprintf("-%d", i))...)
		if err := l.Write(i, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var once sync.Once
	_, err = Convert(ctx, src, dst, &ConvertOptions{
		Progress: func(p ConvertProgress) {
			if p.SegmentRecords >= 64 {
				once.Do(cancel)
			}
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-segment cancel: want context.Canceled, got %v", err)
	}
	if segs, _ := listWALSegments(dst); len(segs) != 0 {
		t.Fatalf("no final segment may be published after mid-segment cancel, got %+v", segs)
	}
	stateDir := filepath.Join(dst, convertStateDir)
	if fis, _ := ioutil.ReadDir(stateDir); fis != nil {
		for _, fi := range fis {
			if hasPrefix(fi.Name(), convertStagingPrefix) {
				t.Fatalf("staging file left behind after cancellation: %s", fi.Name())
			}
		}
	}

	res, err := Convert(context.Background(), src, dst, nil)
	if err != nil {
		t.Fatalf("resume after mid-segment cancel: %v", err)
	}
	if res.Records != n {
		t.Fatalf("Records = %d, want %d", res.Records, n)
	}
	l2 := assertConvJSONLog(t, dst, 1, n, func(i uint64) []byte {
		return append(append([]byte{}, big...), []byte(fmt.Sprintf("-%d", i))...)
	}, 1<<20)
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestConvertTornTargetTailDirect exercises tail repair independent of a
// prior cancel, including truncation of the last line and a torn target with
// no checkpoint (conflict vs Force).
func TestConvertTornTargetTailDirect(t *testing.T) {
	t.Run("append-partial-line-with-checkpoint", func(t *testing.T) {
		src, dst := convSrcDst(t)
		buildConvLog(t, src, 200, 256, Binary)
		if _, err := Convert(context.Background(), src, dst, nil); err != nil {
			t.Fatal(err)
		}
		last := convLastSegmentPath(t, dst)
		orig := convMustReadFile(t, last)
		torn := append(append([]byte{}, orig...), []byte(`{"index":"x`)...)
		if err := ioutil.WriteFile(last, torn, 0640); err != nil {
			t.Fatal(err)
		}
		res, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatalf("repair: %v", err)
		}
		if res.Rewritten == 0 {
			t.Fatalf("expected rebuild of torn segment: %+v", res)
		}
		assertConvJSONLog(t, dst, 1, 200, convPayload, 4096).Close()
	})

	t.Run("truncate-last-line-with-checkpoint", func(t *testing.T) {
		src, dst := convSrcDst(t)
		buildConvLog(t, src, 200, 256, Binary)
		if _, err := Convert(context.Background(), src, dst, nil); err != nil {
			t.Fatal(err)
		}
		last := convLastSegmentPath(t, dst)
		orig := convMustReadFile(t, last)
		if len(orig) < 40 {
			t.Fatalf("last segment too small to truncate: %d", len(orig))
		}
		if err := ioutil.WriteFile(last, orig[:len(orig)-37], 0640); err != nil {
			t.Fatal(err)
		}
		if _, err := Convert(context.Background(), src, dst, nil); err != nil {
			t.Fatalf("repair after truncation: %v", err)
		}
		assertConvJSONLog(t, dst, 1, 200, convPayload, 4096).Close()
	})

	t.Run("torn-without-checkpoint-conflicts-then-force", func(t *testing.T) {
		src, dst := convSrcDst(t)
		buildConvLog(t, src, 200, 256, Binary)
		if _, err := Convert(context.Background(), src, dst, nil); err != nil {
			t.Fatal(err)
		}
		// Remove the checkpoint so the target looks like a foreign WAL.
		if err := os.RemoveAll(filepath.Join(dst, convertStateDir)); err != nil {
			t.Fatal(err)
		}
		last := convLastSegmentPath(t, dst)
		orig := convMustReadFile(t, last)
		torn := append(append([]byte{}, orig...), []byte("partial")...)
		if err := ioutil.WriteFile(last, torn, 0640); err != nil {
			t.Fatal(err)
		}
		before := snapshotConvDir(t, dst)
		_, err := Convert(context.Background(), src, dst, nil)
		if !errors.Is(err, ErrConvertTarget) {
			t.Fatalf("foreign torn target: want ErrConvertTarget, got %v", err)
		}
		assertConvSnapshotUnchanged(t, before, snapshotConvDir(t, dst))

		res, err := Convert(context.Background(), src, dst, &ConvertOptions{Force: true})
		if err != nil {
			t.Fatalf("force repair: %v", err)
		}
		if res.Rewritten == 0 {
			t.Fatalf("force run should rewrite segments: %+v", res)
		}
		assertConvJSONLog(t, dst, 1, 200, convPayload, 4096).Close()
	})
}

// TestConvertExistingTargetSemantics pins the deterministic behavior for
// pre-existing destinations: junk is preserved, a matching target is adopted,
// a mismatching WAL is a conflict unless Force rebuilds it.
func TestConvertExistingTargetSemantics(t *testing.T) {
	t.Run("junk-only-target", func(t *testing.T) {
		src, dst := convSrcDst(t)
		buildConvLog(t, src, 100, 256, Binary)
		if err := os.MkdirAll(filepath.Join(dst, "keepdir"), 0750); err != nil {
			t.Fatal(err)
		}
		if err := ioutil.WriteFile(filepath.Join(dst, "notes.txt"), []byte("hello"), 0640); err != nil {
			t.Fatal(err)
		}
		if err := ioutil.WriteFile(filepath.Join(dst, "keepdir", "inside.bin"), []byte{1, 2, 3}, 0640); err != nil {
			t.Fatal(err)
		}
		res, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Records != 100 {
			t.Fatalf("Records = %d", res.Records)
		}
		if b, err := ioutil.ReadFile(filepath.Join(dst, "notes.txt")); err != nil || string(b) != "hello" {
			t.Fatalf("junk file not preserved: %q %v", b, err)
		}
		if b, err := ioutil.ReadFile(filepath.Join(dst, "keepdir", "inside.bin")); err != nil || !bytes.Equal(b, []byte{1, 2, 3}) {
			t.Fatalf("junk dir not preserved: %q %v", b, err)
		}
		assertConvJSONLog(t, dst, 1, 100, convPayload, 4096).Close()
	})

	t.Run("matching-foreign-target-adopted", func(t *testing.T) {
		src, dst1 := convSrcDst(t)
		buildConvLog(t, src, 150, 256, Binary)
		if _, err := Convert(context.Background(), src, dst1, nil); err != nil {
			t.Fatal(err)
		}
		// Build dst2 with only the canonical JSON segments (no checkpoint),
		// as if the target were a native JSON log produced elsewhere.
		dst2 := filepath.Join(t.TempDir(), "dst2")
		if err := os.MkdirAll(dst2, 0750); err != nil {
			t.Fatal(err)
		}
		segs, err := listWALSegments(dst1)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range segs {
			b, err := ioutil.ReadFile(s.path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ioutil.WriteFile(filepath.Join(dst2, s.name), b, 0640); err != nil {
				t.Fatal(err)
			}
		}
		res, err := Convert(context.Background(), src, dst2, nil)
		if err != nil {
			t.Fatalf("adopt matching target: %v", err)
		}
		if !res.AlreadyComplete || res.VerifiedAdopted != len(segs) || res.Rewritten != 0 {
			t.Fatalf("expected adoption without rewrite: %+v (segs=%d)", res, len(segs))
		}
		assertConvJSONLog(t, dst2, 1, 150, convPayload, 4096).Close()
	})

	t.Run("mismatching-foreign-target-conflict-and-force", func(t *testing.T) {
		src, dst := convSrcDst(t)
		buildConvLog(t, src, 100, 1<<20, Binary)

		// Pre-create dst as a different JSON WAL with its own records.
		if err := os.MkdirAll(dst, 0750); err != nil {
			t.Fatal(err)
		}
		other, err := Open(dst, makeOpts(1<<20, true, JSON))
		if err != nil {
			t.Fatal(err)
		}
		for i := uint64(1); i <= 5; i++ {
			if err := other.Write(i, []byte(fmt.Sprintf("unrelated-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
		if err := other.Close(); err != nil {
			t.Fatal(err)
		}
		before := snapshotConvDir(t, dst)
		_, err = Convert(context.Background(), src, dst, nil)
		if !errors.Is(err, ErrConvertTarget) {
			t.Fatalf("want ErrConvertTarget, got %v", err)
		}
		assertConvSnapshotUnchanged(t, before, snapshotConvDir(t, dst))

		res, err := Convert(context.Background(), src, dst, &ConvertOptions{Force: true})
		if err != nil {
			t.Fatalf("force convert: %v", err)
		}
		if res.Records != 100 {
			t.Fatalf("Records = %d", res.Records)
		}
		// The unrelated records must be gone and the source records present.
		l := assertConvJSONLog(t, dst, 1, 100, convPayload, 4096)
		if _, err := l.Read(1); err != nil {
			t.Fatal(err)
		}
		if got, err := l.Read(1); err != nil || string(got) == "unrelated-1" {
			t.Fatalf("foreign payload survived: %q %v", got, err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func convMustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := ioutil.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func convLastSegmentPath(t *testing.T, dir string) string {
	t.Helper()
	segs, err := listWALSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) == 0 {
		t.Fatal("no segments in target")
	}
	return segs[len(segs)-1].path
}
