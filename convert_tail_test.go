package wal

import (
	"context"
	"io/ioutil"
	"testing"
)

// TestConvertSourceTruncatedTail pins the deterministic semantics for a
// source WAL whose final segment ends with a partial record (crash torn
// tail): the complete prefix is converted in order, the partial record is
// reported and never synthesized, and the target is a valid JSON log.
func TestConvertSourceTruncatedTail(t *testing.T) {
	t.Run("binary-torn-payload", func(t *testing.T) {
		src, dst := convSrcDst(t)
		const n = uint64(300)
		buildConvLog(t, src, n, 256, Binary)

		last := convLastSegmentPath(t, src)
		raw := convMustReadFile(t, last)

		// Walk the framing to locate the final record boundary.
		rest := raw
		pos := 0
		lastStart := 0
		for len(rest) > 0 {
			recLen, err := loadNextBinaryEntry(rest)
			if err != nil {
				t.Fatalf("parse source segment: %v", err)
			}
			lastStart = pos
			pos += recLen
			rest = rest[recLen:]
		}
		if pos != len(raw) {
			t.Fatalf("framing walk ended at %d of %d", pos, len(raw))
		}
		// Remove five trailing bytes of the final record (part of payload).
		if pos-lastStart < 16 {
			t.Fatalf("last record too short: %d", pos-lastStart)
		}
		torn := raw[:len(raw)-5]
		if err := convWriteFile(t, last, torn); err != nil {
			t.Fatal(err)
		}
		srcAfterTear := snapshotConvDir(t, src)

		res, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatalf("Convert with torn source tail: %v", err)
		}
		if !res.Truncated {
			t.Fatalf("expected Truncated=true, result=%+v", res)
		}
		if res.TruncatedIndex != n {
			t.Fatalf("TruncatedIndex = %d, want %d", res.TruncatedIndex, n)
		}
		if res.Records != n-1 {
			t.Fatalf("Records = %d, want %d (complete prefix only)", res.Records, n-1)
		}
		assertConvSnapshotUnchanged(t, srcAfterTear, snapshotConvDir(t, src))

		l := assertConvJSONLog(t, dst, 1, n-1, convPayload, 4096)
		// The missing record index must be reported as not found.
		if _, err := l.Read(n); err != ErrNotFound {
			t.Fatalf("Read(torn index %d) = %v, want ErrNotFound", n, err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}

		// A retry keeps the same deterministic result and adds no records.
		res2, err := Convert(context.Background(), src, dst, nil)
		if err != nil {
			t.Fatalf("retry torn source: %v", err)
		}
		if res2.Records != n-1 || res2.Rewritten != 0 {
			t.Fatalf("retry should be idempotent checkpoint reuse: %+v", res2)
		}
	})

	t.Run("json-torn-final-line", func(t *testing.T) {
		src, dst := convSrcDst(t)
		const n = uint64(120)
		buildConvLog(t, src, n, 256, JSON)

		last := convLastSegmentPath(t, src)
		raw := convMustReadFile(t, last)
		if len(raw) < 30 {
			t.Fatalf("last json segment too small: %d", len(raw))
		}
		// Cut the final newline and tail of the last JSON line.
		if err := convWriteFile(t, last, raw[:len(raw)-24]); err != nil {
			t.Fatal(err)
		}

		res, err := Convert(context.Background(), src, dst, &ConvertOptions{
			SourceFormat: FormatAuto,
		})
		if err != nil {
			t.Fatalf("Convert torn JSON source: %v", err)
		}
		if !res.Truncated || res.TruncatedIndex != n || res.Records != n-1 {
			t.Fatalf("unexpected torn JSON result: %+v", res)
		}
		assertConvJSONLog(t, dst, 1, n-1, convPayload, 4096).Close()
		if f, err := DetectLogFormat(dst); err != nil || f != JSON {
			t.Fatalf("converted target format = %v, %v", f, err)
		}
	})
}

func convWriteFile(t *testing.T, path string, b []byte) error {
	t.Helper()
	return ioutil.WriteFile(path, b, 0640)
}
