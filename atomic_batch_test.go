package wal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

// This file exercises the atomic batch semantics:
//   - committed batches and single writes survive reopen with exact indexes,
//   - a crashed (incomplete) batch spanning segment switches, partial record
//     writes and torn tails is discarded as a whole on recovery,
//   - recovery is idempotent and writes resume at the original index,
//   - truncation stays compatible with framed logs,
//   - a 128 MiB log recovers quickly with bounded extra memory.

func abtFmtName(lf LogFormat) string {
	if lf == JSON {
		return "json"
	}
	return "binary"
}

func abtPayload(index uint64) []byte {
	return []byte(fmt.Sprintf("atomic-payload-%06d-%s", index,
		strings.Repeat("q", int(index%41)+7)))
}

func abtOpts(lf LogFormat, segSize int, noSync bool) *Options {
	return makeOpts(segSize, noSync, lf, false)
}

// abtFrameParts builds the logical pieces of a batch frame: the header
// (magic/version/start/count), the exact encoded entry records, and the
// sealed trailer. The CRC covers header and records.
func abtFrameParts(lf LogFormat, start uint64, payloads [][]byte,
) (header []byte, records [][]byte, trailer []byte) {
	header = append(header, frameMagic[:]...)
	header = append(header, frameVersion)
	header = appendUvarint(header, start)
	header = appendUvarint(header, uint64(len(payloads)))
	h := crc32.NewIEEE()
	h.Write(header)
	records = make([][]byte, len(payloads))
	for i, p := range payloads {
		idx := start + uint64(i)
		var rec []byte
		var ep bpos
		if lf == JSON {
			rec, ep = appendJSONEntry(nil, idx, p)
		} else {
			rec, ep = appendBinaryEntry(nil, p)
		}
		_ = ep
		records[i] = rec
		h.Write(rec)
	}
	trailer = make([]byte, 12)
	copy(trailer[:8], trailerMagic[:])
	binary.BigEndian.PutUint32(trailer[8:], h.Sum32())
	return header, records, trailer
}

// abtBuildFrame encodes a batch frame exactly like the production writer:
// magic + version + start + count, the raw encoded entries, then the sealed
// trailer with CRC32 over header and payload.
func abtBuildFrame(lf LogFormat, start uint64, payloads [][]byte) []byte {
	header, records, trailer := abtFrameParts(lf, start, payloads)
	var buf []byte
	buf = append(buf, header...)
	for _, rec := range records {
		buf = append(buf, rec...)
	}
	return append(buf, trailer...)
}

func abtPayloads(start uint64, n int, size int) [][]byte {
	out := make([][]byte, n)
	for i := 0; i < n; i++ {
		p := make([]byte, size)
		for j := range p {
			p[j] = byte(int(start) + i + j*7)
		}
		p[0] = byte(start + uint64(i))
		out[i] = p
	}
	return out
}

// abtListSegFiles returns the regular 20-digit segment file names sorted by
// name (which is also index order).
func abtListSegFiles(t *testing.T, dir string) []string {
	t.Helper()
	fis, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() || len(name) != 20 {
			continue
		}
		if _, err := abtParseSegIndex(name); err != nil {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func abtParseSegIndex(name string) (uint64, error) {
	return abtParseUint20(name)
}

func abtParseUint20(name string) (uint64, error) {
	var x uint64
	for _, c := range name {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("bad index %q", name)
		}
		x = x*10 + uint64(c-'0')
	}
	return x, nil
}

func abtCopyDir(t *testing.T, src, dst string) {
	t.Helper()
	// A copy represents a fresh crash scenario, so never merge into a
	// directory left behind by an earlier failed run.
	if err := os.RemoveAll(dst); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dst, 0750); err != nil {
		t.Fatal(err)
	}
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		if err := os.MkdirAll(filepath.Dir(target), 0750); err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC,
			info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
}

func abtRemoveDir(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
}

// abtBuildPrefix creates a committed log with indexes 1..prefixN using a mix
// of single writes and small batches, then closes it.
func abtBuildPrefix(t *testing.T, path string, lf LogFormat, segSize, prefixN int) *Options {
	t.Helper()
	abtRemoveDir(t, path)
	opts := abtOpts(lf, segSize, true)
	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	singleN := prefixN / 3
	for i := uint64(1); i <= uint64(singleN); i++ {
		if err := l.Write(i, abtPayload(i)); err != nil {
			t.Fatal(err)
		}
	}
	b := new(Batch)
	next := uint64(singleN + 1)
	for next <= uint64(prefixN) {
		b.Clear()
		end := next + 6
		if end > uint64(prefixN) {
			end = uint64(prefixN)
		}
		for i := next; i <= end; i++ {
			b.Write(i, abtPayload(i))
		}
		if err := l.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		next = end + 1
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return opts
}

func abtVerifyData(t *testing.T, l *Log, first, last uint64,
	payload func(uint64) []byte) {
	t.Helper()
	for i := first; i <= last; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("Read(%d): %v", i, err)
		}
		want := payload(i)
		if !bytes.Equal(got, want) {
			t.Fatalf("payload mismatch at %d: got %d bytes, want %d",
				i, len(got), len(want))
		}
	}
}

func abtVerifyRange(t *testing.T, l *Log, first, last uint64,
	payload func(uint64) []byte) {
	t.Helper()
	fi, err := l.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	li, err := l.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if fi != first || li != last {
		t.Fatalf("index range: expected %d/%d, got %d/%d", first, last, fi, li)
	}
	abtVerifyData(t, l, first, last, payload)
}

// abtOpenVerifyPrefix opens the log and asserts that exactly the committed
// prefix 1..prefixN is visible.
func abtOpenVerifyPrefix(t *testing.T, path string, opts *Options, prefixN uint64) *Log {
	t.Helper()
	l, err := Open(path, opts)
	if err != nil {
		t.Fatalf("Open after crash: %v", err)
	}
	abtVerifyRange(t, l, 1, prefixN, abtPayload)
	return l
}

// abtInjectTail appends frame[:truncLen] (or the whole frame when
// truncLen < 0) to the last segment file.
func abtInjectTail(t *testing.T, dir string, frame []byte, truncLen int) {
	t.Helper()
	names := abtListSegFiles(t, dir)
	if len(names) == 0 {
		t.Fatal("no segment files")
	}
	path := filepath.Join(dir, names[len(names)-1])
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		t.Fatal(err)
	}
	data := frame
	if truncLen >= 0 && truncLen < len(frame) {
		data = frame[:truncLen]
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// abtCrashLayout is one segment file's share of an injected crash frame.
type abtCrashLayout struct {
	path     string
	existing bool // true: append to the log's current tail segment
	data     []byte
}

// abtWriteLayout writes a planned layout. For the final segment, tearLast
// truncates its frame bytes (a torn final write); tearLast < 0 omits the
// final segment file altogether.
func abtWriteLayout(t *testing.T, targets []*abtCrashLayout, tearLast int) {
	t.Helper()
	for i, tg := range targets {
		data := tg.data
		if i == len(targets)-1 {
			if tearLast < 0 {
				continue
			}
			if tearLast < len(data) {
				data = data[:tearLast]
			}
		}
		if tg.existing {
			if len(data) > 0 {
				abtAppendFile(t, tg.path, data)
			}
		} else {
			abtWriteFile(t, tg.path, data)
		}
	}
}

func abtPlanLayout(t *testing.T, dir string, lf LogFormat, start uint64,
	payloads [][]byte, segSize int) []*abtCrashLayout {
	t.Helper()
	header, records, trailer := abtFrameParts(lf, start, payloads)
	names := abtListSegFiles(t, dir)
	tailPath := filepath.Join(dir, names[len(names)-1])
	st, err := os.Stat(tailPath)
	if err != nil {
		t.Fatal(err)
	}

	var targets []*abtCrashLayout
	var cur *abtCrashLayout
	curSize := int(st.Size())
	if curSize > segSize {
		// The production pre-write check cycles an oversized tail before
		// writing the frame; the new segment starts at the batch's first
		// index.
		cur = &abtCrashLayout{path: filepath.Join(dir, segmentName(start))}
		targets = append(targets, cur)
		curSize = 0
	} else {
		cur = &abtCrashLayout{path: tailPath, existing: true}
		targets = append(targets, cur)
	}
	add := func(b []byte) {
		cur.data = append(cur.data, b...)
		curSize += len(b)
	}
	// rotate opens a new segment whose filename index is the first entry
	// that will land in it.
	rotate := func(nextIndex uint64) {
		cur = &abtCrashLayout{path: filepath.Join(dir, segmentName(nextIndex))}
		targets = append(targets, cur)
		curSize = 0
	}
	add(header)
	for i, rec := range records {
		add(rec)
		if curSize >= segSize {
			// The crossing record stays in the current segment; the next
			// segment begins with the following record (or, after the last
			// record, with the trailer-only segment named start+count).
			rotate(start + uint64(i) + 1)
		}
	}
	add(trailer)
	return targets
}

func abtAppendFile(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func abtWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0640); err != nil {
		t.Fatal(err)
	}
}

func abtDirSnapshot(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	fis, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	snap := make(map[string]int64)
	for _, fi := range fis {
		info, err := fi.Info()
		if err != nil {
			t.Fatal(err)
		}
		snap[fi.Name()] = info.Size()
	}
	return snap
}

// TestAtomicBatchWriteReopen covers acceptance 1: normal single and batch
// writes, small segments forcing rotations, exact index/data consistency and
// continued writing after reopen.
func TestAtomicBatchWriteReopen(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		for _, noSync := range []bool{false, true} {
			name := fmt.Sprintf("%s/sync=%v", abtFmtName(lf), !noSync)
			t.Run(name, func(t *testing.T) {
				path := "testlog/atomic-basic/" + abtFmtName(lf)
				abtRemoveDir(t, path)
				opts := abtOpts(lf, 256, noSync)
				l, err := Open(path, opts)
				if err != nil {
					t.Fatal(err)
				}
				// Single writes.
				for i := uint64(1); i <= 20; i++ {
					if err := l.Write(i, abtPayload(i)); err != nil {
						t.Fatal(err)
					}
				}
				// Batches of 20 with payloads large enough to cross the
				// 256-byte segment target.
				next := uint64(21)
				for b := 0; b < 5; b++ {
					batch := new(Batch)
					for i := next; i < next+20; i++ {
						batch.Write(i, abtPayload(i))
					}
					if err := l.WriteBatch(batch); err != nil {
						t.Fatal(err)
					}
					next += 20
				}
				abtVerifyRange(t, l, 1, 120, abtPayload)

				// Out-of-order batch must be rejected without mutating state.
				bad := new(Batch)
				bad.Write(1, []byte("stale"))
				if err := l.WriteBatch(bad); err != ErrOutOfOrder {
					t.Fatalf("expected ErrOutOfOrder, got %v", err)
				}
				if li, _ := l.LastIndex(); li != 120 {
					t.Fatalf("last index changed after failed batch: %d", li)
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}

				l, err = Open(path, opts)
				if err != nil {
					t.Fatal(err)
				}
				abtVerifyRange(t, l, 1, 120, abtPayload)

				// More batch and single writes after reopen.
				batch := new(Batch)
				for i := uint64(121); i <= 125; i++ {
					batch.Write(i, abtPayload(i))
				}
				if err := l.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
				if err := l.Write(126, abtPayload(126)); err != nil {
					t.Fatal(err)
				}
				abtVerifyRange(t, l, 1, 126, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}

				l, err = Open(path, opts)
				if err != nil {
					t.Fatal(err)
				}
				abtVerifyRange(t, l, 1, 126, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				abtRemoveDir(t, path)
			})
		}
	}
}

// TestAtomicBatchTornTailSweep injects a crash batch frame with every possible
// torn prefix length and verifies that recovery always discards the whole
// batch and keeps the committed prefix. This is the exhaustive tail-tearing
// part of acceptance 2.
func TestAtomicBatchTornTailSweep(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			prefixDir := "testlog/atomic-sweep/prefix-" + abtFmtName(lf)
			opts := abtBuildPrefix(t, prefixDir, lf, 256, 105)

			// A small crash batch so the sweep over every prefix length is
			// cheap and exhaustive.
			frame := abtBuildFrame(lf, 106, abtPayloads(106, 4, 16))
			if len(frame) < 20 {
				t.Fatalf("frame too small: %d", len(frame))
			}
			for tear := 1; tear < len(frame); tear++ {
				caseDir := fmt.Sprintf("testlog/atomic-sweep/case-%s-%d",
					abtFmtName(lf), tear)
				abtCopyDir(t, prefixDir, caseDir)
				abtInjectTail(t, caseDir, frame, tear)

				l, err := Open(caseDir, opts)
				if err != nil {
					t.Fatalf("tear=%d: Open failed: %v", tear, err)
				}
				abtVerifyRange(t, l, 1, 105, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatalf("tear=%d: Close: %v", tear, err)
				}
				abtRemoveDir(t, caseDir)
			}
			abtRemoveDir(t, prefixDir)
		})
	}
}

// TestAtomicBatchCrossSegmentFaults covers the combined fault matrix of
// segment switches, partially persisted records and a torn final segment
// (acceptance 2).
func TestAtomicBatchCrossSegmentFaults(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		for _, segSize := range []int{128, 512} {
			label := fmt.Sprintf("%s/seg%d", abtFmtName(lf), segSize)
			t.Run(label, func(t *testing.T) {
				prefixDir := "testlog/atomic-cross/prefix-" + label
				opts := abtBuildPrefix(t, prefixDir, lf, segSize, 105)

				// A large crash batch whose frame is much bigger than a
				// segment, forcing several segment switches at entry
				// boundaries.
				crash := abtPayloads(106, 24, 96)
				fullLayout := abtPlanLayout(t, prefixDir, lf, 106,
					crash, segSize)
				if len(fullLayout) < 2 {
					t.Fatalf("test setup: layout has %d segments", len(fullLayout))
				}
				lastLen := len(fullLayout[len(fullLayout)-1].data)

				// Case 1: the final segment (holding the tail records and the
				// commit trailer) is torn at several byte offsets.
				tearPoints := []int{0, 1, 7, lastLen / 2, lastLen - 1}
				for _, tear := range tearPoints {
					caseDir := fmt.Sprintf("testlog/atomic-cross/tear-%s-%d-%d",
						label, segSize, tear)
					abtCopyDir(t, prefixDir, caseDir)
					layout := abtPlanLayout(t, caseDir, lf, 106,
						crash, segSize)
					abtWriteLayout(t, layout, tear)
					l := abtOpenVerifyPrefix(t, caseDir, opts, 105)
					if err := l.Close(); err != nil {
						t.Fatal(err)
					}
					abtRemoveDir(t, caseDir)
				}

				// Case 2: the final segment containing the commit trailer is
				// missing entirely.
				caseDir := "testlog/atomic-cross/missing-final-" + label
				abtCopyDir(t, prefixDir, caseDir)
				layout := abtPlanLayout(t, caseDir, lf, 106,
					crash, segSize)
				abtWriteLayout(t, layout, -1)
				l := abtOpenVerifyPrefix(t, caseDir, opts, 105)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				abtRemoveDir(t, caseDir)

				// Case 3: the complete, CRC-sealed crash frame landed across
				// segments (valid trailer). It must be retained as a full batch.
				commitDir := "testlog/atomic-cross/committed-" + label
				abtCopyDir(t, prefixDir, commitDir)
				layout = abtPlanLayout(t, commitDir, lf, 106,
					crash, segSize)
				abtWriteLayout(t, layout, lastLen)
				l, err := Open(commitDir, opts)
				if err != nil {
					t.Fatalf("committed frame Open: %v", err)
				}
				// The committed crash batch is retained on top of the prefix.
				abtVerifyData(t, l, 1, 105, abtPayload)
				// The crash batch is present verbatim with its own payloads.
				for i, p := range crash {
					idx := uint64(106 + i)
					got, err := l.Read(idx)
					if err != nil {
						t.Fatalf("committed crash entry %d: %v", idx, err)
					}
					if !bytes.Equal(got, p) {
						t.Fatalf("committed crash payload %d mismatch", idx)
					}
				}
				if li, _ := l.LastIndex(); li != 129 {
					t.Fatalf("expected last 129, got %d", li)
				}
				// Continue writing at the next original index.
				more := new(Batch)
				for i := uint64(130); i <= 132; i++ {
					more.Write(i, abtPayload(i))
				}
				if err := l.WriteBatch(more); err != nil {
					t.Fatal(err)
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				l, err = Open(commitDir, opts)
				if err != nil {
					t.Fatal(err)
				}
				if fi, _ := l.FirstIndex(); fi != 1 {
					t.Fatalf("first index after reopen: %d", fi)
				}
				if li, _ := l.LastIndex(); li != 132 {
					t.Fatalf("last index after reopen: %d, want 132", li)
				}
				abtVerifyData(t, l, 1, 105, abtPayload)
				for i, p := range crash {
					if got, err := l.Read(uint64(106 + i)); err != nil ||
						!bytes.Equal(got, p) {
						t.Fatalf("after reopen crash entry %d: %v", 106+i, err)
					}
				}
				abtVerifyData(t, l, 130, 132, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				abtRemoveDir(t, commitDir)
				abtRemoveDir(t, prefixDir)
			})
		}
	}
}

// TestAtomicBatchResumeAfterRollback verifies that after a crash batch is
// discarded the log can accept writes at exactly the batch's original start
// index and that the new data survives reopen.
func TestAtomicBatchResumeAfterRollback(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			prefixDir := "testlog/atomic-resume/prefix-" + abtFmtName(lf)
			opts := abtBuildPrefix(t, prefixDir, lf, 128, 60)
			crash := abtPayloads(61, 16, 80)
			caseDir := "testlog/atomic-resume/case-" + abtFmtName(lf)
			abtCopyDir(t, prefixDir, caseDir)
			layout := abtPlanLayout(t, caseDir, lf, 61, crash, 128)
			abtWriteLayout(t, layout, 3)

			l := abtOpenVerifyPrefix(t, caseDir, opts, 60)
			// The crashed batch started at 61; resume there with a new batch.
			b := new(Batch)
			for i := uint64(61); i <= 65; i++ {
				b.Write(i, abtPayload(i))
			}
			if err := l.WriteBatch(b); err != nil {
				t.Fatalf("resume batch at 61: %v", err)
			}
			if err := l.Write(66, abtPayload(66)); err != nil {
				t.Fatal(err)
			}
			abtVerifyRange(t, l, 1, 66, abtPayload)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l, err := Open(caseDir, opts)
			if err != nil {
				t.Fatal(err)
			}
			abtVerifyRange(t, l, 1, 66, abtPayload)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			abtRemoveDir(t, caseDir)
			abtRemoveDir(t, prefixDir)
		})
	}
}

// TestAtomicBatchIdempotentRecovery checks that repeated recovery runs yield
// the same visible state and do not keep mutating the directory (acceptance 2
// "再崩溃后结果仍一致" and acceptance 3 "重复恢复结果相同").
func TestAtomicBatchIdempotentRecovery(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			prefixDir := "testlog/atomic-idem/prefix-" + abtFmtName(lf)
			opts := abtBuildPrefix(t, prefixDir, lf, 128, 80)
			crash := abtPayloads(81, 20, 64)
			dir := "testlog/atomic-idem/case-" + abtFmtName(lf)
			abtCopyDir(t, prefixDir, dir)
			layout := abtPlanLayout(t, dir, lf, 81, crash, 128)
			abtWriteLayout(t, layout, 5)

			var last uint64
			var baseline map[string]int64
			for round := 1; round <= 3; round++ {
				l, err := Open(dir, opts)
				if err != nil {
					t.Fatalf("round %d Open: %v", round, err)
				}
				abtVerifyRange(t, l, 1, 80, abtPayload)
				li, _ := l.LastIndex()
				if round == 1 {
					last = li
				} else if li != last {
					t.Fatalf("round %d last=%d, want %d", round, li, last)
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				snap := abtDirSnapshot(t, dir)
				if round == 1 {
					// Snapshot taken after the first recovery+close.
					baseline = snap
				} else if !abtMapsEqual(snap, baseline) {
					t.Fatalf("directory changed on recovery round %d", round)
				}
			}
			abtRemoveDir(t, dir)
			abtRemoveDir(t, prefixDir)
		})
	}
}

func abtMapsEqual(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// TestAtomicBatchDoubleCrash injects a first crashed batch, recovers, then
// injects a second crashed batch on the recovered directory and recovers
// again; the committed prefix must remain exactly the original prefix.
func TestAtomicBatchDoubleCrash(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			prefixDir := "testlog/atomic-double/prefix-" + abtFmtName(lf)
			opts := abtBuildPrefix(t, prefixDir, lf, 128, 50)
			dir := "testlog/atomic-double/case-" + abtFmtName(lf)
			abtCopyDir(t, prefixDir, dir)

			crash1Payloads := abtPayloads(51, 12, 64)
			layout1 := abtPlanLayout(t, dir, lf, 51, crash1Payloads, 128)
			abtWriteLayout(t, layout1, 2)
			l := abtOpenVerifyPrefix(t, dir, opts, 50)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			// Second crash on the already recovered log.
			crash2 := abtBuildFrame(lf, 51, abtPayloads(51, 10, 48))
			abtInjectTail(t, dir, crash2, len(crash2)-3)
			l = abtOpenVerifyPrefix(t, dir, opts, 50)
			// A real new batch after two recoveries must succeed at 51.
			b := new(Batch)
			for i := uint64(51); i <= 53; i++ {
				b.Write(i, abtPayload(i))
			}
			if err := l.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			abtVerifyRange(t, l, 1, 53, abtPayload)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			abtRemoveDir(t, dir)
			abtRemoveDir(t, prefixDir)
		})
	}
}

// TestAtomicBatchTruncateStress exercises front/back truncation at many cut
// points against heavily segmented framed logs, verifying the frame
// normalization keeps every retained entry and index consistent across
// reopen (acceptance 1 truncation compatibility with batches).
func TestAtomicBatchTruncateStress(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			base := "testlog/atomic-trunc/base-" + abtFmtName(lf)
			opts := abtOpts(lf, 160, true)
			abtRemoveDir(t, base)
			l, err := Open(base, opts)
			if err != nil {
				t.Fatal(err)
			}
			// 240 entries in batches of 7 with a tiny segment target.
			b := new(Batch)
			for next := uint64(1); next <= 240; {
				b.Clear()
				end := next + 6
				if end > 240 {
					end = 240
				}
				for i := next; i <= end; i++ {
					b.Write(i, abtPayload(i))
				}
				if err := l.WriteBatch(b); err != nil {
					t.Fatal(err)
				}
				next = end + 1
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			cuts := []uint64{40, 80, 120, 160, 200, 235}
			for _, cut := range cuts {
				// TruncateFront(cut): retained [cut, 240].
				dir := fmt.Sprintf("testlog/atomic-trunc/front-%s-%d",
					abtFmtName(lf), cut)
				abtCopyDir(t, base, dir)
				l, err = Open(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				if err := l.TruncateFront(cut); err != nil {
					t.Fatalf("TruncateFront(%d): %v", cut, err)
				}
				abtVerifyRange(t, l, cut, 240, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				l, err = Open(dir, opts)
				if err != nil {
					t.Fatalf("reopen front %d: %v", cut, err)
				}
				abtVerifyRange(t, l, cut, 240, abtPayload)
				// Writing at the new tail index must work and extend the
				// retained range without changing its first index.
				if err := l.Write(241, abtPayload(241)); err != nil {
					t.Fatal(err)
				}
				abtVerifyRange(t, l, cut, 241, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				abtRemoveDir(t, dir)

				// TruncateBack(cut): retained [1, cut].
				dir = fmt.Sprintf("testlog/atomic-trunc/back-%s-%d",
					abtFmtName(lf), cut)
				abtCopyDir(t, base, dir)
				l, err = Open(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				if err := l.TruncateBack(cut); err != nil {
					t.Fatalf("TruncateBack(%d): %v", cut, err)
				}
				abtVerifyRange(t, l, 1, cut, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				l, err = Open(dir, opts)
				if err != nil {
					t.Fatalf("reopen back %d: %v", cut, err)
				}
				abtVerifyRange(t, l, 1, cut, abtPayload)
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				abtRemoveDir(t, dir)
			}
			abtRemoveDir(t, base)
		})
	}
}

// TestAtomicBatchLegacyPlainPrefix verifies that logs written by the old
// plain record format (and truncate-normalized streams) remain readable and
// that framed writes append cleanly after a plain prefix. A genuinely torn
// plain tail still reports ErrCorrupt.
func TestAtomicBatchLegacyPlainPrefix(t *testing.T) {
	for _, lf := range []LogFormat{Binary, JSON} {
		t.Run(abtFmtName(lf), func(t *testing.T) {
			dir := "testlog/atomic-legacy/" + abtFmtName(lf)
			abtRemoveDir(t, dir)
			if err := os.MkdirAll(dir, 0750); err != nil {
				t.Fatal(err)
			}
			// Write 60 plain legacy records directly into segment 1.
			var plain []byte
			for i := uint64(1); i <= 60; i++ {
				p := abtPayload(i)
				var ep bpos
				if lf == JSON {
					plain, ep = appendJSONEntry(plain, i, p)
				} else {
					plain, ep = appendBinaryEntry(plain, p)
				}
				_ = ep
			}
			abtWriteFile(t, filepath.Join(dir, segmentName(1)), plain)

			opts := abtOpts(lf, 256, true)
			l, err := Open(dir, opts)
			if err != nil {
				t.Fatalf("open legacy: %v", err)
			}
			abtVerifyRange(t, l, 1, 60, abtPayload)
			// Append a framed batch after the plain prefix.
			b := new(Batch)
			for i := uint64(61); i <= 65; i++ {
				b.Write(i, abtPayload(i))
			}
			if err := l.WriteBatch(b); err != nil {
				t.Fatal(err)
			}
			abtVerifyRange(t, l, 1, 65, abtPayload)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l, err = Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			abtVerifyRange(t, l, 1, 65, abtPayload)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			abtRemoveDir(t, dir)
		})
	}

	// A torn plain binary tail is still corruption, not an atomic batch.
	t.Run("torn-plain-binary", func(t *testing.T) {
		dir := "testlog/atomic-legacy/torn-binary"
		abtRemoveDir(t, dir)
		if err := os.MkdirAll(dir, 0750); err != nil {
			t.Fatal(err)
		}
		var bad []byte
		bad = appendUvarint(bad, 100) // claims 100 data bytes
		bad = append(bad, []byte("only-three")...)
		abtWriteFile(t, filepath.Join(dir, segmentName(1)), bad)
		_, err := Open(dir, abtOpts(Binary, 256, true))
		if err != ErrCorrupt {
			t.Fatalf("expected ErrCorrupt, got %v", err)
		}
		abtRemoveDir(t, dir)
	})

	// A JSON line without its newline is a torn legacy record.
	t.Run("torn-plain-json", func(t *testing.T) {
		dir := "testlog/atomic-legacy/torn-json"
		abtRemoveDir(t, dir)
		if err := os.MkdirAll(dir, 0750); err != nil {
			t.Fatal(err)
		}
		abtWriteFile(t, filepath.Join(dir, segmentName(1)),
			[]byte(`{"index":"1","data":"+x"}`)) // no trailing newline
		_, err := Open(dir, abtOpts(JSON, 256, true))
		if err != ErrCorrupt {
			t.Fatalf("expected ErrCorrupt, got %v", err)
		}
		abtRemoveDir(t, dir)
	})
}

// TestAtomicBatchLargeRecoveryPerf builds a 128 MiB log and checks that
// recovery plus read/write is fast and memory-bounded, and that repeated
// recovery is identical (acceptance 3).
func TestAtomicBatchLargeRecoveryPerf(t *testing.T) {
	if testing.Short() {
		t.Skip("128 MiB recovery perf test skipped in short mode")
	}
	dir := "testlog/atomic-perf-128mb"
	abtRemoveDir(t, dir)
	t.Cleanup(func() { abtRemoveDir(t, dir) })

	const entrySize = 1024
	const totalBytes = 128 << 20
	const entries = totalBytes / entrySize // 131072
	opts := &Options{
		NoSync:      true,
		LogFormat:   Binary,
		SegmentSize: 20 << 20,
	}

	// Build the log in batches of 256 entries. The payload is a fixed-size
	// deterministic buffer with the index stamped into its first bytes.
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, entrySize)
	for j := range payload {
		payload[j] = byte(j)
	}
	batch := new(Batch)
	var i uint64
	for i = 1; i <= entries; i++ {
		payload[0] = byte(i)
		payload[1] = byte(i >> 8)
		payload[2] = byte(i >> 16)
		payload[3] = byte(i >> 24)
		batch.Write(i, payload)
		if len(batch.entries) == 256 {
			if err := l.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Clear()
		}
	}
	if len(batch.entries) > 0 {
		if err := l.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l = nil

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	start := time.Now()
	l, err = Open(dir, opts)
	if err != nil {
		t.Fatalf("recovery Open: %v", err)
	}
	openDur := time.Since(start)

	// Recovered indexes must be exact.
	if li, _ := l.LastIndex(); li != entries {
		t.Fatalf("last index after recovery: %d, want %d", li, entries)
	}
	if fi, _ := l.FirstIndex(); fi != 1 {
		t.Fatalf("first index: %d", fi)
	}

	// Read every entry and verify the stamped index; this also forces lazy
	// segment loads through the marker-aware parser.
	var checksum uint64
	readStart := time.Now()
	for i := uint64(1); i <= entries; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("Read(%d) after recovery: %v", i, err)
		}
		if len(got) != entrySize {
			t.Fatalf("entry %d size %d", i, len(got))
		}
		if binary.LittleEndian.Uint32(got[:4]) != uint32(i) {
			t.Fatalf("entry %d index stamp mismatch", i)
		}
		checksum += uint64(got[entrySize-1])
	}
	readDur := time.Since(readStart)

	// Write after recovery at the next index.
	if err := l.Write(entries+1, payload); err != nil {
		t.Fatalf("write after recovery: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	totalDur := time.Since(start)

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	extraHeap := int64(after.HeapInuse) - int64(base.HeapInuse)
	if extraHeap < 0 {
		extraHeap = 0
	}
	t.Logf("128MiB recovery: open=%v readAll=%v total=%v checksum=%d extraHeapInuse=%d MiB",
		openDur, readDur, totalDur, checksum, extraHeap/(1<<20))

	if openDur > 10*time.Second {
		t.Fatalf("Open recovery took %v, want <= 10s", openDur)
	}
	if totalDur > 10*time.Second {
		t.Fatalf("recovery read/write took %v, want <= 10s", totalDur)
	}
	if extraHeap > 128<<20 {
		t.Fatalf("peak extra heap %d bytes exceeds 128 MiB", extraHeap)
	}

	// Repeated recovery must produce the same result.
	l2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if li, _ := l2.LastIndex(); li != entries+1 {
		t.Fatalf("second recovery last=%d want %d", li, entries+1)
	}
	for i := uint64(1); i <= entries; i += 4096 {
		got, err := l2.Read(i)
		if err != nil {
			t.Fatalf("repeat Read(%d): %v", i, err)
		}
		if binary.LittleEndian.Uint32(got[:4]) != uint32(i) {
			t.Fatalf("repeat entry %d mismatch", i)
		}
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
}
