package wal

import (
	"context"
	"errors"
	"io"
	"os"
)

var (
	// ErrRangeClosed is returned from RangeReader.Next when the reader has
	// been closed.
	ErrRangeClosed = errors.New("range closed")
)

// rangeBufSize is the size of the reusable scratch buffer used while
// streaming entries off disk. It bounds the extra memory used by a
// RangeReader regardless of the total size of the scanned range.
const rangeBufSize = 256 * 1024

// maxRangeEntrySize is the largest entry that a RangeReader is willing to
// decode. Entries larger than this are treated as corruption rather than
// allocating unbounded memory.
const maxRangeEntrySize = 1<<30 - 1

// rangeSegment is an immutable snapshot of one segment file that belongs to
// a fixed range. The file handle is opened at range creation time so that
// truncation removing or renaming the file on disk does not affect ongoing
// reads (on systems where unlinked files remain readable via open handles,
// such as Linux).
type rangeSegment struct {
	index uint64 // index of the first entry in the segment
	f     *os.File
}

// RangeReader streams the entries of a fixed index range in strict index
// order, using bounded memory. The range [StartIndex, EndIndex] and the set
// of underlying segment files are captured once when the reader is created:
//
//   - Entries appended after creation are never visible, even when their
//     indexes fall within EndIndex.
//   - Entries inside the fixed range remain readable after a concurrent
//     TruncateFront or TruncateBack removes them from the log, because the
//     reader owns read-only handles on the segment files.
//   - Entries are streamed from disk through a small reusable buffer; whole
//     segments are never read into memory and no per-entry index is built.
//
// A RangeReader is safe for a single goroutine at a time, but multiple
// RangeReaders may be used concurrently with each other and with writes and
// truncations on the same Log. The reader must be closed after use.
type RangeReader struct {
	format LogFormat
	// start is the first index that may be returned, end the last (both
	// inclusive and fixed for the lifetime of the reader).
	start uint64
	end   uint64
	// next is the index that the following Next call returns.
	next uint64
	// skip is the number of leading entries in the first segment that
	// must be discarded before the first in-range entry.
	skip uint64
	segs []rangeSegment
	cur  int
	// buf is the reusable read scratch, with pending bytes in [r, w).
	buf []byte
	r   int
	w   int
	// line is reusable scratch for JSON entries, which are newline
	// delimited and may exceed buf.
	line   []byte
	closed bool
}

// RangeReader creates a reader over the inclusive range [startIndex,
// endIndex]. The range is fixed at creation time: entries appended later are
// not visible, and data within the range stays readable across concurrent
// front or back truncation, because the reader owns read-only handles on the
// segment files captured here.
//
// A range with no entries at creation time (startIndex > endIndex, or
// startIndex beyond the current last index, including an empty log opened
// with AllowEmpty) yields a reader whose Next immediately returns io.EOF.
// ErrNotFound is returned when startIndex is below the log's current first
// index, mirroring the behavior of Read on a deleted entry.
func (l *Log) RangeReader(startIndex, endIndex uint64) (*RangeReader, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.corrupt {
		return nil, ErrCorrupt
	} else if l.closed {
		return nil, ErrClosed
	}
	rr := &RangeReader{
		format: l.opts.LogFormat,
		start:  startIndex,
		end:    endIndex,
		next:   startIndex,
		buf:    make([]byte, rangeBufSize),
	}
	if startIndex > endIndex || startIndex > l.lastIndex {
		// Empty range: nothing to snapshot, Next returns io.EOF.
		return rr, nil
	}
	if startIndex < l.firstIndex {
		return nil, ErrNotFound
	}
	// Clamp the fixed range to entries that exist at creation time. This
	// both bounds the scan and guarantees that later appends are invisible.
	if rr.end > l.lastIndex {
		rr.end = l.lastIndex
	}
	firstSeg := l.findSegment(startIndex)
	lastSeg := l.findSegment(rr.end)
	if lastSeg < firstSeg {
		lastSeg = firstSeg
	}
	// Entries of the first segment preceding startIndex must be skipped.
	rr.skip = startIndex - l.segments[firstSeg].index
	// Snapshot the segments and open their handles while holding the read
	// lock. Truncation performs its renames and deletions under the write
	// lock, so a file observed here cannot vanish between the snapshot and
	// the open. Once a handle is open, later unlinks do not affect it.
	rr.segs = make([]rangeSegment, 0, lastSeg-firstSeg+1)
	for i := firstSeg; i <= lastSeg; i++ {
		s := l.segments[i]
		f, err := os.OpenFile(s.path, os.O_RDONLY, 0)
		if err != nil {
			rr.closeHandles()
			return nil, err
		}
		rr.segs = append(rr.segs, rangeSegment{
			index: s.index,
			f:     f,
		})
	}
	return rr, nil
}

// StartIndex returns the inclusive first index of the fixed range.
func (rr *RangeReader) StartIndex() uint64 {
	return rr.start
}

// EndIndex returns the inclusive last index of the fixed range.
func (rr *RangeReader) EndIndex() uint64 {
	return rr.end
}

// Next returns the index and raw data of the next entry in the range, in
// strict index order. The returned data is a fresh copy and may be retained
// or modified by the caller. io.EOF is returned once every entry of the
// fixed range has been consumed.
func (rr *RangeReader) Next() (index uint64, data []byte, err error) {
	return rr.NextContext(context.Background())
}

// NextContext is Next with cancellation support. The context is checked
// between entries and while refilling the read buffer; a canceled context
// causes the context's error to be returned without consuming an entry. A
// later call with a live context resumes the scan at the same index.
func (rr *RangeReader) NextContext(ctx context.Context) (index uint64, data []byte, err error) {
	if rr.closed {
		return 0, nil, ErrRangeClosed
	}
	if rr.next > rr.end || len(rr.segs) == 0 {
		return 0, nil, io.EOF
	}
	if err = ctx.Err(); err != nil {
		return 0, nil, err
	}
	// Advance to the segment that owns the next index. Entries are
	// contiguous and gap-free, so comparing segment start indexes is
	// sufficient.
	for rr.cur+1 < len(rr.segs) && rr.next >= rr.segs[rr.cur+1].index {
		rr.cur++
		rr.r, rr.w = 0, 0
	}
	f := rr.segs[rr.cur].f
	// Discard leading entries when the range starts mid-segment.
	for rr.skip > 0 {
		if rr.format == JSON {
			if _, err = rr.readJSONEntry(ctx, f); err != nil {
				return 0, nil, err
			}
		} else {
			if _, err = rr.readBinaryEntry(ctx, f); err != nil {
				return 0, nil, err
			}
		}
		rr.skip--
	}
	if rr.format == JSON {
		data, err = rr.readJSONEntry(ctx, f)
	} else {
		data, err = rr.readBinaryEntry(ctx, f)
	}
	if err != nil {
		return 0, nil, err
	}
	index = rr.next
	rr.next++
	return index, data, nil
}

// readByte returns the next buffered byte, refilling from f as needed.
func (rr *RangeReader) readByte(ctx context.Context, f *os.File) (byte, error) {
	if rr.r >= rr.w {
		if err := rr.fill(ctx, f); err != nil {
			return 0, err
		}
	}
	b := rr.buf[rr.r]
	rr.r++
	return b, nil
}

// fill refills the scratch buffer from f.
func (rr *RangeReader) fill(ctx context.Context, f *os.File) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := f.Read(rr.buf)
	rr.r, rr.w = 0, n
	if err == io.EOF && n > 0 {
		// A successful read alongside EOF is normal; the next refill
		// surfaces the EOF.
		return nil
	}
	return err
}

// readExact reads exactly len(dst) bytes, spanning buffer refills and
// segment-internal boundaries within the same file.
func (rr *RangeReader) readExact(ctx context.Context, f *os.File, dst []byte) error {
	for len(dst) > 0 {
		if rr.r >= rr.w {
			if err := rr.fill(ctx, f); err != nil {
				return err
			}
		}
		n := copy(dst, rr.buf[rr.r:rr.w])
		rr.r += n
		dst = dst[n:]
	}
	return nil
}

// readUvarint decodes a binary uvarint one byte at a time so it never needs
// a contiguous window of the underlying file.
func (rr *RangeReader) readUvarint(ctx context.Context, f *os.File) (uint64, error) {
	var x uint64
	var s uint
	for i := 0; i < 10; i++ {
		b, err := rr.readByte(ctx, f)
		if err != nil {
			return 0, err
		}
		if b < 0x80 {
			if i == 9 && b > 1 {
				return 0, ErrCorrupt
			}
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, ErrCorrupt
}

// readBinaryEntry streams one binary entry (data_size + data) and returns a
// fresh copy of the data payload. Reads always start at the current buffer
// position, so an entry straddling a scratch-buffer refill is assembled
// correctly.
func (rr *RangeReader) readBinaryEntry(ctx context.Context, f *os.File) ([]byte, error) {
	size, err := rr.readUvarint(ctx, f)
	if err != nil {
		if err == io.EOF {
			return nil, ErrCorrupt
		}
		return nil, err
	}
	if size == 0 {
		return []byte{}, nil
	}
	if size > maxRangeEntrySize {
		return nil, ErrCorrupt
	}
	data := make([]byte, size)
	if err := rr.readExact(ctx, f, data); err != nil {
		if err == io.EOF {
			return nil, ErrCorrupt
		}
		return nil, err
	}
	return data, nil
}

// readJSONEntry streams one newline delimited JSON entry and decodes its
// data payload through the same logic used by Read.
func (rr *RangeReader) readJSONEntry(ctx context.Context, f *os.File) ([]byte, error) {
	rr.line = rr.line[:0]
	for {
		b, err := rr.readByte(ctx, f)
		if err != nil {
			if err == io.EOF {
				return nil, ErrCorrupt
			}
			return nil, err
		}
		rr.line = append(rr.line, b)
		if b == '\n' {
			break
		}
		if len(rr.line) > maxRangeEntrySize {
			return nil, ErrCorrupt
		}
	}
	data, err := readJSON(rr.line)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// Close releases the segment handles owned by the reader. It is safe to call
// more than once.
func (rr *RangeReader) Close() error {
	if rr.closed {
		return nil
	}
	rr.closed = true
	return rr.closeHandles()
}

func (rr *RangeReader) closeHandles() error {
	var firstErr error
	for i := range rr.segs {
		if rr.segs[i].f != nil {
			if err := rr.segs[i].f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			rr.segs[i].f = nil
		}
	}
	return firstErr
}
