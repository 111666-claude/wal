package wal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"io/ioutil"
	"os"
)

// Atomic batch framing.
//
// Every WriteBatch (and every single Write, which is a one-entry batch) is
// persisted as one self-contained frame wrapped around the exact same encoded
// entry records used by the legacy format:
//
//	frame := frameMagic(8) | frameVersion(1) | startIndex(uvarint) |
//	         count(uvarint) | payload(count encoded entries) |
//	         trailerMagic(8) | crc32IEEE(4, over header+payload)
//
// The CRC-sealed trailer is the commit point: a frame is visible to recovery
// only when its complete payload and valid trailer are present. A crash while
// a frame is on disk (partial records, torn tail, or a frame split across
// segment files) leaves an incomplete frame, which recovery removes as a
// whole. All bytes before the frame start belong to previously committed
// batches and are never touched.
//
// Frame markers are only ever placed at record boundaries. The recovery
// scanner and the segment entry loader understand both framed streams and the
// legacy plain entry streams written by older versions (and by truncate
// rewrites), so existing logs keep working.

var (
	frameMagic   = [8]byte{'W', 'A', 'L', 'F', 'R', 'M', '0', '1'}
	trailerMagic = [8]byte{'W', 'A', 'L', 'E', 'N', 'D', '0', '1'}
)

const frameVersion byte = 1

// joinedSegmentReader presents the bytes of consecutive segment files as one
// logical stream. Segment boundaries are transparent to readers; the scanner
// maps logical offsets back to segments when it needs to roll a frame back.
type joinedSegmentReader struct {
	segs []*segment
	idx  int
	f    *os.File
}

func newJoinedSegmentReader(segs []*segment) (*joinedSegmentReader, error) {
	r := &joinedSegmentReader{segs: segs}
	if len(segs) > 0 {
		f, err := os.Open(segs[0].path)
		if err != nil {
			return nil, err
		}
		r.f = f
	}
	return r, nil
}

func (r *joinedSegmentReader) Read(p []byte) (int, error) {
	for r.f != nil {
		n, err := r.f.Read(p)
		if n > 0 {
			return n, nil
		}
		if err == io.EOF {
			if cerr := r.f.Close(); cerr != nil {
				return 0, cerr
			}
			r.f = nil
			r.idx++
			if r.idx >= len(r.segs) {
				return 0, io.EOF
			}
			f, oerr := os.Open(r.segs[r.idx].path)
			if oerr != nil {
				return 0, oerr
			}
			r.f = f
			continue
		}
		if err != nil {
			return 0, err
		}
	}
	return 0, io.EOF
}

func (r *joinedSegmentReader) Close() error {
	if r.f != nil {
		err := r.f.Close()
		r.f = nil
		return err
	}
	return nil
}

// frameScanner is the forward recovery scanner over the joined segment stream.
// It counts every consumed byte (n) and, while reading the header+payload of
// a frame, feeds those bytes to the frame CRC hash.
type frameScanner struct {
	br *bufio.Reader
	n  int64
	h  hash.Hash32
}

func newFrameScanner(r io.Reader) *frameScanner {
	return &frameScanner{br: bufio.NewReaderSize(r, 64<<10)}
}

// Read implements io.Reader and io.ByteReader. Bytes are counted and, while a
// frame hash is active, hashed.
func (s *frameScanner) Read(p []byte) (int, error) {
	n, err := s.br.Read(p)
	s.n += int64(n)
	if s.h != nil && n > 0 {
		s.h.Write(p[:n])
	}
	return n, err
}

func (s *frameScanner) ReadByte() (byte, error) {
	var b [1]byte
	if _, err := io.ReadFull(s, b[:]); err != nil {
		return 0, err
	}
	return b[0], nil
}

func (s *frameScanner) readFull(buf []byte) error {
	_, err := io.ReadFull(s, buf)
	return err
}

// skipEntry consumes exactly one encoded entry in the log's format, feeding
// every consumed byte to the active frame hash.
func (s *frameScanner) skipEntry(format LogFormat) error {
	if format == JSON {
		// JSON entries are newline terminated; ReadBytes is far cheaper than
		// a byte-at-a-time loop and still accounts/hashes the line.
		line, err := s.br.ReadBytes('\n')
		s.n += int64(len(line))
		if s.h != nil && len(line) > 0 {
			s.h.Write(line)
		}
		if err != nil {
			return err // torn line / EOF without newline
		}
		return nil
	}
	size, err := binary.ReadUvarint(s)
	if err != nil {
		return err
	}
	_, err = io.CopyN(io.Discard, s, int64(size))
	return err
}

// recoverAtomicBatches scans the whole log and removes any incomplete tail
// batch frame. It returns ErrCorrupt only when a non-frame record cannot be
// parsed, which indicates damage outside the atomic batch protocol (the same
// condition the legacy loader reports).
func (l *Log) recoverAtomicBatches() error {
	reader, err := newJoinedSegmentReader(l.segments)
	if err != nil {
		return err
	}
	defer reader.Close()
	sc := newFrameScanner(reader)

	expected := l.segments[0].index
	for {
		peek, perr := sc.br.Peek(len(frameMagic))
		if len(peek) == 0 {
			if perr == io.EOF {
				return nil // clean end of log
			}
			if perr != nil {
				return perr
			}
			continue
		}
		if len(peek) < len(frameMagic) {
			// A partial marker at a boundary is the torn head of an in-flight
			// frame and rolls the batch back. Anything else (a short legacy
			// record or hand-crafted garbage) is left for the strict segment
			// loader, which reports ErrCorrupt as before.
			if bytes.HasPrefix(frameMagic[:], peek) ||
				bytes.HasPrefix(trailerMagic[:], peek) {
				return l.rollbackFrame(sc.n)
			}
			if err := sc.skipEntry(l.opts.LogFormat); err != nil {
				return ErrCorrupt
			}
			expected++
			continue
		}
		switch {
		case bytes.Equal(peek, frameMagic[:]):
			frameStart := sc.n
			start, count, ferr := sc.readFrame(l.opts.LogFormat)
			if ferr != nil {
				return l.rollbackFrame(frameStart)
			}
			if start != expected {
				// A sealed frame with a discontinuous index is genuine
				// corruption rather than a crashed batch.
				return ErrCorrupt
			}
			expected += uint64(count)
		case bytes.Equal(peek, trailerMagic[:]):
			// Orphaned trailer: its frame header was removed by a front
			// truncation that rewrote the prefix as plain entries. Consume
			// the fixed trailer and keep scanning.
			var trailer [12]byte
			if err := sc.readFull(trailer[:]); err != nil {
				return l.rollbackFrame(sc.n)
			}
		default:
			// Legacy plain entry at this boundary.
			if l.opts.LogFormat == JSON {
				if err := sc.skipEntry(JSON); err != nil {
					return ErrCorrupt
				}
			} else {
				if err := sc.skipEntry(Binary); err != nil {
					return ErrCorrupt
				}
			}
			expected++
		}
	}
}

// readFrame consumes and validates one frame whose magic has already been
// peeked. It returns the frame start index and entry count. Any error means
// the frame is incomplete or sealed incorrectly and must be rolled back.
func (s *frameScanner) readFrame(format LogFormat) (uint64, int, error) {
	// The CRC covers the magic, version and index/count header fields as well
	// as the payload, so activate the hash before consuming any frame bytes.
	h := crc32.NewIEEE()
	s.h = h
	defer func() { s.h = nil }()

	var magic [8]byte
	if err := s.readFull(magic[:]); err != nil {
		return 0, 0, err
	}
	if magic != frameMagic {
		return 0, 0, errFrameMagic
	}
	ver, err := s.ReadByte()
	if err != nil {
		return 0, 0, err
	}
	if ver != frameVersion {
		return 0, 0, errFrameVersion
	}
	start, err := binary.ReadUvarint(s)
	if err != nil {
		return 0, 0, err
	}
	count64, err := binary.ReadUvarint(s)
	if err != nil {
		return 0, 0, err
	}
	if count64 == 0 || count64 > uint64(^uint(0)>>1) {
		return 0, 0, errFrameBadCount
	}
	count := int(count64)

	for i := 0; i < count; i++ {
		if err := s.skipEntry(format); err != nil {
			return 0, 0, err
		}
	}

	// The trailer (magic + CRC) is the seal and is not covered by the CRC.
	s.h = nil
	var trailer [12]byte
	if err := s.readFull(trailer[:]); err != nil {
		return 0, 0, err
	}
	if !bytes.Equal(trailer[:8], trailerMagic[:]) {
		return 0, 0, errFrameTrailer
	}
	want := binary.BigEndian.Uint32(trailer[8:])
	if h.Sum32() != want {
		return 0, 0, errFrameCRC
	}
	return start, count, nil
}

var (
	errFrameMagic    = errors.New("bad frame magic")
	errFrameVersion  = errors.New("unsupported frame version")
	errFrameBadCount = errors.New("bad frame count")
	errFrameTrailer  = errors.New("bad frame trailer")
	errFrameCRC      = errors.New("frame crc mismatch")
)

// rollbackFrame discards the incomplete batch frame that begins at logical
// stream offset abs. The anchor segment (containing the frame start) is
// truncated to the prefix before the frame; every segment after the anchor is
// removed (they were created by the failed batch). Deletions run from the
// tail backward so a crash inside recovery re-converges on the same prefix.
func (l *Log) rollbackFrame(abs int64) error {
	type segSize struct {
		idx  int
		size int64
	}
	sizes := make([]segSize, 0, len(l.segments))
	var cum int64
	for i, s := range l.segments {
		fi, err := os.Stat(s.path)
		if err != nil {
			return err
		}
		cum += fi.Size()
		sizes = append(sizes, segSize{i, cum})
	}
	anchor := -1
	var off int64
	var prev int64
	for _, ss := range sizes {
		if abs < ss.size {
			anchor = ss.idx
			off = abs - prev
			break
		}
		prev = ss.size
	}
	if anchor == -1 {
		// Frame starts exactly at end of stream: nothing to roll back.
		return nil
	}

	// Remove all segments after the anchor, tail first.
	for i := len(l.segments) - 1; i > anchor; i-- {
		if err := os.Remove(l.segments[i].path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	as := l.segments[anchor]
	if off == 0 {
		if anchor == 0 {
			// The first segment holds the aborted batch from offset zero;
			// keep the file (it is the future tail) but empty it.
			if err := truncateAndSync(as.path, 0); err != nil {
				return err
			}
			as.ebuf = nil
			as.epos = nil
			l.segments = l.segments[:1]
		} else {
			if err := os.Remove(as.path); err != nil && !os.IsNotExist(err) {
				return err
			}
			l.segments = l.segments[:anchor]
		}
	} else {
		if err := truncateAndSync(as.path, off); err != nil {
			return err
		}
		as.ebuf = nil
		as.epos = nil
		l.segments = l.segments[:anchor+1]
	}
	syncDir(l.path)
	return nil
}

func truncateAndSync(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Sync()
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// plainEntryBytes concatenates the raw encoded records of entries
// epos[lo..hi] within segment s. Marker bytes (frame headers/trailers) are
// excluded, so the result is a plain legacy entry stream that truncate
// rewrites can place into a START/END segment.
func plainEntryBytes(s *segment, lo, hi int) []byte {
	if lo < 0 {
		lo = 0
	}
	if hi >= len(s.epos) {
		hi = len(s.epos) - 1
	}
	var out []byte
	for i := lo; i <= hi; i++ {
		p := s.epos[i]
		out = append(out, s.ebuf[p.pos:p.end]...)
	}
	return out
}

// writeBatch persists b as one atomic frame. The caller holds l.mu. All index
// validation happens before any on-disk or in-memory mutation, so an
// out-of-order batch leaves the log untouched.
func (l *Log) writeBatch(b *Batch) error {
	n := len(b.entries)
	if n == 0 {
		return nil
	}
	// Check that all indexes in the batch are sane and contiguous with the
	// current last index.
	for i := 0; i < n; i++ {
		if b.entries[i].index != l.lastIndex+uint64(i+1) {
			return ErrOutOfOrder
		}
	}
	// Load the tail segment and cycle it if it has already passed the target
	// size. This matches the historical pre-write check.
	s := l.segments[len(l.segments)-1]
	if len(s.ebuf) > l.opts.SegmentSize {
		if err := l.cycle(); err != nil {
			return err
		}
		s = l.segments[len(l.segments)-1]
	}

	// Frame header: magic | version | start index | count.
	header := make([]byte, 0, 16)
	header = append(header, frameMagic[:]...)
	header = append(header, frameVersion)
	header = appendUvarint(header, b.entries[0].index)
	header = appendUvarint(header, uint64(n))

	frameCRC := crc32.NewIEEE()
	frameCRC.Write(header)

	// mark is the offset in s.ebuf of the first byte not yet flushed to the
	// segment file. It is reset to 0 after a mid-frame segment cycle because
	// the new segment starts with an empty ebuf.
	mark := len(s.ebuf)
	s.ebuf = append(s.ebuf, header...)

	datas := b.datas
	for i := 0; i < n; i++ {
		size := b.entries[i].size
		data := datas[:size]
		var epos bpos
		s.ebuf, epos = l.appendEntry(s.ebuf, b.entries[i].index, data)
		s.epos = append(s.epos, epos)
		// The CRC covers the exact encoded entry bytes, wherever they land.
		frameCRC.Write(s.ebuf[epos.pos:epos.end])
		if len(s.ebuf) >= l.opts.SegmentSize {
			// Segment reached capacity after a complete entry: flush the
			// accumulated chunk, then rotate. The frame continues in the new
			// segment at an entry boundary.
			if err := l.writeTailChunk(s, mark); err != nil {
				l.corrupt = true
				return err
			}
			l.lastIndex = b.entries[i].index
			if err := l.cycle(); err != nil {
				l.corrupt = true
				return err
			}
			s = l.segments[len(l.segments)-1]
			mark = 0
		}
		datas = datas[size:]
	}

	// Commit trailer: magic + CRC32 of header and all payload entries.
	var trailer [12]byte
	copy(trailer[:8], trailerMagic[:])
	binary.BigEndian.PutUint32(trailer[8:], frameCRC.Sum32())
	s.ebuf = append(s.ebuf, trailer[:]...)

	if len(s.ebuf)-mark > 0 {
		if err := l.writeTailChunk(s, mark); err != nil {
			l.corrupt = true
			return err
		}
		l.lastIndex = b.entries[n-1].index
	}
	if !l.opts.NoSync {
		if err := l.sfile.Sync(); err != nil {
			l.corrupt = true
			return err
		}
	}
	b.Clear()
	return nil
}

// writeTailChunk writes the unflushed suffix of the tail segment's in-memory
// buffer to the open tail file.
func (l *Log) writeTailChunk(s *segment, mark int) error {
	if mark < 0 || mark >= len(s.ebuf) {
		return nil
	}
	_, err := l.sfile.Write(s.ebuf[mark:])
	return err
}

// stripFrameMarkers rewrites every retained segment that contains batch frame
// markers into a plain legacy entry stream. Truncation cuts at an entry
// boundary, but a framed batch may straddle the cut segment's boundary: the
// cut rewrite can remove a frame's trailer while its header remains in the
// neighboring segment. Stripping all framing from the retained log makes the
// post-truncate state a contiguous plain entry stream with identical indexes
// and data, and keeps every later Open unambiguous. Each replacement is an
// atomic temp-file-plus-rename. The caller holds l.mu.
func (l *Log) stripFrameMarkers() error {
	for i, s := range l.segments {
		// Marker detection uses a per-file read so that truncating a large
		// log does not pin every segment's parsed entry buffers at once.
		hasMarkers, err := segmentContainsFrameMarkers(s.path)
		if err != nil {
			return err
		}
		if !hasMarkers {
			continue
		}
		if len(s.epos) == 0 {
			if err := l.loadSegmentEntries(s); err != nil {
				return err
			}
		}
		plain := plainEntryBytes(s, 0, len(s.epos)-1)
		if i == len(l.segments)-1 {
			// The tail segment owns the open append handle; close it before
			// replacing the file and reopen the replacement afterwards.
			if l.sfile != nil {
				if err := l.sfile.Close(); err != nil {
					return err
				}
				l.sfile = nil
			}
			if err := l.atomicWrite(s.path, plain); err != nil {
				return err
			}
			f, err := os.OpenFile(s.path, os.O_WRONLY, l.opts.FilePerms)
			if err != nil {
				return err
			}
			if _, err := f.Seek(0, io.SeekEnd); err != nil {
				f.Close()
				return err
			}
			l.sfile = f
			if err := l.loadSegmentEntries(s); err != nil {
				return err
			}
		} else {
			if err := l.atomicWrite(s.path, plain); err != nil {
				return err
			}
			// The on-disk file changed; drop the parsed view so the next
			// Read reloads the normalized segment.
			s.ebuf = nil
			s.epos = nil
		}
	}
	l.clearCache()
	return nil
}

// segmentContainsFrameMarkers reports whether a segment file contains any
// batch frame marker bytes. A marker-like sequence inside an entry payload
// can only cause an unnecessary (but still correct) normalization rewrite.
func segmentContainsFrameMarkers(path string) (bool, error) {
	data, err := ioutil.ReadFile(path)
	if err != nil {
		return false, err
	}
	return bytes.Contains(data, frameMagic[:]) ||
		bytes.Contains(data, trailerMagic[:]), nil
}
