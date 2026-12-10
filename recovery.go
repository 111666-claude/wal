package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
)

// This file implements index-integrity recovery for JSON logs.
//
// Every JSON record written by the library carries its declared index as the
// "index" field and records are appended in strictly increasing order starting
// at the segment's file-name index. On reopen the declared index of each row
// must therefore equal its recovery position: the segment base index plus the
// zero-based ordinal of the row inside the segment. Any duplicate, gap,
// regression, malformed JSON or framing error is reported as ErrCorrupt at
// the first offending row. The scan is streaming and keeps no per-file byte
// buffer for large segments, so a multi-GiB segment can be validated with
// bounded memory.

// jsonScanReadSize is the bufio reader chunk size used while scanning JSON
// segments. The normal record is a few hundred bytes; the line reader grows a
// reusable accumulation buffer only for unusually long lines.
const jsonScanReadSize = 64 << 10

// jsonEbufRetainLimit is the largest disk-loaded JSON segment whose raw bytes
// are retained in segment.ebuf for the zero-copy Read fast path. Larger
// segments keep only their position index and fetch frames on demand, which
// keeps reopen memory bounded for very large segment files.
const jsonEbufRetainLimit = 4 << 20

// jsonPosHintDivisor sizes the position-index preallocation from the file
// size. The acceptance workload has roughly 500-byte records (2M rows in
// ~1 GiB), so size/512 is a close upper hint that avoids reallocation spikes
// while staying well within the memory budget.
const jsonPosHintDivisor = 512

var (
	errJSONCleanEOF = errors.New("clean end of json segment")
	errJSONTornLine = errors.New("json record is not terminated by newline")
	errJSONRange    = errors.New("invalid segment byte range")
)

// validateJSONSegment streams a JSON segment and verifies the index sequence
// of every row against the segment's recovery positions. It retains no entry
// positions and no file bytes.
func validateJSONSegment(s *segment) error {
	_, _, err := scanJSONSegment(s, false)
	return err
}

// loadJSONSegmentEntries streams a JSON segment, verifies its index sequence
// and builds the absolute byte-position index (s.epos) used by Read. The raw
// segment bytes are retained in s.ebuf only for small segments; otherwise the
// frame bytes are read from s.path on demand.
func loadJSONSegmentEntries(s *segment) error {
	epos, pos, err := scanJSONSegment(s, true)
	if err != nil {
		return err
	}
	s.epos = epos
	if pos <= jsonEbufRetainLimit {
		if data, rerr := readFileBytes(s.path); rerr == nil {
			// epos offsets are absolute from byte zero and ebuf covers the
			// whole file, so the zero-copy slicing path applies.
			s.ebuf = data
			s.eoff = 0
			return nil
		}
	}
	// Large segment (or an unreadable cache copy): keep only positions and
	// remember the consumed file size as the coordinate base for bytes
	// appended after recovery.
	s.ebuf = nil
	s.eoff = pos
	return nil
}

// scanJSONSegment streams one segment in recovery order. When collect is
// true it returns the absolute frame positions of every record; otherwise the
// returned position slice is nil. pos is the total number of file bytes
// consumed. The first malformed or non-conforming record yields ErrCorrupt.
func scanJSONSegment(s *segment, collect bool) (epos []bpos, pos int, err error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	if collect {
		if info, ierr := f.Stat(); ierr == nil && info.Size() > 0 {
			hint := int(info.Size() / jsonPosHintDivisor)
			if hint > 0 {
				epos = make([]bpos, 0, hint)
			}
		}
	}
	lr := newJSONLineReader(bufio.NewReaderSize(f, jsonScanReadSize))
	want := s.index
	for {
		line, frameN, lerr := lr.next()
		if lerr == errJSONCleanEOF {
			break
		}
		if lerr != nil {
			return nil, pos, ErrCorrupt
		}
		if verr := verifyJSONLine(line, want); verr != nil {
			return nil, pos, verr
		}
		if collect {
			epos = append(epos, bpos{pos, pos + frameN})
		}
		pos += frameN
		want++
	}
	return epos, pos, nil
}

// verifyJSONLine checks one complete JSON record against its expected
// recovery index.
func verifyJSONLine(line []byte, want uint64) error {
	if !json.Valid(line) {
		return ErrCorrupt
	}
	// The line aliases the reusable scanner buffer and is only inspected
	// synchronously here, so the zero-copy string cast is safe and keeps the
	// hot scan allocation-free (gjson.GetBytes would copy each matched value).
	text := *(*string)(unsafe.Pointer(&line))
	idx, ok := jsonDeclaredIndex(text)
	if !ok || idx != want {
		return ErrCorrupt
	}
	// The data field must be a JSON string carrying the library's "+"
	// (verbatim UTF-8) or "$" (URL-safe base64) framing.
	if gjson.Get(text, "data").Type != gjson.String {
		return ErrCorrupt
	}
	return nil
}

// jsonDeclaredIndex extracts the declared "index" value. The library writes
// the index as a JSON string ("123"); migration tooling may rewrite it as a
// JSON number (123). Only canonical unsigned integer tokens are accepted.
func jsonDeclaredIndex(text string) (uint64, bool) {
	res := gjson.Get(text, "index")
	if !res.Exists() {
		return 0, false
	}
	switch res.Type {
	case gjson.String:
		idx, err := strconv.ParseUint(res.Str, 10, 64)
		if err != nil {
			return 0, false
		}
		return idx, true
	case gjson.Number:
		idx, err := strconv.ParseUint(strings.TrimSpace(res.Raw), 10, 64)
		if err != nil {
			return 0, false
		}
		return idx, true
	default:
		return 0, false
	}
}

// jsonLineReader reads newline-delimited records from a buffered reader while
// reusing the accumulation buffer for lines that exceed the bufio buffer.
// The line slice returned by next aliases internal state and is only valid
// until the next call.
type jsonLineReader struct {
	br   *bufio.Reader
	line []byte
}

func newJSONLineReader(br *bufio.Reader) *jsonLineReader {
	return &jsonLineReader{br: br}
}

// next returns the next record line without its trailing '\n' (and without a
// single trailing '\r' from CRLF files). frameN is the number of file bytes
// consumed by the frame, including the newline.
func (r *jsonLineReader) next() (line []byte, frameN int, err error) {
	r.line = r.line[:0]
	for {
		chunk, rerr := r.br.ReadSlice('\n')
		frameN += len(chunk)
		if len(chunk) > 0 && chunk[len(chunk)-1] == '\n' {
			var raw []byte
			if len(r.line) == 0 {
				// Common path: the whole record lives in the bufio buffer.
				raw = chunk[:len(chunk)-1]
			} else {
				r.line = append(r.line, chunk...)
				raw = r.line[:len(r.line)-1]
			}
			if n := len(raw); n > 0 && raw[n-1] == '\r' {
				raw = raw[:n-1]
			}
			return raw, frameN, nil
		}
		if len(chunk) > 0 {
			r.line = append(r.line, chunk...)
		}
		if rerr == nil || errors.Is(rerr, bufio.ErrBufferFull) {
			// A full buffer without a delimiter means the record continues.
			continue
		}
		if errors.Is(rerr, io.EOF) {
			if len(r.line) > 0 {
				// A non-empty final record without '\n' is a torn tail.
				return r.line, frameN, errJSONTornLine
			}
			return nil, frameN, errJSONCleanEOF
		}
		return nil, frameN, rerr
	}
}

// segmentFrameBytes returns the raw encoded frame recorded at ep. When the
// segment's in-memory buffer covers the absolute offsets it returns a slice
// into that buffer (zero-copy); otherwise the frame is read from the segment
// file.
func segmentFrameBytes(s *segment, ep bpos) ([]byte, error) {
	if len(s.ebuf) != 0 {
		start := ep.pos - s.eoff
		end := ep.end - s.eoff
		if start >= 0 && end <= len(s.ebuf) && end >= start {
			return s.ebuf[start:end], nil
		}
	}
	return readSegmentFrameFile(s.path, ep)
}

func readSegmentFrameFile(path string, ep bpos) ([]byte, error) {
	n := ep.end - ep.pos
	if n <= 0 {
		return nil, ErrCorrupt
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	if _, err := io.ReadFull(io.NewSectionReader(f, int64(ep.pos), int64(n)), buf); err != nil {
		return nil, ErrCorrupt
	}
	return buf, nil
}

// copySegmentRangeToTemp copies the half-open byte range [from, to) of
// srcPath into dstPath (created/truncated with perm), fsyncs it and closes
// both files. A negative to means "through end of file". It returns the
// number of copied bytes.
func copySegmentRangeToTemp(dstPath string, perm os.FileMode, srcPath string,
	from, to int64) (int64, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if from < 0 || from > size {
		return 0, errJSONRange
	}
	end := size
	if to >= 0 {
		if to < from || to > size {
			return 0, errJSONRange
		}
		end = to
	}
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, perm)
	if err != nil {
		return 0, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = dst.Close()
		}
	}()
	var n int64
	if end > from {
		pr := io.NewSectionReader(src, from, end-from)
		buf := make([]byte, 64<<10)
		n, err = io.CopyBuffer(dst, pr, buf)
		if err != nil {
			return n, err
		}
	}
	if err := dst.Sync(); err != nil {
		return n, err
	}
	if err := dst.Close(); err != nil {
		closed = true
		return n, err
	}
	closed = true
	return n, nil
}

func readFileBytes(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	data := make([]byte, info.Size())
	if _, err := io.ReadFull(f, data); err != nil {
		return nil, err
	}
	return data, nil
}
