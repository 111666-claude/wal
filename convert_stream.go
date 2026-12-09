package wal

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/ioutil"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/tidwall/gjson"
)

// listWALSegments returns the canonical 20-digit segment files of dir,
// sorted by their starting index. Non-canonical names (state files, staging
// files, markers, junk) are ignored exactly as the Log loader ignores them.
func listWALSegments(dir string) ([]segmentFile, error) {
	fis, err := ioutil.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []segmentFile
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() || len(name) != 20 {
			continue
		}
		index, err := strconv.ParseUint(name, 10, 64)
		if err != nil || index == 0 {
			continue
		}
		out = append(out, segmentFile{
			name:  name,
			index: index,
			path:  filepath.Join(dir, name),
			size:  fi.Size(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].index < out[j].index
	})
	return out, nil
}

// checkStableSource rejects a source directory that still carries recovery
// markers or the shared TEMP file. Such a directory is mid-recovery and its
// canonical files are not the definitive record set; opening it with wal.Open
// and closing first resolves the markers.
func checkStableSource(dir string) error {
	fis, err := ioutil.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConvertSource, err)
	}
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() {
			continue
		}
		if name == "TEMP" || (len(name) > 6 && (hasSuffix(name, ".START") || hasSuffix(name, ".END"))) {
			return fmt.Errorf("%w: source %q contains recovery marker %q; open and close the log with wal.Open first",
				ErrConvertSource, dir, name)
		}
	}
	return nil
}

func hasSuffix(s, suffix string) bool {
	return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix
}

// removeStagingFiles deletes leftover per-segment staging files from a
// previous interrupted run. Staging files are always private to a conversion
// and are safe to discard; their segments are rebuilt from the source.
func removeStagingFiles(stateDir string) {
	fis, err := ioutil.ReadDir(stateDir)
	if err != nil {
		return
	}
	for _, fi := range fis {
		if fi.IsDir() {
			continue
		}
		if hasPrefix(fi.Name(), convertStagingPrefix) {
			_ = os.Remove(filepath.Join(stateDir, fi.Name()))
		}
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// removeCanonicalSegments deletes every canonical 20-digit segment file and
// leftover recovery marker in dir. Used by Force when taking over a target.
// Other files (user data, junk) are left in place.
func removeCanonicalSegments(dir string) error {
	segs, err := listWALSegments(dir)
	if err != nil {
		return err
	}
	for _, s := range segs {
		if err := os.Remove(s.path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	fis, err := ioutil.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() {
			continue
		}
		if hasSuffix(name, ".START") || hasSuffix(name, ".END") || name == "TEMP" {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// syncDir fsyncs a directory so renames and unlinks are durable. Failures are
// best-effort: the data files themselves are fsynced before publication.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

func loadConvertState(stateDir string) (*convertState, bool) {
	b, err := ioutil.ReadFile(filepath.Join(stateDir, convertStateFile))
	if err != nil {
		return nil, false
	}
	var st convertState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, false
	}
	return &st, true
}

func saveConvertState(stateDir string, st *convertState, filePerms os.FileMode) error {
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := filepath.Join(stateDir, convertStateTmp)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, filePerms)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	finalPath := filepath.Join(stateDir, convertStateFile)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return err
	}
	syncDir(stateDir)
	return nil
}

func stateMatchesSegments(st *convertState, segs []segmentFile) bool {
	// A checkpoint from an interrupted run contains only the segments that
	// were finalized so far (a prefix in practice). Every recorded segment
	// must still correspond to a source segment with the same starting
	// index; missing segments are simply converted in the resume loop.
	byName := make(map[string]segmentFile, len(segs))
	for _, s := range segs {
		byName[s.name] = s
	}
	for _, cp := range st.Segments {
		s, ok := byName[cp.Name]
		if !ok || s.index != cp.Index {
			return false
		}
	}
	return true
}

func stateTotalRecords(st *convertState) uint64 {
	var n uint64
	for _, s := range st.Segments {
		if s.Done {
			n += s.Records
		}
	}
	return n
}

func stateTotalOutputBytes(st *convertState) int64 {
	var n int64
	for _, s := range st.Segments {
		if s.Done {
			n += s.OutputSize
		}
	}
	return n
}

// convReader is a bounded buffered reader that counts consumed bytes and
// supports byte-at-a-time uvarint decoding plus bulk payload reads without
// loading a whole segment into memory.
type convReader struct {
	f   *os.File
	buf []byte
	r   int
	w   int
	n   int64 // bytes handed to the caller
}

func newConvReader(f *os.File) *convReader {
	return &convReader{f: f, buf: make([]byte, convertBufSize)}
}

func (b *convReader) fill() error {
	if b.r >= b.w {
		b.r, b.w = 0, 0
		n, err := b.f.Read(b.buf)
		b.w = n
		if n > 0 {
			return nil
		}
		if err != nil {
			return err
		}
		return io.EOF
	}
	// Compact consumed prefix.
	if b.r > 0 {
		copy(b.buf, b.buf[b.r:b.w])
		b.w -= b.r
		b.r = 0
	}
	for b.w < len(b.buf) {
		n, err := b.f.Read(b.buf[b.w:])
		b.w += n
		if n > 0 {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (b *convReader) ReadByte() (byte, error) {
	if b.r >= b.w {
		if err := b.fill(); err != nil {
			return 0, err
		}
	}
	c := b.buf[b.r]
	b.r++
	b.n++
	return c, nil
}

// Read implements io.Reader. Buffered bytes are served first; a request that
// exhausts the buffer is served directly from the file, so large payloads do
// not double-copy through the 256 KiB buffer.
func (b *convReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.r < b.w {
		n := copy(p, b.buf[b.r:b.w])
		b.r += n
		b.n += int64(n)
		return n, nil
	}
	n, err := b.f.Read(p)
	b.n += int64(n)
	return n, err
}

func (b *convReader) consumed() int64 {
	return b.n
}

func (b *convReader) readUvarint() (uint64, error) {
	var x uint64
	var shift uint
	for i := 0; i < 10; i++ {
		c, err := b.ReadByte()
		if err != nil {
			return 0, err
		}
		if c < 0x80 {
			if i == 9 && c > 1 {
				return 0, ErrCorrupt
			}
			return x | uint64(c)<<shift, nil
		}
		x |= uint64(c&0x7f) << shift
		shift += 7
	}
	return 0, ErrCorrupt
}

// srcSegReader streams the complete records of one source segment in index
// order. A clean EOF is reported as ok=false with no truncation; an incomplete
// trailing record is reported as ok=false with truncated=true and truncAt
// set to the expected index of the lost record. Hard framing errors return
// ErrCorrupt.
type srcSegReader struct {
	seg       segmentFile
	format    LogFormat
	cr        *convReader
	line      []byte
	wantIndex uint64
	truncated bool
	truncAt   uint64
}

func openSrcSeg(seg segmentFile, format LogFormat) (*srcSegReader, error) {
	f, err := os.Open(seg.path)
	if err != nil {
		return nil, err
	}
	return &srcSegReader{
		seg:       seg,
		format:    format,
		cr:        newConvReader(f),
		wantIndex: seg.index,
	}, nil
}

func (r *srcSegReader) Close() error {
	return r.cr.f.Close()
}

func (r *srcSegReader) markTruncated(index uint64) {
	r.truncated = true
	r.truncAt = index
}

func (r *srcSegReader) next(ctx context.Context) (index uint64, data []byte, ok bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, false, err
	}
	if r.format == JSON {
		return r.nextJSON()
	}
	return r.nextBinary()
}

func (r *srcSegReader) nextBinary() (uint64, []byte, bool, error) {
	size, err := r.cr.readUvarint()
	if err == io.EOF {
		// Clean segment boundary.
		return 0, nil, false, nil
	}
	if err != nil {
		// A partial or invalid length prefix at EOF is a torn tail.
		r.markTruncated(r.wantIndex)
		return 0, nil, false, nil
	}
	// The size prefix must not claim more bytes than remain in the file;
	// otherwise the payload was cut off by a crash. This check also keeps the
	// payload allocation bounded by the actual file size.
	if size > uint64(r.seg.size-r.cr.consumed()) {
		r.markTruncated(r.wantIndex)
		return 0, nil, false, nil
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r.cr, data); err != nil {
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			r.markTruncated(r.wantIndex)
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	idx := r.wantIndex
	r.wantIndex++
	return idx, data, true, nil
}

// readLine returns the next newline-delimited line without the trailing '\n'.
// The returned slice aliases the reusable internal buffer and is valid until
// the next readLine call. A final line without '\n' is returned with eof=true.
func (r *srcSegReader) readLine() (line []byte, eof bool, err error) {
	r.line = r.line[:0]
	for {
		c, err := r.cr.ReadByte()
		if err != nil {
			if err == io.EOF {
				if len(r.line) > 0 {
					return r.line, true, nil
				}
				return nil, true, nil
			}
			return nil, false, err
		}
		if c == '\n' {
			return r.line, false, nil
		}
		r.line = append(r.line, c)
	}
}

func (r *srcSegReader) nextJSON() (uint64, []byte, bool, error) {
	line, eof, err := r.readLine()
	if err != nil {
		return 0, nil, false, err
	}
	if len(line) == 0 && eof {
		return 0, nil, false, nil // clean end of segment
	}
	if !json.Valid(line) {
		if eof {
			// A partial final line is the classic torn JSON tail.
			r.markTruncated(r.wantIndex)
			return 0, nil, false, nil
		}
		return 0, nil, false, ErrCorrupt
	}
	idx, err := jsonEntryIndex(line)
	if err != nil {
		if eof {
			r.markTruncated(r.wantIndex)
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	data, err := readJSON(line)
	if err != nil {
		if eof {
			r.markTruncated(r.wantIndex)
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	if idx != r.wantIndex {
		return 0, nil, false, fmt.Errorf("%w: json segment %s has index %d, expected %d",
			ErrCorrupt, r.seg.name, idx, r.wantIndex)
	}
	r.wantIndex++
	return idx, data, true, nil
}

func jsonEntryIndex(line []byte) (uint64, error) {
	res := gjson.GetBytes(line, "index")
	if !res.Exists() {
		return 0, ErrCorrupt
	}
	if res.Type == gjson.String {
		idx, err := strconv.ParseUint(res.Str, 10, 64)
		if err != nil {
			return 0, ErrCorrupt
		}
		return idx, nil
	}
	if res.Type == gjson.Number {
		return res.Uint(), nil
	}
	return 0, ErrCorrupt
}

// convertSegment streams one source segment into a staging JSON file. It
// returns the record count, the finalized staging file size and truncation
// information.
func convertSegment(
	ctx context.Context,
	ss segmentFile,
	format LogFormat,
	stateDir string,
	filePerms os.FileMode,
	onRecord func(segRecords uint64),
) (records uint64, outSize int64, truncated bool, truncIndex uint64, err error) {
	sr, err := openSrcSeg(ss, format)
	if err != nil {
		return 0, 0, false, 0, err
	}
	defer sr.Close()

	stagingPath := filepath.Join(stateDir, convertStagingPrefix+ss.name)
	f, err := os.OpenFile(stagingPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, filePerms)
	if err != nil {
		return 0, 0, false, 0, err
	}
	bw := bufio.NewWriterSize(f, convertBufSize)
	var lineBuf []byte
	flushErr := func() error {
		if err := bw.Flush(); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		return f.Close()
	}
	for {
		idx, data, ok, nerr := sr.next(ctx)
		if nerr != nil {
			_ = f.Close()
			_ = os.Remove(stagingPath)
			return records, 0, false, 0, nerr
		}
		if !ok {
			break
		}
		lineBuf, _ = appendJSONEntry(lineBuf[:0], idx, data)
		if _, werr := bw.Write(lineBuf); werr != nil {
			_ = f.Close()
			_ = os.Remove(stagingPath)
			return records, 0, false, 0, werr
		}
		records++
		if onRecord != nil {
			onRecord(records)
		}
	}
	if err := flushErr(); err != nil {
		_ = os.Remove(stagingPath)
		return records, 0, false, 0, err
	}
	fi, err := os.Stat(stagingPath)
	if err != nil {
		return records, 0, false, 0, err
	}
	outSize = fi.Size()
	if sr.truncated {
		return records, outSize, true, sr.truncAt, nil
	}
	return records, outSize, false, 0, nil
}

// checkpointTargetValid performs the cheap-but-strict resume check for a
// finalized target segment: exact size match plus a full JSON structural scan
// with the expected record count and continuous indexes.
func checkpointTargetValid(finalPath string, cp convertSegmentState) bool {
	fi, err := os.Stat(finalPath)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != cp.OutputSize {
		return false
	}
	count, clean := scanJSONSegment(finalPath, cp.Index)
	return clean && count == cp.Records
}

// scanJSONSegment streams a JSON segment and returns the number of valid
// entries and whether the file ends cleanly (no torn/invalid tail).
func scanJSONSegment(path string, startIndex uint64) (uint64, bool) {
	sf := segmentFile{name: filepath.Base(path), index: startIndex, path: path}
	sr, err := openSrcSeg(sf, JSON)
	if err != nil {
		return 0, false
	}
	defer sr.Close()
	var count uint64
	for {
		_, _, ok, err := sr.next(context.Background())
		if err != nil {
			return count, false
		}
		if !ok {
			break
		}
		count++
	}
	return count, !sr.truncated
}

// verifySegment compares a source segment against an existing JSON target
// segment record-for-record (index and decoded payload). It reports match=true
// when every complete source record has an identical target record and neither
// side has an extra/damaged trailing record (a source torn prefix is allowed
// and reported via trunc/truncIndex).
func verifySegment(
	ctx context.Context,
	ss segmentFile,
	format LogFormat,
	dstPath string,
) (match bool, records uint64, outBytes int64, trunc bool, truncIndex uint64, err error) {
	sr, err := openSrcSeg(ss, format)
	if err != nil {
		return false, 0, 0, false, 0, err
	}
	defer sr.Close()

	dstInfo, err := os.Stat(dstPath)
	if err != nil {
		return false, 0, 0, false, 0, err
	}
	tr := segmentFile{name: ss.name, index: ss.index, path: dstPath, size: dstInfo.Size()}
	trr, err := openSrcSeg(tr, JSON)
	if err != nil {
		return false, 0, 0, false, 0, err
	}
	defer trr.Close()

	for {
		sIdx, sData, sOk, sErr := sr.next(ctx)
		if sErr != nil {
			return false, 0, 0, false, 0, sErr
		}
		tIdx, tData, tOk, tErr := trr.next(ctx)
		if tErr != nil {
			return false, records, 0, false, 0, tErr
		}
		if !sOk {
			if tOk || trr.truncated {
				return false, records, 0, false, 0, nil
			}
			if sr.truncated {
				return true, records, dstInfo.Size(), true, sr.truncAt, nil
			}
			return true, records, dstInfo.Size(), false, 0, nil
		}
		if !tOk {
			return false, records, 0, false, 0, nil
		}
		if sIdx != tIdx || !bytes.Equal(sData, tData) {
			return false, records, 0, false, 0, nil
		}
		records++
	}
}

// adoptForeignTarget verifies every source segment against a same-named
// segment in dst. Adoption succeeds only when the destination's canonical
// segment set is exactly the source set and every segment matches. On success
// the checkpoint is written so subsequent runs take the fast resume path.
func adoptForeignTarget(
	ctx context.Context,
	srcSegs []segmentFile,
	format LogFormat,
	dstAbs string,
	sourcePath string,
	filePerms os.FileMode,
) (adopted bool, truncated bool, truncIndex uint64, err error) {
	dstSegs, err := listWALSegments(dstAbs)
	if err != nil {
		return false, false, 0, err
	}
	if len(dstSegs) != len(srcSegs) {
		return false, false, 0, nil
	}
	dstByName := make(map[string]segmentFile, len(dstSegs))
	for _, s := range dstSegs {
		dstByName[s.name] = s
	}
	st := &convertState{
		Version:    convertStateVersion,
		SourcePath: sourcePath,
		Format:     format,
		CreatedAt:  time.Now(),
	}
	for _, ss := range srcSegs {
		dst, ok := dstByName[ss.name]
		if !ok || dst.index != ss.index {
			return false, false, 0, nil
		}
		match, recs, outBytes, trunc, tIdx, verr := verifySegment(ctx, ss, format, dst.path)
		if verr != nil {
			// A damaged foreign target is a conflict, not something to
			// mutate under the default policy.
			return false, false, 0, fmt.Errorf("%w: segment %s is unreadable: %v", ErrConvertTarget, ss.name, verr)
		}
		if !match {
			return false, false, 0, nil
		}
		if trunc {
			truncated = true
			if truncIndex == 0 || tIdx < truncIndex {
				truncIndex = tIdx
			}
		}
		st.upsert(convertSegmentState{
			Name: ss.name, Index: ss.index, Records: recs,
			SourceSize: ss.size, OutputSize: outBytes, Done: true,
		})
	}
	if err := saveConvertState(filepath.Join(dstAbs, convertStateDir), st, filePerms); err != nil {
		return false, false, 0, err
	}
	return true, truncated, truncIndex, nil
}

// trialBinarySegment strictly streams a segment as binary and reports whether
// at least one complete record was decoded and the stream reached a clean
// boundary or a recognizable tail truncation.
func trialBinarySegment(s segmentFile) (bool, error) {
	sr, err := openSrcSeg(s, Binary)
	if err != nil {
		return false, err
	}
	defer sr.Close()
	var n uint64
	for {
		_, _, ok, err := sr.next(context.Background())
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		n++
	}
	return n > 0, nil
}

// trialJSONSegment strictly streams a segment as JSON.
func trialJSONSegment(s segmentFile) (bool, error) {
	sr, err := openSrcSeg(s, JSON)
	if err != nil {
		return false, err
	}
	defer sr.Close()
	var n uint64
	for {
		_, _, ok, err := sr.next(context.Background())
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		n++
	}
	return n > 0, nil
}

// progressEmitter throttles user progress callbacks.
type progressEmitter struct {
	fn           func(ConvertProgress)
	segmentCount int
	totalBytes   int64
	lastEmit     time.Time
	lastSegRec   uint64
}

func newProgressEmitter(fn func(ConvertProgress), segmentCount int, totalBytes int64) *progressEmitter {
	return &progressEmitter{
		fn:           fn,
		segmentCount: segmentCount,
		totalBytes:   totalBytes,
		lastEmit:     time.Now(),
	}
}

func (e *progressEmitter) emit(p ConvertProgress, force bool) {
	if e.fn == nil {
		return
	}
	now := time.Now()
	if !force && p.SegmentRecords-e.lastSegRec < 256 && now.Sub(e.lastEmit) < 100*time.Millisecond {
		return
	}
	e.lastEmit = now
	e.lastSegRec = p.SegmentRecords
	e.fn(p)
}

func (e *progressEmitter) segmentStart(i int, ss segmentFile) {
	e.lastSegRec = 0
	e.emit(ConvertProgress{
		Segment:          i,
		SegmentCount:     e.segmentCount,
		SegmentName:      ss.name,
		SegmentIndex:     ss.index,
		TotalSourceBytes: e.totalBytes,
	}, true)
}

func (e *progressEmitter) record(i int, ss segmentFile, segRec, totalRec, committed uint64) {
	e.emit(ConvertProgress{
		Segment:          i,
		SegmentCount:     e.segmentCount,
		SegmentName:      ss.name,
		SegmentIndex:     ss.index,
		SegmentRecords:   segRec,
		Records:          totalRec,
		CommittedRecords: committed,
		TotalSourceBytes: e.totalBytes,
	}, false)
}

func (e *progressEmitter) segmentDone(i int, ss segmentFile, segRec, totalRec, committed uint64) {
	e.emit(ConvertProgress{
		Segment:          i,
		SegmentCount:     e.segmentCount,
		SegmentName:      ss.name,
		SegmentIndex:     ss.index,
		SegmentRecords:   segRec,
		Records:          totalRec,
		CommittedRecords: committed,
		TotalSourceBytes: e.totalBytes,
	}, true)
}
