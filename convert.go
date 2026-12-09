package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// FormatAuto tells Convert to detect the source log format from the segment
// contents. It is only meaningful for conversion and must not be used as
// Options.LogFormat when opening a Log.
const FormatAuto LogFormat = 2

const (
	// convertBufSize bounds every reusable read/write buffer used by the
	// converter. Whole segments and whole logs are never loaded into memory.
	convertBufSize = 256 * 1024
	// convertStateDir is the private directory (inside the destination) that
	// holds the resumable conversion checkpoint. It is a directory, so the
	// Log loader ignores it when opening the converted JSON log.
	convertStateDir  = ".wal-convert"
	convertStateFile = "state.json"
	convertStateTmp  = "state.json.tmp"
	// convertStagingPrefix prefixes per-segment staging files that live in
	// the state directory. A segment is atomically renamed to its final
	// segment name only after it is fully converted and fsynced.
	convertStagingPrefix = "staging-"
	convertStateVersion  = 1
	// convertProbeBytes is the number of leading bytes used by the cheap
	// format signature check.
	convertProbeBytes = 64
)

// Sentinel errors returned by the conversion entry points. Cancellation is
// reported through the context's own error (context.Canceled or
// context.DeadlineExceeded), so errors.Is(err, context.Canceled) works.
var (
	// ErrConvertTarget is returned when the destination already contains a
	// WAL whose segments do not match the source and ConvertOptions.Force is
	// false. The destination is left untouched in that case.
	ErrConvertTarget = errors.New("wal: conversion target conflict")

	// ErrConvertSource is returned when the source directory cannot be read
	// or is not a stable WAL directory.
	ErrConvertSource = errors.New("wal: invalid conversion source")

	// ErrConvertFormat is returned when the source format cannot be
	// determined and the caller did not force SourceFormat.
	ErrConvertFormat = errors.New("wal: cannot detect source log format")

	// ErrConvertSamePath is returned when source and destination resolve to
	// the same directory. Converting in place would rewrite the source
	// segments and violate the read-only source guarantee.
	ErrConvertSamePath = errors.New("wal: source and destination are the same directory")
)

// ConvertOptions controls a Convert run.
type ConvertOptions struct {
	// Context is the cancellation signal. A nil context is treated as
	// context.Background. Cancellation is checked between records and
	// segments; a canceled run returns the context error and leaves a
	// checkpoint that a later Convert call resumes from.
	Context context.Context

	// SourceFormat forces the source format. The zero value is Binary (the
	// library default), so auto-detection must be requested explicitly with
	// FormatAuto. When SourceFormat is FormatAuto, Convert recognizes the
	// format from the segment contents (dual-format detection).
	SourceFormat LogFormat

	// Force takes ownership of a destination that contains canonical WAL
	// segments which are not a resumable conversion checkpoint of this
	// source. Mismatching or damaged segment files are atomically rebuilt
	// from the source and stale canonical segments are removed. When false
	// (the default), such a target is verified in place and adopted only if
	// every record matches; otherwise ErrConvertTarget is returned without
	// modifying anything. Checkpointed conversions are always resumed and
	// repaired regardless of Force.
	Force bool

	// Progress, when non-nil, is called throttled during conversion. The
	// callback is invoked once at the start of every segment (so callers can
	// cancel at a segment boundary) and roughly every 256 records or 100ms
	// within a segment.
	Progress func(ConvertProgress)

	// DirPerms and FilePerms are used for created directories and files.
	// Zero values fall back to DefaultOptions.
	DirPerms  os.FileMode
	FilePerms os.FileMode
}

// ConvertProgress is a point-in-time snapshot of a Convert run.
type ConvertProgress struct {
	// Segment is the zero-based index of the segment currently being
	// converted.
	Segment int
	// SegmentCount is the total number of source segments.
	SegmentCount int
	// SegmentName is the canonical 20-char segment file name.
	SegmentName string
	// SegmentIndex is the starting index encoded by the segment name.
	SegmentIndex uint64
	// SegmentRecords is the number of complete records converted in the
	// current segment so far.
	SegmentRecords uint64
	// Records is the total number of records processed in this run across
	// all segments (including records of the in-flight segment).
	Records uint64
	// CommittedRecords is the number of records belonging to segments that
	// have been fully converted, atomically renamed into place and recorded
	// in the checkpoint. These records are safely committed in the target.
	CommittedRecords uint64
	// SourceBytes is the number of source bytes consumed in this run.
	SourceBytes int64
	// TotalSourceBytes is the sum of the source segment file sizes.
	TotalSourceBytes int64
}

// ConvertResult summarizes a Convert run.
type ConvertResult struct {
	// Format is the source format that was used (detected or forced).
	Format LogFormat
	// Segments is the number of source segment files considered.
	Segments int
	// Records is the total number of complete records present in the
	// source (the number of records the target contains after success).
	Records uint64
	// SourceBytes is the total size of the source segment files.
	SourceBytes int64
	// TargetBytes is the total size of the finalized JSON segment files.
	TargetBytes int64
	// CheckpointReused is the number of segments skipped because their
	// checkpointed target was valid.
	CheckpointReused int
	// VerifiedAdopted is the number of pre-existing target segments that
	// matched the source record-for-record and were adopted.
	VerifiedAdopted int
	// Rewritten is the number of segments (re)built and atomically replaced
	// during this run.
	Rewritten int
	// Resumed reports that the run continued from an existing checkpoint.
	Resumed bool
	// AlreadyComplete reports that the destination already represented the
	// full source and nothing was rewritten.
	AlreadyComplete bool
	// Truncated reports that the source ends with an incomplete trailing
	// record (a torn tail). Only the complete prefix was converted; the
	// partial record is never synthesized.
	Truncated bool
	// TruncatedIndex is the expected index of the first incomplete trailing
	// record when Truncated is true; zero otherwise.
	TruncatedIndex uint64
}

// segmentFile is one canonical 20-digit WAL segment on disk.
type segmentFile struct {
	name  string
	index uint64
	path  string
	size  int64
}

// convertSegmentState is the durable per-segment checkpoint.
type convertSegmentState struct {
	Name       string `json:"name"`
	Index      uint64 `json:"index"`
	Records    uint64 `json:"records"`
	SourceSize int64  `json:"source_size"`
	OutputSize int64  `json:"output_size"`
	Done       bool   `json:"done"`
}

// convertState is the checkpoint document stored at
// <dst>/.wal-convert/state.json.
type convertState struct {
	Version    int                   `json:"version"`
	SourcePath string                `json:"source_path,omitempty"`
	Format     LogFormat             `json:"format"`
	CreatedAt  time.Time             `json:"created_at"`
	UpdatedAt  time.Time             `json:"updated_at"`
	Segments   []convertSegmentState `json:"segments"`
}

func (st *convertState) segment(name string) *convertSegmentState {
	for i := range st.Segments {
		if st.Segments[i].Name == name {
			return &st.Segments[i]
		}
	}
	return nil
}

func (st *convertState) upsert(seg convertSegmentState) {
	if cur := st.segment(seg.Name); cur != nil {
		*cur = seg
		return
	}
	st.Segments = append(st.Segments, seg)
}

// Convert converts the WAL directory at srcPath (binary or JSON, auto-detected
// unless ConvertOptions.SourceFormat is set) into a JSON WAL directory at
// dstPath.
//
// The source directory is opened read-only and is never modified. Each source
// segment is streamed through bounded buffers and written to a staging file
// inside the destination's private checkpoint directory; only after the whole
// segment is encoded and fsynced is it atomically renamed to its canonical
// 20-digit segment name in the destination. A checkpoint records every
// finalized segment, so a canceled or crashed run can be resumed by calling
// Convert again with the same paths: valid committed segments are skipped,
// while a missing, torn or mismatching target segment is rebuilt atomically.
// Retrying therefore never appends duplicate records.
//
// The converted directory is a standard JSON-format wal.Log: open it with
// Open(dstPath, &Options{LogFormat: JSON}) and reads/writes behave exactly
// like the original log. Segment file names and starting indexes are preserved
// from the source, so segment switching boundaries map one-to-one.
//
// Semantics for special inputs:
//
//   - Empty log (no entries, including an empty leading segment): the target
//     is created as a valid empty JSON log with zero records.
//   - Truncated source tail: complete records are converted in order and the
//     incomplete trailing record is skipped; ConvertResult.Truncated reports
//     the expected index of the lost partial record.
//   - Existing target: a checkpointed conversion is resumed and repaired. A
//     foreign target that already matches the source is verified and adopted;
//     a mismatching foreign target returns ErrConvertTarget unless Force is
//     set, in which case its canonical segments are rebuilt.
//
// Cancellation via ctx returns the context error; the checkpoint remains
// valid for a later resume.
func Convert(ctx context.Context, srcPath, dstPath string, opts *ConvertOptions) (*ConvertResult, error) {
	if opts == nil {
		opts = &ConvertOptions{}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dirPerms := opts.DirPerms
	if dirPerms == 0 {
		dirPerms = DefaultOptions.DirPerms
	}
	filePerms := opts.FilePerms
	if filePerms == 0 {
		filePerms = DefaultOptions.FilePerms
	}

	srcAbs, err := abs(srcPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConvertSource, err)
	}
	dstAbs, err := abs(dstPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConvertTarget, err)
	}
	if srcAbs == dstAbs {
		return nil, ErrConvertSamePath
	}
	if srcInfo, serr := os.Stat(srcAbs); serr == nil {
		if dstInfo, derr := os.Stat(dstAbs); derr == nil && os.SameFile(srcInfo, dstInfo) {
			return nil, ErrConvertSamePath
		}
	}

	srcSegs, err := listWALSegments(srcAbs)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConvertSource, err)
	}
	if err := checkStableSource(srcAbs); err != nil {
		return nil, err
	}

	format := opts.SourceFormat
	if format != Binary && format != JSON {
		format, err = DetectLogFormat(srcAbs)
		if err != nil {
			return nil, err
		}
	}

	var totalSourceBytes int64
	for _, s := range srcSegs {
		totalSourceBytes += s.size
	}
	res := &ConvertResult{
		Format:   format,
		Segments: len(srcSegs),
	}

	if err := os.MkdirAll(dstAbs, dirPerms); err != nil {
		return nil, err
	}
	stateDir := filepath.Join(dstAbs, convertStateDir)
	if err := os.MkdirAll(stateDir, dirPerms); err != nil {
		return nil, err
	}
	removeStagingFiles(stateDir)

	// Load the checkpoint, if any. A corrupt checkpoint is treated as absent:
	// the on-disk target segments are reconciled by verification instead.
	state, stateOK := loadConvertState(stateDir)
	haveCheckpoint := stateOK && state.Version == convertStateVersion &&
		state.SourcePath == srcAbs && stateMatchesSegments(state, srcSegs)
	if !haveCheckpoint {
		state = &convertState{
			Version:    convertStateVersion,
			SourcePath: srcAbs,
			Format:     format,
			CreatedAt:  time.Now(),
		}
	} else {
		res.Resumed = true
	}
	state.Format = format

	dstSegs, err := listWALSegments(dstAbs)
	if err != nil {
		return nil, err
	}
	haveForeignTarget := len(dstSegs) > 0 && !haveCheckpoint

	// A foreign target is verified before anything is written. Without Force
	// it is adopted only when the complete segment set matches the source.
	if haveForeignTarget && !opts.Force {
		adopted, trunc, truncIdx, aerr := adoptForeignTarget(ctx, srcSegs, format, dstAbs, srcAbs, filePerms)
		if aerr != nil {
			return nil, aerr
		}
		if adopted {
			adoptedState, _ := loadConvertState(stateDir)
			if adoptedState != nil {
				state = adoptedState
			}
			res.VerifiedAdopted = len(srcSegs)
			res.CheckpointReused = len(srcSegs)
			res.Records = stateTotalRecords(state)
			res.TargetBytes = stateTotalOutputBytes(state)
			res.SourceBytes = totalSourceBytes
			res.AlreadyComplete = true
			res.Truncated = trunc
			res.TruncatedIndex = truncIdx
			return res, nil
		}
		return nil, fmt.Errorf("%w: destination %q already contains WAL segments that do not match %q; use ConvertOptions.Force to rebuild it",
			ErrConvertTarget, dstAbs, srcAbs)
	}

	if opts.Force && haveForeignTarget {
		// Take ownership of the destination's canonical WAL files so a
		// differently laid-out old JSON log cannot leave overlapping
		// segments behind. Non-WAL junk files are preserved.
		if err := removeCanonicalSegments(dstAbs); err != nil {
			return nil, err
		}
		dstSegs = nil
		// The old checkpoint, if any, describes the removed files.
		state = &convertState{
			Version:    convertStateVersion,
			SourcePath: srcAbs,
			Format:     format,
			CreatedAt:  time.Now(),
		}
		haveCheckpoint = false
	}

	emitter := newProgressEmitter(opts.Progress, len(srcSegs), totalSourceBytes)
	var totalRecords uint64
	var committedRecords uint64
	var targetBytes int64
	var anyTruncated bool
	var truncIndex uint64

	for i, ss := range srcSegs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		emitter.segmentStart(i, ss)

		finalPath := filepath.Join(dstAbs, ss.name)
		cp := state.segment(ss.name)
		if cp != nil && cp.Done && cp.SourceSize == ss.size && checkpointTargetValid(finalPath, *cp) {
			// Fast resume path: the source segment is unchanged and the
			// finalized target segment is intact.
			res.CheckpointReused++
			totalRecords += cp.Records
			committedRecords += cp.Records
			targetBytes += cp.OutputSize
			emitter.segmentDone(i, ss, cp.Records, totalRecords, committedRecords)
			continue
		}

		// A final segment exists but failed the checkpoint check (torn tail,
		// tampering, or a crash between rename and checkpoint). Try to adopt
		// it by strict record comparison before rebuilding.
		if _, statErr := os.Stat(finalPath); statErr == nil {
			match, recs, outBytes, trunc, tIdx, verr := verifySegment(ctx, ss, format, finalPath)
			if verr == nil && match {
				segState := convertSegmentState{
					Name: ss.name, Index: ss.index, Records: recs,
					SourceSize: ss.size, OutputSize: outBytes, Done: true,
				}
				state.upsert(segState)
				if err := saveConvertState(stateDir, state, filePerms); err != nil {
					return nil, err
				}
				res.VerifiedAdopted++
				res.CheckpointReused++
				totalRecords += recs
				committedRecords += recs
				targetBytes += outBytes
				if trunc {
					anyTruncated = true
					if truncIndex == 0 || tIdx < truncIndex {
						truncIndex = tIdx
					}
				}
				emitter.segmentDone(i, ss, recs, totalRecords, committedRecords)
				continue
			}
		}

		// Rebuild the segment through a staging file and atomically publish.
		recs, outBytes, trunc, tIdx, cerr := convertSegment(ctx, ss, format, stateDir, filePerms,
			func(segRec uint64) {
				emitter.record(i, ss, segRec, totalRecords+segRec, committedRecords)
			})
		if cerr != nil {
			return nil, cerr
		}
		stagingPath := filepath.Join(stateDir, convertStagingPrefix+ss.name)
		if err := os.Rename(stagingPath, finalPath); err != nil {
			return nil, fmt.Errorf("wal: publish converted segment %s: %w", ss.name, err)
		}
		syncDir(dstAbs)

		segState := convertSegmentState{
			Name: ss.name, Index: ss.index, Records: recs,
			SourceSize: ss.size, OutputSize: outBytes, Done: true,
		}
		state.upsert(segState)
		state.UpdatedAt = time.Now()
		if err := saveConvertState(stateDir, state, filePerms); err != nil {
			return nil, err
		}

		res.Rewritten++
		totalRecords += recs
		committedRecords += recs
		targetBytes += outBytes
		if trunc {
			anyTruncated = true
			if truncIndex == 0 || tIdx < truncIndex {
				truncIndex = tIdx
			}
		}
		emitter.segmentDone(i, ss, recs, totalRecords, committedRecords)
	}

	res.Records = totalRecords
	res.TargetBytes = targetBytes
	res.SourceBytes = totalSourceBytes
	res.Truncated = anyTruncated
	res.TruncatedIndex = truncIndex
	res.AlreadyComplete = res.Rewritten == 0
	return res, nil
}

// ConvertToJSON is the context-free-options entry point: it behaves like
// Convert with ctx taken from ConvertOptions.Context (background when unset).
// It is provided as the simplest public migration entry for callers that build
// an Options value.
func ConvertToJSON(srcPath, dstPath string, opts *ConvertOptions) (*ConvertResult, error) {
	ctx := context.Background()
	if opts != nil && opts.Context != nil {
		ctx = opts.Context
	}
	return Convert(ctx, srcPath, dstPath, opts)
}

// ConvertLog is the minimal error-only conversion entry point. It converts
// srcPath to a JSON WAL at dstPath using opts (Context honored).
func ConvertLog(srcPath, dstPath string, opts *ConvertOptions) error {
	_, err := ConvertToJSON(srcPath, dstPath, opts)
	return err
}

// ConvertWAL is an explicit alias for Convert.
func ConvertWAL(ctx context.Context, srcPath, dstPath string, opts *ConvertOptions) (*ConvertResult, error) {
	return Convert(ctx, srcPath, dstPath, opts)
}

// ConvertToJSON converts the log's own directory into a JSON WAL at dstPath.
// The open Log is not modified and may remain open; conversion reads the
// segment files directly. A corrupt log is rejected; a closed log may still
// be converted because its files are stable on disk.
func (l *Log) ConvertToJSON(dstPath string, opts *ConvertOptions) (*ConvertResult, error) {
	l.mu.RLock()
	srcPath := l.path
	corrupt := l.corrupt
	l.mu.RUnlock()
	if corrupt {
		return nil, ErrCorrupt
	}
	return ConvertToJSON(srcPath, dstPath, opts)
}

// DetectLogFormat recognizes whether the WAL directory uses the Binary or
// JSON on-disk format (dual-format detection). It inspects the deterministic
// framing signatures of the segment files and, when necessary, runs strict
// streaming trials. An empty directory or a directory containing only empty
// segments reports Binary, since empty segments carry no format signature and
// both formats convert to the same empty result.
func DetectLogFormat(dir string) (LogFormat, error) {
	segs, err := listWALSegments(dir)
	if err != nil {
		return Binary, err
	}
	for _, s := range segs {
		head, n, err := readHead(s.path, convertProbeBytes)
		if err != nil && !errors.Is(err, io.EOF) {
			return Binary, err
		}
		if n == 0 {
			continue
		}
		// The library JSON writer always emits the fixed prefix
		// {"index":"<digits>","data": ...
		if bytes.HasPrefix(head, []byte(`{"index":"`)) {
			return JSON, nil
		}
		if head[0] == '{' {
			// Hand-crafted or differently-shaped JSON: validate strictly.
			if ok, err := trialJSONSegment(s); err == nil && ok {
				return JSON, nil
			}
		}
	}
	// No JSON signature found. Confirm the binary framing is coherent on the
	// first non-empty segment; an undecidable file still defaults to Binary
	// because binary is the migration source format and the converter reports
	// any real parse failure.
	for _, s := range segs {
		if s.size == 0 {
			continue
		}
		if ok, err := trialBinarySegment(s); err == nil && ok {
			return Binary, nil
		}
	}
	return Binary, nil
}

func readHead(path string, n int) ([]byte, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	b := make([]byte, n)
	nr, err := io.ReadFull(f, b)
	if err == io.ErrUnexpectedEOF {
		return b, nr, nil
	}
	return b, nr, err
}
