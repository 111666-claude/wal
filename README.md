# `wal`
[![GoDoc](https://godoc.org/github.com/tidwall/wal?status.svg)](https://godoc.org/github.com/tidwall/wal)

A simple and fast write ahead log for Go.

## Features

- High durability
- Fast operations
- Monotonic indexes
- Batch writes
- Log truncation from front or back.

## Getting Started

### Installing

To start using `wal`, install Go and run `go get`:

```sh
$ go get -u github.com/tidwall/wal
```

This will retrieve the library.

### Example

```go
// open a new log file
log, err := wal.Open("mylog", nil)

// write some entries
err = log.Write(1, []byte("first entry"))
err = log.Write(2, []byte("second entry"))
err = log.Write(3, []byte("third entry"))

// read an entry
data, err := log.Read(1)
println(string(data))  // output: first entry

// close the log
err = log.Close()
```

Batch writes:

```go

// write three entries as a batch
batch := new(wal.Batch)
batch.Write(1, []byte("first entry"))
batch.Write(2, []byte("second entry"))
batch.Write(3, []byte("third entry"))

err = log.WriteBatch(batch)
```

Truncating:

```go
// write some entries
err = log.Write(1, []byte("first entry"))
...
err = log.Write(1000, []byte("thousandth entry"))

// truncate the log from index starting 350 and ending with 950.
err = log.TruncateFront(350)
err = log.TruncateBack(950)
```

### Migrating a Binary WAL to JSON

`Convert` streams a WAL directory from one format to another without ever
opening or modifying the source. The destination is a standard JSON-format
log that can be opened with `Open(dst, &Options{LogFormat: JSON})` and used
exactly like the original.

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

// nil options means: source is Binary (the default), no progress callback.
res, err := wal.Convert(ctx, "/data/wal-binary", "/data/wal-json", nil)
if err != nil {
    panic(err)
}
println("converted", res.Records, "records in", res.Segments, "segments")

// Open the converted log as JSON and continue reading/writing.
jlog, err := wal.Open("/data/wal-json", &wal.Options{LogFormat: wal.JSON})
...
```

The conversion is **cancelable and resumable**. Each source segment is
streamed through bounded buffers (whole segments and logs are never loaded
into memory), encoded to a staging file and fsynced, then atomically renamed
to its canonical segment name. A checkpoint at
`<dst>/.wal-convert/state.json` records every committed segment. If the
process is canceled (`ctx` is canceled; the call returns the context error)
or dies mid-conversion, calling `Convert` again with the same paths resumes:
valid committed segments are skipped, while a missing, torn or mismatching
target segment is rebuilt atomically. Retrying never appends duplicate
records.

```go
opts := &wal.ConvertOptions{
    // FormatAuto recognizes Binary vs JSON from the segment contents.
    SourceFormat: wal.FormatAuto,
    Progress: func(p wal.ConvertProgress) {
        fmt.Printf("segment %d/%d %s records=%d committed=%d\n",
            p.Segment+1, p.SegmentCount, p.SegmentName,
            p.Records, p.CommittedRecords)
    },
}
res, err := wal.Convert(ctx, srcPath, dstPath, opts)
```

Deterministic semantics for edge cases:

- **Empty log** (no entries, or an empty leading segment): the destination
  is created as a valid empty JSON log with zero records and accepts writes.
- **Truncated source tail**: complete records are converted in index order;
  the incomplete trailing record is skipped and `ConvertResult.Truncated` /
  `TruncatedIndex` report it.
- **Torn target tail** (partial last line after an interrupted write): the
  resume check detects the damaged segment and rebuilds it from the source.
- **Existing target**: a checkpointed conversion is always resumed and
  repaired. A foreign target that already matches the source record-for-record
  is verified and adopted. A mismatching foreign target returns
  `ErrConvertTarget` without touching it; set `ConvertOptions.Force` to
  rebuild its canonical segments from the source (unrelated junk files are
  preserved).
- Source and destination must be different directories; converting in place
  is rejected with `ErrConvertSamePath` so the source can never be rewritten.

`DetectLogFormat(dir)` reports the format of an existing WAL directory
(`Binary` or `JSON`) using the segment framing signatures and strict
streaming trials. A convenience method `log.ConvertToJSON(dstPath, opts)`
and the error-only `wal.ConvertLog(src, dst, opts)` entry are also provided.

Performance: a 512 MiB binary log converts in about one second on a modern
disk with peak additional Go heap of a few MiB; the streaming design keeps
extra memory bounded regardless of log size.

## Contact

Josh Baker [@tidwall](http://twitter.com/tidwall)

## License

`wal` source code is available under the MIT [License](/LICENSE).
