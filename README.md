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

### Bounded-memory range reads

Use a `RangeReader` to sequentially scan a large, fixed index range without
loading whole segments into memory. The range and its underlying segment
files are captured at creation time, so entries appended afterwards are not
visible and data inside the range stays readable even if a concurrent
`TruncateFront` (or `TruncateBack`) removes those entries from the log. The
reader streams entries through a small reusable buffer, keeping its extra
memory bounded regardless of the range size.

```go
// Fix the scan to entries 1..1000. Appends after this point are invisible,
// and a front truncation during the scan cannot cause "not found" errors.
reader, err := log.RangeReader(1, 1000)
if err != nil {
    panic(err)
}
defer reader.Close()

for {
    index, data, err := reader.Next()
    if err == io.EOF {
        break
    }
    if err != nil {
        panic(err)
    }
    println(index, string(data))
}
```

For cancellation, use `NextContext(ctx)`; a canceled context returns its
error without consuming the entry, so the scan can resume at the same index.
An empty range (reversed bounds, or a start beyond the current last index)
returns a reader whose `Next` immediately yields `io.EOF`.



## Contact

Josh Baker [@tidwall](http://twitter.com/tidwall)

## License

`wal` source code is available under the MIT [License](/LICENSE).
