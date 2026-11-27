# tsdb-block-store

A block-based time-series store written entirely in the Go standard library
(no third-party dependencies, no `cgo`). Four entry points:

```go
s, _ := tsdb.Open(tsdb.Options{Dir: dir})

s.Append(series, timestampMillis, value)          // write one sample
r, _ := s.Query(tsdb.Query{Series: series,
    Start: t0, End: t1, Resolution: 0})            // read (0 = raw)
s.Compact()                                       // materialise downsample blocks
s.ApplyRetention()                                // delete expired blocks whole
```

- **Times** are `int64` milliseconds and may be negative.
- **Values** are `float64`; the exact IEEE-754 bit pattern (NaN payloads,
  negative zero) is preserved.
- Within a series, timestamps must be strictly increasing; a sample not greater
  than the last returns `ErrOutOfOrder` with no state change.
- An in-memory head is sealed into an immutable, encoded block once it reaches
  the configured time span. Blocks are the unit of query, downsampling and
  retention.

See [DESIGN.md](DESIGN.md) for the on-disk format, the byte-exact sample
encoding, the append/query/downsample/retention semantics, the storage-layout
decision (one block per series vs a shared indexed block) and crash-safety
guarantees.

## Layout

| file | contents |
|------|----------|
| `store.go` | `Store`, `Open`, `Append`, sealing, series index |
| `encoding.go` | the fixed timestamp/value bit stream (encode + decode) |
| `bits.go` | MSB-first bit writer/reader and varint helpers |
| `query.go` | raw and downsampled queries, bucketing, source hiding |
| `compact.go` | downsample block creation and crash-safe source deletion |
| `retention.go` | tombstone-before-delete block removal |
| `block.go` | block directory writing/reading, bucket (de)serialisation |
| `wal.go` | per-series write-ahead log |
| `recovery.go` | open-time cleanup, meta validation, WAL replay |
| `types.go`, `errors.go`, `util.go`, `atomic.go` | public types, errors, helpers |

## Build, test, run

Requires Go 1.27.

```sh
go build ./...
go test ./...            # includes the byte-exact vector and interleaving tests
go test -race ./...
go run ./cmd/tsdbdemo    # end-to-end demo: append, query, compact, retain, reopen
```

Tests use a controllable fake clock (`Options.Now`) and synchronization barriers
(`Options.Hooks`) instead of sleeps to reproduce seal/write interleavings.
