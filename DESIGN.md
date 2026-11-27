# tsdb-block-store — Design & Operations

A small, standard-library-only, block-based time-series store. Four entry
points: `Append`, `Query`, `Compact`, `ApplyRetention`. Everything lives in one
Go package with no third-party dependencies and no `cgo`.

- [Storage layout decision](#storage-layout-decision)
- [On-disk format](#on-disk-format)
- [Sample encoding (the fixed bit stream)](#sample-encoding-the-fixed-bit-stream)
- [Append and head sealing](#append-and-head-sealing)
- [Query](#query)
- [Downsampling](#downsampling)
- [Retention](#retention)
- [Crash safety](#crash-safety)
- [Logging and metrics](#logging-and-metrics)
- [Testing](#testing)
- [Complexity and costs](#complexity-and-costs)

## Storage layout decision

**Chosen: one block per (series, time-range).** Each immutable block holds the
samples of exactly one series over a contiguous time range. A block is a
directory named by a monotonic id containing `data.bin` (the encoded series),
`meta.json`, and a `COMPLETE` marker.

The alternative — **all series share one block, with a per-series index inside
it** — was rejected. A shared block amortises directory and metadata overhead
across many series, which looks attractive when each series has few samples.
But in that regime, *sealing* is governed by the slowest-updating series: a
shared block can only be sealed once every resident series has crossed the
configured span, or else series that write sparsely get needlessly tiny
fragments. Worse, a single shared block couples all series' write paths: to
append one sample you must serialise against the whole block's writers, and a
corrupt or failed block write stalls every series in it. Queries must then scan
the whole block's index to find one series, so a point query over a rare series
still pays for the block's total size.

Concretely, with many series and few samples each, the shared design's costs are:

- **Fragmentation on seal:** blocks are sized by wall-clock range, not per
  series, so a series with one sample per hour produces one sample per block;
  the per-sample metadata (`series`, min/max T, count, source list) dominates
  the payload. Our per-series blocks have exactly the same problem but keep the
  overhead isolated to the sparse series, and a sparse series' blocks can be
  named, listed, and retained independently of the busy ones.
- **Write amplification under contention:** one append serialises against all
  other series' appends to the same block. Per-series blocks serialise only
  within their own series.
- **Query fan-out:** locating one series in a shared block costs a lookup in
  the block's index and a scan of its per-series offsets; a per-series block is
  addressed directly by name.
- **Blast radius:** a failed or corrupt shared block takes every series in it
  down; a per-series block takes only its series.

The price we pay for per-series blocks: when a store holds *many* sparse
series, there are proportionally many small directories and small files. Each
block is a directory plus three files, and each series keeps a WAL file. On a
filesystem with expensive per-file metadata (or when listing a million tiny
blocks) this is heavier than a single packed file would be. We consider this
acceptable because it keeps failure isolation, query addressing, and per-series
retention simple and correct, and because the workload that hurts most — a
huge number of barely-populated series — is one where per-series isolation is
itself valuable.

## On-disk format

```
<root>/
  .seq                     persisted block sequence (monotonic id source)
  blocks/
    00000001/               one block = one series + time range
      data.bin             encoded payload
      meta.json            block metadata
      COMPLETE              completion marker (presence == committed)
    00000002/
      ...
  wal/
    <sha256(series)>.wal    write-ahead log for a series' in-memory head
```

A block directory is written under the temporary name `.tmp-<id>`, every file
is written and fsynced, then the directory is fsynced and renamed to `<id>`.
The rename is the commit point. On open:

- directories named `.tmp-*` are removed (unfinished writes);
- directories without `COMPLETE` are removed (written but never committed);
- directories carrying a `TOMBSTONE` file are removed (an interrupted delete
  is completed);
- any surviving id advances the persisted sequence so a lost `.seq` file can
  never cause an id collision.

`meta.json`:

| field         | meaning |
|---------------|---------|
| `version`     | format version. `1` predates `sources`; `> CurrentVersion (2)` is rejected with `ErrUnsupportedVersion`. |
| `series`      | the series identifier (stored on disk only; never logged at info+). |
| `kind`        | `raw` or `downsample`. |
| `resolution`  | bucket step in ms for downsample blocks (`0` for raw). |
| `minT`, `maxT`| inclusive time range covered by the block. |
| `sampleCount` | number of underlying samples aggregated/encoded. |
| `bucketCount` | number of buckets (downsample blocks only). |
| `sources`     | ids of the raw blocks aggregated into this downsample block. |
| `dataBytes`   | size of `data.bin`, used for the compression-ratio metric. |

Version-1 metas have no `sources`; they decode with an empty source list.

## Sample encoding (the fixed bit stream)

The encoding is fixed by the specification and compared byte-for-byte, so it is
reproduced exactly:

1. **Prefix:** `uvarint(sampleCount)`, then a bit stream written MSB-first,
   zero-padded to a whole byte at the end.
2. **First sample:** 64-bit timestamp (raw two's complement), then the 64-bit
   IEEE-754 bit pattern of the value.
3. **Each later sample — timestamp** is the delta-of-delta (`dod`) of the
   timestamp `d = t - t_prev`, `dod = d - d_prev`, with `d_prev` initialised to
   `0` (so the second sample's `dod` is its own delta):
   | prefix  | payload | `dod` range (inclusive) |
   |---------|---------|-------------------------|
   | `0`     | —       | `0`                     |
   | `10`    | 7 bits  | `[-63, 64]`             |
   | `110`   | 9 bits  | `[-255, 256]`           |
   | `1110`  | 12 bits | `[-2047, 2048]`         |
   | `1111`  | 32 bits | `[-2^31, 2^31-1]`        |

   The small fields use two's-complement with the asymmetric ranges above; the
   positive upper end (`64`, `256`, `2048`) is encoded by the bit pattern a
   plain two's-complement decoder would read as the excluded lower end, and the
   decoder maps that pattern back to the positive end. A `dod` outside
   `[-2^31, 2^31-1]` makes `Append` return `ErrTimeJump`; **no bits are
   written**.
4. **Each later sample — value:** XOR the value's bit pattern with the previous
   sample's bit pattern.
   - XOR `== 0`: write a single `0` bit.
   - XOR `!= 0`: write `1`, then:
     - `0` = **reuse** the previous window if `lead >= win.lead` and
       `trail >= win.trail`; write the significant bits inside that window.
     - `1` = **new window**: write 5 bits of `lead`, 6 bits of significant-bit
       count `n` (`0` meaning `n == 64`), then `n` significant bits; record
       `(lead, trail)` as the new window.
   `lead` is the leading-zero count capped at 31; `trail` is the trailing-zero
   count; `n = 64 - lead - trail`. A zero-XOR sample does not change the window.

> The subtlety that makes the fixed vector come out byte-exact: after the
> "nonzero XOR" bit, `0` selects reuse and `1` selects a new window, so a
> new-window record begins with `11`. Both the asymmetric `dod` ranges and this
> `11` prefix are required to reproduce the specified 52-byte / 405-bit vector.

The decoder reverses every step bit-for-bit, so the NaN payload
(`0x7FF0000000000002`) and the sign of negative zero (`0x8000000000000000`)
round-trip exactly.

## Append and head sealing

`Append(series, t, v)`:

1. Reject `t <= lastT` with `ErrOutOfOrder`; **state is unchanged**.
2. If the head is non-empty, compute `dod` against the live head. If it does not
   fit in signed 32-bit, return `ErrTimeJump`; **nothing is written** (no WAL
   record, no head change).
3. Append the sample to the series' write-ahead log (fsync per the `SyncWAL`
   option) and to the in-memory head.
4. **Seal** if the head has now reached its configured span
   (`lastT - firstT >= HeadSpan`) and no seal is already running: detach the
   *whole head, including this sample*, into a snapshot, write it as one raw
   block, then (under the series lock) register the block and clear the
   snapshot. The head is left empty; the next sample starts a fresh head.

Because sealing is triggered *after* the sample enters the head, a sample that
would jump the head beyond the span is caught by the `dod` check in step 2
before it ever reaches the seal — which is exactly the specified behaviour for
the `0 → 2147483648` case (rejected, head retains only the first sample).
A one-sample head has span `0`, so it never seals by itself.

Sealing releases the series lock during the block write. Samples that arrive
meanwhile enter the new (empty) head and are also captured in the WAL. On
success the WAL is then compacted to just the new head; on write failure the
snapshot is merged back *ahead of* the samples that arrived during the seal (so
ordering is preserved), the head stays fully queryable, and the block count is
unchanged. A leftover `.tmp-*` directory from a failed seal is removed at the
start of the next seal or on reopen.

The WAL is a crashing-safe, self-describing log
(`magic, series, repeated [zigzag(t), valueBits]`), rewritten atomically (temp
file + fsync + rename) after every successful seal. On reopen, records at or
below the series' sealed raw watermark are dropped during replay, so a crash
between "block committed" and "WAL compacted" loses nothing and duplicates
nothing.

## Query

`Query{Series, Start, End, Resolution}` is a **closed** interval `[Start, End]`,
results ascending. `Resolution == 0` returns raw samples; `Resolution > 0`
returns buckets.

- **Raw queries** read raw blocks in range plus the in-memory head (and the
  in-flight seal snapshot). The head is strictly newer than, and disjoint from,
  every committed raw block, so the union needs only a sort — no deduplication
  pass can ever lose or merge a genuine sample.
- **Downsampled queries** read matching-resolution downsample blocks, and hide
  any raw block whose id appears in such a block's source list. Buckets from
  stored blocks and from on-the-fly aggregation of unhidden raw blocks plus the
  head are merged by bucket start (`min/max/sum/count/last`), so overlapping
  segments (the crash window) never count an interval twice. A resolution with
  no precomputed block is computed from raw data at query time.

## Downsampling

`Compact` materialises downsample blocks for every configured resolution across
all series. Bucket start is `floor(t / res) * res`, i.e. rounded toward
negative infinity (use `floorDiv`, not truncating division, so negative
timestamps bucket correctly: `-1 → -60000` at a 60000 step). Each bucket records
`min, max, sum, count, last`. The stale marker (`0x7FF0000000000002`) is skipped
entirely during downsampling; a bucket with no non-stale samples is not emitted.

**Crash ordering:** the downsample block is fully written, fsynced, and renamed
(committed) *before* any source raw block is deleted. Only once the source is
represented at **every** configured resolution is it deleted (tombstone written
and synced first, then removed). If a crash lands between commit and delete,
both the downsample block and its sources exist; the source-hiding rule in
`Query` makes the downsampled view count the interval once, while raw queries
(still reading raw blocks) return the full set. A raw source is never deleted
while another configured resolution still needs it.

## Retention

`ApplyRetention` deletes a block whole when `MaxT < now - retention`, with
strictly-less comparison at the boundary (a block whose `maxT` equals the
cutoff is kept). Raw and downsample blocks each use their own duration (raw is
usually shorter, downsample longer). A block straddling the cutoff is retained.
Source raw blocks deleted by retention do **not** trigger any backfill of the
downsample block; its own, longer retention is presumed to outlive them.

## Crash safety

Every destructive or publishing action is ordered rename-after-fsync or
tombstone-before-delete:

- block write: files + dir fsync'd, then rename (commit);
- delete: tombstone fsync'd, then `RemoveAll`, completed on next open if
  interrupted;
- WAL rewrite: temp file + fsync + rename;
- apply-retention and compaction both go through the same tombstone path.

On `Open`, leftover temp dirs, incomplete dirs, and tombstoned dirs are cleaned,
block metadata is validated (unknown `version > 2` → `ErrUnsupportedVersion`),
and heads are rebuilt from the WALs.

## Logging and metrics

`Options.Logf` receives `(level, format, args...)`. Lines at `info` and above
refer to blocks only by id and never include a series name. One line is emitted
per committed block:

```
block committed id=00000001 kind=raw minT=... maxT=... samples=N bytes=B ratio=R
```

`Options.Metrics` receives one `BlockMetrics` per committed block, including
`CompressionRatio = EncodedBytes / (SampleCount * 16)` — the encoded byte count
over the naive 16 bytes per sample (8 timestamp + 8 value). Sample counts for a
downsample block are the total underlying samples it aggregates, so its ratio
is the meaningful compressed-bytes-per-original-sample figure.

## Testing

`go test ./...` (Go 1.27) covers, among others:

- the fixed 52-byte / 405-bit vector, encoded and decoded byte-for-byte,
  including the NaN payload and negative-zero sign;
- the `dod` boundary: `0 → 2147483647` accepted, `0 → 2147483648` rejected with
  `ErrTimeJump` and only the first sample retained;
- `ErrOutOfOrder` leaving state unchanged, across reopen too;
- bucket starts rounding toward negative infinity, the `-1, 0, 59999, 60000`
  three-bucket example, stale-marker skipping, and marker-only buckets not
  emitted;
- seal/write interleaving with a `Hooks.AfterSnapshot` **barrier** (no sleeps):
  samples arriving during the seal land in the new head, and the union has no
  gap and no duplicate;
- injected write failure during seal: head preserved and queryable, block count
  unchanged, temp dir cleaned on the next seal;
- the compaction crash window via `Hooks.AfterDownsampleCommit`: sources remain,
  a 60s query totals 120 (not 240), the raw query returns 120;
- retention boundary: `maxT` strictly less than `now - retention` deleted,
  equal kept;
- meta version handling: v1 with empty sources, `> CurrentVersion` rejected;
- WAL replay with a crashed seal: no duplicate, no loss.

Fake clocks (`Options.Now`) and hooks replace sleeps throughout, so the
interleavings are deterministic.

## Complexity and costs

- `Append`: amortised O(1); a seal is O(samples in head) to encode and write.
- `Query` (raw): O(blocks in range) reads + O(samples) sort/scan.
- `Query` (downsample): O(matching downsample blocks) + O(unhidden raw samples).
- `Compact`: O(raw samples) once; incremental across resolutions.
- `ApplyRetention`: O(blocks) to scan, O(deleted) to unlink.

The main trade-off is the per-series-block choice described above: excellent
isolation and cheap addressing, at the cost of more (smaller) files in a
many-sparse-series deployment.
