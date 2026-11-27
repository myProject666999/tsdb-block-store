package tsdb

import (
	"fmt"
	"math"
	"sort"
)

const mathMaxInt64 = math.MaxInt64

// Query returns the samples (Resolution == 0) or downsampled buckets
// (Resolution > 0) for one series over the closed interval [Start, End].
//
// Raw queries read raw blocks only, plus the in-memory head. The head holds
// strictly newer samples than any committed raw block, and all blocks and the
// head are disjoint in time, so a raw result is the concatenation of the
// series' raw blocks and head, sorted ascending, with no duplicates.
//
// Downsampled queries read downsampled blocks. A raw block whose id appears in
// a committed downsample block's source list is hidden from such queries, so a
// crash that leaves both a downsample block and its sources on disk cannot make
// the same interval count twice. A requested resolution with no matching
// precomputed block is computed on the fly from raw data.
func (s *Store) Query(q Query) (QueryResult, error) {
	if q.Resolution < 0 {
		return QueryResult{}, fmt.Errorf("%w: negative resolution", ErrInvalidArgument)
	}
	if q.Start > q.End {
		return QueryResult{}, nil
	}
	st := s.lookupSeries(q.Series)
	if st == nil {
		return QueryResult{Series: q.Series, Resolution: q.Resolution}, nil
	}
	if q.Resolution == 0 {
		return s.queryRaw(st, q)
	}
	return s.queryDownsampled(st, q)
}

// queryRaw gathers raw samples from the series' raw blocks and its head.
func (s *Store) queryRaw(st *seriesState, q Query) (QueryResult, error) {
	st.mu.Lock()
	blocks := rawBlocksInRange(st.blocks, q.Start, q.End)
	head := append([]Sample(nil), st.head...)
	snap := append([]Sample(nil), st.snap...)
	st.mu.Unlock()

	var samples []Sample
	for _, m := range blocks {
		bs, err := s.readRawBlockSamples(m)
		if err != nil {
			return QueryResult{}, err
		}
		samples = appendFiltered(samples, bs, q.Start, q.End)
	}
	// The snapshot is older than the head and newer than any committed block.
	samples = appendFiltered(samples, snap, q.Start, q.End)
	samples = appendFiltered(samples, head, q.Start, q.End)
	sort.Slice(samples, func(i, j int) bool { return samples[i].T < samples[j].T })
	return QueryResult{Series: q.Series, Resolution: 0, Samples: samples}, nil
}

// queryDownsampled aggregates into buckets of width q.Resolution. The windows
// returned are those whose [start, start+resolution) overlaps [q.Start,q.End],
// and each bucket's aggregate covers the whole window (stored and on-the-fly
// buckets therefore agree). Segments that must not double-count are kept
// separate and merged by bucket start: precomputed downsample blocks contribute
// their stored buckets; raw blocks not hidden as a source, plus the head, are
// bucketed on the fly. Buckets from segments with the same start are combined
// by min/max/sum/count/last, in chronological order so Last is the newest.
func (s *Store) queryDownsampled(st *seriesState, q Query) (QueryResult, error) {
	res := q.Resolution
	firstBucket := floorDiv(q.Start, res) * res
	lastBucket := floorDiv(q.End, res) * res
	liveLo := firstBucket
	liveHi := satAdd(lastBucket, res-1)

	st.mu.Lock()
	dsBlocks := downsampleBlocksForResolution(st.blocks, res)
	hidden := make(map[string]bool)
	for _, m := range dsBlocks {
		for _, id := range m.Sources {
			hidden[id] = true
		}
	}
	rawBlocks := rawBlocksInRange(st.blocks, liveLo, liveHi)
	head := append([]Sample(nil), st.head...)
	snap := append([]Sample(nil), st.snap...)
	st.mu.Unlock()

	// Segment 1 (oldest): stored buckets from matching downsample blocks whose
	// window lies in [firstBucket, lastBucket].
	var stored []Bucket
	for _, m := range dsBlocks {
		bs, err := s.readDownsampleBuckets(m)
		if err != nil {
			return QueryResult{}, err
		}
		for _, b := range bs {
			if b.Start < firstBucket || b.Start > lastBucket {
				continue
			}
			stored = append(stored, b)
		}
	}

	// Segment 2 (newer): raw blocks not represented by a downsample block at
	// res, then the snapshot, then the head, bucketed over the full windows.
	var rawOnly []Sample
	for _, m := range rawBlocks {
		if hidden[m.id] {
			continue
		}
		bs, err := s.readRawBlockSamples(m)
		if err != nil {
			return QueryResult{}, err
		}
		rawOnly = appendFiltered(rawOnly, bs, liveLo, liveHi)
	}
	rawOnly = appendFiltered(rawOnly, snap, liveLo, liveHi)
	rawOnly = appendFiltered(rawOnly, head, liveLo, liveHi)
	sort.Slice(rawOnly, func(i, j int) bool { return rawOnly[i].T < rawOnly[j].T })

	// Chronological order: stored first (older), then on-the-fly (newer), so
	// mergeBuckets' Last assignment yields the newest value per window.
	buckets := append([]Bucket(nil), stored...)
	buckets = append(buckets, bucketize(rawOnly, res)...)
	buckets = mergeBuckets(buckets, res)
	return QueryResult{Series: q.Series, Resolution: res, Buckets: buckets}, nil
}

// satAdd returns a+b, saturating at math.MaxInt64 on overflow.
func satAdd(a, b int64) int64 {
	if b > 0 && a > mathMaxInt64-b {
		return mathMaxInt64
	}
	return a + b
}

// mergeBuckets sorts buckets by start and combines buckets that share a start
// (from distinct non-overlapping segments) into a single aggregate.
func mergeBuckets(buckets []Bucket, res int64) []Bucket {
	sort.SliceStable(buckets, func(i, j int) bool { return buckets[i].Start < buckets[j].Start })
	out := buckets[:0]
	for _, b := range buckets {
		if len(out) == 0 || out[len(out)-1].Start != b.Start {
			out = append(out, b)
			continue
		}
		m := &out[len(out)-1]
		if b.Min < m.Min {
			m.Min = b.Min
		}
		if b.Max > m.Max {
			m.Max = b.Max
		}
		m.Sum += b.Sum
		m.Count += b.Count
		m.Last = b.Last
	}
	return out
}

// rawBlocksInRange returns the raw blocks whose [MinT,MaxT] intersects
// [start,end].
func rawBlocksInRange(blocks []*blockMeta, start, end int64) []*blockMeta {
	var out []*blockMeta
	for _, m := range blocks {
		if m.Kind != kindRaw {
			continue
		}
		if m.MaxT < start || m.MinT > end {
			continue
		}
		out = append(out, m)
	}
	return out
}

// downsampleBlocksForResolution returns downsample blocks at exactly res.
func downsampleBlocksForResolution(blocks []*blockMeta, res int64) []*blockMeta {
	var out []*blockMeta
	for _, m := range blocks {
		if m.Kind == kindDownsample && m.Resolution == res {
			out = append(out, m)
		}
	}
	return out
}

// appendFiltered appends the samples of src whose T is in [start,end].
func appendFiltered(dst, src []Sample, start, end int64) []Sample {
	for _, s := range src {
		if s.T >= start && s.T <= end {
			dst = append(dst, s)
		}
	}
	return dst
}

// bucketize aggregates samples into buckets of width res. A bucket's start is
// the sample timestamp rounded down to a multiple of res (toward negative
// infinity). Stale samples are skipped entirely, and a bucket with no
// non-stale samples is not emitted. Samples must be in ascending order.
func bucketize(samples []Sample, res int64) []Bucket {
	var out []Bucket
	var cur *Bucket
	for _, s := range samples {
		if isStale(s.V) {
			continue
		}
		start := floorDiv(s.T, res) * res
		if cur == nil || cur.Start != start {
			out = append(out, Bucket{Start: start, Min: s.V, Max: s.V, Sum: s.V, Count: 1, Last: s.V})
			cur = &out[len(out)-1]
			continue
		}
		if s.V < cur.Min {
			cur.Min = s.V
		}
		if s.V > cur.Max {
			cur.Max = s.V
		}
		cur.Sum += s.V
		cur.Count++
		cur.Last = s.V
	}
	return out
}
