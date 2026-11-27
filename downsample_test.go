package tsdb

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestBucketStartsRoundTowardNegativeInfinity(t *testing.T) {
	// Timestamps -1, 0, 59999, 60000, -60001 at step 60000.
	cases := []struct{ t, want int64 }{
		{-1, -60000}, {0, 0}, {59999, 0}, {60000, 60000}, {-60001, -120000},
	}
	for _, c := range cases {
		if got := floorDiv(c.t, 60000) * 60000; got != c.want {
			t.Errorf("bucketStart(%d) = %d, want %d", c.t, got, c.want)
		}
	}
}

func TestBucketizeFixedExample(t *testing.T) {
	samples := []Sample{{-1, 1}, {0, 2}, {59999, 3}, {60000, 4}}
	b := bucketize(samples, 60000)
	if len(b) != 3 {
		t.Fatalf("got %d buckets, want 3: %+v", len(b), b)
	}
	if b[0].Start != -60000 || b[0].Count != 1 || b[0].Sum != 1 {
		t.Fatalf("bucket 0 = %+v", b[0])
	}
	if b[1].Start != 0 || b[1].Count != 2 || b[1].Sum != 5 || b[1].Min != 2 || b[1].Max != 3 || b[1].Last != 3 {
		t.Fatalf("middle bucket = %+v", b[1])
	}
	if b[2].Start != 60000 || b[2].Count != 1 || b[2].Sum != 4 {
		t.Fatalf("bucket 2 = %+v", b[2])
	}
}

func TestBucketizeSkipsStale(t *testing.T) {
	stale := math.Float64frombits(staleBitPattern)
	samples := []Sample{
		{0, stale},     // only stale in bucket 0
		{60000, 5},     // bucket 60000 has a real sample
		{61000, stale}, // stale after real sample, same bucket
		{120000, 7},    // real
	}
	b := bucketize(samples, 60000)
	// Bucket 0 had only a stale sample -> not generated.
	for _, bk := range b {
		if bk.Start == 0 {
			t.Fatalf("bucket at 0 should not exist: %+v", b)
		}
	}
	if len(b) != 2 {
		t.Fatalf("got %d buckets, want 2: %+v", len(b), b)
	}
	if b[0].Start != 60000 || b[0].Count != 1 || b[0].Sum != 5 {
		t.Fatalf("bucket 60000 = %+v", b[0])
	}
	if b[1].Start != 120000 || b[1].Count != 1 || b[1].Sum != 7 {
		t.Fatalf("bucket 120000 = %+v", b[1])
	}
}

// appendRange appends samples step ms apart from start to end inclusive.
func appendRange(t *testing.T, s *Store, series string, start, end, step int64, valFn func(t int64) float64) {
	t.Helper()
	for ts := start; ts <= end; ts += step {
		v := float64(ts)
		if valFn != nil {
			v = valFn(ts)
		}
		if err := s.Append(series, ts, v); err != nil {
			t.Fatalf("append %s at %d: %v", series, ts, err)
		}
	}
}

func TestDownsampleQueryMergesBuckets(t *testing.T) {
	s := newTestStore(t, Options{
		HeadSpan:              59000, // 60 samples per block at 1s spacing
		DownsampleResolutions: []int64{60000},
	})
	// 120 samples across two raw blocks (0..59s and 60..119s).
	appendRange(t, s, "x", 0, 119000, 1000, nil)
	if got := s.BlockCount(); got != 2 {
		t.Fatalf("raw blocks = %d, want 2", got)
	}
	if err := s.Compact(); err != nil {
		t.Fatalf("compact: %v", err)
	}
	// 60s buckets: [-1..59999] unit-second values 0..59 => bucket start 0;
	// [60000..119999] => bucket start 60000.
	q, err := s.Query(Query{Series: "x", Start: 0, End: 119000, Resolution: 60000})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Buckets) != 2 {
		t.Fatalf("got %d buckets, want 2: %+v", len(q.Buckets), q.Buckets)
	}
	if q.Buckets[0].Start != 0 || q.Buckets[0].Count != 60 {
		t.Fatalf("bucket 0 = %+v", q.Buckets[0])
	}
	if q.Buckets[1].Start != 60000 || q.Buckets[1].Count != 60 {
		t.Fatalf("bucket 1 = %+v", q.Buckets[1])
	}
}

// TestDownsampleCrashSourcesRemain reproduces the crash between committing a
// downsample block and deleting its source raw blocks: both survive, and a
// 60s-resolution query must count the interval once (120, not 240), while the
// raw-resolution query still returns all 120 raw samples.
func TestDownsampleCrashSourcesRemain(t *testing.T) {
	committed := make(chan struct{})
	proceed := make(chan struct{})
	s := newTestStore(t, Options{
		HeadSpan:              59000,
		DownsampleResolutions: []int64{60000},
		Hooks: &Hooks{
			AfterDownsampleCommit: func() {
				close(committed)
				<-proceed
			},
		},
	})
	appendRange(t, s, "x", 0, 119000, 1000, nil)
	if s.BlockCount() != 2 {
		t.Fatalf("raw blocks = %d, want 2", s.BlockCount())
	}

	done := make(chan error, 1)
	go func() { done <- s.Compact() }()

	<-committed // downsample block committed, sources still present

	// Raw sources still on disk: raw query returns 120 samples.
	qRaw, err := s.Query(Query{Series: "x", Start: -1, End: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	if len(qRaw.Samples) != 120 {
		t.Fatalf("raw query returned %d samples, want 120", len(qRaw.Samples))
	}

	// Downsampled query: the raw sources are hidden, so the 120 samples are
	// counted exactly once.
	qDS, err := s.Query(Query{Series: "x", Start: -1, End: math.MaxInt64, Resolution: 60000})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, b := range qDS.Buckets {
		total += b.Count
	}
	if total != 120 {
		t.Fatalf("60s query count total = %d, want 120 (not 240)", total)
	}

	close(proceed)
	if err := <-done; err != nil {
		t.Fatalf("Compact: %v", err)
	}
	// After deletion the raw sources are gone; raw query now returns 0 from the
	// series' raw blocks (all removed), but the downsample block remains.
	if got := s.BlockCount(); got != 1 {
		t.Fatalf("after compact BlockCount = %d, want 1 (only the downsample block)", got)
	}
	qDS, _ = s.Query(Query{Series: "x", Start: -1, End: math.MaxInt64, Resolution: 60000})
	total = 0
	for _, b := range qDS.Buckets {
		total += b.Count
	}
	if total != 120 {
		t.Fatalf("after compact 60s count total = %d, want 120", total)
	}
}

func TestRetentionBoundary(t *testing.T) {
	// Build two raw blocks: A [0,7199999], B [7200000,14399999].
	build := func(now int64) *Store {
		dir := t.TempDir()
		s, err := Open(Options{Dir: dir, HeadSpan: 7199999, RawRetention: 10800000, Now: func() int64 { return now }})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Append("x", 0, 1); err != nil {
			t.Fatal(err)
		}
		if err := s.Append("x", 7199999, 2); err != nil {
			t.Fatal(err)
		}
		if err := s.Append("x", 7200000, 3); err != nil {
			t.Fatal(err)
		}
		if err := s.Append("x", 14399999, 4); err != nil {
			t.Fatal(err)
		}
		return s
	}

	// now = 18000000 -> cutoff 7200000. A.maxT=7199999 < 7200000 -> delete A;
	// B.maxT=14399999 >= 7200000 -> keep B.
	s := build(18000000)
	if got := s.BlockCount(); got != 2 {
		t.Fatalf("pre-retention blocks = %d, want 2", got)
	}
	if err := s.ApplyRetention(); err != nil {
		t.Fatal(err)
	}
	blocks := s.Blocks()
	if len(blocks) != 1 || blocks[0].MinT != 7200000 {
		t.Fatalf("after retention blocks = %+v, want only B", blocks)
	}
	s.Close()

	// now = 17999999 -> cutoff 7199999. A.maxT=7199999 is NOT < cutoff -> keep A.
	s2 := build(17999999)
	if err := s2.ApplyRetention(); err != nil {
		t.Fatal(err)
	}
	if got := s2.BlockCount(); got != 2 {
		t.Fatalf("after retention at now=17999999 blocks = %d, want 2 (A kept)", got)
	}
	s2.Close()
}

func TestMetaVersionHandling(t *testing.T) {
	// Version 1 meta with no sources loads with an empty source list.
	dir := t.TempDir()
	mk := func(id string, version int, meta string) {
		d := filepath.Join(dir, "blocks", id)
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(d, dataFile), []byte("x"), 0o644)
		os.WriteFile(filepath.Join(d, completeMarker), []byte("ok"), 0o644)
		os.WriteFile(filepath.Join(d, metaFile), []byte(meta), 0o644)
	}
	mk("00000001", 1, `{"version":1,"series":"x","kind":"raw","minT":0,"maxT":0,"sampleCount":1}`)

	s, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open v1: %v", err)
	}
	blocks := s.Blocks()
	if len(blocks) != 1 || len(blocks[0].Sources) != 0 {
		t.Fatalf("v1 meta sources = %+v, want empty", blocks)
	}
	s.Close()

	// Version above CurrentVersion -> ErrUnsupportedVersion on open.
	dir2 := t.TempDir()
	os.MkdirAll(filepath.Join(dir2, "blocks", "00000001"), 0o755)
	os.WriteFile(filepath.Join(dir2, "blocks", "00000001", completeMarker), []byte("ok"), 0o644)
	os.WriteFile(filepath.Join(dir2, "blocks", "00000001", metaFile),
		[]byte(fmt.Sprintf(`{"version":%d,"series":"x","kind":"raw"}`, CurrentVersion+1)), 0o644)
	_, err = Open(Options{Dir: dir2})
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("got %v, want ErrUnsupportedVersion", err)
	}
}

func TestBlockEncodesFixedVector(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 200000})
	for _, smp := range fixedVector() {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	if s.BlockCount() != 1 {
		t.Fatalf("blocks = %d, want 1", s.BlockCount())
	}
	b := s.Blocks()[0]
	if b.Count != 6 {
		t.Fatalf("block count = %d, want 6", b.Count)
	}
	data, err := os.ReadFile(filepath.Join(s.blocksDir, b.ID, dataFile))
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(data); got != fixedVectorHex {
		t.Fatalf("block bytes mismatch:\n got %s\nwant %s", got, fixedVectorHex)
	}
}

func TestSealFailurePreservesHead(t *testing.T) {
	fail := true
	var mu sync.Mutex
	s := newTestStore(t, Options{
		HeadSpan: 1000,
		InjectWriteError: func() error {
			mu.Lock()
			defer mu.Unlock()
			if fail {
				return errors.New("injected write failure")
			}
			return nil
		},
	})
	if err := s.Append("x", 0, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("x", 1000, 2); err != nil {
		t.Fatal(err) // triggers a seal which fails
	}
	if got := s.BlockCount(); got != 0 {
		t.Fatalf("block count = %d after failed seal, want 0", got)
	}
	// Head content preserved and queryable.
	q, err := s.Query(Query{Series: "x", Start: -1, End: 1001})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 2 || q.Samples[0].T != 0 || q.Samples[1].T != 1000 {
		t.Fatalf("head after failed seal = %+v", q.Samples)
	}
	// A failed seal leaves a temp dir; the next seal must clean it and succeed.
	tmps, _ := filepath.Glob(filepath.Join(s.blocksDir, tempPrefix+"*"))
	if len(tmps) == 0 {
		t.Fatalf("expected a leftover temp dir after failed seal")
	}
	mu.Lock()
	fail = false
	mu.Unlock()
	if err := s.Append("x", 2000, 3); err != nil {
		t.Fatal(err) // head now [0,1000,2000], span 2000>=1000 -> seal succeeds
	}
	tmps, _ = filepath.Glob(filepath.Join(s.blocksDir, tempPrefix+"*"))
	if len(tmps) != 0 {
		t.Fatalf("temp dirs not cleaned after successful seal: %v", tmps)
	}
	if got := s.BlockCount(); got != 1 {
		t.Fatalf("block count = %d after successful seal, want 1", got)
	}
}

func TestConcurrentAppendDuringSeal(t *testing.T) {
	snapshotTaken := make(chan struct{})
	release := make(chan struct{})
	s := newTestStore(t, Options{
		HeadSpan: 1000,
		Hooks: &Hooks{
			AfterSnapshot: func() {
				close(snapshotTaken)
				<-release
			},
		},
	})
	if err := s.Append("x", 0, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("x", 500, 2); err != nil {
		t.Fatal(err)
	}

	// This append reaches the span and seals in a goroutine that blocks after
	// taking the snapshot.
	sealDone := make(chan error, 1)
	go func() { sealDone <- s.Append("x", 1000, 3) }()
	<-snapshotTaken

	// Samples that arrive during the seal enter the new head.
	if err := s.Append("x", 1500, 4); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("x", 2000, 5); err != nil {
		t.Fatal(err)
	}

	close(release)
	if err := <-sealDone; err != nil {
		t.Fatalf("sealing append: %v", err)
	}

	blocks := s.Blocks()
	if len(blocks) != 1 || blocks[0].Count != 3 || blocks[0].MinT != 0 || blocks[0].MaxT != 1000 {
		t.Fatalf("sealed block = %+v, want 3 samples 0..1000", blocks)
	}
	q, err := s.Query(Query{Series: "x", Start: -1, End: 2001})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 5 {
		t.Fatalf("query returned %d samples, want 5 (no loss, no dup): %+v", len(q.Samples), q.Samples)
	}
	wantT := []int64{0, 500, 1000, 1500, 2000}
	wantV := []float64{1, 2, 3, 4, 5}
	for i := range wantT {
		if q.Samples[i].T != wantT[i] || q.Samples[i].V != wantV[i] {
			t.Fatalf("sample %d = %+v, want (%d,%v)", i, q.Samples[i], wantT[i], wantV[i])
		}
	}
}
