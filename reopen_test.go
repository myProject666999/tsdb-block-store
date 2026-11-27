package tsdb

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// TestSealTriggerIncludesSample verifies the whole head, including the sample
// that reached the span, is sealed into one block and the head becomes empty.
func TestSealTriggerIncludesSample(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1000})
	for _, smp := range []Sample{{0, 10}, {400, 20}, {800, 30}, {1000, 40}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	// The 1000 sample makes span 1000, sealing all four samples.
	if s.BlockCount() != 1 {
		t.Fatalf("blocks = %d, want 1", s.BlockCount())
	}
	b := s.Blocks()[0]
	if b.Count != 4 || b.MinT != 0 || b.MaxT != 1000 {
		t.Fatalf("block = %+v, want 4 samples 0..1000", b)
	}
	// Next sample starts a fresh head (readable even though unsealed).
	if err := s.Append("x", 2000, 50); err != nil {
		t.Fatal(err)
	}
	q, _ := s.Query(Query{Series: "x", Start: -1, End: 2001})
	if len(q.Samples) != 5 || q.Samples[4].T != 2000 {
		t.Fatalf("query = %+v", q.Samples)
	}
}

// TestHeadAndBlocksNoDuplicateAcrossReopen checks that a head recovered from
// the WAL and raw blocks already on disk never yield duplicate samples.
func TestHeadAndBlocksNoDuplicateAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, HeadSpan: 1000, SyncWAL: true}
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	// Seal one block [0..1000], then leave [1100,1200] in the head.
	for _, smp := range []Sample{{0, 0}, {500, 1}, {1000, 2}, {1100, 3}, {1200, 4}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	if s.BlockCount() != 1 {
		t.Fatalf("blocks = %d, want 1", s.BlockCount())
	}
	s.Close()

	s2, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	q, err := s2.Query(Query{Series: "x", Start: -1, End: 2000})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 5 {
		t.Fatalf("recovered %d samples, want 5: %+v", len(q.Samples), q.Samples)
	}
	wantT := []int64{0, 500, 1000, 1100, 1200}
	for i := range wantT {
		if q.Samples[i].T != wantT[i] {
			t.Fatalf("sample %d T=%d want %d", i, q.Samples[i].T, wantT[i])
		}
	}
}

// TestOutOfOrderAcrossReopen ensures the strictly-increasing rule survives a
// reopen even when the newest samples live only in a block.
func TestOutOfOrderAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, HeadSpan: 1000}
	s, _ := Open(opts)
	for _, smp := range []Sample{{0, 0}, {500, 1}, {1000, 2}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()

	s2, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	// The block's MaxT is 1000; anything <= 1000 must be rejected.
	for _, ts := range []int64{1000, 900, 0} {
		if err := s2.Append("x", ts, 0); !errors.Is(err, ErrOutOfOrder) {
			t.Fatalf("append %d after reopen: got %v, want ErrOutOfOrder", ts, err)
		}
	}
	if err := s2.Append("x", 1001, 9); err != nil {
		t.Fatalf("append 1001: %v", err)
	}
}

// TestTombstoneCompletedOnOpen verifies a block directory carrying a tombstone
// (i.e. a crash mid-delete) is removed on the next open.
func TestTombstoneCompletedOnOpen(t *testing.T) {
	dir := t.TempDir()
	blocksDir := filepath.Join(dir, "blocks")
	os.MkdirAll(filepath.Join(blocksDir, "00000001"), 0o755)
	os.WriteFile(filepath.Join(blocksDir, "00000001", completeMarker), []byte("ok"), 0o644)
	os.WriteFile(filepath.Join(blocksDir, "00000001", tombstoneMarker), []byte("delete"), 0o644)
	os.WriteFile(filepath.Join(blocksDir, "00000001", metaFile),
		[]byte(`{"version":2,"series":"x","kind":"raw","sampleCount":1}`), 0o644)

	s, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.BlockCount() != 0 {
		t.Fatalf("block count = %d, want 0 (tombstoned dir removed)", s.BlockCount())
	}
	if _, err := os.Stat(filepath.Join(blocksDir, "00000001")); !os.IsNotExist(err) {
		t.Fatalf("tombstoned dir still present: %v", err)
	}
}

// TestStaleMarkerOnlyInRaw confirms the stale marker is preserved in raw blocks
// but excluded when downsampling, and a marker-only bucket is not emitted.
func TestStaleMarkerOnlyInRaw(t *testing.T) {
	stale := math.Float64frombits(staleBitPattern)
	s := newTestStore(t, Options{HeadSpan: 1000, DownsampleResolutions: []int64{60000}})
	// Bucket [0,60000): contains a marker at 0, a marker at 500, and a real
	// sample at 59000 (bucket 0). Bucket [60000,120000): real samples.
	for _, smp := range []Sample{{0, stale}, {500, stale}, {59000, 1}, {60000, 2}, {61000, 3}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	// Raw query keeps the stale markers (5 samples).
	q, _ := s.Query(Query{Series: "x", Start: -1, End: 70000})
	if len(q.Samples) != 5 {
		t.Fatalf("raw query = %d samples, want 5", len(q.Samples))
	}
	if math.Float64bits(q.Samples[0].V) != staleBitPattern {
		t.Fatalf("stale marker lost in raw block: %#x", math.Float64bits(q.Samples[0].V))
	}
	// Downsample: bucket 0 holds only the real sample at 59000 (count 1, sum 1);
	// the two stale samples are skipped. Bucket 60000 holds the two real ones.
	qb, _ := s.Query(Query{Series: "x", Start: -1, End: 70000, Resolution: 60000})
	if len(qb.Buckets) != 2 {
		t.Fatalf("got %d buckets, want 2: %+v", len(qb.Buckets), qb.Buckets)
	}
	if qb.Buckets[0].Start != 0 || qb.Buckets[0].Count != 1 || qb.Buckets[0].Sum != 1 {
		t.Fatalf("bucket 0 = %+v, want count 1 sum 1 (stale skipped)", qb.Buckets[0])
	}
	if qb.Buckets[1].Start != 60000 || qb.Buckets[1].Count != 2 || qb.Buckets[1].Sum != 5 {
		t.Fatalf("bucket 60000 = %+v", qb.Buckets[1])
	}
}

// TestStaleOnlyBucketNotEmitted checks that a bucket whose samples are all the
// stale marker is not emitted at all.
func TestStaleOnlyBucketNotEmitted(t *testing.T) {
	stale := math.Float64frombits(staleBitPattern)
	s := newTestStore(t, Options{HeadSpan: 60000})
	// Only stale samples in [0,60000). Span 60000 at the second sample seals them.
	for _, smp := range []Sample{{0, stale}, {60000, stale}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	qb, err := s.Query(Query{Series: "x", Start: -1, End: 120000, Resolution: 60000})
	if err != nil {
		t.Fatal(err)
	}
	if len(qb.Buckets) != 0 {
		t.Fatalf("marker-only buckets emitted: %+v", qb.Buckets)
	}
}
