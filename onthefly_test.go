package tsdb

import (
	"testing"
)

// TestDownsampleOnTheFlyResolution checks a resolution with no precomputed
// block is aggregated from raw data at query time.
func TestDownsampleOnTheFlyResolution(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1000, DownsampleResolutions: []int64{60000}})
	for i := int64(0); i <= 30000; i += 1000 {
		if err := s.Append("x", i, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// No Compact: a 60000-resolution query has no stored block, so it computes.
	q, err := s.Query(Query{Series: "x", Start: -1, End: 40000, Resolution: 60000})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Buckets) != 1 || q.Buckets[0].Count != 31 {
		t.Fatalf("buckets = %+v, want one bucket with 31 samples", q.Buckets)
	}
}

// TestDownsampleCombinesStoredAndLive checks that a precomputed interval and a
// newer unsealed head combine without double counting.
func TestDownsampleCombinesStoredAndLive(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 60000, DownsampleResolutions: []int64{60000}})
	// Sealed block [0..60000] (61 samples), then head [61000..90000].
	for i := int64(0); i <= 60000; i += 1000 {
		if err := s.Append("x", i, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if s.BlockCount() != 1 {
		t.Fatalf("blocks = %d, want 1", s.BlockCount())
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	for i := int64(61000); i <= 90000; i += 1000 {
		if err := s.Append("x", i, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	q, err := s.Query(Query{Series: "x", Start: -1, End: 100000, Resolution: 60000})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, b := range q.Buckets {
		total += b.Count
	}
	// 61 sealed samples + 30 head samples = 91, each counted once.
	if total != 91 {
		t.Fatalf("total count = %d, want 91: %+v", total, q.Buckets)
	}
}
