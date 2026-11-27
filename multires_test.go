package tsdb

import (
	"testing"
)

// TestMultiResolutionSourceKeptUntilCovered ensures a raw source is only
// deleted once every configured resolution has a downsample block that lists
// it, so a second resolution never loses data.
func TestMultiResolutionSourceKeptUntilCovered(t *testing.T) {
	s := newTestStore(t, Options{
		HeadSpan:              29000,
		DownsampleResolutions: []int64{30000, 60000},
	})
	for i := int64(0); i < 60; i++ {
		if err := s.Append("x", i*1000, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	rawBefore := 0
	for _, b := range s.Blocks() {
		if b.Kind == kindRaw {
			rawBefore++
		}
	}
	if rawBefore < 1 {
		t.Fatalf("expected raw blocks, got %d", rawBefore)
	}

	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	// Both resolutions were built, and the raw sources are deleted only now.
	var ds30, ds60 int
	for _, b := range s.Blocks() {
		switch {
		case b.Kind == kindDownsample && b.Resolution == 30000:
			ds30++
		case b.Kind == kindDownsample && b.Resolution == 60000:
			ds60++
		}
	}
	if ds30 == 0 || ds60 == 0 {
		t.Fatalf("expected downsample blocks at 30s and 60s, got 30s=%d 60s=%d", ds30, ds60)
	}
	// Every configured resolution's query still totals the full sample count.
	for _, res := range []int64{30000, 60000} {
		q, err := s.Query(Query{Series: "x", Start: -1, End: 100000, Resolution: res})
		if err != nil {
			t.Fatal(err)
		}
		var total int64
		for _, b := range q.Buckets {
			total += b.Count
		}
		if total != 60 {
			t.Fatalf("res=%d total count = %d, want 60", res, total)
		}
	}
}
