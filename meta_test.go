package tsdb

import (
	"math"
	"strings"
	"testing"
)

func TestMetricsAndLogging(t *testing.T) {
	var metrics []BlockMetrics
	var logs []string
	s := newTestStore(t, Options{
		HeadSpan: 1000,
		Metrics:  func(m BlockMetrics) { metrics = append(metrics, m) },
		Logf: func(level, format string, args ...any) {
			if level == "info" || level == "warn" || level == "error" {
				logs = append(logs, level+": "+format)
			}
		},
	})
	for i := 0; i < 3; i++ {
		if err := s.Append("secret-series", int64(i)*500, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Third append reached span 1000 and sealed.
	if len(metrics) != 1 {
		t.Fatalf("got %d metrics, want 1", len(metrics))
	}
	m := metrics[0]
	if m.SampleCount != 3 || m.Kind != kindRaw {
		t.Fatalf("metrics = %+v", m)
	}
	if m.EncodedBytes <= 0 || m.CompressionRatio != float64(m.EncodedBytes)/(float64(m.SampleCount)*16.0) {
		t.Fatalf("compression ratio metric wrong: %+v", m)
	}
	// Info-and-above log lines must never contain the series name.
	for _, l := range logs {
		if strings.Contains(l, "secret-series") {
			t.Fatalf("info+ log leaked series name: %q", l)
		}
	}
}

func TestMetaContents(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1000, DownsampleResolutions: []int64{60000}})
	for _, smp := range []Sample{{0, 1}, {500, 2}, {1000, 3}} {
		if err := s.Append("x", smp.T, smp.V); err != nil {
			t.Fatal(err)
		}
	}
	b := s.Blocks()[0]
	if b.MinT != 0 || b.MaxT != 1000 || b.Count != 3 || b.Kind != kindRaw {
		t.Fatalf("raw block meta = %+v", b)
	}
	// Read the raw meta.json to confirm field names/values round-trip.
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	var ds BlockInfo
	for _, bi := range s.Blocks() {
		if bi.Kind == kindDownsample {
			ds = bi
		}
	}
	if ds.ID == "" {
		t.Fatal("no downsample block created")
	}
	if ds.Resolution != 60000 {
		t.Fatalf("downsample resolution = %d", ds.Resolution)
	}
	if len(ds.Sources) != 1 || ds.Sources[0] != b.ID {
		t.Fatalf("downsample sources = %v, want [%s]", ds.Sources, b.ID)
	}
}

func TestQueryClosedIntervalAndOrder(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1 << 60})
	for i := int64(0); i < 10; i++ {
		if err := s.Append("x", i*1000, float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Closed interval [2000,5000] includes both endpoints.
	q, _ := s.Query(Query{Series: "x", Start: 2000, End: 5000})
	if len(q.Samples) != 4 {
		t.Fatalf("got %d samples, want 4: %+v", len(q.Samples), q.Samples)
	}
	for i, smp := range q.Samples {
		if smp.T != int64(2000+i*1000) {
			t.Fatalf("sample %d T=%d", i, smp.T)
		}
	}
	// Start > End yields an empty result.
	q, _ = s.Query(Query{Series: "x", Start: 5000, End: 2000})
	if len(q.Samples) != 0 {
		t.Fatalf("reversed interval returned %d samples", len(q.Samples))
	}
	// Unknown series yields an empty result without error.
	q, err := s.Query(Query{Series: "nope", Start: 0, End: math.MaxInt64})
	if err != nil || len(q.Samples) != 0 {
		t.Fatalf("unknown series: %+v err=%v", q, err)
	}
}
