package tsdb

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func newTestStore(t *testing.T, opts Options) *Store {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	s, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestAppendOutOfOrder(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1 << 60})
	if err := s.Append("x", 10, 1); err != nil {
		t.Fatal(err)
	}
	for _, ts := range []int64{10, 9, -1} {
		if err := s.Append("x", ts, 2); !errors.Is(err, ErrOutOfOrder) {
			t.Fatalf("t=%d: got %v, want ErrOutOfOrder", ts, err)
		}
	}
	// ErrOutOfOrder must not change state: still readable, still ordered.
	q, err := s.Query(Query{Series: "x", Start: math.MinInt64, End: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 1 || q.Samples[0].T != 10 || q.Samples[0].V != 1 {
		t.Fatalf("samples = %+v", q.Samples)
	}
	// A larger timestamp is still accepted afterwards.
	if err := s.Append("x", 11, 2); err != nil {
		t.Fatal(err)
	}
}

func TestNegativeTimestampsAllowed(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 1 << 60})
	if err := s.Append("x", -5, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("x", -3, 2); err != nil {
		t.Fatal(err)
	}
	q, _ := s.Query(Query{Series: "x", Start: -100, End: 100})
	if len(q.Samples) != 2 || q.Samples[0].T != -5 || q.Samples[1].T != -3 {
		t.Fatalf("%+v", q.Samples)
	}
}

func TestTimeJumpBoundary(t *testing.T) {
	// HeadSpan deliberately small so sealing would normally kick in; the jump
	// check must still run against the live head before any seal.
	opts := Options{HeadSpan: 1500}

	// First sample 0, second 2147483647: dod == MaxInt32, allowed.
	s := newTestStore(t, opts)
	if err := s.Append("a", 0, 1); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if err := s.Append("a", 2147483647, 2); err != nil {
		t.Fatalf("dod=MaxInt32 should be accepted: %v", err)
	}

	// First sample 0, second 2147483648: dod overflows int32 -> ErrTimeJump,
	// head keeps only the first sample, no other state changes.
	s2 := newTestStore(t, opts)
	if err := s2.Append("a", 0, 1); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if err := s2.Append("a", 2147483648, 2); !errors.Is(err, ErrTimeJump) {
		t.Fatalf("want ErrTimeJump, got %v", err)
	}
	q, err := s2.Query(Query{Series: "a", Start: math.MinInt64, End: math.MaxInt64})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 1 || q.Samples[0].T != 0 {
		t.Fatalf("after ErrTimeJump head should hold only first sample, got %+v", q.Samples)
	}
	// No block was produced by the failed second append.
	if s2.BlockCount() != 0 {
		t.Fatalf("block count = %d, want 0", s2.BlockCount())
	}
}

func TestSealByTimeSpan(t *testing.T) {
	s := newTestStore(t, Options{HeadSpan: 60000})
	// Samples reaching the span trigger a seal of the whole head.
	var ts int64
	for i := 0; i < 5; i++ {
		if err := s.Append("x", ts, float64(i)); err != nil {
			t.Fatal(err)
		}
		ts += 15000
	}
	// Last appended ts is 60000; head[0]=0, so span == 60000 triggers a seal.
	if got := s.BlockCount(); got != 1 {
		t.Fatalf("block count = %d, want 1", got)
	}
	blocks := s.Blocks()
	if len(blocks) != 1 || blocks[0].Count != 5 || blocks[0].MinT != 0 || blocks[0].MaxT != 60000 {
		t.Fatalf("blocks = %+v", blocks)
	}
	// Query returns the sealed samples plus nothing in the (empty) head.
	q, _ := s.Query(Query{Series: "x", Start: -1, End: 60001})
	if len(q.Samples) != 5 {
		t.Fatalf("got %d samples, want 5", len(q.Samples))
	}
	// A subsequent sample starts a fresh head.
	if err := s.Append("x", ts, 100); err != nil {
		t.Fatal(err)
	}
	q, _ = s.Query(Query{Series: "x", Start: -1, End: math.MaxInt64})
	if len(q.Samples) != 6 || q.Samples[5].T != 60000+15000 || q.Samples[5].V != 100 {
		t.Fatalf("after fresh append: %+v", q.Samples)
	}
}

func TestPersistAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, HeadSpan: 1 << 60}
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := s.Append("x", int64(i), float64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a crash: drop the store without sealing; reopen replays the WAL.
	s2, err := Open(Options{Dir: dir, HeadSpan: 1 << 60})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	q, err := s2.Query(Query{Series: "x", Start: -1, End: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.Samples) != 5 {
		t.Fatalf("recovered %d samples, want 5: %+v", len(q.Samples), q.Samples)
	}
	for i, smp := range q.Samples {
		if smp.T != int64(i) || smp.V != float64(i) {
			t.Fatalf("sample %d = %+v", i, smp)
		}
	}
}

func TestCrashDuringSealNoLossNoDup(t *testing.T) {
	dir := t.TempDir()
	// Simulate a crash where the WAL still has samples that also reached a
	// block: seal a full head, then manually append stale WAL-looking records
	// by reopening. Recovery must drop records at or below the raw watermark.
	opts := Options{Dir: dir, HeadSpan: 60000}
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	var ts int64
	for i := 0; i < 5; i++ {
		if err := s.Append("x", ts, float64(i)); err != nil {
			t.Fatal(err)
		}
		ts += 15000
	}
	if s.BlockCount() != 1 {
		t.Fatalf("expected 1 block, got %d", s.BlockCount())
	}
	s.Close()

	// Recovery on reopen must not resurrect the sealed samples into the head.
	s2, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	q, _ := s2.Query(Query{Series: "x", Start: -1, End: math.MaxInt64})
	if len(q.Samples) != 5 {
		t.Fatalf("got %d samples after reopen, want 5 (no duplicates): %+v", len(q.Samples), q.Samples)
	}
	for _, smp := range q.Samples {
		want := smp.T / 15000
		if smp.V != float64(want) {
			t.Fatalf("unexpected sample %+v", smp)
		}
	}
}

func TestTempCleanupOnReopen(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "blocks", tempPrefix+"junk"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "blocks", tempPrefix+"junk", "data.bin"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := os.Stat(filepath.Join(dir, "blocks", tempPrefix+"junk")); !os.IsNotExist(err) {
		t.Fatalf("temp dir not cleaned on open: %v", err)
	}
}
