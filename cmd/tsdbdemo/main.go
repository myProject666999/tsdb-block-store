// Command tsdbdemo exercises the store end-to-end: it appends a few series,
// reads them back at raw and downsampled resolutions, compacts, applies
// retention, and reopens to show crash-safe recovery.
package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"

	tsdb "tsdb-block-store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "tsdbdemo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	// A fake clock keeps the demo deterministic.
	now := int64(1700000300000)
	s, err := tsdb.Open(tsdb.Options{
		Dir:                   filepath.Join(dir, "store"),
		HeadSpan:              60000,
		RawRetention:          3 * 3600 * 1000,
		DownsampleRetention:   6 * 3600 * 1000,
		DownsampleResolutions: []int64{60000},
		Now:                   func() int64 { return now },
		Logf: func(level, format string, args ...any) {
			fmt.Printf("  [%s] %s\n", level, fmt.Sprintf(format, args...))
		},
	})
	if err != nil {
		return err
	}
	defer s.Close()

	base := int64(1700000000000)
	for series := 0; series < 2; series++ {
		name := fmt.Sprintf("metric.series.%d", series)
		for i := int64(0); i < 130; i++ {
			ts := base + i*1000
			// One stale marker partway through, to show it survives raw reads
			// but is skipped by downsampling.
			var v float64 = float64(i)*1.5 + float64(series)
			if i == 42 {
				v = math.Float64frombits(0x7FF0000000000002)
			}
			if err := s.Append(name, ts, v); err != nil {
				return fmt.Errorf("append %s@%d: %w", name, ts, err)
			}
		}
	}

	fmt.Printf("blocks after append: %d\n", s.BlockCount())

	raw, err := s.Query(tsdb.Query{Series: "metric.series.0", Start: base, End: base + 130000})
	if err != nil {
		return err
	}
	fmt.Printf("raw query: %d samples, first=%+v last=%+v\n",
		len(raw.Samples), raw.Samples[0], raw.Samples[len(raw.Samples)-1])

	ds, err := s.Query(tsdb.Query{Series: "metric.series.0", Start: base, End: base + 130000, Resolution: 60000})
	if err != nil {
		return err
	}
	fmt.Printf("60s query (pre-compact, on the fly): %d buckets\n", len(ds.Buckets))

	if err := s.Compact(); err != nil {
		return err
	}
	fmt.Printf("blocks after compact: %d\n", s.BlockCount())

	ds, err = s.Query(tsdb.Query{Series: "metric.series.0", Start: base, End: base + 130000, Resolution: 60000})
	if err != nil {
		return err
	}
	for _, b := range ds.Buckets {
		fmt.Printf("  bucket start=%d min=%.2f max=%.2f sum=%.2f count=%d last=%.2f\n",
			b.Start, b.Min, b.Max, b.Sum, b.Count, b.Last)
	}

	// Advance the clock and drop old raw blocks.
	now = base + 6*3600*1000
	if err := s.ApplyRetention(); err != nil {
		return err
	}
	fmt.Printf("blocks after retention: %d\n", s.BlockCount())
	s.Close()

	// Reopen to demonstrate recovery from disk.
	s2, err := tsdb.Open(tsdb.Options{Dir: filepath.Join(dir, "store")})
	if err != nil {
		return err
	}
	defer s2.Close()
	fmt.Printf("blocks after reopen: %d\n", s2.BlockCount())
	return nil
}
