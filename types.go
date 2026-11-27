package tsdb

// Sample is a single observation of one series: a millisecond timestamp and a
// float64 value.
type Sample struct {
	T int64
	V float64
}

// Bucket is one downsampled aggregation window for a series. Min, Max, Sum,
// Count and Last describe the non-stale samples whose timestamps fall in
// [Start, Start+resolution). Last is the value of the last such sample.
type Bucket struct {
	Start int64
	Min   float64
	Max   float64
	Sum   float64
	Count int64
	Last  float64
}

// Query selects samples or downsampled buckets for one series over the closed
// interval [Start, End]. If Resolution is 0 the result holds raw samples; if
// Resolution is positive the result holds buckets of that step.
type Query struct {
	Series     string
	Start      int64
	End        int64
	Resolution int64
}

// QueryResult is the outcome of a Query. Exactly one of Samples or Buckets is
// populated, matching the query's Resolution. Results are in ascending time
// (or bucket-start) order.
type QueryResult struct {
	Series     string
	Resolution int64
	Samples    []Sample
	Buckets    []Bucket
}

// SeriesSamples is one series' samples, ascending by timestamp.
type SeriesSamples struct {
	Series  string
	Samples []Sample
}

// SeriesBuckets is one series' buckets, ascending by start.
type SeriesBuckets struct {
	Series  string
	Buckets []Bucket
}
