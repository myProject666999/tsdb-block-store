package tsdb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

const (
	kindRaw        = "raw"
	kindDownsample = "downsample"

	completeMarker  = "COMPLETE"
	tombstoneMarker = "TOMBSTONE"
	metaFile        = "meta.json"
	dataFile        = "data.bin"
	tempPrefix      = ".tmp-"
)

// blockMeta is the on-disk description of a block. Fields tagged "id" are
// derived from the block directory name and never serialised.
type blockMeta struct {
	id          string   `json:"-"`
	Version     int      `json:"version"`
	Series      string   `json:"series"`
	Kind        string   `json:"kind"`
	Resolution  int64    `json:"resolution"`
	MinT        int64    `json:"minT"`
	MaxT        int64    `json:"maxT"`
	Count       int      `json:"sampleCount"`
	BucketCount int      `json:"bucketCount,omitempty"`
	Sources     []string `json:"sources,omitempty"`
	DataBytes   int      `json:"dataBytes"`
}

func (m *blockMeta) ID() string { return m.id }

func (m *blockMeta) dir(blocksDir string) string { return filepath.Join(blocksDir, m.id) }

// writeBlockDir writes a block directory (data, meta, completion marker) under
// a temporary name, syncs it, and renames it into place. On failure the
// temporary directory is deliberately left behind; cleanupTemps removes it on
// the next seal or on reopen.
func (s *Store) writeBlockDir(m *blockMeta, data []byte) (int, error) {
	id, err := s.nextBlockID()
	if err != nil {
		return 0, err
	}
	m.id = id
	m.Version = CurrentVersion
	m.DataBytes = len(data)

	tmp := filepath.Join(s.blocksDir, tempPrefix+id)
	final := m.dir(s.blocksDir)
	s.markActive(id)
	defer s.unmarkActive(id)
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return 0, err
	}
	// Ensure no stale COMPLETE marker from a previous aborted attempt leaks in.
	os.Remove(filepath.Join(tmp, completeMarker))

	if err := writeFileSync(filepath.Join(tmp, dataFile), data, 0o644); err != nil {
		return 0, err
	}
	metaBytes, err := json.Marshal(m)
	if err != nil {
		return 0, err
	}
	if err := writeFileSync(filepath.Join(tmp, metaFile), metaBytes, 0o644); err != nil {
		return 0, err
	}
	if err := writeFileSync(filepath.Join(tmp, completeMarker), []byte("ok"), 0o644); err != nil {
		return 0, err
	}
	if err := fsyncDir(tmp); err != nil {
		return 0, err
	}

	if s.opts.Hooks != nil && s.opts.Hooks.BeforeCommit != nil {
		s.opts.Hooks.BeforeCommit()
	}
	if s.opts.InjectWriteError != nil {
		if err := s.opts.InjectWriteError(); err != nil {
			return 0, err
		}
	}

	if err := os.Rename(tmp, final); err != nil {
		return 0, err
	}
	if err := fsyncDir(s.blocksDir); err != nil {
		return 0, err
	}
	return len(data), nil
}

// writeRawBlock encodes samples as a raw block and commits it.
func (s *Store) writeRawBlock(series string, samples []Sample) (*blockMeta, int, error) {
	payload, err := encodeSeriesPayload(samples)
	if err != nil {
		return nil, 0, err
	}
	m := &blockMeta{
		Series: series,
		Kind:   kindRaw,
		MinT:   samples[0].T,
		MaxT:   samples[len(samples)-1].T,
		Count:  len(samples),
	}
	nbytes, err := s.writeBlockDir(m, payload)
	if err != nil {
		return nil, 0, err
	}
	return m, nbytes, nil
}

// writeDownsampleBlock encodes buckets as a downsample block and commits it.
func (s *Store) writeDownsampleBlock(series string, resolution int64, buckets []Bucket, sampleCount int, sources []string) (*blockMeta, int, error) {
	payload := encodeBuckets(buckets)
	m := &blockMeta{
		Series:      series,
		Kind:        kindDownsample,
		Resolution:  resolution,
		MinT:        buckets[0].Start,
		MaxT:        buckets[len(buckets)-1].Start + resolution - 1,
		Count:       sampleCount,
		BucketCount: len(buckets),
		Sources:     append([]string(nil), sources...),
	}
	nbytes, err := s.writeBlockDir(m, payload)
	if err != nil {
		return nil, 0, err
	}
	return m, nbytes, nil
}

// encodeBuckets serialises buckets: uvarint(count), then per bucket the zigzag
// delta of Start (previous initialised to 0), the uvarint count, and the raw
// IEEE bit patterns of min, max, sum and last.
func encodeBuckets(buckets []Bucket) []byte {
	payload := uvarint(uint64(len(buckets)))
	var prev int64
	for _, b := range buckets {
		payload = append(payload, uvarint(zigzagEncode(b.Start-prev))...)
		prev = b.Start
		payload = append(payload, uvarint(uint64(b.Count))...)
		payload = append(payload, uvarint(floatBits(b.Min))...)
		payload = append(payload, uvarint(floatBits(b.Max))...)
		payload = append(payload, uvarint(floatBits(b.Sum))...)
		payload = append(payload, uvarint(floatBits(b.Last))...)
	}
	return payload
}

// decodeBuckets reverses encodeBuckets.
func decodeBuckets(payload []byte) ([]Bucket, error) {
	r := &byteReader{data: payload}
	n, ok := r.uvarint()
	if !ok {
		return nil, fmt.Errorf("%w: bucket count", ErrCorruptBlock)
	}
	if n > uint64(len(payload)) {
		return nil, fmt.Errorf("%w: bucket count %d exceeds payload", ErrCorruptBlock, n)
	}
	buckets := make([]Bucket, 0, n)
	var prev int64
	for i := uint64(0); i < n; i++ {
		ds, ok := r.uvarint()
		if !ok {
			return nil, fmt.Errorf("%w: bucket start", ErrCorruptBlock)
		}
		prev += zigzagDecode(ds)
		cnt, ok := r.uvarint()
		if !ok {
			return nil, fmt.Errorf("%w: bucket count field", ErrCorruptBlock)
		}
		var vals [4]uint64
		for j := range vals {
			v, ok := r.uvarint()
			if !ok {
				return nil, fmt.Errorf("%w: bucket float field", ErrCorruptBlock)
			}
			vals[j] = v
		}
		buckets = append(buckets, Bucket{
			Start: prev,
			Count: int64(cnt),
			Min:   floatFromBits(vals[0]),
			Max:   floatFromBits(vals[1]),
			Sum:   floatFromBits(vals[2]),
			Last:  floatFromBits(vals[3]),
		})
	}
	return buckets, nil
}

// byteReader is a LEB128 reader over a byte slice.
type byteReader struct {
	data []byte
	pos  int
}

func (r *byteReader) uvarint() (uint64, bool) {
	var v uint64
	var shift uint
	for r.pos < len(r.data) {
		c := r.data[r.pos]
		r.pos++
		if shift >= 64 {
			return 0, false
		}
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, true
		}
		shift += 7
	}
	return 0, false
}

func (s *Store) readRawBlockSamples(m *blockMeta) ([]Sample, error) {
	data, err := os.ReadFile(filepath.Join(m.dir(s.blocksDir), dataFile))
	if err != nil {
		return nil, err
	}
	return decodeSeriesPayload(data, nil)
}

func (s *Store) readDownsampleBuckets(m *blockMeta) ([]Bucket, error) {
	data, err := os.ReadFile(filepath.Join(m.dir(s.blocksDir), dataFile))
	if err != nil {
		return nil, err
	}
	return decodeBuckets(data)
}

// sortMetasByMinT orders block metas by MinT, breaking ties by id.
func sortMetasByMinT(metas []*blockMeta) {
	sort.Slice(metas, func(i, j int) bool {
		if metas[i].MinT != metas[j].MinT {
			return metas[i].MinT < metas[j].MinT
		}
		return metas[i].id < metas[j].id
	})
}

// sortSamples orders samples ascending by timestamp.
func sortSamples(s []Sample) {
	sort.Slice(s, func(i, j int) bool { return s[i].T < s[j].T })
}
