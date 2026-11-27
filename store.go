package tsdb

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// CurrentVersion is the block meta format version this binary writes. Metas
// above it are rejected with ErrUnsupportedVersion. Version 1 metas, which
// predate the source list, still load with an empty source list.
const CurrentVersion = 2

// BlockMetrics is reported once per committed block. CompressionRatio is
// EncodedBytes divided by (SampleCount * 16) — the bytes a naive uncompressed
// encoding would need at 8 bytes per timestamp plus 8 per value.
type BlockMetrics struct {
	BlockID          string
	Kind             string
	MinT             int64
	MaxT             int64
	SampleCount      int
	EncodedBytes     int
	CompressionRatio float64
}

// BlockInfo is a read-only view of one committed block.
type BlockInfo struct {
	ID         string
	Series     string
	Kind       string // "raw" or "downsample"
	Resolution int64
	MinT       int64
	MaxT       int64
	Count      int
	Sources    []string
}

// Hooks are optional synchronization seams for tests. All hooks run outside
// the series lock, so a hook may block on a barrier while other goroutines call
// Append or Query. This is how seal/write interleavings are reproduced without
// sleeping.
type Hooks struct {
	// AfterSnapshot runs after the sealing head has been detached into a
	// snapshot, before the block is written.
	AfterSnapshot func()
	// BeforeCommit runs just before a block directory is renamed into place.
	BeforeCommit func()
	// AfterCommit runs after a block is renamed into place and before it is
	// registered in the series index and the WAL is compacted.
	AfterCommit func()
	// AfterDownsampleCommit runs after a downsample block is committed and
	// before its source raw blocks are deleted. Blocking here reproduces a
	// crash in which both the downsample block and its sources survive.
	AfterDownsampleCommit func()
}

// Options configures a Store.
type Options struct {
	Dir string

	// HeadSpan is the head's configured time span in milliseconds. A sample
	// whose timestamp minus the head's first timestamp is at least HeadSpan
	// seals the existing head into a block, and that sample starts a new head.
	// Defaults to 2 hours.
	HeadSpan int64

	// RawRetention and DownsampleRetention are retention durations in
	// milliseconds. A block is deleted when its MaxT is strictly less than
	// Now() minus its retention. Defaults are 3h and 6h.
	RawRetention        int64
	DownsampleRetention int64

	// DownsampleResolutions are the step sizes, in milliseconds, that
	// CompactAll materialises. Queries may ask for any positive resolution,
	// but only these are precomputed by default. Defaults to [60000].
	DownsampleResolutions []int64

	// Now returns the current time in milliseconds. Defaults to the wall
	// clock; tests supply a fake clock.
	Now func() int64

	// Logf, when non-nil, receives log lines. Level is "debug", "info",
	// "warn" or "error". Lines at info and above never include a series name.
	Logf func(level, format string, args ...any)

	// SyncWAL, when set, fsyncs after every WAL append. Defaults to true.
	SyncWAL bool

	// Hooks exposes test synchronization seams. May be nil.
	Hooks *Hooks

	// InjectWriteError, when non-nil, is called just before a block directory
	// is committed. A non-nil return aborts the write and is surfaced to the
	// caller, simulating a write failure.
	InjectWriteError func() error

	// Metrics, when non-nil, is called once per committed block.
	Metrics func(BlockMetrics)
}

func (o *Options) withDefaults() Options {
	if o.HeadSpan <= 0 {
		o.HeadSpan = 2 * 3600 * 1000
	}
	if o.RawRetention <= 0 {
		o.RawRetention = 3 * 3600 * 1000
	}
	if o.DownsampleRetention <= 0 {
		o.DownsampleRetention = 6 * 3600 * 1000
	}
	if o.Now == nil {
		o.Now = func() int64 { return time.Now().UnixMilli() }
	}
	if o.DownsampleResolutions == nil {
		o.DownsampleResolutions = []int64{60000}
	}
	return *o
}

// Store is a block-based time-series store. It is safe for concurrent use.
//
// Locking: s.mu guards the series map and the persisted block sequence number.
// Each seriesState.mu guards that series' head, snapshot, and block list. A
// goroutine never holds both s.mu and a seriesState.mu at the same time, so
// there is no lock-order inversion. Queries touch only the series lock; global
// administration (recovery, compaction, retention, Blocks) snapshots the
// series map under s.mu, releases it, and then locks each series individually.
type Store struct {
	opts      Options
	blocksDir string
	walDir    string

	mu     sync.RWMutex
	st     map[string]*seriesState
	seq    uint64
	active map[string]bool // temp block ids currently being written
	closed bool
}

// seriesState is the in-memory head of one series, its WAL, and its committed
// blocks.
//
// During a seal, head holds samples that arrived after the seal began (the
// future head), while snap holds the detached samples being written to a
// block. Queries see both, so no sample is lost or duplicated while sealing.
type seriesState struct {
	mu      sync.Mutex
	name    string
	head    []Sample
	prevD   int64 // delta between head's last two samples, 0 if fewer than two
	snap    []Sample
	sealing bool
	blocks  []*blockMeta
	wal     *walWriter
	lastT   int64
	hasLast bool
}

// Open opens or creates a store rooted at opts.Dir and runs crash recovery:
// temporary and incomplete block directories are removed, tombstones are
// completed, and heads are rebuilt by replaying their write-ahead logs.
func Open(opts Options) (*Store, error) {
	if strings.TrimSpace(opts.Dir) == "" {
		return nil, fmt.Errorf("%w: empty Dir", ErrInvalidArgument)
	}
	opts = opts.withDefaults()

	s := &Store{
		opts:      opts,
		blocksDir: filepath.Join(opts.Dir, "blocks"),
		walDir:    filepath.Join(opts.Dir, "wal"),
		st:        make(map[string]*seriesState),
		active:    make(map[string]bool),
	}
	for _, d := range []string{opts.Dir, s.blocksDir, s.walDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	if err := s.loadSeq(); err != nil {
		return nil, err
	}
	if err := s.recoverBlocks(); err != nil {
		return nil, err
	}
	if err := s.recoverHeads(); err != nil {
		return nil, err
	}
	return s, nil
}

// Close releases WAL file handles. Appended samples are already durable.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for _, st := range s.st {
		st.mu.Lock()
		if st.wal != nil {
			st.wal.close()
		}
		st.mu.Unlock()
	}
	return nil
}

func (s *Store) log(level, format string, args ...any) {
	if s.opts.Logf != nil {
		s.opts.Logf(level, format, args...)
	}
}

// nextBlockID returns a persisted, monotonically increasing block number so
// reused ids can never collide across restarts.
func (s *Store) nextBlockID() (string, error) {
	s.mu.Lock()
	s.seq++
	id := fmt.Sprintf("%08d", s.seq)
	seq := s.seq
	s.mu.Unlock()

	if err := writeFileAtomic(s.seqPath(), []byte(fmt.Sprintf("%d", seq)), false); err != nil {
		return "", err
	}
	return id, nil
}

func (s *Store) seqPath() string { return filepath.Join(s.opts.Dir, ".seq") }

func (s *Store) loadSeq() error {
	b, err := os.ReadFile(s.seqPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var v uint64
	if _, err := fmt.Sscanf(strings.TrimSpace(string(b)), "%d", &v); err == nil {
		s.seq = v
	}
	return nil
}

// getOrCreateSeries returns the state for series, creating it, its WAL, and
// its block list from any already-committed blocks on first use in this
// process.
func (s *Store) getOrCreateSeries(name string) (*seriesState, error) {
	s.mu.RLock()
	st, ok := s.st[name]
	s.mu.RUnlock()
	if ok {
		return st, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.st[name]; ok {
		return st, nil
	}
	w, err := newWALWriter(s.walDir, name)
	if err != nil {
		return nil, err
	}
	st = &seriesState{name: name, wal: w}
	s.st[name] = st
	return st, nil
}

// lookupSeries returns the state for name if it exists, without creating it.
func (s *Store) lookupSeries(name string) *seriesState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st[name]
}

// Append stores one sample for series. The timestamp must be strictly greater
// Append stores one sample for series. The timestamp must be strictly greater
// than the last stored timestamp for that series, else ErrOutOfOrder is
// returned with no state change. If continuing the current head would need a
// timestamp delta-of-delta outside signed 32-bit, ErrTimeJump is returned with
// no state change. A sample that starts a fresh head is exempt from the jump
// check, because a block always begins with a raw 64-bit timestamp.
//
// Sealing model: a sample first enters the head. After it is added, if the head
// has reached its configured time span (last timestamp minus first timestamp >=
// HeadSpan) and no seal is already running, the whole head — including this
// sample — is detached into a snapshot and written as one immutable raw block.
// The head therefore becomes empty, and the next sample starts a fresh head.
// Sealing is triggered after the sample is in the head, so a sample that would
// jump the head beyond the span is still rejected by the jump check above and
// never reaches the seal; the head and its prior contents are unchanged.
func (s *Store) Append(series string, t int64, v float64) error {
	pt, err := s.getOrCreateSeries(series)
	if err != nil {
		return err
	}

	pt.mu.Lock()
	if pt.hasLast && t <= pt.lastT {
		pt.mu.Unlock()
		return ErrOutOfOrder
	}

	startFresh := len(pt.head) == 0
	if !startFresh {
		d := t - pt.head[len(pt.head)-1].T
		dod := d - pt.prevD
		if dod < minInt32 || dod > maxInt32 {
			pt.mu.Unlock()
			return ErrTimeJump
		}
	}

	if err := pt.wal.append(t, floatBits(v), s.opts.SyncWAL); err != nil {
		pt.mu.Unlock()
		return err
	}

	pt.head = append(pt.head, Sample{T: t, V: v})
	if len(pt.head) >= 2 {
		pt.prevD = pt.head[len(pt.head)-1].T - pt.head[len(pt.head)-2].T
	} else {
		pt.prevD = 0
	}
	pt.lastT, pt.hasLast = t, true

	// Seal once the head has reached its span. A one-sample head has a span of
	// zero, so it never seals until more samples lengthen it.
	beginSeal := !pt.sealing && len(pt.head) >= 2 &&
		pt.head[len(pt.head)-1].T-pt.head[0].T >= s.opts.HeadSpan
	if beginSeal {
		pt.snap = pt.head
		pt.head = nil
		pt.prevD = 0
		pt.sealing = true
	}
	pt.mu.Unlock()

	if beginSeal {
		s.finishSeal(pt)
	}
	return nil
}

const (
	minInt32 = -1 << 31
	maxInt32 = 1<<31 - 1
)

func (pt *seriesState) recalcPrevD() {
	if len(pt.head) >= 2 {
		pt.prevD = pt.head[len(pt.head)-1].T - pt.head[len(pt.head)-2].T
	} else {
		pt.prevD = 0
	}
}

// finishSeal writes the detached snapshot as a raw block, then reconciles the
// WAL and head. On success the snapshot lives only in the block and the WAL is
// compacted to the samples that arrived during sealing; the snapshot is
// replaced by the committed block atomically under the series lock, so queries
// never see a gap. On failure the snapshot is re-merged ahead of those
// samples so nothing is lost and the head stays queryable; the block count
// does not increase and existing blocks are untouched.
func (s *Store) finishSeal(pt *seriesState) {
	pt.mu.Lock()
	snap := pt.snap
	pt.mu.Unlock()

	s.cleanupTemps()

	if h := s.opts.Hooks; h != nil && h.AfterSnapshot != nil {
		h.AfterSnapshot()
	}

	meta, nbytes, err := s.writeRawBlock(pt.name, snap)
	if err != nil {
		pt.mu.Lock()
		merged := make([]Sample, 0, len(snap)+len(pt.head))
		merged = append(merged, snap...)
		merged = append(merged, pt.head...)
		pt.head = merged
		pt.snap = nil
		pt.recalcPrevD()
		pt.sealing = false
		if rerr := pt.wal.rewrite(pt.head, s.opts.SyncWAL); rerr != nil {
			s.log("warn", "wal rewrite after failed seal: %v", rerr)
		}
		pt.mu.Unlock()
		s.log("error", "seal failed block=%s: %v", metaID(meta), err)
		return
	}

	// Commit point: swap the snapshot for the block under the series lock.
	pt.mu.Lock()
	pt.blocks = append(pt.blocks, meta)
	sortMetasByMinT(pt.blocks)
	pt.snap = nil
	pt.sealing = false
	if rerr := pt.wal.rewrite(pt.head, s.opts.SyncWAL); rerr != nil {
		s.log("warn", "wal rewrite after seal: %v", rerr)
	}
	pt.mu.Unlock()

	s.reportBlock(meta, nbytes)

	if h := s.opts.Hooks; h != nil && h.AfterCommit != nil {
		h.AfterCommit()
	}
}

func metaID(m *blockMeta) string {
	if m != nil && m.id != "" {
		return m.id
	}
	return "(uncommitted)"
}

func (s *Store) reportBlock(m *blockMeta, nbytes int) {
	ratio := 0.0
	if m.Count > 0 {
		ratio = float64(nbytes) / (float64(m.Count) * 16.0)
	}
	if s.opts.Metrics != nil {
		s.opts.Metrics(BlockMetrics{
			BlockID:          m.id,
			Kind:             m.Kind,
			MinT:             m.MinT,
			MaxT:             m.MaxT,
			SampleCount:      m.Count,
			EncodedBytes:     nbytes,
			CompressionRatio: ratio,
		})
	}
	// Info and above omit the series name by contract.
	s.log("info", "block committed id=%s kind=%s minT=%d maxT=%d samples=%d bytes=%d ratio=%.3f",
		m.id, m.Kind, m.MinT, m.MaxT, m.Count, nbytes, ratio)
}

// seriesSnapshot returns all series states, for global operations that then
// lock each one individually.
func (s *Store) seriesSnapshot() []*seriesState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*seriesState, 0, len(s.st))
	for _, st := range s.st {
		out = append(out, st)
	}
	return out
}

// Blocks returns a snapshot of all committed block metadata, ordered by id.
func (s *Store) Blocks() []BlockInfo {
	var out []BlockInfo
	for _, st := range s.seriesSnapshot() {
		st.mu.Lock()
		for _, m := range st.blocks {
			out = append(out, BlockInfo{
				ID: m.id, Series: m.Series, Kind: m.Kind, Resolution: m.Resolution,
				MinT: m.MinT, MaxT: m.MaxT, Count: m.Count, Sources: append([]string(nil), m.Sources...),
			})
		}
		st.mu.Unlock()
	}
	sortBlockInfos(out)
	return out
}

// BlockCount returns the number of committed blocks.
func (s *Store) BlockCount() int {
	n := 0
	for _, st := range s.seriesSnapshot() {
		st.mu.Lock()
		n += len(st.blocks)
		st.mu.Unlock()
	}
	return n
}

func sortBlockInfos(b []BlockInfo) {
	for i := 1; i < len(b); i++ {
		for j := i; j > 0 && b[j].ID < b[j-1].ID; j-- {
			b[j], b[j-1] = b[j-1], b[j]
		}
	}
}

func (s *Store) markActive(id string) {
	s.mu.Lock()
	s.active[id] = true
	s.mu.Unlock()
}

func (s *Store) unmarkActive(id string) {
	s.mu.Lock()
	delete(s.active, id)
	s.mu.Unlock()
}
