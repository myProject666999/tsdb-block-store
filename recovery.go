package tsdb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// cleanupTemps removes leftover temporary block directories, skipping any
// currently being written. Called at the start of every seal and on open, so a
// failed seal's residue does not accumulate and does not affect block count.
func (s *Store) cleanupTemps() {
	s.mu.RLock()
	active := make(map[string]bool, len(s.active))
	for id := range s.active {
		active[id] = true
	}
	s.mu.RUnlock()

	entries, err := os.ReadDir(s.blocksDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, tempPrefix) {
			continue
		}
		id := strings.TrimPrefix(name, tempPrefix)
		if active[id] {
			continue
		}
		_ = os.RemoveAll(filepath.Join(s.blocksDir, name))
	}
}

// recoverBlocks scans the blocks directory, removing temp and incomplete
// directories, completing pending tombstones, and attaching surviving blocks
// to their series. A meta declaring a version above CurrentVersion aborts the
// open with ErrUnsupportedVersion.
func (s *Store) recoverBlocks() error {
	entries, err := os.ReadDir(s.blocksDir)
	if err != nil {
		return err
	}
	bySeries := make(map[string][]*blockMeta)
	for _, e := range entries {
		name := e.Name()
		dir := filepath.Join(s.blocksDir, name)
		if strings.HasPrefix(name, tempPrefix) {
			_ = os.RemoveAll(dir)
			continue
		}
		if !e.IsDir() {
			continue
		}
		// Keep the persisted block sequence ahead of any surviving id, so a
		// lost .seq file can never cause a future block to reuse an id.
		if n, err := strconv.ParseUint(name, 10, 64); err == nil && n > s.seq {
			s.seq = n
		}
		if fileExists(filepath.Join(dir, tombstoneMarker)) {
			// Deletion was marked but not finished before the crash.
			_ = os.RemoveAll(dir)
			continue
		}
		if !fileExists(filepath.Join(dir, completeMarker)) {
			// Written but never committed.
			_ = os.RemoveAll(dir)
			continue
		}
		metaBytes, err := os.ReadFile(filepath.Join(dir, metaFile))
		if err != nil {
			_ = os.RemoveAll(dir)
			continue
		}
		var m blockMeta
		if err := json.Unmarshal(metaBytes, &m); err != nil {
			_ = os.RemoveAll(dir)
			continue
		}
		if m.Version > CurrentVersion {
			return fmt.Errorf("%w: block %s version %d > %d", ErrUnsupportedVersion, name, m.Version, CurrentVersion)
		}
		if m.Sources == nil {
			m.Sources = []string{}
		}
		m.id = name
		bySeries[m.Series] = append(bySeries[m.Series], &m)
	}

	for series, metas := range bySeries {
		st, err := s.getOrCreateSeries(series)
		if err != nil {
			return err
		}
		sortMetasByMinT(metas)
		st.mu.Lock()
		st.blocks = metas
		st.mu.Unlock()
	}
	return nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// recoverHeads rebuilds in-memory heads from the write-ahead logs, dropping
// records at or below the series' sealed raw watermark (which covers samples
// that already reached a block before a crash) and any torn tail. Each log is
// then rewritten cleanly so future appends stay readable.
func (s *Store) recoverHeads() error {
	entries, err := os.ReadDir(s.walDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".wal") {
			continue
		}
		path := filepath.Join(s.walDir, name)
		info, err := e.Info()
		if err != nil || info.Size() == 0 {
			_ = os.Remove(path)
			continue
		}
		series, samples, err := readWAL(path)
		if err != nil {
			// The header itself was torn; nothing is recoverable.
			_ = os.Remove(path)
			continue
		}
		st, err := s.getOrCreateSeries(series)
		if err != nil {
			return err
		}

		st.mu.Lock()
		var wm int64
		var hasWM bool
		for _, m := range st.blocks {
			if m.Kind != kindRaw {
				continue
			}
			if !hasWM || m.MaxT > wm {
				wm, hasWM = m.MaxT, true
			}
		}
		kept := make([]Sample, 0, len(samples))
		var last int64
		for _, smp := range samples {
			if hasWM && smp.T <= wm {
				continue
			}
			if len(kept) > 0 && smp.T <= last {
				continue
			}
			kept = append(kept, smp)
			last = smp.T
		}
		st.head = kept
		st.recalcPrevD()
		if len(kept) > 0 {
			st.lastT, st.hasLast = kept[len(kept)-1].T, true
		} else if hasWM {
			st.lastT, st.hasLast = wm, true
		}
		if err := st.wal.rewrite(kept, s.opts.SyncWAL); err != nil {
			s.log("warn", "wal rewrite during recovery: %v", err)
		}
		st.mu.Unlock()
	}
	return nil
}
