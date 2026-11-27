package tsdb

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
)

// removeDir removes a directory and everything under it.
func removeDir(dir string) error {
	err := os.RemoveAll(dir)
	if err != nil && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// deleteBlock deletes one block crash-safely: it writes a tombstone marker,
// fsyncs it, removes the directory, fsyncs the parent, then drops the block
// from the series index. A crash after the tombstone is written is completed on
// the next open, which removes any block directory carrying a tombstone.
func (s *Store) deleteBlock(m *blockMeta) error {
	dir := m.dir(s.blocksDir)
	if err := writeFileSync(filepath.Join(dir, tombstoneMarker), []byte("delete"), 0o644); err != nil {
		return err
	}
	if err := fsyncDir(dir); err != nil {
		return err
	}
	if err := removeDir(dir); err != nil {
		return err
	}
	if err := fsyncDir(s.blocksDir); err != nil {
		return err
	}

	st, err := s.getOrCreateSeries(m.Series)
	if err != nil {
		return err
	}
	st.mu.Lock()
	for i, b := range st.blocks {
		if b.id == m.id {
			st.blocks = append(st.blocks[:i], st.blocks[i+1:]...)
			break
		}
	}
	st.mu.Unlock()
	return nil
}

// ApplyRetention deletes blocks whose MaxT is strictly less than the cutoff
// for their kind, where cutoff = Now() - retention. Raw and downsampled blocks
// use their own retention durations (raw usually shorter, downsample longer).
// Blocks are deleted whole; a block straddling the cutoff is retained. A
// downsample block is never backfilled when its source raw blocks are deleted
// by retention, because its own retention is typically longer and it already
// holds the aggregate.
//
// Deletion is crash-safe: the tombstone is written and synced before the
// directory is removed, so a crash mid-delete is completed on the next open.
func (s *Store) ApplyRetention() error {
	now := s.opts.Now()
	rawCutoff := now - s.opts.RawRetention
	dsCutoff := now - s.opts.DownsampleRetention

	for _, st := range s.seriesSnapshot() {
		st.mu.Lock()
		var doomed []*blockMeta
		for _, m := range st.blocks {
			var cutoff int64
			switch m.Kind {
			case kindRaw:
				cutoff = rawCutoff
			case kindDownsample:
				cutoff = dsCutoff
			default:
				continue
			}
			// Strictly less than the cutoff; whole-block deletion only.
			if m.MaxT < cutoff {
				doomed = append(doomed, m)
			}
		}
		st.mu.Unlock()

		sort.Slice(doomed, func(i, j int) bool { return doomed[i].id < doomed[j].id })
		for _, m := range doomed {
			if err := s.deleteBlock(m); err != nil {
				return err
			}
		}
	}
	return nil
}
