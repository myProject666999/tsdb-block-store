package tsdb

// Compact materialises downsampled blocks for every configured resolution
// across all series. For each series and resolution it aggregates the raw
// blocks not yet represented at that resolution into one downsample block that
// lists them as sources. Only after every configured resolution's downsample
// block has been committed are the source raw blocks deleted (tombstone first,
// then removal).
//
// The commit-then-delete ordering combined with the source-hiding rule in
// queryDownsampled means a crash between the two steps leaves both the
// downsample block and its sources on disk without any interval being counted
// twice. A raw source is only deleted once it is represented at every
// configured resolution, so a multi-resolution configuration never loses data
// it still needs to aggregate at another step.
func (s *Store) Compact() error {
	resolutions := append([]int64(nil), s.opts.DownsampleResolutions...)
	for _, res := range resolutions {
		if res <= 0 {
			return ErrInvalidArgument
		}
	}

	for _, st := range s.seriesSnapshot() {
		for _, res := range resolutions {
			if err := s.buildDownsampleAt(st, res); err != nil {
				return err
			}
		}
		// Commit point for this series' compaction pass: all downsample blocks
		// for all configured resolutions are now on disk. A crash here leaves
		// the sources in place; queries already hide them.
		if h := s.opts.Hooks; h != nil && h.AfterDownsampleCommit != nil {
			h.AfterDownsampleCommit()
		}
		if err := s.deleteFullyCoveredRaw(st); err != nil {
			return err
		}
	}
	return nil
}

// buildDownsampleAt aggregates the series' raw blocks not yet represented by a
// downsample block at resolution res into one new downsample block. It does not
// delete any raw blocks.
func (s *Store) buildDownsampleAt(st *seriesState, res int64) error {
	st.mu.Lock()
	covered := make(map[string]bool)
	for _, m := range st.blocks {
		if m.Kind == kindDownsample && m.Resolution == res {
			for _, id := range m.Sources {
				covered[id] = true
			}
		}
	}
	var sources []*blockMeta
	for _, m := range st.blocks {
		if m.Kind != kindRaw || covered[m.id] {
			continue
		}
		sources = append(sources, m)
	}
	st.mu.Unlock()

	if len(sources) == 0 {
		return nil
	}
	sortMetasByMinT(sources)

	var all []Sample
	for _, m := range sources {
		bs, err := s.readRawBlockSamples(m)
		if err != nil {
			return err
		}
		all = append(all, bs...)
	}
	sortSamples(all)
	buckets := bucketize(all, res)
	if len(buckets) == 0 {
		return nil
	}

	sourceIDs := make([]string, len(sources))
	for i, m := range sources {
		sourceIDs[i] = m.id
	}

	meta, nbytes, err := s.writeDownsampleBlock(st.name, res, buckets, len(all), sourceIDs)
	if err != nil {
		return err
	}

	st.mu.Lock()
	st.blocks = append(st.blocks, meta)
	sortMetasByMinT(st.blocks)
	st.mu.Unlock()
	s.reportBlock(meta, nbytes)
	return nil
}

// deleteFullyCoveredRaw deletes raw blocks that are listed as a source by a
// committed downsample block at every configured resolution. Raw blocks not
// covered everywhere are kept so another resolution can still aggregate them.
func (s *Store) deleteFullyCoveredRaw(st *seriesState) error {
	resolutions := s.opts.DownsampleResolutions
	if len(resolutions) == 0 {
		return nil
	}

	st.mu.Lock()
	var raws []*blockMeta
	resSeen := make(map[string]map[int64]bool)
	for _, m := range st.blocks {
		switch m.Kind {
		case kindRaw:
			raws = append(raws, m)
		case kindDownsample:
			for _, id := range m.Sources {
				if resSeen[id] == nil {
					resSeen[id] = make(map[int64]bool)
				}
				resSeen[id][m.Resolution] = true
			}
		}
	}
	var doomed []*blockMeta
	for _, m := range raws {
		covered := true
		for _, res := range resolutions {
			if !resSeen[m.id][res] {
				covered = false
				break
			}
		}
		if covered {
			doomed = append(doomed, m)
		}
	}
	st.mu.Unlock()

	for _, m := range doomed {
		if err := s.deleteBlock(m); err != nil {
			return err
		}
	}
	return nil
}
