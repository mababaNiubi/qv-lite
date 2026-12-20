package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"

// Parts are stacked sorted runs. A reader merges them on the fly, so a
// merge is only needed to keep the number of runs a partition holds small:
// when a partition holds more than MaxParts parts, they are rewritten into
// one. Nothing else is merged.

// mergeIfNeeded merges the parts of one partition when there are more of
// them than MaxParts. The caller holds mergeMu.
func (tbl *Table) mergeIfNeededLocked(pid uint64) error {
	// The snapshot reference is held until the merged part is installed:
	// an expiry running meanwhile must not free parts the merge reads.
	snap := tbl.acquire()
	var parts []*part
	for _, p := range snap.parts {
		if p.pid == pid {
			parts = append(parts, p)
		}
	}
	if len(parts) <= tbl.opts.MaxParts {
		tbl.release(snap)
		return nil
	}
	merged, written, err := tbl.mergeParts(pid, parts, snap.expireBefore)
	if err != nil {
		tbl.release(snap)
		return err
	}
	old := make(map[*part]bool, len(parts))
	for _, p := range parts {
		old[p] = true
	}
	rec := &manRecord{watermark: tbl.man.currentWatermark()}
	for _, p := range parts {
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: p.pid})
	}
	if merged != nil {
		rec.adds = append(rec.adds, partRef{ID: merged.id, Partition: merged.pid})
	}
	if err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		out := make([]*part, 0, len(s.parts))
		for _, p := range s.parts {
			if old[p] {
				p.unlinked.Store(true)
			} else {
				out = append(out, p)
			}
		}
		if merged != nil {
			out = append(out, merged)
			sortParts(out)
		}
		s.parts = out
	}); err != nil {
		tbl.release(snap)
		return err
	}
	tbl.release(snap)
	tbl.addStat(func(s *Stats) { s.Merges++; s.MergeBytes += written })
	return nil
}

// mergeParts rewrites parts, newest first, into one new part. Rows are
// streamed from bounded groups, including for a single dense series.
// A timestamp present in several parts keeps the value from the newest.
func (tbl *Table) mergeParts(pid uint64, parts []*part, cutoff int64) (*part, int64, error) {
	pool := tbl.parts.compressionPool()
	if pool != nil {
		defer pool.close()
	}
	w := tbl.parts.newWriter(pid, pool)
	defer w.abort()
	w.merged, w.groupRows = true, qvp.MergeGroupRows
	if err := mergeRows(w, parts, cutoff); err != nil {
		return nil, 0, err
	}
	if w.rows == 0 && w.g.Rows() == 0 {
		// The cutoff advanced within this partition before the merge. All
		// inputs can retire in one record without creating an empty part.
		return nil, 0, nil
	}
	if err := w.finish(); err != nil {
		return nil, 0, err
	}
	merged, err := w.seal()
	if err != nil {
		return nil, 0, err
	}
	return merged, w.pos + archiveHeaderSize, nil
}

func (tbl *Table) mergeIfNeeded(pid uint64) error {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	return tbl.mergeIfNeededLocked(pid)
}
