package tsdbv2

import "slices"

// Parts are stacked sorted runs. A reader merges them on the fly, so a
// merge is only needed to keep the number of runs a partition holds small:
// when a partition holds more than MaxParts parts, they are rewritten into
// one. Nothing else is merged.

// mergeRun is one series' rows inside the row group a cursor has loaded.
type mergeRun struct {
	sid    uint32
	off, n int
}

// partCursor walks a part in (series, timestamp) order, one row group at a
// time. Parts are written in that order, so the walk is sequential.
type partCursor struct {
	reader partReader
	entry  int        // next directory entry to load
	runs   []mergeRun // runs of the loaded row group
	ts     []int64    // their rows, concatenated
	val    []float64
	cur    int // run handed out next

}

// load makes the next run available, reading the next row group, and the
// next frame when the group needs one.
func (c *partCursor) load() error {
	dir := &c.reader.part.dir
	for c.cur >= len(c.runs) {
		if c.entry >= dir.n {
			return nil
		}
		c.runs, c.ts, c.val = c.runs[:0], c.ts[:0], c.val[:0]
		err := c.reader.visitGroup(dir.group(c.entry), false, 0, func(sid uint32, ts []int64, val []float64) {
			c.runs = append(c.runs, mergeRun{sid, len(c.ts), len(ts)})
			c.ts = append(c.ts, ts...)
			c.val = append(c.val, val...)
		})
		if err != nil {
			return err
		}
		c.entry++
		c.cur = 0
	}
	return nil
}

func (c *partCursor) ok() bool { return c.cur < len(c.runs) }

func (c *partCursor) sid() uint32 { return c.runs[c.cur].sid }

func (c *partCursor) rows() ([]int64, []float64) {
	r := c.runs[c.cur]
	return c.ts[r.off : r.off+r.n], c.val[r.off : r.off+r.n]
}

// mergeScratch holds the rows of the series being merged.
type mergeScratch struct {
	ts, outTs   []int64
	val, outVal []float64
}

// mergeSeries folds older rows into the merged rows of one series. Both are
// sorted and free of duplicate timestamps; when a timestamp is in both, the
// merged rows win because they come from the newer part.
func (m *mergeScratch) mergeSeries(ts []int64, val []float64) {
	if len(ts) == 0 {
		return
	}
	if len(m.ts) == 0 {
		m.ts = append(m.ts, ts...)
		m.val = append(m.val, val...)
		return
	}
	m.outTs, m.outVal = m.outTs[:0], m.outVal[:0]
	i, j := 0, 0
	for i < len(m.ts) && j < len(ts) {
		switch {
		case m.ts[i] < ts[j]:
			m.outTs = append(m.outTs, m.ts[i])
			m.outVal = append(m.outVal, m.val[i])
			i++
		case m.ts[i] == ts[j]:
			m.outTs = append(m.outTs, m.ts[i])
			m.outVal = append(m.outVal, m.val[i])
			i++
			j++
		default:
			m.outTs = append(m.outTs, ts[j])
			m.outVal = append(m.outVal, val[j])
			j++
		}
	}
	m.outTs = append(m.outTs, m.ts[i:]...)
	m.outVal = append(m.outVal, m.val[i:]...)
	m.outTs = append(m.outTs, ts[j:]...)
	m.outVal = append(m.outVal, val[j:]...)
	m.ts, m.outTs = m.outTs, m.ts
	m.val, m.outVal = m.outVal, m.val
}

// mergeIfNeeded merges the parts of one partition when there are more of
// them than MaxParts. The caller holds mergeMu.
func (db *DB) mergeIfNeededLocked(pid uint64) error {
	// The snapshot reference is held until the merged part is installed:
	// an expiry running meanwhile must not free parts the merge reads.
	snap := db.acquire()
	var parts []*part
	for _, p := range snap.parts {
		if p.pid == pid {
			parts = append(parts, p)
		}
	}
	if len(parts) <= db.opts.MaxParts {
		db.release(snap)
		return nil
	}
	merged, written, err := db.mergeParts(pid, parts, snap.expireBefore)
	if err != nil {
		db.release(snap)
		return err
	}
	old := make(map[*part]bool, len(parts))
	for _, p := range parts {
		old[p] = true
	}
	rec := &manRecord{watermark: db.man.currentWatermark()}
	for _, p := range parts {
		rec.removes = append(rec.removes, partRef{id: p.id, pid: p.pid})
	}
	if merged != nil {
		rec.adds = append(rec.adds, partRef{id: merged.id, pid: merged.pid})
	}
	if err := db.man.append(rec, db.synced()); err != nil {
		if merged != nil {
			merged.close()
		}
		db.release(snap)
		return err
	}
	db.swap(func(s *snapshot) {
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
	})
	db.release(snap)
	db.addStat(func(s *Stats) { s.Merges++; s.MergeBytes += written })
	return nil
}

// mergeParts rewrites parts, newest first, into one new part. Rows are
// streamed series by series: only one series' rows are held at a time.
// A timestamp present in several parts keeps the value from the newest.
func (db *DB) mergeParts(pid uint64, parts []*part, cutoff int64) (*part, int64, error) {
	pool := db.parts.compressionPool()
	if pool != nil {
		defer pool.close()
	}
	w, err := db.parts.newWriter(pid, pool)
	if err != nil {
		return nil, 0, err
	}
	fail := func(err error) (*part, int64, error) {
		w.abort()
		return nil, 0, err
	}
	cursors := make([]*partCursor, len(parts))
	for i, p := range parts {
		cursors[i] = &partCursor{reader: newPartReader(p, new(readBuf))}
		if err := cursors[i].load(); err != nil {
			return fail(err)
		}
	}
	var m mergeScratch
	for {
		best := -1
		for i, c := range cursors {
			if c.ok() && (best < 0 || c.sid() < cursors[best].sid()) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		sid := cursors[best].sid()
		m.ts, m.val = m.ts[:0], m.val[:0]
		for _, c := range cursors { // newest part first
			for c.ok() && c.sid() == sid {
				ts, val := c.rows()
				if len(ts) > 0 && ts[0] < cutoff {
					start, _ := slices.BinarySearch(ts, cutoff)
					ts, val = ts[start:], val[start:]
				}
				m.mergeSeries(ts, val)
				c.cur++
				if err := c.load(); err != nil {
					return fail(err)
				}
			}
		}
		if err := w.addRun(sid, m.ts, m.val); err != nil {
			return fail(err)
		}
	}
	if w.rows == 0 && w.g.rows == 0 {
		// The cutoff advanced within this partition before the merge. All
		// inputs can retire in one record without creating an empty part.
		w.abort()
		return nil, 0, nil
	}
	if err := w.finish(); err != nil {
		return nil, 0, err
	}
	merged, err := w.seal()
	if err != nil {
		return nil, 0, err
	}
	return merged, w.written, nil
}

func (db *DB) mergeIfNeeded(pid uint64) error {
	db.mergeMu.Lock()
	defer db.mergeMu.Unlock()
	return db.mergeIfNeededLocked(pid)
}
