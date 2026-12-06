package tsdbv2

import "sort"

// QueryLatest returns the newest row of tag by timestamp without decoding
// a block for anything still in a memtable. The write path keeps no last
// value: the memtables are read directly, and the newest row among the
// committed parts is cached per series until the next commit changes the
// parts. Like Query it first waits for every point accepted before the
// call.
func (db *DB) QueryLatest(tag string) (Sample, bool, error) {
	db.filesMu.RLock()
	defer db.filesMu.RUnlock()
	if err := db.errClosed(); err != nil {
		return Sample{}, false, err
	}
	if err := db.waitIngest(); err != nil {
		return Sample{}, false, err
	}
	s := db.cat.resolve(tag)
	if s == nil {
		return Sample{}, false, ErrTagNotFound
	}
	snap := db.acquire()
	defer db.release(snap)
	best, ok := latestInMemtables(snap, s.id)
	// Memory wins ties with committed rows. The snapshot bound also
	// covers extents from a reopen or a concurrent merge.
	if ok && best.Tms >= snap.maxPartTs && best.Tms >= snap.expireBefore {
		return best, true, nil
	}
	ts, v, found := s.committed(snap.commitGen)
	committed := Sample{Tms: ts, V: v}
	if !found {
		buf := borrowReadBuf(db.parts.cache)
		defer buf.recycle()
		var err error
		after := snap.expireBefore - 1
		if ok {
			after = max(after, best.Tms)
		}
		committed, found, err = latestCommitted(snap, s.id, after, buf)
		if err != nil {
			return Sample{}, false, err
		}
		if found {
			s.setCommitted(committed.Tms, committed.V, snap.commitGen)
		}
	}
	if found && (!ok || committed.Tms > best.Tms) {
		best, ok = committed, true
	}
	if !ok || best.Tms < snap.expireBefore {
		return Sample{}, false, nil
	}
	return best, ok, nil
}

// Time partitions are disjoint. Within the newest matching partition,
// inspect extents newest first so an equal timestamp keeps its last write.
func latestCommitted(s *snapshot, sid uint32, after int64, b *readBuf) (Sample, bool, error) {
	for end := len(s.parts); end > 0; {
		pid := s.parts[end-1].pid
		begin := sort.Search(end, func(i int) bool { return s.parts[i].pid >= pid })
		var best Sample
		found := false
		lower := after
		for _, p := range s.parts[begin:end] {
			if p.maxTs <= lower {
				continue
			}
			// p.maxTs > lower, so the inclusive bound fits even at MaxInt64.
			r, ok, err := p.latest(sid, lower+1, b)
			if err != nil {
				return Sample{}, false, err
			}
			if ok {
				best, found, lower = r, true, r.Tms
			}
		}
		if found {
			return best, true, nil
		}
		end = begin
	}
	return Sample{}, false, nil
}

func latestInMemtables(snap *snapshot, sid uint32) (Sample, bool) {
	best, ok := Sample{}, false
	if rows, runs, unordered, _, found := snap.active.lookup(sid, true); found {
		best, ok = lastRow(rows, runs, unordered)
	}
	for _, m := range snap.sealed {
		if rows, runs, unordered, _, found := m.lookup(sid, false); found {
			if r, has := lastRow(rows, runs, unordered); has && (!ok || r.Tms > best.Tms) {
				best, ok = r, true
			}
		}
	}
	return best, ok
}

// lastRow returns the newest row of a buffer: the latest of those with the
// highest timestamp, which is the last row of the run that arrived last
// among them. Each run rises, so only its last row can be a buffer's
// newest, and the runs are looked at in arrival order. A buffer whose runs
// are not tracked is read row by row.
func lastRow(rows []row, runs []int32, unordered bool) (Sample, bool) {
	if len(rows) == 0 {
		return Sample{}, false
	}
	best := -1
	consider := func(i int) {
		if best < 0 || rows[i].ts >= rows[best].ts {
			best = i
		}
	}
	if unordered && len(runs) == 0 {
		for i := range rows {
			consider(i)
		}
	} else {
		// The row before each run's first row, then the buffer's last.
		for _, r := range runs {
			consider(int(r) - 1)
		}
		consider(len(rows) - 1)
	}
	return Sample{Tms: rows[best].ts, V: rows[best].val}, true
}
