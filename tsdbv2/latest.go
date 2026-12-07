package tsdbv2

import "sort"

// QueryLatest waits for previously accepted writes, then returns the
// newest visible sample. Memory wins ties with archived samples.
func (db *DB) QueryLatest(tag string) (Sample, bool, error) {
	row, ok, err := db.queryLatestWord(tag)
	return row.floatSample(), ok, err
}

func (db *DB) queryLatestWord(tag string) (wordSample, bool, error) {
	db.filesMu.RLock()
	defer db.filesMu.RUnlock()
	if err := db.errClosed(); err != nil {
		return wordSample{}, false, err
	}
	if err := db.waitIngest(); err != nil {
		return wordSample{}, false, err
	}
	s := db.cat.resolve(tag)
	if s == nil {
		return wordSample{}, false, ErrTagNotFound
	}
	snap := db.acquire()
	defer db.release(snap)
	best, ok := latestInMemtables(snap, s.id)
	after := snap.expireBefore - 1
	if ok {
		after = max(after, best.Tms)
	}
	if len(snap.parts) > 0 && snap.maxPartTs > after {
		row, found, err := db.committedAfter(snap, s, after)
		if found || err != nil {
			return row, found, err
		}
	}
	if !ok || best.Tms < snap.expireBefore {
		return wordSample{}, false, nil
	}
	return best, ok, nil
}

func (db *DB) committedAfter(snap *snapshot, s *series, after int64) (wordSample, bool, error) {
	if entry, ok := s.last.load(snap.commitGen); ok {
		if entry.row.Tms <= after {
			return wordSample{}, false, nil
		}
		if !entry.boundOnly {
			return entry.row, true, nil
		}
	}
	buf := borrowReadBuf(db.parts.cache)
	defer buf.recycle()
	row, found, err := latestCommitted(snap, s.id, after, buf)
	if err == nil {
		entry := committedEntry{row: row}
		if !found {
			entry = committedEntry{row: wordSample{Tms: after}, boundOnly: true}
		}
		s.last.store(snap.commitGen, entry)
	}
	return row, found, err
}

// Time partitions are disjoint. Within the newest matching partition,
// inspect extents newest first so an equal timestamp keeps its last write.
func latestCommitted(s *snapshot, sid uint32, after int64, b *readBuf) (wordSample, bool, error) {
	for end := len(s.parts); end > 0; {
		pid := s.parts[end-1].pid
		begin := sort.Search(end, func(i int) bool { return s.parts[i].pid >= pid })
		var best wordSample
		found := false
		lower := after
		for _, p := range s.parts[begin:end] {
			if p.maxTs <= lower {
				continue
			}
			// p.maxTs > lower, so the inclusive bound fits even at MaxInt64.
			r, ok, err := p.latestWord(sid, lower+1, b)
			if err != nil {
				return wordSample{}, false, err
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
	return wordSample{}, false, nil
}

func latestInMemtables(snap *snapshot, sid uint32) (wordSample, bool) {
	best, ok := wordSample{}, false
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
func lastRow(rows []row, runs []int32, unordered bool) (wordSample, bool) {
	if len(rows) == 0 {
		return wordSample{}, false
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
	return wordSample{Tms: rows[best].ts, V: rows[best].word}, true
}
