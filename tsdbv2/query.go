package tsdbv2

import (
	"cmp"
	"slices"
	"sort"
)

// Query returns the rows of tag in [start, end], ordered by timestamp. When
// several sources hold the same timestamp the newest one wins.
func (db *DB) Query(tag string, start, end int64) ([]Sample, error) {
	db.filesMu.RLock()
	defer db.filesMu.RUnlock()
	if err := db.errClosed(); err != nil {
		return nil, err
	}
	// Read your writes: a query sees every point accepted before it. The
	// worker publishes a block's rows once their frame is in the WAL, and
	// the wait ends when it has caught up with the batches handed over so
	// far. It comes before the tag lookup, because the worker is the one
	// that creates a series.
	if err := db.waitIngest(); err != nil {
		return nil, err
	}
	s := db.cat.resolve(tag)
	if s == nil {
		return nil, ErrTagNotFound
	}
	snap := db.acquire()
	defer db.release(snap)
	return db.query(snap, s.id, start, end)
}

// query merges the sources newest first: the active memtable, the sealed
// ones, then the parts. Each source is read without touching any other.
// The parts are read through one set of buffers, taken from a pool for
// the length of the query: a read then allocates nothing but the result.
func (db *DB) query(snap *snapshot, sid uint32, start, end int64) ([]Sample, error) {
	start = max(start, snap.expireBefore)
	if start > end {
		return nil, nil
	}
	b := readBufs.Get().(*readBuf)
	defer func() {
		// A buffer that grew for one large read must not be kept at that
		// size for the rest of the process.
		if cap(b.comp) > 1<<20 || cap(b.raw) > 4*defaultFrameRaw {
			return
		}
		readBufs.Put(b)
	}()
	var all []Sample
	var srcs [][]Sample
	mark := 0
	push := func() {
		if len(all) > mark {
			srcs = append(srcs, all[mark:len(all)])
			mark = len(all)
		}
	}
	if rows, runs, unordered, dup, ok := snap.active.lookup(sid, true); ok {
		all = appendRows(all, rows, runs, start, end, unordered, dup)
		push()
	}
	for _, m := range snap.sealed {
		if rows, runs, unordered, dup, ok := m.lookup(sid, false); ok {
			all = appendRows(all, rows, runs, start, end, unordered, dup)
			push()
		}
	}
	// The cutoff makes start nonnegative, and the range is nonempty.
	lo, hi := partitionOf(start, db.opts.PartitionInterval), partitionOf(end, db.opts.PartitionInterval)
	for _, p := range snap.parts {
		if p.pid < lo || p.pid > hi || p.maxTs < start || p.minTs > end {
			continue
		}
		var err error
		if all, err = p.read(sid, start, end, all, b); err != nil {
			return nil, err
		}
		push()
	}
	switch len(srcs) {
	case 0:
		return nil, nil
	case 1:
		return srcs[0], nil
	}
	return mergeSamples(srcs), nil
}

// appendRows appends the rows in [start, end] to dst, in the order they
// arrived, so that a stable sort keeps that order among equal timestamps
// and the newest of them can win. The memtable itself is never modified,
// because other readers may be looking at it.
//
// The rows arrive in runs of rising timestamps, and the window of each
// run is found by binary search, so only the window's rows are looked at:
// a dense series holds two million rows in a memtable, and a query for a
// second of it must not read all of them, late rows or not. A buffer
// whose runs are not tracked, because there were too many of them, is
// looked at row by row.
func appendRows(dst []Sample, rows []row, runs []int32, start, end int64, unordered, dup bool) []Sample {
	n0 := len(dst)
	if len(rows) == 0 {
		return dst
	}
	if unordered && len(runs) == 0 {
		for i := range rows {
			if rows[i].ts >= start && rows[i].ts <= end {
				dst = append(dst, Sample{Tms: rows[i].ts, V: rows[i].val})
			}
		}
	} else {
		for from, r := 0, 0; ; r++ {
			to := len(rows)
			if r < len(runs) {
				to = int(runs[r])
			}
			lo, hi := runWindow(rows[from:to], start, end)
			for _, r := range rows[from+lo : from+hi] {
				dst = append(dst, Sample{Tms: r.ts, V: r.val})
			}
			if to == len(rows) {
				break
			}
			from = to
		}
	}
	if unordered {
		slices.SortStableFunc(dst[n0:], func(a, b Sample) int { return cmp.Compare(a.Tms, b.Tms) })
	}
	if unordered || dup {
		// A stable sort keeps arrival order among equal timestamps, so the
		// last of them is the newest.
		n := n0
		for i := n0; i < len(dst); i++ {
			if n > n0 && dst[n-1].Tms == dst[i].Tms {
				dst[n-1] = dst[i]
			} else {
				dst[n] = dst[i]
				n++
			}
		}
		dst = dst[:n]
	}
	return dst
}

// runWindow returns, as indexes into run, the rows of one run, whose
// timestamps rise, that lie in [start, end].
func runWindow(run []row, start, end int64) (lo, hi int) {
	lo, hi = 0, len(run)
	if run[0].ts < start {
		lo = sort.Search(len(run), func(i int) bool { return run[i].ts >= start })
	}
	if run[len(run)-1].ts > end {
		hi = sort.Search(len(run), func(i int) bool { return run[i].ts > end })
	}
	return lo, hi
}

// mergeSamples merges sources that are each sorted by timestamp and ordered
// newest first.
func mergeSamples(srcs [][]Sample) []Sample {
	total := 0
	for _, s := range srcs {
		total += len(s)
	}
	out := make([]Sample, 0, total)
	idx := make([]int, len(srcs))
	for {
		best := -1
		for i, s := range srcs {
			if idx[i] < len(s) && (best < 0 || s[idx[i]].Tms < srcs[best][idx[best]].Tms) {
				best = i
			}
		}
		if best < 0 {
			return out
		}
		s := srcs[best]
		ts := s[idx[best]].Tms
		for idx[best]+1 < len(s) && s[idx[best]+1].Tms == ts {
			idx[best]++
		}
		out = append(out, s[idx[best]])
		// Every older source drops its rows at the same timestamp: the
		// newest one just won.
		for i := best; i < len(srcs); i++ {
			t := srcs[i]
			for idx[i] < len(t) && t[idx[i]].Tms == ts {
				idx[i]++
			}
		}
	}
}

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
	ts, v, found := s.committed(snap.commitGen)
	committed := Sample{Tms: ts, V: v}
	if !found {
		var buf readBuf
		for _, p := range snap.parts {
			if p.maxTs < snap.expireBefore {
				continue
			}
			r, has, err := p.latest(s.id, snap.expireBefore, &buf)
			if err != nil {
				return Sample{}, false, err
			}
			if has && (!found || r.Tms > committed.Tms) {
				committed, found = r, true
			}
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
