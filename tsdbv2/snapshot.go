package tsdbv2

import (
	"cmp"
	"slices"
	"sync/atomic"
)

// snapshot is the immutable view a query works on. The DB holds one
// reference to the current snapshot; every reader holds one more.
type snapshot struct {
	active       *memtable
	sealed       []*memtable // newest first, still being flushed
	parts        []*part     // partition ascending, then newest first
	maxPartTs    int64       // latest timestamp in any committed extent
	expireBefore int64       // inclusive lower bound for this reader
	commitGen    uint64      // generation of the committed rows used by QueryLatest
	refs         atomic.Int32
}

func removeMemtable(sealed []*memtable, m *memtable) []*memtable {
	out := make([]*memtable, 0, len(sealed))
	for _, s := range sealed {
		if s != m {
			out = append(out, s)
		}
	}
	return out
}

func insertParts(parts []*part, added []*part) []*part {
	out := append(slices.Clone(parts), added...)
	sortParts(out)
	return out
}

// sortParts orders parts by partition, newest first inside a partition.
func sortParts(parts []*part) {
	slices.SortFunc(parts, func(a, b *part) int {
		if a.pid != b.pid {
			return cmp.Compare(a.pid, b.pid)
		}
		return cmp.Compare(b.id, a.id)
	})
}

// swap updates a fresh copy of the view and drops the DB's reference to
// the previous one. Readers take the lock only to grab a reference.
func (db *DB) swap(update func(*snapshot)) {
	db.snapMu.Lock()
	old := db.snap.Load()
	next := &snapshot{active: old.active, sealed: old.sealed, parts: old.parts,
		expireBefore: old.expireBefore, commitGen: old.commitGen}
	update(next)
	db.installSnapshot(next)
	db.snapMu.Unlock()
	db.release(old)
}

// installSnapshot takes the DB's reference to the view and its parts.
// Called during Open or under snapMu.
func (db *DB) installSnapshot(next *snapshot) {
	next.refs.Store(1)
	if db.writeBudget != nil {
		if next.active != nil {
			next.active.writeRefs.Add(1)
		}
		for _, m := range next.sealed {
			m.writeRefs.Add(1)
		}
	}
	for _, p := range next.parts {
		p.refs.Add(1)
		next.maxPartTs = max(next.maxPartTs, p.maxTs)
	}
	db.snap.Store(next)
}

func (db *DB) acquire() *snapshot {
	db.snapMu.Lock()
	s := db.snap.Load()
	s.refs.Add(1)
	db.snapMu.Unlock()
	return s
}

// release drops a reader's reference. The last one frees the parts the
// snapshot was holding.
func (db *DB) release(s *snapshot) {
	if s.refs.Add(-1) != 0 {
		return
	}
	for _, p := range s.parts {
		p.release()
	}
	if db.writeBudget != nil {
		db.releaseWriteMemtable(s.active)
		for _, m := range s.sealed {
			db.releaseWriteMemtable(m)
		}
	}
}
