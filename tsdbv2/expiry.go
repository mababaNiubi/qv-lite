package tsdbv2

import (
	"cmp"
	"slices"
)

// Expire hides rows with timestamps below t from new reads and drops parts
// in fully expired partitions. It returns the number of parts retired.
// The cutoff survives reopen even if no part can be retired yet.
func (db *DB) Expire(t int64) (int, error) {
	db.mergeMu.Lock()
	defer db.mergeMu.Unlock()
	if err := db.errClosed(); err != nil {
		return 0, err
	}
	snap := db.snap.Load()
	if t <= snap.expireBefore {
		return 0, nil
	}
	// Parts are sorted by partition. Comparing partition numbers also
	// avoids overflowing the end timestamp of the last possible partition.
	firstKept := partitionOf(t, db.opts.PartitionInterval)
	n, _ := slices.BinarySearchFunc(snap.parts, firstKept, func(p *part, pid uint64) int { return cmp.Compare(p.pid, pid) })
	retired := snap.parts[:n]
	rec := &manRecord{watermark: db.man.currentWatermark(), expireBefore: t}
	for _, p := range retired {
		rec.removes = append(rec.removes, partRef{id: p.id, pid: p.pid})
	}
	if err := db.man.append(rec, db.synced()); err != nil {
		return 0, err
	}
	db.swap(func(s *snapshot) {
		for _, p := range retired {
			p.unlinked.Store(true)
		}
		if n > 0 {
			s.parts = slices.Clone(s.parts[n:])
		}
		s.expireBefore = t
		s.commitGen++
	})
	for i, p := range retired {
		if i == 0 || p.pid != retired[i-1].pid {
			db.parts.removeEmptyPartition(p.pid)
		}
	}
	return n, nil
}
