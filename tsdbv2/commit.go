package tsdbv2

// CommitStep names the points of the flush commit protocol at which a crash
// changes what is on disk.
type CommitStep int

const (
	StepSealed            CommitStep = iota + 1 // memtable sealed, nothing written
	StepPartsWritten                            // staged QVP2 images complete
	StepPartsRenamed                            // extents appended, before manifest publication
	StepManifestCommitted                       // manifest record durable
	StepSnapshotSwapped                         // readers see the parts
	StepWALTruncated                            // covered WAL segments deleted
)

func (db *DB) hook(step CommitStep) error {
	if db.CommitHook != nil {
		return db.CommitHook(step)
	}
	return nil
}

// commit turns one sealed memtable into parts and makes them visible. The
// archive reaches disk before its manifest reference. The manifest watermark
// tells recovery which WAL frames have already been included in the snapshot.
func (db *DB) commit(m *memtable) error {
	return db.commitMemtable(m, true)
}

// Recovery publishes a verified prefix with the normal protocol, and
// reclaims WAL files only after the last recovery reader has closed them.
func (db *DB) commitMemtable(m *memtable, retireWAL bool) error {
	if err := db.hook(StepSealed); err != nil {
		return err
	}
	// A durable checkpoint can retire the WAL. Persist the names for
	// every series in this memtable before its IDs become authoritative.
	if db.synced() {
		if db.shared != nil {
			if err := db.cat.flushPending(); err != nil {
				return err
			}
		}
		if err := db.cat.sync(); err != nil {
			return err
		}
	}
	pool := db.parts.compressionPool()
	defer func() {
		if pool != nil {
			pool.close()
		}
	}()
	writers, err := db.encodeMemtable(m, pool)
	defer abortWriters(writers)
	if err != nil {
		return err
	}
	var written int64
	for _, w := range writers {
		if err := w.finish(); err != nil {
			return err
		}
		written += w.pos + archiveHeaderSize
	}
	n := len(writers)
	db.addStat(func(s *Stats) { s.Commits++; s.PartsWritten += n; s.PartBytes += written })
	if err := db.hook(StepPartsWritten); err != nil {
		return err
	}
	parts := make([]*part, 0, len(writers))
	for _, w := range writers {
		p, err := w.seal()
		if err != nil {
			closeParts(parts)
			return err
		}
		parts = append(parts, p)
	}
	if err := db.hook(StepPartsRenamed); err != nil {
		closeParts(parts)
		return err
	}
	if db.shared != nil {
		// An acknowledged table checkpoint cannot name a sequence beyond
		// the surviving shared WAL tail, even with periodic sync disabled.
		if err := db.shared.owner.journal.syncThrough(m.maxSeq); err != nil {
			closeParts(parts)
			return err
		}
	}
	published, err := db.publishFlush(m, parts)
	if err != nil {
		closeParts(parts)
		return err
	}
	m.detach()
	if err := db.hook(StepSnapshotSwapped); err != nil {
		return err
	}
	if retireWAL {
		if db.shared != nil {
			err = db.shared.owner.journal.checkpoint(db.shared.id, m.maxSeq)
		} else {
			err = db.wal.truncateBefore(m.maxSeq)
		}
		if err != nil {
			return err
		}
		if err := db.hook(StepWALTruncated); err != nil {
			return err
		}
	}
	for _, p := range published {
		if err := db.mergeIfNeeded(p.pid); err != nil {
			return err
		}
	}
	return nil
}

// Expire can complete while the flush is encoding or renaming its files.
// Recheck their ranges under the same lock that publishes the cutoff. A
// straddling part is read through the snapshot's cutoff until compaction.
func (db *DB) publishFlush(m *memtable, parts []*part) ([]*part, error) {
	db.mergeMu.Lock()
	defer db.mergeMu.Unlock()
	cutoff := db.snap.Load().expireBefore
	rec := &manRecord{watermark: m.maxSeq}
	if db.shared != nil {
		// Only the managed flush worker writes SERIES. It synced this prefix
		// before encoding parts; later admissions can only add pending names.
		rec.seriesBytes = db.cat.fileBytes
	}
	kept := make([]*part, 0, len(parts))
	for _, p := range parts {
		if p.maxTs < cutoff {
			if err := p.remove(); err != nil {
				return nil, err
			}
			continue
		}
		kept = append(kept, p)
		rec.adds = append(rec.adds, partRef{id: p.id, pid: p.pid})
	}
	if err := db.man.append(rec, db.synced()); err != nil {
		return nil, err
	}
	if err := db.hook(StepManifestCommitted); err != nil {
		return nil, err
	}
	db.swap(func(s *snapshot) {
		s.sealed = removeMemtable(s.sealed, m)
		s.parts = insertParts(s.parts, kept)
		s.commitGen++
	})
	return kept, nil
}

func abortWriters(writers []*partWriter) {
	for _, w := range writers {
		w.abort()
	}
}

func closeParts(parts []*part) {
	for _, p := range parts {
		p.close()
	}
}
