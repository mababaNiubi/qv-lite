package tsdbv2

// CommitStep names the points of the flush commit protocol at which a crash
// changes what is on disk.
type CommitStep int

const (
	StepSealed            CommitStep = iota + 1 // memtable sealed, nothing written
	StepPartsWritten                            // *.tmp written, not renamed
	StepPartsRenamed                            // renamed to *.part, not in the manifest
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
// steps are ordered so that a crash at any point leaves either the WAL or
// the parts holding every acknowledged row, never both for the same row.
func (db *DB) commit(m *memtable) error {
	if err := db.hook(StepSealed); err != nil {
		return err
	}
	pool := db.parts.compressionPool()
	defer func() {
		if pool != nil {
			pool.close()
		}
	}()
	writers, err := db.encodeMemtable(m, pool)
	if err != nil {
		abortWriters(writers)
		return err
	}
	var written int64
	for i, w := range writers {
		if err := w.finish(); err != nil {
			abortWriters(writers[i+1:])
			return err
		}
		written += w.written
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
	published, err := db.publishFlush(m, parts)
	if err != nil {
		closeParts(parts)
		return err
	}
	if err := db.hook(StepSnapshotSwapped); err != nil {
		return err
	}
	m.detach()
	if err := db.wal.truncateBefore(m.maxSeq); err != nil {
		return err
	}
	if err := db.hook(StepWALTruncated); err != nil {
		return err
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
	kept := make([]*part, 0, len(parts))
	for _, p := range parts {
		if p.maxTs < cutoff {
			if err := db.parts.discardUnpublished(p); err != nil {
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
