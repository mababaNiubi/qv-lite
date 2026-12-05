package tsdbv2

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// recover establishes the first readable snapshot before any workers start.
// Open owns every handle assigned to db and closes them all on failure.
func (db *DB) recover() error {
	var err error
	db.cat, err = openCatalog(filepath.Join(db.dir, "SERIES"))
	if err != nil {
		return err
	}
	db.man, err = openManifest(filepath.Join(db.dir, "MANIFEST"))
	if err != nil {
		return err
	}
	db.active = newMemtable()
	if err := db.restoreParts(); err != nil {
		return err
	}
	if err := db.parts.removeOrphans(db.man.live); err != nil {
		return err
	}
	cutoff := db.man.expireBefore
	if db.opts.Retention > 0 {
		cutoff = max(cutoff, db.now()-int64(db.opts.Retention))
	}
	if err := db.replayWAL(cutoff); err != nil {
		return err
	}
	if db.opts.Retention > 0 {
		_, err = db.Expire(cutoff)
	}
	return err
}

func (db *DB) restoreParts() error {
	s := &snapshot{active: db.active, expireBefore: db.man.expireBefore}
	// Check versions before changing any live manifest entry.
	type damagedPart struct {
		ref   partRef
		cause error
	}
	var damaged []damagedPart
	for ref := range db.man.live {
		p, err := db.parts.open(ref)
		if err != nil {
			// A missing file, an unsupported format, or an OS error may be
			// recoverable. Only quarantine a file proven corrupt or truncated.
			if !errors.Is(err, errCorrupt) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				closeParts(s.parts)
				return fmt.Errorf("tsdbv2: open part %s: %w", db.parts.path(ref), err)
			}
			damaged = append(damaged, damagedPart{ref, err})
			continue
		}
		s.parts = append(s.parts, p)
		db.parts.nextID.Store(max(db.parts.nextID.Load(), p.id+1))
	}
	for _, d := range damaged {
		if err := quarantine(db.man, db.parts.path(d.ref), d.ref, db.synced(), d.cause); err != nil {
			closeParts(s.parts)
			return err
		}
		db.stats.DamagedParts++
	}
	sortParts(s.parts)
	db.installSnapshot(s)
	return nil
}

func (db *DB) replayWAL(cutoff int64) error {
	var byID map[uint32]*series // built only if a live frame needs replay
	replay := func(sid uint32, ts int64, val float64) {
		if ts < cutoff {
			return
		}
		if byID == nil {
			byID = db.cat.byID()
		}
		if s := byID[sid]; s != nil {
			db.active.append(s, ts, val)
		} else {
			db.droppedRows++ // the series record was lost
		}
	}
	w, err := openWAL(filepath.Join(db.dir, "wal"), defaultWALSize, db.man.watermark, replay)
	if err != nil {
		return err
	}
	db.wal = w
	db.frameSeq = w.nextSeq - 1
	if db.frameSeq > db.man.watermark {
		// A replay containing only expired rows must also advance the checkpoint.
		db.active.maxSeq = db.frameSeq
	}
	return nil
}

// quarantine takes a part that will not open out of the database. The file
// is renamed, so nothing reads it by accident and what is left of it stays
// for a recovery attempt, and a manifest record drops it. Its rows are
// lost; that is the price of keeping the other parts readable.
func quarantine(man *manifest, path string, ref partRef, durable bool, cause error) error {
	if err := os.Remove(path + ".bad"); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(path, path+".bad"); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("tsdbv2: part %s cannot be read (%v) and cannot be set aside: %w", path, cause, err)
	}
	rec := &manRecord{watermark: man.currentWatermark(), removes: []partRef{ref}}
	if err := man.append(rec, durable); err != nil {
		return err
	}
	delete(man.live, ref)
	return nil
}

// removeOrphans deletes unfinished parts and finished ones that no manifest
// record names.
func (s *partStore) removeOrphans(live map[partRef]struct{}) error {
	root := filepath.Join(s.root, "data")
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "p=") {
			continue
		}
		pid, err := strconv.ParseUint(strings.TrimPrefix(e.Name(), "p="), 10, 64)
		if err != nil {
			continue
		}
		dir := filepath.Join(root, e.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, f := range files {
			path := filepath.Join(dir, f.Name())
			switch {
			case strings.HasSuffix(f.Name(), ".tmp"):
				err = os.Remove(path)
			case strings.HasSuffix(f.Name(), ".part"):
				if id, perr := strconv.ParseUint(strings.TrimSuffix(f.Name(), ".part"), 10, 64); perr == nil {
					if _, ok := live[partRef{id: id, pid: pid}]; !ok {
						err = os.Remove(path)
					}
				}
			}
			if err != nil {
				return err
			}
		}
		if rest, rerr := os.ReadDir(dir); rerr == nil && len(rest) == 0 {
			os.Remove(dir)
		}
	}
	return nil
}
