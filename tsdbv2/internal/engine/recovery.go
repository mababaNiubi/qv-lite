package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// recover 先按清单恢复磁盘数据，再按 WAL 恢复清单之后的行。
// 整个过程发生在后台协程启动之前。打开失败时，由打开流程关闭已登记的句柄。
func (db *DB) recover() error {
	var err error
	db.man, err = readManifestFile(filepath.Join(db.dir, "MANIFEST"), db.shared != nil)
	if err != nil {
		return err
	}
	var id uint32
	if db.shared != nil {
		id = db.shared.id
		db.parts.durable = true
		db.parts.kind = db.shared.kind
		if def := db.shared.schema.Load(); def != nil {
			db.parts.schemaRevision.Store(def.Revision)
		}
	}
	db.cat, err = openCatalog(filepath.Join(db.dir, "SERIES"), id, db.man.seriesBytes)
	if err != nil {
		return err
	}
	if err := db.parts.archives.Discover(db.man.live); err != nil {
		return err
	}
	db.write.active = db.newActiveMemtable()
	if err := db.restoreParts(); err != nil {
		return err
	}
	if err := db.parts.archives.Reconcile(db.man.live); err != nil {
		return err
	}
	if err := db.parts.removeOrphans(db.man.live); err != nil {
		return err
	}
	if db.shared != nil {
		return db.prepareSharedReplay()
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
	s := &snapshot{active: db.write.active, expireBefore: db.man.expireBefore}
	// Check versions before changing any live manifest entry.
	type damagedPart struct {
		ref   partRef
		cause error
	}
	var damaged []damagedPart
	interval := db.opts.PartitionInterval
	for ref := range db.man.live {
		db.parts.nextID.Store(max(db.parts.nextID.Load(), ref.ID+1))
		p, err := db.parts.open(ref)
		if err != nil {
			// A missing file, an unsupported format, or an OS error may be
			// recoverable. Only quarantine a file proven corrupt or truncated.
			if !errors.Is(err, errCorrupt) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				closeParts(s.parts)
				return fmt.Errorf("tsdbv2: open extent %d in partition %d: %w", ref.ID, ref.Partition, err)
			}
			damaged = append(damaged, damagedPart{ref, err})
			continue
		}
		s.parts = append(s.parts, p)
		if p.rows > 0 && (partitionOf(p.minTs, interval) != p.pid || partitionOf(p.maxTs, interval) != p.pid) {
			closeParts(s.parts)
			return fmt.Errorf("%w: interval %s, extent %d in partition %d covers [%d, %d]",
				ErrPartitionInterval, interval, p.id, p.pid, p.minTs, p.maxTs)
		}
	}
	if err := db.man.openAppend(); err != nil {
		closeParts(s.parts)
		return err
	}
	for _, d := range damaged {
		if err := db.quarantine(d.ref, d.cause); err != nil {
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
	dir := filepath.Join(db.dir, "wal")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if db.write.budget != nil {
		return db.replayBudgetedWAL(dir, cutoff)
	}
	var byID map[uint32]*series // built only if a live frame needs replay
	replay := func(sid uint32, ts int64, val float64) {
		if ts < cutoff {
			return
		}
		if byID == nil {
			byID = db.cat.byID()
		}
		if s := byID[sid]; s != nil {
			db.write.active.append(s, ts, val)
		} else {
			db.droppedRows++ // the series record was lost
		}
	}
	w, err := openWAL(dir, wal.DefaultSegmentBytes, db.man.watermark, replay)
	if err != nil {
		return err
	}
	db.wal = w
	db.write.seq = w.Tail()
	if db.write.seq > db.man.watermark {
		// A replay containing only expired rows must also advance the checkpoint.
		db.write.active.maxSeq = db.write.seq
	}
	return nil
}

// Save the damaged body before publishing its removal. A failure leaves the
// manifest reference intact so the next Open can retry.
func (db *DB) quarantine(ref partRef, cause error) error {
	path := db.parts.loosePath(ref)
	var source io.Reader
	if span, ok := db.parts.archives.Lookup(ref); ok {
		source = span.Reader()
	} else {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		source = f
	}
	if err := preserveDamaged(source, path+".bad", db.synced()); err != nil {
		return fmt.Errorf("tsdbv2: preserve extent %v after %v: %w", ref, cause, err)
	}
	rec := &manRecord{watermark: db.man.currentWatermark(), removes: []partRef{ref}}
	if err := db.man.append(rec, db.synced()); err != nil {
		return err
	}
	delete(db.man.live, ref)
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
		if !e.IsDir() && strings.HasPrefix(e.Name(), ".qv-extent-") && strings.HasSuffix(e.Name(), ".tmp") {
			if err := os.Remove(filepath.Join(root, e.Name())); err != nil {
				return err
			}
		}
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
					if _, ok := live[partRef{ID: id, Partition: pid}]; !ok {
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

// Preserve only this damaged QVP2 body. Defer changing the manifest until
// the copy is complete, so recovery can safely retry after an interruption.
func preserveDamaged(r io.Reader, path string, durable bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	if err == nil && durable {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && durable {
		err = disk.SyncDir(dir)
	}
	return err
}
