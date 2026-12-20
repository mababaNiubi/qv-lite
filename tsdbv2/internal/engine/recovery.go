package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// recover 先按清单恢复磁盘数据，再按 WAL 恢复清单之后的行。
// 整个过程发生在后台协程启动之前。打开失败时，由打开流程关闭已登记的句柄。
func (db *DB) recover() error {
	var err error
	db.man, err = readManifest(filepath.Join(db.dir, "MANIFEST"))
	if err != nil {
		return err
	}
	id := db.shared.id
	db.parts.kind = db.shared.kind
	db.parts.schemaRevision.Store(db.shared.schema.Load().Revision)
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
	if err := db.parts.removeOrphans(); err != nil {
		return err
	}
	return db.prepareSharedReplay()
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
				return fmt.Errorf("tsdbv2: open extent %d in partition %d: %w", ref.ID, ref.Partition, err)
			}
			damaged = append(damaged, damagedPart{ref, err})
			continue
		}
		s.parts = append(s.parts, p)
		if p.rows > 0 && (partitionOf(p.minTs, interval) != p.pid || partitionOf(p.maxTs, interval) != p.pid) {
			return fmt.Errorf("%w: interval %s, extent %d in partition %d covers [%d, %d]",
				ErrPartitionInterval, interval, p.id, p.pid, p.minTs, p.maxTs)
		}
	}
	if err := db.man.openAppend(); err != nil {
		return err
	}
	for _, d := range damaged {
		if err := db.quarantine(d.ref, d.cause); err != nil {
			return err
		}
		db.stats.DamagedParts++
	}
	sortParts(s.parts)
	db.installSnapshot(s)
	return nil
}

// Save the damaged body before publishing its removal. A failure leaves the
// manifest reference intact so the next Open can retry.
func (db *DB) quarantine(ref partRef, cause error) error {
	path := filepath.Join(partitionDir(db.dir, ref.Partition), partName(ref.ID))
	span, ok := db.parts.archives.Lookup(ref)
	if !ok {
		return os.ErrNotExist
	}
	source := span.Reader()
	if err := preserveDamaged(source, path+".bad"); err != nil {
		return fmt.Errorf("tsdbv2: preserve extent %v after %v: %w", ref, cause, err)
	}
	rec := &manRecord{watermark: db.man.currentWatermark(), removes: []partRef{ref}}
	if err := db.man.append(rec); err != nil {
		return err
	}
	delete(db.man.live, ref)
	return nil
}

// 归档已完成对账，只清理写入中断的暂存文件。
func (s *partStore) removeOrphans() error {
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
	}
	return nil
}

// Preserve only this damaged QVP2 body. Defer changing the manifest until
// the copy is complete, so recovery can safely retry after an interruption.
func preserveDamaged(r io.Reader, path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = disk.SyncDir(dir)
	}
	return err
}
