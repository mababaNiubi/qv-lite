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

// recover 按以下固定顺序恢复单张表（发生在启动后台协程与共享 WAL 回放之前）：
//  1. 读 MANIFEST（获取生效 part 集合、水位、过期线、SERIES 持久长度）
//  2. 读并校验 SERIES（截断末尾半条记录，验证 QVS1 头与 tableID）
//  3. archives.Discover 只读扫描 data/*.qvp，建立 partID → 文件偏移映射（此时不删不截，防止误伤）
//  4. restoreParts 校验每个生效 part 的头尾/版本/分区间隔；仅确认损坏/截断的区另存为 *.bad 并记入 MANIFEST 移除，
//     缺失文件、不支持的版本或分区间隔冲突直接报错拒开，保留现场
//  5. archives.Reconcile 修剪归档尾部未认领字节；removeOrphans 删除残留 .qv-extent-*.tmp
//  6. prepareReplay 同步 SERIES 并计算本次回放过期下界 cutoff
func (tbl *Table) recover() error {
	var err error
	tbl.man, err = readManifest(filepath.Join(tbl.dir, "MANIFEST"))
	if err != nil {
		return err
	}
	tbl.parts.kind = tbl.kind
	tbl.parts.schemaRevision.Store(tbl.schema.Load().Revision)
	tbl.series, err = openSeriesCatalog(filepath.Join(tbl.dir, "SERIES"), tbl.id, tbl.man.seriesBytes)
	if err != nil {
		return err
	}
	if err := tbl.parts.archives.Discover(tbl.man.live); err != nil {
		return err
	}
	tbl.write.active = tbl.newActiveMemtable()
	if err := tbl.restoreParts(); err != nil {
		return err
	}
	if err := tbl.parts.archives.Reconcile(tbl.man.live); err != nil {
		return err
	}
	if err := tbl.parts.removeOrphans(); err != nil {
		return err
	}
	return tbl.prepareReplay()
}

func (tbl *Table) restoreParts() error {
	s := &snapshot{active: tbl.write.active, expireBefore: tbl.man.expireBefore}
	// Check versions before changing any live manifest entry.
	type damagedPart struct {
		ref   partRef
		cause error
	}
	var damaged []damagedPart
	interval := tbl.opts.PartitionInterval
	for ref := range tbl.man.live {
		tbl.parts.nextID.Store(max(tbl.parts.nextID.Load(), ref.ID+1))
		p, err := tbl.parts.open(ref)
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
	if err := tbl.man.openAppend(); err != nil {
		return err
	}
	for _, d := range damaged {
		if err := tbl.quarantine(d.ref, d.cause); err != nil {
			return err
		}
		tbl.stats.DamagedParts++
	}
	sortParts(s.parts)
	tbl.installSnapshot(s)
	return nil
}

// Save the damaged body before publishing its removal. A failure leaves the
// manifest reference intact so the next Open can retry.
func (tbl *Table) quarantine(ref partRef, cause error) error {
	path := filepath.Join(partitionDir(tbl.dir, ref.Partition), partName(ref.ID))
	span, ok := tbl.parts.archives.Lookup(ref)
	if !ok {
		return os.ErrNotExist
	}
	source := span.Reader()
	if err := preserveDamaged(source, path+".bad"); err != nil {
		return fmt.Errorf("tsdbv2: preserve extent %v after %v: %w", ref, cause, err)
	}
	rec := &manRecord{watermark: tbl.man.currentWatermark(), removes: []partRef{ref}}
	if err := tbl.man.append(rec); err != nil {
		return err
	}
	delete(tbl.man.live, ref)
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
