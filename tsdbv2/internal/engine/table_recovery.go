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

// 本文件负责单张表的启动恢复（在所属 Database 回放共享 WAL 与启动后台协程之前执行）。
//
// 固定恢复顺序（每一步都依赖前一步的校验结果）：
//  1. readManifest       读取 MANIFEST，取得生效 part 集合、水位、过期线与 SERIES 持久长度（此时不改盘）。
//  2. openSeriesCatalog  读取并校验 SERIES 头、tableID 与必要前缀，截断末尾半条记录。
//  3. archives.Discover  只读扫描 data/*.qvp 建立 partID → 偏移映射（先不删不截，防止误伤现场）。
//  4. restoreParts       逐个校验生效 part 的索引/版本/分区间隔：
//                        - 仅确认损坏/截断（errCorrupt / EOF / UnexpectedEOF）的区先另存为 *.bad 再从 MANIFEST 移出；
//                        - 缺失文件、不支持的版本、OS 错误或分区间隔冲突直接报错拒开，保留原现场。
//  5. archives.Reconcile 裁掉归档尾部未被 MANIFEST 认领的字节；removeOrphans 删除残留 .qv-extent-*.tmp。
//  6. prepareReplay      先 Sync SERIES，再计算本次共享 WAL 回放过期下界 cutoff。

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
	if err := tbl.parts.archives.Discover(tbl.man.liveRefs()); err != nil {
		return err
	}
	tbl.write.active = tbl.newActiveMemtable()
	if err := tbl.restoreParts(); err != nil {
		return err
	}
	// restoreParts 内的 quarantine 可能已从 tbl.man.live 移除损坏区，这里必须重新取 liveRefs。
	if err := tbl.parts.archives.Reconcile(tbl.man.liveRefs()); err != nil {
		return err
	}
	// Older headers have no L0 marker. Keep those files readable but do
	// not resume tiered appends into an unknown or merged generation.
	if tbl.opts.MaxParts >= mergeTierFanout {
		for _, p := range tbl.view.current.Load().parts {
			if !p.flushOutput {
				tbl.parts.archives.Seal(p.pid, p.path)
			}
		}
	}
	for _, pid := range tbl.parts.archives.SparsePartitions() {
		tbl.merge.pending[pid] = struct{}{}
	}
	if err := tbl.parts.removeOrphans(); err != nil {
		return err
	}
	return tbl.prepareReplay()
}

func (tbl *Table) restoreParts() error {
	s := &snapshot{active: tbl.write.active, expireBefore: tbl.man.expireBefore}
	type damagedPart struct {
		ref   partRef
		cause error
	}
	var damaged []damagedPart
	interval := tbl.opts.PartitionInterval
	// 先检查全部生效 part 的版本与分区间隔，确认无不可恢复错误后才修改 MANIFEST。
	for ref, seq := range tbl.man.live {
		tbl.parts.nextID.Store(max(tbl.parts.nextID.Load(), ref.ID+1))
		p, err := tbl.parts.open(ref)
		if err != nil {
			// 文件缺失、未知格式版本或系统 I/O 错误可能是人为/环境问题，必须拒开；
			// 仅当确认正文已损坏或截断时才隔离为 *.bad。
			if !errors.Is(err, errCorrupt) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("tsdbv2: open extent %d in partition %d: %w", ref.ID, ref.Partition, err)
			}
			damaged = append(damaged, damagedPart{ref, err})
			continue
		}
		p.seq = seq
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

// quarantine 先完整保存损坏的 QVP2 正文到 *.bad 并同步，再向 MANIFEST 追加移除记录；
// 若中途失败，MANIFEST 引用保持不动，下次 Open 可安全重试。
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

// removeOrphans 在归档对账完成后删除写入中断遗留的暂存文件（.qv-extent-*.tmp）。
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
