package engine

// 本文件实现已封存内存表的原子提交流程（以及供刷盘 / 合并 / 过期共用的 publishCheckpointLocked）：
//
//  1. StepSealed            同步 SERIES（确保 WAL 回收后仍能通过 sid 还原 tag 名称）
//  2. StepPartsWritten      按分区排序去重并编码生成 QVP2 暂存镜像（超过 4 MiB 自动溢盘 .tmp）
//  3. StepPartsRenamed      追加进分区归档文件 data/p<pid>-<serial>.qvp（尚未被 MANIFEST 认领）
//     — 正常刷盘还会先 syncThrough(m.maxSeq)，保证关闭周期同步时检查点仍可对齐已落盘的共享 WAL
//  4. StepManifestCommitted ★ 原子提交点：MANIFEST 同步落盘后，新 part 与水位正式生效
//  5. StepSnapshotSwapped   切换 snapshot 读视图，并 Detach 旧内存表上的写缓存指针
//  6. StepWALTruncated      向库级 dbJournal 上报水位；只有所有表都覆盖某旧段后才回收该段
//  7. scheduleMerge         异步唤醒单协程 mergeLoop 执行 tier-k8-r8 连续分层合并（启动期同步）
//
// 崩溃边界：
//   - 在 [1]–[3] 崩溃：MANIFEST 未认领新 part，重启时归档对账会裁掉未提交尾并删掉 .tmp，数据由 WAL 重放恢复。
//   - 在 [4] 之后崩溃：MANIFEST 已认领新 part 且水位已推进，重启直接加载新 part 并跳过 <= watermark 的日志。

// CommitStep 标记刷盘提交的阶段位置，仅供崩溃边界测试通过 CommitHook 注入错误。
type CommitStep int

const (
	StepSealed            CommitStep = iota + 1 // 内存表已封存，尚未写盘
	StepPartsWritten                            // QVP2 暂存镜像编码完成
	StepPartsRenamed                            // 已追加进归档文件，尚未写入 MANIFEST
	StepManifestCommitted                       // MANIFEST 已同步落盘（原子提交点）
	StepSnapshotSwapped                         // 读快照已切换，读者可见新 part
	StepWALTruncated                            // 已上报检查点并尝试回收旧 WAL 段
)

func (tbl *Table) hook(step CommitStep) error {
	if tbl.CommitHook != nil {
		return tbl.CommitHook(step)
	}
	return nil
}

// commit 刷出一张已封存内存表并推进共享 WAL 检查点，返回本次涉及的分区号供背压检查。
func (tbl *Table) commit(m *tableBuffer) ([]uint64, error) {
	return tbl.commitMemtable(m, true)
}

// commitMemtable 也供有界回放（table_mem_budget_recovery.go）提交已校验的前缀。
// 回放期间传 retireWAL=false，防止在日志扫描中途删掉仍在读取的旧段，等所有段扫完再统一上报水位。
func (tbl *Table) commitMemtable(m *tableBuffer, retireWAL bool) ([]uint64, error) {
	if err := tbl.hook(StepSealed); err != nil {
		return nil, err
	}
	// 步骤 1：先刷写并同步 SERIES，确保数据区引用的每个 sid 在未来删掉 WAL 后仍能找回名称。
	_, seriesBytes, err := tbl.series.persist()
	if err != nil {
		return nil, err
	}
	// 步骤 2–3：编码各分区 QVP2 镜像并追加进归档文件。
	parts, err := tbl.writeMemtableParts(m)
	if err != nil {
		return nil, err
	}
	if err := tbl.hook(StepPartsRenamed); err != nil {
		return nil, err
	}
	if retireWAL {
		// 即使关闭了周期 WAL 同步，推进 MANIFEST 水位前也必须确保被覆盖的共享日志已落盘。
		if err := tbl.owner.journal.syncThrough(m.maxSeq); err != nil {
			return nil, err
		}
	}
	// 步骤 4–5：在 mergeMu 下提交 MANIFEST 并切换查询快照，随后解绑旧内存表写缓存指针。
	published, err := tbl.publishFlush(m, parts, seriesBytes)
	if err != nil {
		return nil, err
	}
	// Only published generations count. Later checkpoint failure cannot undo publication.
	var written int64
	for _, p := range parts {
		written += p.size + archiveHeaderSize
	}
	tbl.addStat(func(s *Stats) {
		s.Write.CheckpointLSN = max(s.Write.CheckpointLSN, m.maxSeq)
		s.Write.CommittedRows += m.liveRows
		s.Commits++
		s.PartsWritten += len(parts)
		s.PartBytes += written
	})
	m.Detach()
	tbl.finishSealed(m)
	if err := tbl.hook(StepSnapshotSwapped); err != nil {
		return nil, err
	}
	// 步骤 6：向 dbJournal 上报检查点水位，由库级判断可回收的日志段。
	if retireWAL {
		if err := tbl.owner.journal.checkpoint(tbl.id, m.maxSeq); err != nil {
			return nil, err
		}
		if err := tbl.hook(StepWALTruncated); err != nil {
			return nil, err
		}
	}
	// 步骤 7：异步调度本次写入涉及的分区分层合并（启动回放期同步执行）。
	var pids []uint64
	if len(published) > 0 {
		pids = make([]uint64, 0, len(published))
		for _, p := range published {
			pids = append(pids, p.pid)
		}
		if err := tbl.scheduleMerge(pids); err != nil {
			return nil, err
		}
	}
	return pids, nil
}

// publishFlush 在 mergeMu 下重新读取最新 expireBefore（编码期间并发 Expire 可能已推进过期线）。
// 完全落在过期线之前的 part 直接退休；横跨截止线的 part 靠查询过滤，待后续合并清除过期行。
func (tbl *Table) publishFlush(m *tableBuffer, parts []*part, seriesBytes uint64) ([]*part, error) {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	cutoff := tbl.view.current.Load().expireBefore
	rec := &manRecord{watermark: m.maxSeq, seriesBytes: seriesBytes}
	kept := make([]*part, 0, len(parts))
	var seq uint64
	for _, p := range parts {
		if p.maxTs < cutoff {
			if err := p.remove(); err != nil {
				return nil, err
			}
			continue
		}
		if seq == 0 {
			seq = tbl.man.nextPartSeq()
		}
		p.seq = seq
		kept = append(kept, p)
		rec.adds = append(rec.adds, partEntry{Ref: partRef{ID: p.id, Partition: p.pid}, Seq: seq})
	}
	if err := tbl.publishCheckpointLocked(rec, StepManifestCommitted, func(s *snapshot) {
		s.sealed = removeMemtable(s.sealed, m)
		s.parts = insertParts(s.parts, kept)
		s.commitGen++
	}); err != nil {
		return nil, err
	}
	return kept, nil
}

// publishCheckpointLocked 统一“先同步追加 MANIFEST，再切换查询快照”的提交协议。
// 调用方必须持有 mergeMu；刷盘、合并、过期三条路径共用本函数保证原子可见顺序。
func (tbl *Table) publishCheckpointLocked(rec *manRecord, afterManifest CommitStep, update func(*snapshot)) error {
	if err := tbl.man.append(rec); err != nil {
		return err
	}
	if afterManifest != 0 {
		if err := tbl.hook(afterManifest); err != nil {
			return err
		}
	}
	tbl.swap(update)
	return nil
}
