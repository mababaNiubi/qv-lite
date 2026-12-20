package engine

// 本文件实现封存内存表的六步原子提交协议（以及供刷盘/合并/过期共用的 publishCheckpointLocked）：
//
//  1. StepSealed            同步 SERIES（保证新 sid 在未来删除 WAL 后仍可还原 tag 名）
//  2. StepPartsWritten      按分区排序去重并编码生成 QVP2 暂存镜像（>4 MiB 自动溢盘 .tmp）
//  3. StepPartsRenamed      追加进分区归档文件 data/p<pid>-<serial>.qvp（尚未被 MANIFEST 认领）
//     — 正常刷盘路径还会先 syncThrough(m.maxSeq)，确保关闭周期同步时检查点依然可对齐共享 WAL
//  4. StepManifestCommitted ★ 原子提交点：MANIFEST 同步落盘后，新 part 与水位正式生效
//  5. StepSnapshotSwapped   切换 snapshot 读视图并 Detach 旧内存表写缓存指针
//  6. StepWALTruncated      向库级 journal 上报水位；仅当所有表都覆盖某旧段时才推进 HEAD 并删段
//  7. mergeIfNeeded         对本次新增的每个分区检查是否超过 MaxParts，超过则流式合并
//
// 崩溃窗口：
//   - 在 [1]–[3] 崩溃：MANIFEST 未认领新 part，重启时截掉归档未提交尾并清理 .tmp，数据从 WAL 重放恢复。
//   - 在 [4] 之后崩溃：MANIFEST 已认领新 part 且水位已推进，重启直接加载新 part 并跳过 <= watermark 的日志。

// CommitStep 标记刷盘过程中的故障注入位置（供崩溃边界测试使用）。
type CommitStep int

const (
	StepSealed            CommitStep = iota + 1 // 内存表已封存，尚未写磁盘
	StepPartsWritten                            // QVP2 暂存镜像编码完成
	StepPartsRenamed                            // 已追加进归档文件，但 MANIFEST 尚未登记
	StepManifestCommitted                       // MANIFEST 记录已同步落盘（原子提交点）
	StepSnapshotSwapped                         // 读快照已切换，读者可见新 part
	StepWALTruncated                            // 已推进检查点并回收被覆盖的旧 WAL 段
)

func (tbl *Table) hook(step CommitStep) error {
	if tbl.CommitHook != nil {
		return tbl.CommitHook(step)
	}
	return nil
}

// commit 刷出一张已封存内存表并推进共享 WAL 检查点。
func (tbl *Table) commit(m *tableBuffer) error {
	return tbl.commitMemtable(m, true)
}

// commitMemtable 也供有界回放提交已验证的前缀。回放期间传入 retireWAL=false，
// 避免在回放循环中途删掉仍在读取的 WAL 段，等所有段扫完再统一上报检查点。
func (tbl *Table) commitMemtable(m *tableBuffer, retireWAL bool) error {
	if err := tbl.hook(StepSealed); err != nil {
		return err
	}
	// 步骤 1：先刷写并同步 SERIES，确保数据区引用的每个 sid 在 WAL 被回收后仍能找回名称。
	if err := tbl.series.flushPending(); err != nil {
		return err
	}
	if err := tbl.series.sync(); err != nil {
		return err
	}
	// 步骤 2–3：编码 QVP2 镜像并追加到各分区 .qvp 归档文件。
	parts, err := tbl.writeMemtableParts(m)
	if err != nil {
		return err
	}
	if err := tbl.hook(StepPartsRenamed); err != nil {
		return err
	}
	if retireWAL {
		// 即使表级/库级关闭了周期 WAL 同步，提交 MANIFEST 前也必须把被覆盖的共享日志落盘。
		if err := tbl.owner.journal.syncThrough(m.maxSeq); err != nil {
			return err
		}
	}
	// 步骤 4–5：在 mergeMu 下追加 MANIFEST 并切换查询快照，然后解绑旧内存表的写缓存指针。
	published, err := tbl.publishFlush(m, parts)
	if err != nil {
		return err
	}
	m.Detach()
	if err := tbl.hook(StepSnapshotSwapped); err != nil {
		return err
	}
	// 步骤 6：上报检查点水位，由库级 journal 决定是否可推进 HEAD 并回收旧日志段。
	if retireWAL {
		err = tbl.owner.journal.checkpoint(tbl.id, m.maxSeq)
		if err != nil {
			return err
		}
		if err := tbl.hook(StepWALTruncated); err != nil {
			return err
		}
	}
	// 步骤 7：按分区检查是否超过 MaxParts 触发合并。
	for _, p := range published {
		if err := tbl.mergeIfNeeded(p.pid); err != nil {
			return err
		}
	}
	return nil
}

// publishFlush 在 mergeMu 下重新读取最新过期下界（编码期间 Expire 可能已推进）。
// 完全过期的 part 直接退休；横跨截止线的 part 由查询过滤，待后续合并清除过期行。
func (tbl *Table) publishFlush(m *tableBuffer, parts []*part) ([]*part, error) {
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	cutoff := tbl.view.current.Load().expireBefore
	rec := &manRecord{watermark: m.maxSeq}
	rec.seriesBytes = tbl.series.fileBytes
	kept := make([]*part, 0, len(parts))
	for _, p := range parts {
		if p.maxTs < cutoff {
			if err := p.remove(); err != nil {
				return nil, err
			}
			continue
		}
		kept = append(kept, p)
		rec.adds = append(rec.adds, partRef{ID: p.id, Partition: p.pid})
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
// 调用方必须持有 mergeMu，并通过 update 回调描述新快照的变更（刷盘 / 合并 / 过期共用）。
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
