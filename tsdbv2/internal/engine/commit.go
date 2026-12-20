package engine

// CommitStep 标记刷出过程中的故障注入位置。
type CommitStep int

const (
	StepSealed            CommitStep = iota + 1 // memtable sealed, nothing written
	StepPartsWritten                            // staged QVP2 images complete
	StepPartsRenamed                            // extents appended, before manifest publication
	StepManifestCommitted                       // manifest record durable
	StepSnapshotSwapped                         // readers see the parts
	StepWALTruncated                            // covered WAL segments deleted
)

func (tbl *Table) hook(step CommitStep) error {
	if tbl.CommitHook != nil {
		return tbl.CommitHook(step)
	}
	return nil
}

// commit 刷出一张已封存的内存表。先生成数据区，再提交清单和查询视图，
// 最后回收清单水位已经覆盖的 WAL。
func (tbl *Table) commit(m *tableBuffer) error {
	return tbl.commitMemtable(m, true)
}

// commitMemtable 也供有界回放提交已验证的前缀。回放期间传入
// retireWAL=false，等最后一个回放读者关闭后统一回收日志。
func (tbl *Table) commitMemtable(m *tableBuffer, retireWAL bool) error {
	if err := tbl.hook(StepSealed); err != nil {
		return err
	}
	// 检查点之后可能失去原日志，先保证数据区所用的序列 ID 都能恢复名称。
	if err := tbl.series.flushPending(); err != nil {
		return err
	}
	if err := tbl.series.sync(); err != nil {
		return err
	}
	parts, err := tbl.writeMemtableParts(m)
	if err != nil {
		return err
	}
	if err := tbl.hook(StepPartsRenamed); err != nil {
		return err
	}
	if retireWAL {
		// 先同步共享日志到本次水位，随后才可以提交清单；即使关闭周期同步，恢复也需要读到该水位。
		if err := tbl.owner.journal.syncThrough(m.maxSeq); err != nil {
			return err
		}
	}
	published, err := tbl.publishFlush(m, parts)
	if err != nil {
		return err
	}
	m.Detach()
	if err := tbl.hook(StepSnapshotSwapped); err != nil {
		return err
	}
	if retireWAL {
		err = tbl.owner.journal.checkpoint(tbl.id, m.maxSeq)
		if err != nil {
			return err
		}
		if err := tbl.hook(StepWALTruncated); err != nil {
			return err
		}
	}
	for _, p := range published {
		if err := tbl.mergeIfNeeded(p.pid); err != nil {
			return err
		}
	}
	return nil
}

// publishFlush 在 mergeMu 下重新读取过期边界。编码期间 Expire 可能已推进边界。
// 完全过期的数据区直接丢弃。横跨边界的数据区由查询过滤，后续合并再清除旧行。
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

// publishCheckpointLocked 先追加清单，再切换查询快照。调用者持有 mergeMu，
// 并通过 update 决定数据区、封存表和读边界如何变化。刷出在两步之间保留故障注入点。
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
