package engine

// MemtableStats 按内存表代统计 CapacityBytes 结构估值，不是堆大小或写预算。
// 不含文本正文、行扩容后的废弃数组、接入与编码工作区、目录或 GC 滞留。
type MemtableStats struct {
	ActiveBytes                      int64 // 最近发布或回放后的活动表容量
	Sealed                           int   // 已封存至成功切换读视图并解绑写缓存，含失败后仍待处理的表
	SealedBytes, PeakSealedBytes     int64
	Retained                         int // 解绑后仍由旧视图持有的代数
	RetainedBytes, PeakRetainedBytes int64
	PeakNonActiveBytes               int64 // 同一时刻 SealedBytes + RetainedBytes 的峰值
}

// 只在安装、最终释放视图时更新，不在查询获取快照时记账。
// 与写预算引用分离，未启用预算时同样可以观察。statsMu 内不拿视图锁。
func (tbl *Table) trackView(s *snapshot, delta int) {
	tbl.statsMu.Lock()
	defer tbl.statsMu.Unlock()
	adjust := func(m *tableBuffer) {
		m.views += delta
		if m.views == 0 && m.retired {
			life := &tbl.stats.Memtables
			life.Retained--
			life.RetainedBytes -= m.sealedBytes
		}
	}
	if s.active != nil {
		adjust(s.active)
	}
	for _, m := range s.sealed {
		adjust(m)
	}
}

func (tbl *Table) finishSealed(m *tableBuffer) {
	tbl.statsMu.Lock()
	defer tbl.statsMu.Unlock()
	life := &tbl.stats.Memtables
	life.Sealed--
	life.SealedBytes -= m.sealedBytes
	if m.views > 0 {
		m.retired = true
		life.Retained++
		life.RetainedBytes += m.sealedBytes
		life.PeakRetainedBytes = max(life.PeakRetainedBytes, life.RetainedBytes)
	}
}
