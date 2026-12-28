package engine

import "sort"

// 本文件实现末值查询 QueryLatest（Float / Int / Bool / String / Unknown / Structure 共用泛型入口 latestFor）：
//
//  1. 同样按 filesMu.RLock() → errClosed() → waitPublication() → resolve(tag) → acquire(snapshot) 执行。
//  2. 先查内存表（active + sealed）：每个单调递增 run 只需看最后一行，得到内存候选 best 与磁盘下界 after。
//     因为同时间戳内存赢磁盘，所以磁盘只有出现【严格大于 after】的行才可能覆盖内存结果。
//  3. 若 snap.maxPartTs <= after 直接返回内存结果；否则查序列级无锁缓存 committedCache（按 commitGen 校验）。
//     变长表只缓存时间上界（boundOnly=true），防止末值缓存钉死所有序列的大字符串或解码帧内存。
//  4. 缓存未命中时从最新分区倒查（同分区内 part.id 降序），命中更晚时间戳立刻抬高下界 lower，命中分区即止。

// QueryLatest 返回 tag 最新可见的采样点（若全部过期或无数据则 ok=false）。
func (tbl *Table) QueryLatest(tag string) (Sample, bool, error) {
	row, ok, err := tbl.queryLatestWord(tag)
	return row.floatSample(), ok, err
}

func (tbl *Table) queryLatestWord(tag string) (wordSample, bool, error) {
	return latestFor(tbl, tag, func(r wordSample, _ *tableBuffer) wordSample { return r }, tbl.committedAfter)
}

func (tbl *Table) queryLatestPayload(tag string) (payloadSample, bool, error) {
	return latestFor(tbl, tag, func(r wordSample, m *tableBuffer) payloadSample {
		return payloadSample{r.Tms, m.Texts()[r.V]}
	}, tbl.committedTextAfter)
}

func latestFor[S any](tbl *Table, tag string, memory func(wordSample, *tableBuffer) S, archive func(*snapshot, *series, int64) (S, bool, error)) (S, bool, error) {
	var zero S
	tbl.filesMu.RLock()
	defer tbl.filesMu.RUnlock()
	if err := tbl.errClosed(); err != nil {
		return zero, false, err
	}
	if err := tbl.waitPublication(); err != nil {
		return zero, false, err
	}
	s := tbl.series.resolve(tag)
	if s == nil {
		return zero, false, ErrTagNotFound
	}
	snap := tbl.acquire()
	defer tbl.release(snap)
	best, source := latestMemorySource(snap, s.ID)
	// expireBefore 是包含下界；无内存候选时设 after = expireBefore-1，配合后面磁盘查询 lower+1 恰好从 expireBefore 开始。
	after := snap.expireBefore - 1
	if source != nil {
		after = max(after, best.Tms)
	}
	if len(snap.parts) > 0 && snap.maxPartTs > after {
		row, found, err := archive(snap, s, after)
		if found || err != nil {
			return row, found, err
		}
	}
	if source == nil || best.Tms < snap.expireBefore {
		return zero, false, nil
	}
	return memory(best, source), true, nil
}

// -----------------------------------------------------------------------------
// 磁盘末值查询与无锁缓存
// -----------------------------------------------------------------------------

func (tbl *Table) committedAfter(snap *snapshot, s *series, after int64) (wordSample, bool, error) {
	if entry, ok := s.last.load(snap.commitGen); ok {
		if entry.row.Tms <= after {
			return wordSample{}, false, nil
		}
		if !entry.boundOnly {
			return entry.row, true, nil
		}
	}
	buf := borrowReadBuf(tbl.parts.cache)
	defer buf.recycle()
	row, found, err := latestCommitted(snap, s.ID, after, buf, (*part).latestWord)
	if err == nil {
		entry := committedEntry{row: row}
		if !found {
			// 未查到 > after 的行时记录时间上界，后续同代次查询只要 after 不变即可直接短路。
			entry = committedEntry{row: wordSample{Tms: after}, boundOnly: true}
		}
		s.last.store(snap.commitGen, entry)
	}
	return row, found, err
}

// committedTextAfter 只为变长表缓存“时间上界”，不缓存字符串内容，防止末值查询常驻钉住全表大字符串。
func (tbl *Table) committedTextAfter(snap *snapshot, s *series, after int64) (payloadSample, bool, error) {
	if e, ok := s.last.load(snap.commitGen); ok && e.row.Tms <= after {
		return payloadSample{}, false, nil
	}
	buf := borrowReadBuf(tbl.parts.cache)
	defer buf.recycle()
	r, found, err := latestCommitted(snap, s.ID, after, buf, (*part).latestText)
	if err == nil {
		if found {
			after = r.Tms
		}
		s.last.store(snap.commitGen, committedEntry{row: wordSample{Tms: after}, boundOnly: true})
	}
	return r, found, err
}

// latestCommitted 从最新分区倒查（各分区时间互不相交，命中一个更晚的分区即可直接返回）。
// 同分区内 part 按 id 降序排列（最新写入在前），遇到同时间戳时先看到的必为最新值。
func latestCommitted[S timestamped](s *snapshot, sid uint32, after int64, b *readBuf, read func(*part, uint32, int64, *readBuf) (S, bool, error)) (S, bool, error) {
	var zero S
	for end := len(s.parts); end > 0; {
		pid := s.parts[end-1].pid
		begin := sort.Search(end, func(i int) bool { return s.parts[i].pid >= pid })
		var best S
		found := false
		lower := after
		for _, p := range s.parts[begin:end] {
			if p.maxTs <= lower {
				continue
			}
			// 上一行已保证 p.maxTs > lower（含 lower == MaxInt64-1），因此 lower+1 绝不会溢出 int64。
			r, ok, err := read(p, sid, lower+1, b)
			if err != nil {
				return zero, false, err
			}
			if ok {
				best, found, lower = r, true, r.timestamp()
			}
		}
		if found {
			return best, true, nil
		}
		end = begin
	}
	return zero, false, nil
}

// -----------------------------------------------------------------------------
// 内存末值候选查找
// -----------------------------------------------------------------------------

func latestInMemtables(snap *snapshot, sid uint32) (wordSample, bool) {
	r, owner := latestMemorySource(snap, sid)
	return r, owner != nil
}

func latestMemorySource(snap *snapshot, sid uint32) (wordSample, *tableBuffer) {
	var best wordSample
	var owner *tableBuffer
	if rows, runs, unordered, _, found := snap.active.Lookup(sid, true); found {
		if r, ok := lastRow(rows, runs, unordered); ok {
			best, owner = r, snap.active
		}
	}
	for _, m := range snap.sealed {
		if rows, runs, unordered, _, found := m.Lookup(sid, false); found {
			// active 优于 sealed，sealed 内最新在前；只有严格更大的时间戳才覆盖当前候选。
			if r, has := lastRow(rows, runs, unordered); has && (owner == nil || r.Tms > best.Tms) {
				best, owner = r, m
			}
		}
	}
	return best, owner
}

// lastRow 返回单个内存表里“时间戳最大且到达最晚”的行。
// 每个 run 内部单调递增，因此只需检查每个 run 的尾行（按到达顺序）；乱序未跟踪 run 时才退化全扫。
func lastRow(rows []row, runs []int32, unordered bool) (wordSample, bool) {
	if len(rows) == 0 {
		return wordSample{}, false
	}
	best := -1
	consider := func(i int) {
		if best < 0 || rows[i].TS >= rows[best].TS {
			best = i
		}
	}
	if unordered && len(runs) == 0 {
		for i := range rows {
			consider(i)
		}
	} else {
		// 每个 run 的最后一行下标 = 下一个 run 的起始下标 - 1，再加上整个切片最后一行。
		for _, r := range runs {
			consider(int(r) - 1)
		}
		consider(len(rows) - 1)
	}
	return wordSample{Tms: rows[best].TS, V: rows[best].Word}, true
}
