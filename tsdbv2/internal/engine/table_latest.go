package engine

import "sort"

// 本文件实现末值查询 QueryLatest：
//
//  1. 开场同样是 filesMu.RLock() → waitIngest() → resolve(tag) → acquire snapshot
//  2. 先扫内存表（active + sealed），每个递增 run 只需看最后一行，得到 best 与磁盘下界 after = max(expireBefore-1, best.Tms)
//     （因为同时间戳内存赢磁盘，所以磁盘只有存在严格 > after 的行才有机会赢）
//  3. 若 snap.maxPartTs <= after 则直接跳过磁盘；否则先查每序列的 committedCache（按 commitGen 校验，seq-lock 无锁读）
//     — 文本/复合表只缓存时间上界 boundOnly=true，避免末值缓存钉死大字符串或帧内存
//  4. 未命中缓存则从最新分区倒查（同分区按 part.id 降序），找到一个更晚的值立刻抬高 lower，命中即停，不再扫更老分区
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
	if err := tbl.waitIngest(); err != nil {
		return zero, false, err
	}
	s := tbl.series.resolve(tag)
	if s == nil {
		return zero, false, ErrTagNotFound
	}
	snap := tbl.acquire()
	defer tbl.release(snap)
	best, source := latestMemorySource(snap, s.ID)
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
			entry = committedEntry{row: wordSample{Tms: after}, boundOnly: true}
		}
		s.last.store(snap.commitGen, entry)
	}
	return row, found, err
}

// Cache only a time bound for text. A last-value read must not pin every
// series' last string or the frame from which it was decoded.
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

// Time partitions are disjoint. Within the newest matching partition,
// inspect extents newest first so an equal timestamp keeps its last write.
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
			// p.maxTs > lower, so the inclusive bound fits even at MaxInt64.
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
			if r, has := lastRow(rows, runs, unordered); has && (owner == nil || r.Tms > best.Tms) {
				best, owner = r, m
			}
		}
	}
	return best, owner
}

// lastRow returns the newest row of a buffer: the latest of those with the
// highest timestamp, which is the last row of the run that arrived last
// among them. Each run rises, so only its last row can be a buffer's
// newest, and the runs are looked at in arrival order. A buffer whose runs
// are not tracked is read row by row.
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
		// The row before each run's first row, then the buffer's last.
		for _, r := range runs {
			consider(int(r) - 1)
		}
		consider(len(rows) - 1)
	}
	return wordSample{Tms: rows[best].TS, V: rows[best].Word}, true
}
