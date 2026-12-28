package engine

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// 本文件实现按分区流式归并扫描（scanWords / scanPayload）：
//   - 仅收集实际存在数据的分区号（绝不线性遍历空 [lo..hi] 分区，防 end=math.MaxInt64 死循环）。
//   - 单个磁盘 part 每次只解码 1 个行组（<= 4096 行），经最小堆按 (ts asc, priority asc) 流式吐出并去重。
//   - 支持 ctx 取消/超时（每 1024 点检查一次）与回调提前返回 false 中止。

func partitionBounds(pid uint64, interval time.Duration) (int64, int64) {
	iv := int64(interval)
	maxPid := uint64(math.MaxInt64 / iv)
	if pid > maxPid {
		return math.MaxInt64, math.MaxInt64
	}
	pStart := int64(pid) * iv
	if pid == maxPid || math.MaxInt64-pStart < iv-1 {
		return pStart, math.MaxInt64
	}
	return pStart, pStart + iv - 1
}

type streamCursor[S timestamped] struct {
	rows     []S
	pos      int
	priority int
	loadNext func() ([]S, error)
}

func (c *streamCursor[S]) cur() S { return c.rows[c.pos] }

func (c *streamCursor[S]) advance() (bool, error) {
	c.pos++
	if c.pos < len(c.rows) {
		return true, nil
	}
	c.rows = c.rows[:0]
	c.pos = 0
	if c.loadNext == nil {
		return false, nil
	}
	next, err := c.loadNext()
	if err != nil {
		return false, err
	}
	if len(next) == 0 {
		return false, nil
	}
	c.rows = next
	return true, nil
}

func compareStreamCursor[S timestamped](a, b *streamCursor[S]) int {
	if ta, tb := a.cur().timestamp(), b.cur().timestamp(); ta != tb {
		return cmp.Compare(ta, tb)
	}
	return cmp.Compare(a.priority, b.priority)
}

func siftDownStream[S timestamped](h []*streamCursor[S], i int) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		smallest := left
		if right := left + 1; right < n && compareStreamCursor(h[right], h[left]) < 0 {
			smallest = right
		}
		if compareStreamCursor(h[i], h[smallest]) <= 0 {
			return
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func newDiskStreamCursor[S timestamped, V any](
	p *part, sid uint32, pStart, pEnd int64, priority int, b *readBuf,
	values func(columncodec.Column) []V,
	makeSample func(int64, V) S,
) (*streamCursor[S], error) {
	hits := p.hits(sid, pStart, pEnd, nil)
	if len(hits) == 0 {
		return nil, nil
	}
	reader := newPartReader(p, b)
	idx := 0
	var groupBuf []S
	load := func() ([]S, error) {
		for idx < len(hits) {
			g := hits[idx]
			idx++
			groupBuf = groupBuf[:0]
			err := reader.visitRange(g, sid, pStart, pEnd, false, func(_ uint32, ts []int64, c columncodec.Column) {
				vals := values(c)
				groupBuf = slices.Grow(groupBuf, len(ts))
				for i, t := range ts {
					groupBuf = append(groupBuf, makeSample(t, vals[i]))
				}
			})
			if err != nil {
				return nil, err
			}
			if len(groupBuf) > 0 {
				return groupBuf, nil
			}
		}
		return nil, nil
	}
	first, err := load()
	if err != nil || len(first) == 0 {
		return nil, err
	}
	return &streamCursor[S]{rows: first, priority: priority, loadNext: load}, nil
}

func scanStream[S timestamped, V any](
	tbl *Table,
	tag string,
	start, end int64,
	ctx context.Context,
	proj rangeProjection[S],
	values func(columncodec.Column) []V,
	makeSample func(int64, V) S,
	visit func(S, *tableSchema) (bool, error),
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	tbl.filesMu.RLock()
	defer tbl.filesMu.RUnlock()
	if err := tbl.errClosed(); err != nil {
		return err
	}
	if err := tbl.waitPublication(); err != nil {
		return err
	}
	s := tbl.series.resolve(tag)
	if s == nil {
		return ErrTagNotFound
	}
	snap := tbl.acquire()
	defer tbl.release(snap)

	start = max(start, snap.expireBefore)
	if start > end {
		return nil
	}
	schema := tbl.schema.Load()
	interval := tbl.opts.PartitionInterval

	// 收集内存表来源（已按新→旧、时间戳升序去重）。
	type memSource struct {
		rows     []S
		priority int
	}
	var memSources []memSource
	nextPrio := 0
	addMem := func(m *tableBuffer, active bool) {
		if rows, runs, unordered, dup, ok := m.Lookup(s.ID, active); ok {
			var vals []string
			if proj.text != nil {
				vals = proj.text(m)
			}
			if found := proj.appendRows(nil, rows, runs, start, end, unordered, dup, vals); len(found) > 0 {
				memSources = append(memSources, memSource{rows: found, priority: nextPrio})
			}
		}
		nextPrio++
	}
	addMem(snap.active, true)
	for _, m := range snap.sealed {
		addMem(m, false)
	}

	// 只收集实际存在数据的分区号，避免 end=math.MaxInt64 遍历空分区。
	lo, hi := partitionOf(start, interval), partitionOf(end, interval)
	firstPart := sort.Search(len(snap.parts), func(i int) bool { return snap.parts[i].pid >= lo })
	var pids []uint64
	for _, p := range snap.parts[firstPart:] {
		if p.pid > hi {
			break
		}
		if p.maxTs < start || p.minTs > end {
			continue
		}
		if len(pids) == 0 || pids[len(pids)-1] != p.pid {
			pids = append(pids, p.pid)
		}
	}
	for _, ms := range memSources {
		var prev uint64
		hasPrev := false
		for _, r := range ms.rows {
			pid := partitionOf(r.timestamp(), interval)
			if !hasPrev || pid != prev {
				pids = append(pids, pid)
				prev, hasPrev = pid, true
			}
		}
	}
	if len(pids) == 0 {
		return nil
	}
	slices.Sort(pids)
	pids = slices.Compact(pids)

	b := borrowReadBuf(tbl.parts.cache)
	defer b.recycle()

	partIdx := firstPart
	seen := 0
	for _, pid := range pids {
		pStart, pEnd := partitionBounds(pid, interval)
		pStart = max(pStart, start)
		pEnd = min(pEnd, end)
		if pStart > pEnd {
			continue
		}
		var heap []*streamCursor[S]
		for i := range memSources {
			rows := memSources[i].rows
			a := sort.Search(len(rows), func(j int) bool { return rows[j].timestamp() >= pStart })
			z := sort.Search(len(rows), func(j int) bool { return rows[j].timestamp() > pEnd })
			if a < z {
				heap = append(heap, &streamCursor[S]{rows: rows[a:z], priority: memSources[i].priority})
			}
		}
		for partIdx < len(snap.parts) && snap.parts[partIdx].pid < pid {
			partIdx++
		}
		diskPrio := nextPrio
		for partIdx < len(snap.parts) && snap.parts[partIdx].pid == pid {
			p := snap.parts[partIdx]
			partIdx++
			if p.maxTs < pStart || p.minTs > pEnd {
				diskPrio++
				continue
			}
			cur, err := newDiskStreamCursor(p, s.ID, pStart, pEnd, diskPrio, b, values, makeSample)
			if err != nil {
				return err
			}
			if cur != nil {
				heap = append(heap, cur)
			}
			diskPrio++
		}
		if len(heap) == 0 {
			continue
		}
		for i := len(heap)/2 - 1; i >= 0; i-- {
			siftDownStream(heap, i)
		}
		var lastTs int64
		hasLast := false
		for len(heap) > 0 {
			if ctx != nil && seen&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			seen++
			top := heap[0]
			sample := top.cur()
			ts := sample.timestamp()
			if !hasLast || ts != lastTs {
				hasLast, lastTs = true, ts
				keep, err := visit(sample, schema)
				if err != nil {
					return err
				}
				if !keep {
					return nil
				}
			}
			ok, err := top.advance()
			if err != nil {
				return err
			}
			if ok {
				siftDownStream(heap, 0)
			} else {
				last := len(heap) - 1
				heap[0] = heap[last]
				heap = heap[:last]
				if len(heap) > 0 {
					siftDownStream(heap, 0)
				}
			}
		}
	}
	return nil
}

func (tbl *Table) scanWords(tag string, start, end int64, ctx context.Context, visit func(ts int64, word uint64) (bool, error)) error {
	return scanStream(tbl, tag, start, end, ctx, wordProjection, columnWords, partWordSample, func(s wordSample, _ *tableSchema) (bool, error) {
		return visit(s.Tms, s.V)
	})
}

func (tbl *Table) scanPayload(tag string, start, end int64, ctx context.Context, visit func(ts int64, text string, schema *tableSchema) (bool, error)) error {
	return scanStream(tbl, tag, start, end, ctx, payloadProjection, columnText, partPayloadSample, func(s payloadSample, schema *tableSchema) (bool, error) {
		return visit(s.Tms, s.V, schema)
	})
}
