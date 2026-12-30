package engine

import (
	"cmp"
	"math"
	"slices"
	"sort"

	"github.com/mababaNiubi/qv-lite/tsdb/qvp"
)

// 本文件实现范围查询 Query（Float / Int / Bool / String / Unknown / Structure 共用泛型主干 rangeProjection）：
//
// 查询固定执行步骤：
//  1. 拿 filesMu.RLock() 保活底层句柄，检查 flush.closing（errClosed）确认表未关闭。
//  2. 调 waitPublication() 等此前接收的批次全部写完 WAL 并 Publish（保证读己所写）。
//  3. 查 seriesCatalog 获取 sid，acquire 读快照引用（之后全程无锁，不碰 write.mu/flush.mu）。
//  4. 按“新 → 旧”收集来源：active 内存表 → sealed 内存表 → 分区与时间范围相交的磁盘 part。
//  5. 0 个来源返回 nil；1 个来源直接零拷贝返回；多个来源交由 query_merge.go 的最小堆按段归并（等时间戳取较新来源）。
//
// 关键设计与限制：
//   - 内存表按时间单调递增的 run 记录边界，查询对每个 run 各自二分窗口，避免高密度 200 万行内存表因少量迟到点退化为全表扫描。
//   - 只有乱序切换过多导致未跟踪 run（unordered && len(runs)==0）时才退化为逐行过滤。
//   - 排序去重绝不原地修改内存表底层切片，因为并发读者可能正读同一段切片。

// MaxTextBytes 限制单个文本字段编码后的最大字节数，确保最大单值连同 QVC/索引头仍可装入单读帧上限。
const MaxTextBytes = qvp.MaxTextBytes

type wordSample struct {
	Tms int64
	V   uint64
}

type payloadSample struct {
	Tms int64
	V   string
}

func (s Sample) timestamp() int64        { return s.Tms }
func (s wordSample) timestamp() int64    { return s.Tms }
func (s payloadSample) timestamp() int64 { return s.Tms }
func (s wordSample) floatSample() Sample { return Sample{s.Tms, math.Float64frombits(s.V)} }

// rangeProjection 让所有表类型共用同一套时间窗口索引与来源优先级规则，访问来源时直接构造最终结果切片。
type rangeProjection[S timestamped] struct {
	memory func(row, []string) S
	text   func(*tableBuffer) []string
	more   func(*part, uint32, int64, int64, *readBuf) ([]S, error)
	disk   func(*part, uint32, int64, int64, []S, *readBuf) ([]S, error)
}

var floatProjection = rangeProjection[Sample]{
	memory: func(r row, _ []string) Sample { return Sample{r.TS, math.Float64frombits(r.Word)} },
	disk:   (*part).read,
	more:   readMoreFloats,
}

// Only called when mergeSamples will copy the rows to caller-owned storage.
// Keep at most one frame of pointer-free scratch per borrowed reader. On
// overflow the new part owns its buffer; prior slices remain valid.
func readMoreFloats(p *part, sid uint32, start, end int64, b *readBuf) ([]Sample, error) {
	const maxSamples = qvp.FrameLimit / 16
	// The previous query supplies a bounded hint. A cold query or an
	// unexpected longer result follows the normal allocation path.
	if b.sampleCount == 0 && b.sampleHint > len(b.samples) {
		b.samples = make([]Sample, b.sampleHint)
	}
	startRow := min(b.sampleCount, len(b.samples))
	out, err := p.read(sid, start, end, b.samples[startRow:startRow], b)
	if err != nil {
		return nil, err
	}
	b.sampleCount = min(maxSamples, b.sampleCount+len(out))
	return out, nil
}

var wordProjection = rangeProjection[wordSample]{
	memory: func(r row, _ []string) wordSample { return wordSample{r.TS, r.Word} },
	disk:   (*part).readWords,
}

var payloadProjection = rangeProjection[payloadSample]{
	memory: func(r row, values []string) payloadSample { return payloadSample{r.TS, values[r.Word]} },
	disk:   (*part).readText,
	text:   (*tableBuffer).Texts,
}

// -----------------------------------------------------------------------------
// 查询入口
// -----------------------------------------------------------------------------

// Query 返回 tag 在 [start, end] 内的有序点；多来源同时间戳时保留较新来源的值。
func (tbl *Table) Query(tag string, start, end int64) ([]Sample, error) {
	return floatProjection.query(tbl, tag, start, end)
}

func (tbl *Table) queryWords(tag string, start, end int64) ([]wordSample, error) {
	return wordProjection.query(tbl, tag, start, end)
}

func (tbl *Table) queryPayload(tag string, start, end int64) ([]payloadSample, error) {
	return payloadProjection.query(tbl, tag, start, end)
}

func (p rangeProjection[S]) query(tbl *Table, tag string, start, end int64) ([]S, error) {
	tbl.filesMu.RLock()
	defer tbl.filesMu.RUnlock()
	if err := tbl.errClosed(); err != nil {
		return nil, err
	}
	// 准入阶段已分配 sid；这里必须等写线程把此前已接收批次写进 WAL 并 Publish，才能保证读己所写。
	if err := tbl.waitPublication(); err != nil {
		return nil, err
	}
	s := tbl.series.resolve(tag)
	if s == nil {
		return nil, ErrTagNotFound
	}
	snap := tbl.acquire()
	defer tbl.release(snap)
	return p.readSnapshot(tbl, snap, s.ID, start, end)
}

func (tbl *Table) query(snap *snapshot, sid uint32, start, end int64) ([]Sample, error) {
	return floatProjection.readSnapshot(tbl, snap, sid, start, end)
}

// readSnapshot 在已持有的 snapshot 上按“新 → 旧”读取全部来源，并在整个查询内复用同一套读帧缓冲。
func (p rangeProjection[S]) readSnapshot(tbl *Table, snap *snapshot, sid uint32, start, end int64) ([]S, error) {
	start = max(start, snap.expireBefore)
	if start > end {
		return nil, nil
	}
	b := borrowReadBuf(tbl.parts.cache)
	defer b.recycle()
	var local [8][]S
	srcs := local[:0]
	addMemtable := func(m *tableBuffer, active bool) {
		if rows, runs, unordered, dup, ok := m.Lookup(sid, active); ok {
			var values []string
			if p.text != nil {
				values = p.text(m)
			}
			if found := p.appendRows(nil, rows, runs, start, end, unordered, dup, values); len(found) > 0 {
				srcs = append(srcs, found)
			}
		}
	}
	addMemtable(snap.active, true)
	for _, m := range snap.sealed {
		addMemtable(m, false)
	}
	// 经过 expireBefore 裁剪后 start 非负且 [start, end] 非空；snap.parts 按分区号升序排列。
	lo, hi := partitionOf(start, tbl.opts.PartitionInterval), partitionOf(end, tbl.opts.PartitionInterval)
	first := sort.Search(len(snap.parts), func(i int) bool { return snap.parts[i].pid >= lo })
	for _, part := range snap.parts[first:] {
		if part.pid > hi {
			break
		}
		if part.maxTs < start || part.minTs > end {
			continue
		}
		var found []S
		var err error
		if len(srcs) > 0 && p.more != nil {
			found, err = p.more(part, sid, start, end, b)
		} else {
			found, err = p.disk(part, sid, start, end, nil, b)
		}
		if err != nil {
			return nil, err
		}
		if len(found) > 0 {
			srcs = append(srcs, found)
		}
	}
	switch len(srcs) {
	case 0:
		return nil, nil
	case 1:
		return srcs[0], nil
	}
	return mergeSamples(srcs), nil
}

// -----------------------------------------------------------------------------
// 内存表读取：按单调递增 run 二分窗口，必要时在副本上稳定排序并按“后到者赢”去重
// -----------------------------------------------------------------------------

func appendRows(dst []Sample, rows []row, runs []int32, start, end int64, unordered, dup bool) []Sample {
	return floatProjection.appendRows(dst, rows, runs, start, end, unordered, dup, nil)
}

func (p rangeProjection[S]) appendRows(dst []S, rows []row, runs []int32, start, end int64, unordered, dup bool, values []string) []S {
	n0 := len(dst)
	if len(rows) == 0 {
		return dst
	}
	if unordered && len(runs) == 0 {
		// 乱序切换过多未跟踪 run 边界时，只能逐行筛选。
		for i := range rows {
			if rows[i].TS >= start && rows[i].TS <= end {
				dst = append(dst, p.memory(rows[i], values))
			}
		}
	} else {
		// 逐个递增 run 二分取出落在 [start, end] 的窗口，保持原始到达顺序以便后续稳定排序保留后到者。
		for from, r := 0, 0; ; r++ {
			to := len(rows)
			if r < len(runs) {
				to = int(runs[r])
			}
			lo, hi := runWindow(rows[from:to], start, end)
			dst = slices.Grow(dst, hi-lo)
			for _, r := range rows[from+lo : from+hi] {
				dst = append(dst, p.memory(r, values))
			}
			if to == len(rows) {
				break
			}
			from = to
		}
	}
	if unordered {
		slices.SortStableFunc(dst[n0:], func(a, b S) int { return cmp.Compare(a.timestamp(), b.timestamp()) })
	}
	if unordered || dup {
		// 稳定排序保持等时间戳的到达顺序，因此后者必为最新写入值。
		n := n0
		for i := n0; i < len(dst); i++ {
			if n > n0 && dst[n-1].timestamp() == dst[i].timestamp() {
				dst[n-1] = dst[i]
			} else {
				dst[n] = dst[i]
				n++
			}
		}
		dst = dst[:n]
	}
	return dst
}

// runWindow 返回单个单调递增 run 内落在 [start, end] 的左闭右开下标区间。
func runWindow(run []row, start, end int64) (lo, hi int) {
	lo, hi = 0, len(run)
	if run[0].TS < start {
		lo = sort.Search(len(run), func(i int) bool { return run[i].TS >= start })
	}
	if run[len(run)-1].TS > end {
		hi = sort.Search(len(run), func(i int) bool { return run[i].TS > end })
	}
	return lo, hi
}
