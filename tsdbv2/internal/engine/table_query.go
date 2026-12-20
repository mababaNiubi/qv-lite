package engine

import (
	"cmp"
	"math"
	"slices"
	"sort"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件实现范围查询 Query（Float / Int / Bool / String / Unknown / Structure 共用一套泛型主干 rangeProjection）：
//
//  1. 拿 filesMu.RLock() 保活句柄，检查未关闭
//  2. 调 waitIngest() 等此前接收的批次全部写完 WAL 并发布（读己所写）
//  3. 查 seriesCatalog 拿到 sid，获取 snapshot 引用（之后完全不碰写锁）
//  4. 按“新 → 旧”依次收集 active 内存表、sealed 内存表、时间相交的磁盘 part
//  5. 来源 0 个返回 nil；1 个直接返回零拷贝；多个交由 query_merge.go 的最小堆按段归并，同时间戳取较新来源
//
// 特殊设计：内存表按单调递增 run 记录边界，查询对每个 run 各自二分；只有乱序 run 超过 MaxRuns(64) 才退化为全扫。
type wordSample struct {
	Tms int64
	V   uint64
}

// MaxTextBytes bounds one stored text field in bytes. The writer can fit a
// single maximum-size value and its QVC/index overhead in the read-frame limit.
const MaxTextBytes = qvp.MaxTextBytes

type payloadSample struct {
	Tms int64
	V   string
}

func (s payloadSample) timestamp() int64 { return s.Tms }

func (s wordSample) floatSample() Sample { return Sample{s.Tms, math.Float64frombits(s.V)} }
func (s Sample) timestamp() int64        { return s.Tms }
func (s wordSample) timestamp() int64    { return s.Tms }

// The timestamp index and source priority are shared by fixed-width types.
// Build each result in its final representation while visiting its source.
type rangeProjection[S timestamped] struct {
	memory func(row, []string) S
	text   func(*tableBuffer) []string
	disk   func(*part, uint32, int64, int64, []S, *readBuf) ([]S, error)
}

var floatProjection = rangeProjection[Sample]{
	memory: func(r row, _ []string) Sample { return Sample{r.TS, math.Float64frombits(r.Word)} },
	disk:   (*part).read,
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

func (tbl *Table) queryPayload(tag string, start, end int64) ([]payloadSample, error) {
	return payloadProjection.query(tbl, tag, start, end)
}

// Query returns the rows of tag in [start, end], ordered by timestamp. When
// several sources hold the same timestamp the newest one wins.
func (tbl *Table) Query(tag string, start, end int64) ([]Sample, error) {
	return floatProjection.query(tbl, tag, start, end)
}

func (tbl *Table) queryWords(tag string, start, end int64) ([]wordSample, error) {
	return wordProjection.query(tbl, tag, start, end)
}

func (p rangeProjection[S]) query(tbl *Table, tag string, start, end int64) ([]S, error) {
	tbl.filesMu.RLock()
	defer tbl.filesMu.RUnlock()
	if err := tbl.errClosed(); err != nil {
		return nil, err
	}
	// Admission assigns the series ID. Wait for the worker to write the
	// preceding batches to the WAL and publish their rows before taking
	// the read snapshot.
	if err := tbl.waitIngest(); err != nil {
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

// query merges the sources newest first: the active memtable, the sealed
// ones, then the parts. Each source is read without touching any other.
// The query reuses a single set of frame buffers across all sources.
func (tbl *Table) query(snap *snapshot, sid uint32, start, end int64) ([]Sample, error) {
	return floatProjection.readSnapshot(tbl, snap, sid, start, end)
}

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
	// The cutoff makes start nonnegative, and the range is nonempty.
	lo, hi := partitionOf(start, tbl.opts.PartitionInterval), partitionOf(end, tbl.opts.PartitionInterval)
	first := sort.Search(len(snap.parts), func(i int) bool { return snap.parts[i].pid >= lo })
	for _, part := range snap.parts[first:] {
		if part.pid > hi {
			break
		}
		if part.maxTs < start || part.minTs > end {
			continue
		}
		found, err := p.disk(part, sid, start, end, nil, b)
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

// appendRows appends the rows in [start, end] to dst, in the order they
// arrived, so that a stable sort keeps that order among equal timestamps
// and the newest of them can win. The memtable itself is never modified,
// because other readers may be looking at it.
//
// The rows arrive in runs of rising timestamps, and the window of each
// run is found by binary search, so only the window's rows are looked at:
// a dense series holds two million rows in a memtable, and a query for a
// second of it must not read all of them, late rows or not. A buffer
// whose runs are not tracked, because there were too many of them, is
// looked at row by row.
func appendRows(dst []Sample, rows []row, runs []int32, start, end int64, unordered, dup bool) []Sample {
	return floatProjection.appendRows(dst, rows, runs, start, end, unordered, dup, nil)
}

func (p rangeProjection[S]) appendRows(dst []S, rows []row, runs []int32, start, end int64, unordered, dup bool, values []string) []S {
	n0 := len(dst)
	if len(rows) == 0 {
		return dst
	}
	if unordered && len(runs) == 0 {
		for i := range rows {
			if rows[i].TS >= start && rows[i].TS <= end {
				dst = append(dst, p.memory(rows[i], values))
			}
		}
	} else {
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
		// A stable sort keeps arrival order among equal timestamps, so the
		// last of them is the newest.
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

// runWindow returns, as indexes into run, the rows of one run, whose
// timestamps rise, that lie in [start, end].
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
