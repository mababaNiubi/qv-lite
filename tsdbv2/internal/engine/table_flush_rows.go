package engine

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件把已封存内存表里的行按分区拆分并送入 partWriter。
// 关键设计：正常序列大多按时间递增，偶尔插入一两个迟到点时会拆成少量有序 run。
// 最多 8 个有序 run（maxMergeRuns）走多路归并 mergeRuns（每行只需一次比较，比全量 SortStableFunc 快得多）；
// 超过 8 个 run 或没有跟踪 run 时退回稳定排序 sortedRows。
// 相同时间戳“后到者赢”：mergeRuns 选最小头时从最后一个 run 倒着遍历（r = k-1; r >= 0）。
//
// writeMemtableParts 生成待提交的数据区。临时写入器和压缩协程在此释放，
// 返回的数据区由提交过程接管，直到进入视图或在失败时关闭。
func (tbl *Table) writeMemtableParts(m *tableBuffer) ([]*part, error) {
	pool := tbl.parts.compressionPool()
	if pool != nil {
		defer pool.close()
	}
	writers, err := tbl.encodeMemtable(m, pool)
	defer abortWriters(writers)
	if err != nil {
		return nil, err
	}
	var written int64
	for _, w := range writers {
		if err := w.finish(); err != nil {
			return nil, err
		}
		written += w.pos + archiveHeaderSize
	}
	tbl.addStat(func(s *Stats) { s.Commits++; s.PartsWritten += len(writers); s.PartBytes += written })
	if err := tbl.hook(StepPartsWritten); err != nil {
		return nil, err
	}
	parts := make([]*part, 0, len(writers))
	for _, w := range writers {
		p, err := w.seal()
		if err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	return parts, nil
}

func abortWriters(writers []*partWriter) {
	for _, w := range writers {
		w.abort()
	}
}

// encodeMemtable 按分区分流，并按序列 ID 向各分区写入器送入有序行。
func (tbl *Table) encodeMemtable(m *tableBuffer, pool *compressPool) ([]*partWriter, error) {
	interval := tbl.opts.PartitionInterval
	cutoff := tbl.view.current.Load().expireBefore
	var writers []*partWriter
	byPid := make(map[uint64]*partWriter)
	buf := &tbl.flush.scratch
	var texts []string
	if qvp.VariablePayload(tbl.parts.kind) {
		texts = m.Texts()
	}
	if buf.TS == nil {
		buf.TS = make([]int64, qvp.MergeGroupRows)
		buf.val = make([]uint64, qvp.MergeGroupRows)
	}
	for _, series := range m.Series() {
		rows := m.rowsForFlush(series, cutoff, buf)
		for i := 0; i < len(rows); {
			pid := partitionOf(rows[i].TS, interval)
			j := len(rows)
			if partitionOf(rows[len(rows)-1].TS, interval) != pid {
				j = i + 1
				for j < len(rows) && partitionOf(rows[j].TS, interval) == pid {
					j++
				}
			}
			w := byPid[pid]
			if w == nil {
				w = tbl.parts.newWriter(pid, pool)
				byPid[pid] = w
				writers = append(writers, w)
			}
			if err := w.addMemRows(series.Identity().ID, rows[i:j], buf, texts); err != nil {
				return writers, err
			}
			i = j
		}
	}
	return writers, nil
}

func (m *tableBuffer) rowsForFlush(b *seriesBuf, cutoff int64, buf *flushScratch) []row {
	rows, runs, unordered, dup := b.View()
	if unordered || dup {
		start := monotonicNanos()
		rows = buf.orderedRows(rows, runs, unordered)
		m.sortNanos += monotonicNanos() - start
	}
	if len(rows) > 0 && rows[0].TS < cutoff {
		first, _ := slices.BinarySearchFunc(rows, cutoff, func(r row, t int64) int { return cmp.Compare(r.TS, t) })
		rows = rows[first:]
	}
	return rows
}

// The merge looks at each run head when it switches runs. Up to eight
// runs beat stable sorting on all three measured two-million-row shapes.
const maxMergeRuns = 8

// A default 32 MiB memtable can overshoot its seal threshold by the last
// ingest block. Larger series can be flushed but do not set the cache size.
const maxFlushSortRows = (32<<20)/16 + 2048

type flushScratch struct {
	ordered []row
	TS      []int64
	val     []uint64
	text    []string
}

// orderedRows returns the rows in timestamp order with equal timestamps
// resolved newest-wins, as a copy, the way sortedRows does, for a buffer
// whose runs are tracked. The runs are each in order, so merging them
// costs a compare per row where a stable sort of two million rows of a
// dense series with one late point cost tens of milliseconds of every
// commit. Once a run has the lowest head, its rows follow until another
// run's head draws level, so a writer that wrapped around, whose runs do
// not overlap, costs no more than a copy.
//
// Among equal timestamps the row that arrived last wins: a head loses to
// the head of a later run with the same timestamp, and to the rows behind
// it in its own run. A buffer with more runs than the merge is good for,
// or with none tracked, is sorted.
func (s *flushScratch) orderedRows(rows []row, runs []int32, unordered bool) []row {
	out := s.ordered[:0]
	if n := len(rows); n > cap(out) {
		if n > maxFlushSortRows {
			out = make([]row, 0, n)
		} else {
			out = make([]row, 0, min(maxFlushSortRows, max(n, 2*cap(out))))
			s.ordered = out
		}
	}
	k := len(runs) + 1
	if (unordered && len(runs) == 0) || k > maxMergeRuns {
		return sortedRows(out, rows)
	}
	var cur, end [maxMergeRuns]int
	return mergeRuns(out, rows, runs, cur[:k], end[:k])
}

// cur and end have one entry per run. The cost test supplies a larger
// workspace to compare candidate cutoffs with the same merge loop.
func mergeRuns(out, rows []row, runs []int32, cur, end []int) []row {
	k := len(runs) + 1
	cur[0] = 0
	for r := 1; r < k; r++ {
		cur[r], end[r-1] = int(runs[r-1]), int(runs[r-1])
	}
	end[k-1] = len(rows)
	last := -1 // the index, in rows, of the one out ends with
	for {
		// The run with the lowest head, and the lowest head of the
		// others. From the last run back, on a strictly smaller
		// timestamp: among equal heads the latest run stays, its row
		// having arrived last.
		best, limit := -1, int64(math.MaxInt64)
		for r := k - 1; r >= 0; r-- {
			if cur[r] >= end[r] {
				continue
			}
			ts := rows[cur[r]].TS
			if best < 0 || ts < rows[cur[best]].TS {
				if best >= 0 {
					limit = min(limit, rows[cur[best]].TS)
				}
				best = r
			} else {
				limit = min(limit, ts)
			}
		}
		if best < 0 {
			return out
		}
		// Its head, then its rows below every other head. A row that
		// shares the timestamp of the last one put out replaces it if it
		// arrived later, and is dropped if it arrived earlier.
		start := cur[best]
		var i int
		for i = start; i < end[best] && (i == start || rows[i].TS < limit); i++ {
			if n := len(out); n > 0 && rows[i].TS == out[n-1].TS {
				if i > last {
					out[n-1], last = rows[i], i
				}
				continue
			}
			out = append(out, rows[i])
			last = i
		}
		cur[best] = i
	}
}

// sortedRows returns a copy in timestamp order with equal timestamps
// resolved newest-wins. The memtable itself is never modified: readers may
// be looking at it.
func sortedRows(dst, rows []row) []row {
	out := append(dst[:0], rows...)
	slices.SortStableFunc(out, func(a, b row) int { return cmp.Compare(a.TS, b.TS) })
	n := 0
	for i := range out {
		if n > 0 && out[n-1].TS == out[i].TS {
			out[n-1] = out[i]
		} else {
			out[n] = out[i]
			n++
		}
	}
	return out[:n]
}

// partitionOf is a floor division, so negative timestamps get their own
// partitions.
func partitionOf(ts int64, interval time.Duration) uint64 {
	i := int64(interval)
	q := ts / i
	if ts < 0 && q*i != ts {
		q--
	}
	return uint64(q)
}
