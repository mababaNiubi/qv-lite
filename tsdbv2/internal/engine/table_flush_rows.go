package engine

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// 本文件把已封存内存表里的各序列行按分区拆分，并有序送入 partWriter 生成待提交的 QVP2 数据区。
//
// 为什么不直接全量排序？
//   - 正常序列大多按时间递增，偶尔插入迟到点时会拆成少量有序 run。
//   - 当 run 数不超过 maxMergeRuns(8) 时走多路归并 mergeRuns：每行只需少量比较，比对 200 万行做全量 SortStableFunc 快得多；
//     无重叠的绕回写入甚至退化成线性复制。
//   - 同时间戳“后到者赢”：mergeRuns 每轮选最小头时从最后一个 run 倒序扫描（r = k-1; r >= 0），严格小于才替换。
//   - 排序绝不原地修改内存表底层切片，因为并发旧查询快照可能仍在读取同一批行。
//
// 阅读顺序：入口 writeMemtableParts → 按分区拆流 encodeMemtable → 序列排序与过期裁剪 rowsForFlush → 归并/排序辅助。

// maxMergeRuns 是走多路归并的 run 数上限。实测 200 万行三种分布下 ≤8 个 run 均快于稳定排序。
const maxMergeRuns = 8

// maxFlushSortRows 限制排序复用缓冲区的最大留存容量：默认 32 MiB 内存表可能超出阈值一个接入块（2048 行）。
// 更大的单序列仍可正常刷盘，只是用完不撑大缓存。
const maxFlushSortRows = (32<<20)/16 + 2048

type flushScratch struct {
	ordered []row
	TS      []int64
	val     []uint64
	text    []string
}

// writeMemtableParts 把已封存内存表编码为各分区的待提交 part。
// 临时压缩协程池和写入器在本函数结束时释放；返回的 part 由 table_commit.go 接管直至提交或失败清理。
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

// encodeMemtable 按序列 ID 遍历内存表，排序去重后按时间分区切段送入对应分区的 partWriter。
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
			// 首尾同分区时整段直接送入，跳过逐行分区计算。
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

// -----------------------------------------------------------------------------
// 有序 run 归并与稳定排序回退（绝不原地修改输入 rows）
// -----------------------------------------------------------------------------

// orderedRows 返回按时间戳升序排列、同时间戳保留最后到达者的新副本。
// 当未跟踪 run（乱序切换过多）或 run 数超过 maxMergeRuns 时退回稳定排序。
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

// mergeRuns 对 k 个各自有序的 run 做多路归并；cur 与 end 长度等于 run 数 k。
// 测试会传入更大的 cur/end 切片以复用同一循环评估不同阈值。
func mergeRuns(out, rows []row, runs []int32, cur, end []int) []row {
	k := len(runs) + 1
	cur[0] = 0
	for r := 1; r < k; r++ {
		cur[r], end[r-1] = int(runs[r-1]), int(runs[r-1])
	}
	end[k-1] = len(rows)
	last := -1 // out 末尾那一行在原数组 rows 中的下标（越大表示到达越晚）
	for {
		// 从最后一个 run 倒序找最小时间戳头，且记下其余 run 头部最小值 limit。
		// 严格小于才替换 best，确保等时间戳时优先保留下标更大（到达更晚）的 run。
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
		// 连续吐出 best 中严格小于 limit 的行；若与 out 末尾同时间戳，仅当原下标 i > last（到达更晚）才覆盖。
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

// sortedRows 做稳定排序并去重（等时间戳保留后者），返回副本不改输入。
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

// partitionOf 对时间戳做向下取整除法，保证负时间戳拥有独立分区而非向零截断并入 0 号分区。
func partitionOf(ts int64, interval time.Duration) uint64 {
	i := int64(interval)
	q := ts / i
	if ts < 0 && q*i != ts {
		q--
	}
	return uint64(q)
}
