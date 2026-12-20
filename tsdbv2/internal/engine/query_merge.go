package engine

import (
	"cmp"
	"slices"
)

// 本文件实现查询多来源归并（mergeSamples），来源切片按“新 → 旧”传入（priority 越小越新）。
//
// 优化要点：
//   - 常规堆归并每吐出 1 个点都要下沉堆；这里每次取堆顶来源 s 和竞争对手最小首时间戳 next，
//     一口气把 s 中所有严格小于 next 的整段前缀直接 append 到 out（只做一次二分找截点）。
//   - 若 s 的首行时间戳等于 out 末尾（说明更优先的较新来源已经吐出过该时间戳），直接跳过 s[0]。

type timestamped interface{ timestamp() int64 }

type sampleSource[S timestamped] struct {
	rows     []S
	first    int64
	priority int // 下标越小越新，同时间戳时优先保留
}

func compareSource[S timestamped](a, b sampleSource[S]) int {
	if a.first != b.first {
		return cmp.Compare(a.first, b.first)
	}
	return cmp.Compare(a.priority, b.priority)
}

// replaceEarliest 仅在堆顶来源推进后重新维护最小堆序（无需完整 pop + push）。
func replaceEarliest[S timestamped](h []sampleSource[S], s sampleSource[S]) {
	i := 0
	for child := 1; child < len(h); child = 2*i + 1 {
		if child+1 < len(h) && compareSource(h[child+1], h[child]) < 0 {
			child++
		}
		if compareSource(h[child], s) >= 0 {
			break
		}
		h[i] = h[child]
		i = child
	}
	h[i] = s
}

// mergeSamples 归并多个各自有序且去重的查询来源（sources 下标越小越新）。
func mergeSamples[S timestamped](sources [][]S) []S {
	h := make([]sampleSource[S], 0, len(sources))
	total := 0
	for priority, rows := range sources {
		if len(rows) > 0 {
			h = append(h, sampleSource[S]{rows: rows, first: rows[0].timestamp(), priority: priority})
			total += len(rows)
		}
	}
	// 完全升序的切片本身就是合法的最小堆，省去额外 heapify。
	slices.SortFunc(h, compareSource[S])
	out := make([]S, 0, total)
	for len(h) > 0 {
		s := h[0]
		rows := s.rows
		n := len(rows)
		if len(h) > 1 {
			// 堆顶的直接子节点 h[1]（及 h[2]）中必含除 h[0] 外首时间戳最小的来源。
			next := h[1].first
			if len(h) > 2 {
				next = min(next, h[2].first)
			}
			if rows[n-1].timestamp() >= next {
				n = 1
				if len(rows) > 1 && rows[1].timestamp() < next {
					n, _ = slices.BinarySearchFunc(rows, next, func(s S, t int64) int { return cmp.Compare(s.timestamp(), t) })
				}
			}
		}
		first := 0
		if len(out) > 0 && out[len(out)-1].timestamp() == rows[0].timestamp() {
			first = 1
		}
		out = append(out, rows[first:n]...)
		if n == len(rows) {
			last := len(h) - 1
			s = h[last]
			h = h[:last]
			if len(h) == 0 {
				break
			}
		} else {
			s.rows, s.first = rows[n:], rows[n].timestamp()
		}
		replaceEarliest(h, s)
	}
	return out
}
