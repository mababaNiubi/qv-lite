package engine

import (
	"cmp"
	"slices"
)

type timestamped interface{ timestamp() int64 }

type sampleSource[S timestamped] struct {
	rows     []S
	first    int64
	priority int // smaller is newer
}

func compareSource[S timestamped](a, b sampleSource[S]) int {
	if a.first != b.first {
		return cmp.Compare(a.first, b.first)
	}
	return cmp.Compare(a.priority, b.priority)
}

// Only the earliest source advances. Place its successor under the
// smaller child until the root heap order is restored.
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

// Each source already holds unique ordered timestamps for this series.
// Copy its whole prefix before the next competing timestamp in one pass.
// On ties the newest source is consumed first.
func mergeSamples[S timestamped](sources [][]S) []S {
	h := make([]sampleSource[S], 0, len(sources))
	total := 0
	for priority, rows := range sources {
		if len(rows) > 0 {
			h = append(h, sampleSource[S]{rows: rows, first: rows[0].timestamp(), priority: priority})
			total += len(rows)
		}
	}
	slices.SortFunc(h, compareSource[S]) // a sorted slice also satisfies heap order
	out := make([]S, 0, total)
	for len(h) > 0 {
		s := h[0]
		rows := s.rows
		n := len(rows)
		if len(h) > 1 {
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
