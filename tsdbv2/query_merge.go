package tsdbv2

import (
	"cmp"
	"slices"
)

type sampleSource struct {
	rows     []Sample
	first    int64
	priority int // smaller is newer
}

func compareSource(a, b sampleSource) int {
	if a.first != b.first {
		return cmp.Compare(a.first, b.first)
	}
	return cmp.Compare(a.priority, b.priority)
}

// Only the earliest source advances. Place its successor under the
// smaller child until the root heap order is restored.
func replaceEarliest(h []sampleSource, s sampleSource) {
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
func mergeSamples(sources [][]Sample) []Sample {
	h := make([]sampleSource, 0, len(sources))
	total := 0
	for priority, rows := range sources {
		if len(rows) > 0 {
			h = append(h, sampleSource{rows: rows, first: rows[0].Tms, priority: priority})
			total += len(rows)
		}
	}
	slices.SortFunc(h, compareSource) // a sorted slice also satisfies heap order
	out := make([]Sample, 0, total)
	for len(h) > 0 {
		s := h[0]
		rows := s.rows
		n := len(rows)
		if len(h) > 1 {
			next := h[1].first
			if len(h) > 2 {
				next = min(next, h[2].first)
			}
			if rows[n-1].Tms >= next {
				n = 1
				if len(rows) > 1 && rows[1].Tms < next {
					n, _ = slices.BinarySearchFunc(rows, next, func(s Sample, t int64) int { return cmp.Compare(s.Tms, t) })
				}
			}
		}
		first := 0
		if len(out) > 0 && out[len(out)-1].Tms == rows[0].Tms {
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
			s.rows, s.first = rows[n:], rows[n].Tms
		}
		replaceEarliest(h, s)
	}
	return out
}
