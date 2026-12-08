package engine

import (
	"slices"
	"testing"
)

// TestAppendRowsWindow checks the copy of a series' rows into a query
// result for a window: on in-order rows it is found by binary search, and
// the search's edges are where a wrong bound would lose or repeat a row.
// The rows in the window must be exactly the ones whose timestamps lie in
// it, in order, whether the window lies before, after, inside or at the
// ends of the rows, and the result must not depend on what dst held.
func TestAppendRowsWindow(t *testing.T) {
	ordered := func(n int) []row {
		rows := make([]row, n)
		for i := range rows {
			rows[i] = floatRow(testBase+int64(2*i), float64(i))
		}
		return rows
	}
	type span struct{ start, end int64 }
	in := func(rows []row, s span) []row {
		var want []row
		for _, r := range rows {
			if r.ts >= s.start && r.ts <= s.end {
				want = append(want, r)
			}
		}
		return want
	}
	check := func(name string, rows []row, s span, unordered, dup bool, prefix ...Sample) {
		t.Helper()
		want := in(rows, s)
		var dst []Sample
		if len(prefix) > 0 {
			dst = append(dst, prefix...)
		}
		before := slices.Clone(dst)
		got := appendRows(dst, rows, nil, s.start, s.end, unordered, dup)
		if len(prefix) > 0 && !slices.Equal(before, got[:len(prefix)]) {
			t.Fatalf("%s: the prefix changed", name)
		}
		got = got[len(prefix):]
		if len(got) != len(want) {
			t.Fatalf("%s: %d rows, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i].Tms != want[i].ts || got[i].V != want[i].floatValue() {
				t.Fatalf("%s: row %d is (%d, %v), want (%d, %v)", name, i, got[i].Tms, got[i].V, want[i].ts, want[i].floatValue())
			}
		}
	}
	// A series can have no rows in a memtable at all.
	check("no rows", nil, span{testBase - 1, testBase + 1}, false, false)
	check("no rows, out of order", nil, span{testBase - 1, testBase + 1}, true, true)

	for _, n := range []int{1, 2, 3, 7, 64, 65, 1000} {
		rows := ordered(n)
		first, last := rows[0].ts, rows[n-1].ts
		spans := []struct {
			name string
			s    span
		}{
			{"before every row", span{first - 100, first - 2}},
			{"ending before the first row", span{first - 100, first - 1}},
			{"the first row only", span{first - 1, first}},
			{"ending on the first row", span{first - 100, first}},
			{"inside", span{rows[n/2].ts - 1, rows[n/2].ts + 3}},
			{"one row in the middle", span{rows[n/2].ts, rows[n/2].ts}},
			{"between two rows", span{rows[0].ts + 1, rows[0].ts + 1}},
			{"the last row only", span{last, last + 1}},
			{"starting at the last row", span{last, last + 100}},
			{"after every row", span{last + 2, last + 100}},
			{"everything", span{first, last}},
			{"more than everything", span{first - 1, last + 1}},
			{"a single timestamp at a row", span{rows[n/2].ts, rows[n/2].ts}},
		}
		for _, c := range spans {
			check(c.name, rows, c.s, false, false)
			check(c.name+", after a prefix", rows, c.s, false, false, Sample{Tms: 1, V: 1}, Sample{Tms: 2, V: 2})
		}
	}

	// Rows with repeated timestamps are still in order for the search, but
	// the duplicates are resolved newest-wins once the flag is set.
	dup := []row{floatRow(testBase, 1), floatRow(testBase, 2), floatRow(testBase+2, 3), floatRow(testBase+2, 4), floatRow(testBase+4, 5)}
	got := appendRows(nil, dup, nil, testBase, testBase+4, false, true)
	if len(got) != 3 || got[0].V != 2 || got[1].V != 4 || got[2].V != 5 {
		t.Fatalf("duplicates resolved to %+v", got)
	}
	if got = appendRows(nil, dup, nil, testBase, testBase+4, false, false); len(got) != 5 {
		t.Fatalf("%d rows kept with no duplicate flag, want 5", len(got))
	}

	// Out-of-order rows. The engine only notices a duplicate timestamp
	// between neighbouring rows, so a row that repeats an earlier timestamp
	// behind another one sets the out-of-order flag alone; the duplicates
	// are resolved whenever either flag is set, which is what makes that
	// case right. The rows arrive 4, 0, 2, 6, 2: runs begin at 0 and 2,
	// then again at the second 2.
	late := []row{floatRow(testBase+4, 1), floatRow(testBase, 2), floatRow(testBase+2, 3), floatRow(testBase+6, 4), floatRow(testBase+2, 5)}
	for _, runs := range [][]int32{nil, {1, 4}} {
		for _, dup := range []bool{false, true} {
			for _, s := range []span{{testBase, testBase + 10}, {testBase + 2, testBase + 2}, {testBase + 3, testBase + 5}, {testBase, testBase + 1}, {testBase + 6, testBase + 6}} {
				got = appendRows(nil, late, runs, s.start, s.end, true, dup)
				want := in(late, s)
				slices.SortStableFunc(want, func(a, b row) int {
					if a.ts != b.ts {
						return int(a.ts - b.ts)
					}
					return 0
				})
				unique := want[:0]
				for _, r := range want {
					if len(unique) > 0 && unique[len(unique)-1].ts == r.ts {
						unique[len(unique)-1] = r
					} else {
						unique = append(unique, r)
					}
				}
				if len(got) != len(unique) {
					t.Fatalf("runs %v, dup %v, window %+v: %d rows, want %d: %+v", runs, dup, s, len(got), len(unique), got)
				}
				for i := range unique {
					if got[i].Tms != unique[i].ts || got[i].V != unique[i].floatValue() {
						t.Fatalf("runs %v, dup %v, window %+v: row %d is %+v, want %+v", runs, dup, s, i, got[i], unique[i])
					}
				}
			}
		}
	}
}
