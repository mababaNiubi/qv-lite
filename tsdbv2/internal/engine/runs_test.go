package engine

import (
	"cmp"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
)

// windowRows is what a query for [start, end] returns for a buffer, worked
// out from every row without a notion of runs. With neither flag set it is
// every row in the window in arrival order, which is then also timestamp
// order. With a flag set the engine resolves equal timestamps and the
// newest wins: one row per timestamp, the last to arrive among those that
// carry it, in timestamp order.
func windowRows(rows []row, start, end int64, unordered, dup bool) []Sample {
	var out []Sample
	if unordered || dup {
		latest := make(map[int64]int)
		for i, r := range rows {
			if r.TS >= start && r.TS <= end {
				latest[r.TS] = i
			}
		}
		for ts, i := range latest {
			out = append(out, Sample{Tms: ts, V: rows[i].Float64()})
		}
		slices.SortFunc(out, func(a, b Sample) int { return cmp.Compare(a.Tms, b.Tms) })
		return out
	}
	for _, r := range rows {
		if r.TS >= start && r.TS <= end {
			out = append(out, Sample{Tms: r.TS, V: r.Float64()})
		}
	}
	if !slices.IsSortedFunc(out, func(a, b Sample) int { return cmp.Compare(a.Tms, b.Tms) }) {
		panic("rows with neither flag set are not in timestamp order")
	}
	return out
}

// newestRow is the row with the highest timestamp, the last to arrive among
// those that carry it.
func newestRow(rows []row) (Sample, bool) {
	best := -1
	for i := range rows {
		if best < 0 || rows[i].TS >= rows[best].TS {
			best = i
		}
	}
	if best < 0 {
		return Sample{}, false
	}
	return Sample{Tms: rows[best].TS, V: rows[best].Float64()}, true
}

// checkBuffer compares what the reader gets from a published buffer with
// what a look at every one of its rows gives: the list of runs, the flags,
// the rows of windows and the newest row.
func checkBuffer(t *testing.T, rows []row, runs []int32, unordered, dup bool, rng *rand.Rand, windows int) {
	t.Helper()
	var breaks []int32
	same := false
	for i := 1; i < len(rows); i++ {
		if rows[i].TS < rows[i-1].TS {
			breaks = append(breaks, int32(i))
		}
		same = same || rows[i].TS == rows[i-1].TS
	}
	late := len(breaks) > 0
	if len(breaks) > memtable.MaxRuns {
		breaks = nil
	}
	if !slices.Equal(runs, breaks) || unordered != late || dup != same {
		t.Fatalf("runs %v, out of order %v, duplicate %v; the rows break at %v (out of order %v, same timestamp side by side %v)",
			runs, unordered, dup, breaks, late, same)
	}
	for w := 0; w < windows; w++ {
		var start, end int64
		if w%4 == 0 && len(rows) > 0 {
			// A window of one timestamp that a row carries.
			start = rows[rng.Intn(len(rows))].TS
			end = start
		} else {
			start = rng.Int63n(430) - 5
			end = start + rng.Int63n(40)
		}
		got := appendRows(nil, rows, runs, start, end, unordered, dup)
		if want := windowRows(rows, start, end, unordered, dup); !slices.Equal(got, want) {
			t.Fatalf("window [%d, %d], runs %v, out of order %v, duplicate %v: got %+v, want %+v\nrows %+v", start, end, runs, unordered, dup, got, want, rows)
		}
	}
	got, ok := lastRow(rows, runs, unordered)
	want, has := newestRow(rows)
	if ok != has || got.floatSample() != want {
		t.Fatalf("newest row %+v, %v; want %+v, %v\nrows %+v", got, ok, want, has, rows)
	}
}

type arrival struct {
	series int
	TS     int64
}

// arrivals is a random arrival order for two series: timestamps that rise,
// repeated ones, late ones from some way behind and chaos, in a range of
// about four hundred timestamps. With chaotic set every timestamp is drawn
// at random from a dozen, so that a series gets a run per row until the
// buffer stops tracking them.
func arrivals(rng *rand.Rand, n int, chaotic bool) []arrival {
	out := make([]arrival, 0, n)
	var next [2]int64
	for i := 0; i < n; i++ {
		k := rng.Intn(2)
		var ts int64
		if chaotic {
			ts = rng.Int63n(12)
			out = append(out, arrival{k, ts})
			continue
		}
		switch rng.Intn(10) {
		case 0:
			ts = rng.Int63n(20) // any timestamp: nearly every one goes backwards
		case 1, 2:
			ts = max(next[k]-1-int64(rng.Intn(50)), 0) // late
		default:
			ts = next[k]
			if rng.Intn(3) == 0 {
				next[k]++ // otherwise the timestamp repeats: a duplicate
			}
		}
		if next[k] >= 400 {
			next[k] = 0 // the writer wrapped around
		}
		out = append(out, arrival{k, ts})
	}
	return out
}

// TestRunsByArrival builds buffers from random arrivals by every path that
// appends rows: the worker's own functions, called in the test's goroutine
// block by block; the replay of a WAL, a row at a time; and the whole write
// path through WriteBatch and the worker. After every publish, what a
// reader gets from the published rows is compared with what a look at every
// row gives.
func TestRunsByArrival(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, IngestBlock: 64})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	// A failed check leaves the database open, and its files cannot be
	// removed then.
	t.Cleanup(func() {
		if !closed {
			db.abandon()
		}
	})
	// To see that the test reached every kind of buffer.
	var buffers, late, many, wild, same int
	note := func(rows []row, runs []int32, unordered, dup bool) {
		buffers++
		if unordered {
			late++
			if len(runs) == 0 {
				wild++
			} else if len(runs) > 1 {
				many++
			}
		}
		if dup {
			same++
		}
	}
	const iterations = 6000
	for iter := 0; iter < iterations; iter++ {
		a := arrivals(rng, rng.Intn(300), false)
		if iter%5 == 0 {
			a = arrivals(rng, 150+rng.Intn(150), true)
		}
		// The worker's path, without the queue: the functions the worker
		// calls, in the order it calls them.
		if iter%4 != 2 {
			var ss [2]*series
			for k := range ss {
				ss[k] = db.series.create(fmt.Sprintf("runs-%d-%c", iter, 'a'+k))
			}
			pts := make([]ingestPoint, len(a))
			for i, p := range a {
				pts[i] = ingestPoint{s: ss[p.series], TS: p.TS, Word: math.Float64bits(float64(i))}
			}
			if iter%4 == 3 {
				// Through the queue and the worker goroutine.
				batch := make([]Point, 0, 40)
				for i := 0; i < len(pts); {
					batch = batch[:0]
					for len(batch) < 1+rng.Intn(40) && i < len(pts) {
						batch = append(batch, Point{Tag: pts[i].s.Tag, Timestamp: pts[i].TS, Value: math.Float64frombits(pts[i].Word)})
						i++
					}
					if err := db.WriteBatch(batch); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.waitIngest(); err != nil {
					t.Fatal(err)
				}
			} else {
				m := db.write.active
				for i := 0; i < len(pts); {
					m.BeginBlock()
					n := min(i+1+rng.Intn(40), len(pts))
					db.appendBatch(m, pts[i:n:n])
					if err := db.appendWALAndPublish(m); err != nil {
						t.Fatal(err)
					}
					i = n
					// Mid-way: the rows published so far, and only the series
					// with any.
					for _, s := range ss {
						if rows, runs, unordered, dup, ok := m.Lookup(s.ID, false); ok {
							checkBuffer(t, rows, runs, unordered, dup, rng, 1)
						}
					}
				}
			}
			snap := db.acquire()
			if len(snap.sealed)+len(snap.parts) != 0 {
				t.Fatalf("iteration %d: something was flushed: %d sealed memtables, %d parts", iter, len(snap.sealed), len(snap.parts))
			}
			for k, s := range ss {
				rows, runs, unordered, dup, ok := snap.active.Lookup(s.ID, true)
				if !ok {
					continue
				}
				checkBuffer(t, rows, runs, unordered, dup, rng, 12)
				note(rows, runs, unordered, dup)
				for w := 0; w < 8; w++ {
					start := rng.Int63n(430) - 5
					end := start + rng.Int63n(40)
					got, err := db.query(snap, s.ID, start, end)
					if err != nil {
						t.Fatal(err)
					}
					if want := windowRows(rows, start, end, unordered, dup); !slices.Equal(got, want) {
						t.Fatalf("iteration %d, series %d, query [%d, %d]: got %+v, want %+v", iter, k, start, end, got, want)
					}
				}
				want, has := newestRow(rows)
				if got, ok := latestInMemtables(snap, s.ID); ok != has || got.floatSample() != want {
					t.Fatalf("iteration %d, series %d: newest %+v, %v; want %+v, %v", iter, k, got, ok, want, has)
				}
			}
			db.release(snap)
			continue
		}

		// The replay of a WAL, which publishes each row as it stores it.
		m := newMemtable()
		var ss [2]*series
		for k := range ss {
			ss[k] = newSeries(uint32(k+1), "")
		}
		var n [2]int
		for i, p := range a {
			m.append(ss[p.series], p.TS, float64(i))
			n[p.series]++
			if rng.Intn(3) == 0 {
				for _, s := range ss {
					if rows, runs, unordered, dup, ok := m.Lookup(s.ID, false); ok {
						checkBuffer(t, rows, runs, unordered, dup, rng, 1)
					}
				}
			}
		}
		for k, s := range ss {
			if n[k] == 0 {
				continue
			}
			rows, runs, unordered, dup, ok := m.Lookup(s.ID, false)
			if !ok {
				t.Fatalf("iteration %d: series %d had %d rows replayed and no buffer", iter, k, n[k])
			}
			checkBuffer(t, rows, runs, unordered, dup, rng, 12)
			note(rows, runs, unordered, dup)
		}
	}
	t.Logf("%d buffers: %d with a late row (%d with more than one run, %d with too many to track), %d with a repeated timestamp",
		buffers, late, many, wild, same)
	if wild == 0 || many == 0 || same == 0 {
		t.Fatalf("the arrivals did not reach every kind of buffer")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
}
