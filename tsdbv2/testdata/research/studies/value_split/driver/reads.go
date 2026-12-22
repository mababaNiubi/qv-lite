package main

import (
	"math"
	"sort"
	"time"

	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
)

type latency struct {
	N, Over5ms          int
	P50us, P99us, Maxus float64
}

func dist(v []time.Duration) latency {
	if len(v) == 0 {
		return latency{}
	}
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	us := func(t time.Duration) float64 { return float64(t) / 1e3 }
	return latency{len(v), len(v) - sort.Search(len(v), func(i int) bool { return v[i] > 5*time.Millisecond }), us(v[(len(v)-1)/2]), us(v[(99*len(v)+99)/100-1]), us(v[len(v)-1])}
}
func same(x, y v2.Sample) bool {
	return x.Tms == y.Tms && math.Float64bits(x.V) == math.Float64bits(y.V)
}
func window(db *v2.DB, d *dataset, id, i, n int) time.Duration {
	want := d.history[id][i : i+n]
	start := time.Now()
	got, err := db.Query(d.tags[id], want[0].Tms, want[n-1].Tms)
	took := time.Since(start)
	check(err)
	if len(got) != n {
		panic("window row count")
	}
	for j, v := range got {
		if !same(v, want[j]) {
			panic("window bits or timestamp")
		}
	}
	return took
}
func latest(db *v2.DB, d *dataset, id int, live bool) time.Duration {
	h := d.history[id]
	start := time.Now()
	v, ok, err := db.QueryLatest(d.tags[id])
	took := time.Since(start)
	check(err)
	if !ok {
		panic("missing latest")
	}
	i := len(h) - 1
	if live {
		i = sort.Search(len(h), func(j int) bool { return h[j].Tms >= v.Tms })
		if i < 31 {
			panic("latest predates durable seed")
		}
	}
	if i >= len(h) || !same(h[i], v) {
		panic("latest bits or timestamp")
	}
	return took
}
func verify(db *v2.DB, d *dataset, r *result) {
	if len(d.tags) >= 1000 {
		var first []time.Duration
		for k := 0; k < 1000; k++ {
			first = append(first, latest(db, d, k*733%len(d.tags), false))
		}
		r.FirstLatest = dist(first)
	}
	var short, tail []time.Duration
	v2.ResearchReadMeter(true)
	for j := 0; j < 256; j++ {
		u := mix(uint64(j + 4711))
		id := int(u % uint64(len(d.tags)))
		i := int((u / uint64(len(d.tags))) % uint64(len(d.history[id])-3))
		short = append(short, window(db, d, id, i, 4))
	}
	r.WindowExpanded = v2.ResearchReadMeter(false)
	for j := 0; j < 256; j++ {
		tail = append(tail, latest(db, d, j*733%len(d.tags), false))
	}
	r.Window, r.Latest = dist(short), dist(tail)
	var scan time.Duration
	for id, h := range d.history {
		scan += window(db, d, id, 0, len(h))
		r.Checked += len(h)
	}
	r.ScanMS = float64(scan) / 1e6
	layout, err := db.ResearchLayout()
	check(err)
	r.Layout = layout
	if r.Checked != len(d.points) || layout.Rows != r.Checked {
		panic("reopened archive incomplete")
	}
}
