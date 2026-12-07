package main

import (
	"math"
	"runtime"
	"sync"
	"time"

	v2 "github.com/mababaNiubi/qv-lite/tsdbv2"
)

// Replay twelve consecutive copies with new timestamps into one open database.
// Only one template is kept in memory. Completed time partitions stop merging.
func soak(root, arm string, batch int, d *dataset) result {
	const loops = 12
	const rate = 450000
	const readRate = 120
	o := v2.Options{PartitionInterval: 2 * time.Second, Sync: v2.Synced, FlushInterval: -1, MemtableBytes: 2 << 20, MaxParts: 4}
	db, err := v2.Open(root, o)
	check(err)
	db.ResearchConfigure(arm, nil)
	n := len(d.points) * loops
	seed := 32 * len(d.tags)
	feed(db, d, batch, 0, seed)
	check(db.Flush())
	r := result{Arm: arm, Data: d.name, Mode: "soak", Batch: batch, N: n, Timed: n - seed}
	var wg sync.WaitGroup
	var service, arrival [2][]time.Duration
	epochs := len(d.history[0])
	base := d.history[0][0].Tms
	expected := func(id, k int) v2.Sample {
		v := d.history[id][k%epochs].V
		return v2.Sample{Tms: base + int64(k)*int64(time.Millisecond), V: v}
	}
	runtime.GC()
	start := time.Now().Add(5 * time.Millisecond)
	for kind := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range r.Timed * readRate / rate {
				due := start.Add(time.Duration(j) * time.Second / readRate)
				time.Sleep(time.Until(due))
				id := int(mix(uint64(j+17)) % uint64(len(d.tags)))
				now := time.Now()
				var end time.Time
				if kind == 0 {
					k := j % 28
					rows, e := db.Query(d.tags[id], expected(id, k).Tms, expected(id, k+3).Tms)
					end = time.Now()
					check(e)
					if len(rows) != 4 {
						panic("soak window length")
					}
					for i, v := range rows {
						if !same(v, expected(id, k+i)) {
							panic("soak window")
						}
					}
				} else {
					row, ok, e := db.QueryLatest(d.tags[id])
					end = time.Now()
					check(e)
					k := int((row.Tms - base) / int64(time.Millisecond))
					if !ok || k < 31 || k >= epochs*loops || !same(row, expected(id, k)) {
						panic("soak latest")
					}
				}
				service[kind] = append(service[kind], end.Sub(now))
				arrival[kind] = append(arrival[kind], end.Sub(due))
			}
		}()
	}
	c0, w0 := cycles(), processWrites()
	lastWindow := 0
	scratch := make([]v2.Point, 0, batch)
	for i, j := seed, 0; i < n; j++ {
		due := start.Add(time.Duration(i-seed) * time.Second / rate)
		time.Sleep(time.Until(due))
		end := min(n, i+count(j, batch))
		scratch = scratch[:0]
		for k := i; k < end; k++ {
			p := d.points[k%len(d.points)]
			p.Timestamp += int64(k/len(d.points)*epochs) * int64(time.Millisecond)
			scratch = append(scratch, p)
		}
		check(db.WriteBatch(scratch))
		i = end
		if i/len(d.points) > lastWindow {
			lastWindow = i / len(d.points)
			p, q := db.ResearchQueue()
			now := time.Now()
			expectedAt := start.Add(time.Duration(i-seed) * time.Second / rate)
			r.Queue = append(r.Queue, queueSample{lastWindow, p, q, float64(now.Sub(start)) / 1e6, float64(now.Sub(expectedAt)) / 1e6, db.Stats().Commits})
			r.Events = append(r.Events, observation{"liveWindow", footprint(root)})
		}
	}
	sub := time.Now()
	wg.Wait()
	check(db.Flush())
	r.Stats = db.Stats()
	r.Choices = db.ResearchChoices()
	check(db.Close())
	end := time.Now()
	r.PPS = float64(r.Timed) / end.Sub(start).Seconds()
	r.SubmitMS = float64(sub.Sub(start)) / 1e6
	r.DrainMS = float64(end.Sub(sub)) / 1e6
	r.CyclesPerPoint = float64(cycles()-c0) / float64(r.Timed)
	r.WriteBytesPerPoint = float64(processWrites()-w0) / float64(r.Timed)
	r.LiveWindow, r.LiveLatest = dist(arrival[0]), dist(arrival[1])
	r.ServiceWindow, r.ServiceLatest = dist(service[0]), dist(service[1])
	r.Disk = footprint(root)
	db, err = v2.Open(root, o)
	check(err)
	var scan time.Duration
	for id, tag := range d.tags {
		at := time.Now()
		rows, e := db.Query(tag, 0, math.MaxInt64)
		scan += time.Since(at)
		check(e)
		if len(rows) != epochs*loops {
			panic("soak full length")
		}
		for k, v := range rows {
			if !same(v, expected(id, k)) {
				panic("soak full verification")
			}
		}
		r.Checked += len(rows)
	}
	r.ScanMS = float64(scan) / 1e6
	r.Layout, err = db.ResearchLayout()
	check(err)
	if r.Layout.Rows != n || r.Checked != n || len(r.Queue) != loops {
		panic("soak incomplete")
	}
	check(db.Close())
	return r
}
