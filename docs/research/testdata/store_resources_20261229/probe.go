package engine

import (
	"fmt"
	"github.com/mababaNiubi/qv-lite/internal/wal"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var scale [6]atomic.Int64

func TestScale(t *testing.T) {
	wal.Stamp = monotonicNanos
	id := os.Getenv("CASE")
	nt, nw := int(id[0]-48), int(id[1]-48)
	use := id[2] == 'r'
	n, b, total, rate := 1000, 2000, 36000000, 4000000
	switch id[3] {
	case 'f':
		total = 800000
		rate = 0
	case 'h':
		n = 100000
		total = 8000000
		rate = 800000
	case 's':
		b = 200
		total = 4000000
		rate = 2000000
	}
	opts := Options{WriteBufferBytes: (128 << 20) / int64(nt), MemtableBytes: (32 << 20) / int64(nt), FrameCacheBytes: (4 << 20) / nt}
	dir := t.TempDir()
	check := func(e error) {
		if e != nil {
			panic(e)
		}
	}
	store, e := OpenStore(dir, opts)
	check(e)
	db, e := store.CreateDatabase("test")
	check(e)
	var tables []*Table
	names := []string{"a", "b"}
	for _, name := range names[:nt] {
		check(db.CreateTable(name, FloatKind))
		tbl, e := db.table(name, FloatKind)
		check(e)
		tables = append(tables, tbl)
	}
	tags := make([]string, n)
	refs := make([]SeriesRef, n)
	for i := range tags {
		tags[i] = fmt.Sprintf("plant/sensor/%08d", i)
	}
	for l := 0; l < 2; l++ {
		r, e := db.PrepareTags(names[l%nt], tags[l*n/2:(l+1)*n/2])
		check(e)
		copy(refs[l*n/2:], r)
	}
	value := func(i, j int) float64 { return float64((uint64(i)*7919+uint64(j)*12347)%1000003) / 100 }
	var batches [2][]Point
	var handles [2][]RefPoint
	for l := 0; l < 2; l++ {
		batches[l] = make([]Point, b)
		handles[l] = make([]RefPoint, b)
	}
	runtime.GC()
	cpu := cpuNanos()
	start := time.Now()
	ms := func() int64 { return time.Since(start).Milliseconds() }
	var wg, reader sync.WaitGroup
	var lat []int64
	var accepted atomic.Int64
	var late atomic.Int64
	if rate > 0 {
		reader.Add(1)
		go func() {
			defer reader.Done()
			for j := 1; j <= total*50/rate; j++ {
				due := start.Add(time.Duration(j) * 20 * time.Millisecond)
				time.Sleep(time.Until(due))
				i := (j * 733) % n
				v, ok, e := db.QueryLatestFloat(names[(i/(n/2))%nt], tags[i])
				check(e)
				if ok && v.V != value(i, int((v.Tms-1)/1000000)-i) {
					panic("query")
				}
				lat = append(lat, time.Since(due).Microseconds())
			}
		}()
	}
	for w := 0; w < nw; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := w; k < total/b; k += nw {
				if rate > 0 && k/nw%(rate/50/b/nw) == 0 {
					time.Sleep(time.Until(start.Add(time.Duration(k/nw/(rate/50/b/nw)) * 20 * time.Millisecond)))
				}
				l := k % 2
				for j := 0; j < b; j++ {
					x := k/2*b + j
					i := l*n/2 + x%(n/2)
					r := x / (n / 2)
					ts := int64(r+i)*1000000 + 1
					if use {
						handles[l][j] = RefPoint{refs[i], ts, value(i, r)}
					} else {
						batches[l][j] = Point{tags[i], ts, value(i, r)}
					}
				}
				if use {
					check(db.WriteFloatBatchRefs(handles[l]))
				} else {
					check(db.WriteFloatBatch(names[l%nt], batches[l]))
				}
				done := accepted.Add(int64(b))
				if rate > 0 && done%int64(rate/50) == 0 {
					lag := ms() - done*1000/int64(rate) + 20
					for old := late.Load(); lag > old && !late.CompareAndSwap(old, lag); old = late.Load() {
					}
				}
			}
		}(w)
	}
	wg.Wait()
	acc := ms()
	for _, tb := range tables {
		check(tb.waitIngest())
	}
	pub := ms()
	cp := cpuNanos() - cpu
	var ph []int64
	for i := range scale {
		ph = append(ph, scale[i].Load()/1000)
	}
	ph = append(ph, wal.LockNS.Load()/1000, wal.HoldNS.Load()/1000)
	commits, parts, merges := 0, 0, 0
	for _, tb := range tables {
		commits += int(tb.Stats().Commits)
	}
	for _, tb := range tables {
		wg.Add(1)
		go func(tb *Table) {
			defer wg.Done()
			check(tb.Flush())
			tb.merge.mu.Lock()
			for tb.merge.err == nil && (tb.merge.running || len(tb.merge.pending) > 0) {
				tb.merge.cond.Wait()
			}
			tb.merge.mu.Unlock()
			check(tb.mergeErr())
		}(tb)
	}
	wg.Wait()
	end := ms()
	reader.Wait()
	slices.Sort(lat)
	var p99 int64
	if len(lat) > 0 {
		p99 = lat[len(lat)*99/100]
	}
	for _, tb := range tables {
		parts += tb.PartCount()
		merges += int(tb.Stats().Merges)
	}
	fmt.Println("R", id, total, acc, pub, end, cp/1e6, (cpuNanos()-cpu)/1e6, commits, parts, merges, p99, late.Load(), ph)
	check(store.Close())
	store, e = OpenStore(dir, opts)
	check(e)
	db, e = store.Database("test")
	check(e)
	for h := 0; h < 1000; h++ {
		i := h * 733 % n
		tb, e := db.table(names[(i/(n/2))%nt], FloatKind)
		check(e)
		got, e := tb.Query(tags[i], 0, math.MaxInt64)
		check(e)
		if len(got) != total/n {
			t.Fatal(i, len(got))
		}
		for j, v := range got {
			if v.Tms != int64(i+j)*1000000+1 || v.V != value(i, j) {
				t.Fatal(i, j)
			}
		}
	}
	check(store.Close())
}
