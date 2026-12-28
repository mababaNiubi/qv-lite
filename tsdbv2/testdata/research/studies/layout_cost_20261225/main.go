//go:build ignore

package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	db "github.com/mababaNiubi/qv-lite/tsdbv2"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"syscall"
	"time"
	"unsafe"
)

func ck(e error) {
	if e != nil {
		panic(e)
	}
}
func assert(v bool) {
	if !v {
		panic("mismatch")
	}
}
func peak() uintptr {
	var p struct {
		Size, Fault uint32
		Peak        uintptr
		Rest        [9]uintptr
	}
	p.Size = uint32(unsafe.Sizeof(p))
	x, _, _ := syscall.NewLazyDLL("psapi.dll").NewProc("GetProcessMemoryInfo").Call(^uintptr(0), uintptr(unsafe.Pointer(&p)), uintptr(p.Size))
	assert(x != 0)
	return p.Peak
}

var timer = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")

func ticks() int64 { var z int64; timer.Call(uintptr(unsafe.Pointer(&z))); return z }
func cpu() float64 {
	var a, b, k, u int64
	ok, _, _ := syscall.NewLazyDLL("kernel32.dll").NewProc("GetProcessTimes").Call(^uintptr(0), uintptr(unsafe.Pointer(&a)), uintptr(unsafe.Pointer(&b)), uintptr(unsafe.Pointer(&k)), uintptr(unsafe.Pointer(&u)))
	assert(ok != 0)
	return float64(k+u) / 1e7
}
func main() {
	var freq int64
	syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&freq)))
	assert(freq > 0)
	runtime.GOMAXPROCS(4)
	mode, path, dir := os.Args[1], os.Args[2], os.Args[3]
	opts := db.Options{PartitionInterval: 31 * 24 * time.Hour, MaxParts: 1, MemtableBytes: 128 << 20, FlushInterval: -1, Sync: db.Synced}
	f, e := os.Open(path)
	ck(e)
	defer f.Close()
	le := binary.LittleEndian
	read := func(b []byte) { _, e := io.ReadFull(f, b); ck(e) }
	buf := make([]byte, 4096*20)
	read(buf[:16])
	assert(string(buf[:4]) == "PAN1")
	tags := make([]string, le.Uint32(buf[4:]))
	n := int(le.Uint64(buf[8:]))
	for i := range tags {
		read(buf[:2])
		a := make([]byte, le.Uint16(buf))
		read(a)
		tags[i] = string(a)
	}
	m := map[string]any{"n": n}
	emit := func() { m["peak"] = peak(); ck(json.NewEncoder(os.Stdout).Encode(m)) }
	if mode == "query" {
		d, e := db.Open(dir, opts)
		ck(e)
		parts, e := d.PartCount("m")
		ck(e)
		m["parts"] = parts
		type win struct {
			tag  string
			a, b int64
			n    int
		}
		var short, long, moving []win
		for i := 0; i < min(64, len(tags)); i++ {
			tag := tags[i*len(tags)/min(64, len(tags))]
			v, e := d.QueryFloat("m", tag, 0, math.MaxInt64)
			ck(e)
			if len(v) == 0 {
				continue
			}
			a := len(v) / 3
			b := min(a+63, len(v)-1)
			short = append(short, win{tag, v[a].Tms, v[b].Tms, b - a + 1})
			for z := 0; z < 9; z++ {
				start := (len(v) - 1) * z / 8
				stop := min(start+63, len(v)-1)
				moving = append(moving, win{tag, v[start].Tms, v[stop].Tms, stop - start + 1})
			}
			long = append(long, win{tag, 0, math.MaxInt64, len(v)})
		}
		for k, ws := range [][]win{short, long, moving} {
			assert(len(ws) > 0)
			var lat []int64
			count := 0
			for i := 0; i < len(ws)+512; i++ {
				w := ws[i%len(ws)]
				start := ticks()
				v, e := d.QueryFloat("m", w.tag, w.a, w.b)
				ns := (ticks() - start) * 1000000000 / freq
				ck(e)
				assert(len(v) == w.n)
				if i >= len(ws) {
					lat = append(lat, ns)
					count += len(v)
				}
			}
			slices.Sort(lat)
			m[[]string{"short", "long", "moving"}[k]] = []int64{lat[256], lat[486], int64(count)}
		}
		ck(d.Close())
		emit()
		return
	}
	lines := make([][]db.Sample, len(tags))
	pts := make([]db.Point, 4096)
	var d *db.DB
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	baseCPU := cpu()
	start := ticks()
	if mode == "write" {
		d, e = db.Open(dir, opts)
		ck(e)
		ck(d.CreateFloatTable("m", 0))
	}
	pids := map[int64]bool{}
	for i := 0; i < n; i += 4096 {
		x := min(n-i, 4096)
		read(buf[:20*x])
		for j := 0; j < x; j++ {
			b := buf[j*20:]
			t := int64(le.Uint64(b))
			id := le.Uint32(b[8:])
			v := math.Float64frombits(le.Uint64(b[12:]))
			if d != nil {
				pts[j] = db.Point{Tag: tags[id], Timestamp: t, Value: v}
			} else {
				pids[t/int64(opts.PartitionInterval)] = true
				lines[id] = append(lines[id], db.Sample{Tms: t, V: v})
			}
		}
		if d != nil {
			ck(d.WriteFloatBatch("m", pts[:x]))
		}
	}
	if d != nil {
		m["feed"] = float64(ticks()-start) / float64(freq)
		ck(d.Flush("m"))
		ck(d.Sync())
		ck(d.Close())
		m["seconds"] = float64(ticks()-start) / float64(freq)
		m["cpu"] = cpu() - baseCPU
		runtime.ReadMemStats(&after)
		m["allocated"] = after.TotalAlloc - before.TotalAlloc
		emit()
		return
	}
	d, e = db.Open(dir, opts)
	ck(e)
	parts, e := d.PartCount("m")
	ck(e)
	m["partitions"] = len(pids)
	m["parts"] = parts
	total := 0
	for i, line := range lines {
		slices.SortStableFunc(line, func(a, b db.Sample) int { return int(a.Tms - b.Tms) })
		got, e := d.QueryFloat("m", tags[i], 0, math.MaxInt64)
		ck(e)
		j := 0
		for k, v := range line {
			if k+1 < len(line) && line[k+1].Tms == v.Tms {
				continue
			}
			if j >= len(got) || got[j].Tms != v.Tms || math.Float64bits(got[j].V) != math.Float64bits(v.V) {
				panic(fmt.Sprint("line ", i, " row ", j, " expected ", v, " got length ", len(got)))
			}
			j++
		}
		assert(j == len(got))
		if j > 0 && i%max(1, len(tags)/128) == 0 {
			for _, z := range []int{0, 1, 127, 255, 256, 511, 1023, j / 3, j - 1} {
				if z >= j {
					continue
				}
				k := min(j, z+64)
				part, e := d.QueryFloat("m", tags[i], got[z].Tms, got[k-1].Tms)
				ck(e)
				assert(len(part) == k-z)
				for l, x := range part {
					assert(x.Tms == got[z+l].Tms && math.Float64bits(x.V) == math.Float64bits(got[z+l].V))
				}
			}
		}
		total += j
	}
	m["visible"] = total
	ck(d.Close())
	emit()
}
