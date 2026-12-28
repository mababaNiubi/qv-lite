//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	db "github.com/mababaNiubi/qv-lite/tsdbv2"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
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
	dir, arg, mode := os.Args[1], os.Args[2], os.Args[3]
	k, e := strconv.Atoi(arg[1:])
	ck(e)
	ch := arg[0] == 'c'
	N, e := strconv.Atoi(os.Args[4])
	ck(e)
	rate, e := strconv.Atoi(os.Args[5])
	ck(e)
	readers, e := strconv.Atoi(os.Args[6])
	ck(e)
	assert(N%k == 0 && rate%200000 == 0)
	const T = int64(3600000000000)
	m := map[string]any{}
	emit := func() { m["peak"] = peak(); ck(json.NewEncoder(os.Stdout).Encode(m)) }
	d, e := db.Open(dir, db.Options{})
	ck(e)
	tag := func(i int) string { return strconv.Itoa(100000000 + i) }
	value := func(i int) float64 { return float64(10000+(i%k)%1000+((i/k)*7+(i%k))%37) / 100 }
	pts := make([]db.Point, 2000)
	if mode == "seed" {
		ck(d.CreateFloatTable("m", 0))
		for i := 0; i < k; i += len(pts) {
			v := pts[:min(len(pts), k-i)]
			for j := range v {
				v[j] = db.Point{Tag: tag(i + j), Timestamp: 1}
			}
			ck(d.WriteFloatBatch("m", v))
		}
		ck(d.Flush("m"))
		_, e := d.Expire("m", T)
		ck(e)
		ck(d.Close())
		emit()
		return
	}
	names := make([]string, k+N/101+2)
	for i := range names {
		names[i] = tag(i)
	}
	id := func(i int) int {
		if !ch {
			return i % k
		}
		for j := i; j >= 0 && j > i-101*k; j -= k {
			if j%101 == 0 {
				return k + j/101
			}
		}
		return i % k
	}
	if mode == "read" {
		pre, e := d.PartCount("m")
		ck(e)
		m["parts"] = pre
		var slots []int
		for j := 0; j < k && len(slots) < 512; j++ {
			s := (j*7919 + 127) % k
			if id(N-k+s) == id(N-4*k+s) {
				slots = append(slots, s)
			}
		}
		for _, key := range []string{"window", "again", "line"} {
			var lat []int
			points := 0
			for _, s := range slots {
				last := N - k + s
				lo := last - 3*k
				if key == "line" {
					lo = s
					for id(lo) != id(last) {
						lo += k
					}
				}
				t := ticks()
				u, e := d.QueryFloat("m", names[id(last)], T+int64(lo/k)*1000000, T+int64(last/k)*1000000)
				lat = append(lat, int(ticks()-t))
				ck(e)
				assert(len(u) == (last-lo)/k+1)
				points += len(u)
				for j, x := range u {
					i := lo + j*k
					assert(x.Tms == T+int64(i/k)*1000000 && math.Float64bits(x.V) == math.Float64bits(value(i)))
				}
			}
			slices.Sort(lat)
			var freq int64
			syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&freq)))
			m[key] = []float64{float64(lat[len(lat)/2]) * 1e6 / float64(freq), float64(lat[len(lat)*95/100]) * 1e6 / float64(freq), float64(points)}
		}
		ck(d.Close())
		emit()
		return
	}
	live := make([]int, k)
	for i := range live {
		live[i] = i
	}
	_, e = d.PartCount("m")
	ck(e)
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	m["base"] = ms.HeapAlloc
	alloc := ms.TotalAlloc
	c := cpu()
	var freq int64
	syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&freq)))
	nanos := func(delta int64) int { return int((delta/freq)*1e9 + (delta%freq)*1e9/freq) }
	var pulseStart int64
	var peakBatch int
	var hist [][5]int
	start := time.Now()
	origin := ticks()
	var lat []int
	var cuts [][]float64
	var dueLat []int
	var done atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	readTimes := make([][]int, readers)
	for a := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pulse := time.NewTicker(10 * time.Millisecond)
			defer pulse.Stop()
			seq := a * 101
			for {
				select {
				case <-stop:
					return
				case <-pulse.C:
					n := int(done.Load())
					if n == 0 {
						continue
					}
					seq += 7919
					last := n - 1 - seq%min(k, n)
					lo := last
					for lo >= k && last-lo < 63*k && id(lo-k) == id(last) {
						lo -= k
					}
					tag := names[id(last)]
					t := ticks()
					got, err := d.QueryFloat("m", tag, T+int64(lo/k)*1000000, T+int64(last/k)*1000000)
					readTimes[a] = append(readTimes[a], nanos(ticks()-t))
					ck(err)
					assert(len(got) == 1+(last-lo)/k)
					for j, x := range got {
						idx := lo + j*k
						assert(x.Tms == T+int64(idx/k)*1000000 && math.Float64bits(x.V) == math.Float64bits(value(idx)))
					}
				}
			}
		}()
	}
	pulseSize := rate / 100
	for i := 0; i < N; i += len(pts) {
		due := start.Add(time.Duration(i/pulseSize) * 10 * time.Millisecond)
		if i%pulseSize == 0 {
			time.Sleep(time.Until(due))
			pulseStart = ticks()
			peakBatch = 0
		}
		for j := range pts {
			r := i + j
			s := r % k
			if ch && r%101 == 0 {
				live[s] = k + r/101
			}
			pts[j] = db.Point{Tag: names[live[s]], Timestamp: T + int64(r/k)*1000000, Value: value(r)}
		}

		t := ticks()
		ck(d.WriteFloatBatch("m", pts))
		lat = append(lat, nanos(ticks()-t))
		peakBatch = max(peakBatch, lat[len(lat)-1])
		done.Store(int64(i + len(pts)))
		if (i+len(pts))%pulseSize == 0 {
			end := ticks()
			behind := nanos(pulseStart-origin) - (i/pulseSize)*10000000
			service := nanos(end - pulseStart)
			dueLat = append(dueLat, behind+service)
			np, err := d.PartCount("m")
			ck(err)
			ss, err := d.Stats("m")
			ck(err)
			hist = append(hist, [5]int{behind / 1000, service / 1000, peakBatch / 1000, np, ss.Merges})
		}
		if (i+2000)%(N/8) == 0 {
			count, e := d.PartCount("m")
			ck(e)
			cuts = append(cuts, []float64{time.Since(start).Seconds(), cpu() - c, float64(count), float64(time.Since(due)) / 1e6})
		}
	}
	m["feed"] = time.Since(start).Seconds()
	m["cuts"] = cuts
	m["pulseUS"] = hist
	m["feedCPU"] = cpu() - c
	close(stop)
	wg.Wait()
	m["waitReaders"] = time.Since(start).Seconds()
	ck(d.Flush("m"))
	ck(d.Sync())
	m["flush"] = time.Since(start).Seconds()
	p, e := d.PartCount("m")
	ck(e)
	want := 7
	if k == 1000 {
		want = 4
	}
	for p > want && time.Since(start) < 100*time.Second {
		time.Sleep(time.Millisecond)
		p, e = d.PartCount("m")
		ck(e)
	}
	assert(p == want)
	stats, e := d.Stats("m")
	ck(e)
	m["stats"] = stats
	m["parts"] = p
	ck(d.Close())
	m["total"] = time.Since(start).Seconds()
	m["cpu"] = cpu() - c
	runtime.ReadMemStats(&ms)
	m["alloc"] = ms.TotalAlloc - alloc
	quant := func(x []int) []float64 {
		if len(x) == 0 {
			return nil
		}
		slices.Sort(x)
		return []float64{float64(len(x)), float64(x[len(x)/2]) / 1e3, float64(x[len(x)*95/100]) / 1e3, float64(x[len(x)*99/100]) / 1e3, float64(x[len(x)-1]) / 1e3}
	}
	var rr []int
	for _, z := range readTimes {
		rr = append(rr, z...)
	}
	m["readUS"] = quant(rr)
	m["batchUS"] = quant(lat)
	m["lag"] = quant(dueLat)
	slices.Sort(lat)
	m["p99"] = lat[len(lat)*99/100]
	emit()
	_ = fmt.Sprint
}
