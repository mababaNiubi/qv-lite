package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"unsafe"
)

type countedWindowFile struct {
	io.ReaderAt
	n *atomic.Int64
}

func (f countedWindowFile) ReadAt(b []byte, off int64) (int, error) {
	f.n.Add(int64(len(b)))
	return f.ReaderAt.ReadAt(b, off)
}
func TestWindowAudit(t *testing.T) {
	runtime.GOMAXPROCS(4)
	var freq int64
	dll := syscall.NewLazyDLL("kernel32.dll")
	dll.NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&freq)))
	counter := dll.NewProc("QueryPerformanceCounter")
	ticks := func() int64 { var n int64; counter.Call(uintptr(unsafe.Pointer(&n))); return n }
	root := os.Getenv("AUDIT")
	if root == "" {
		t.Skip()
	}
	ck := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	const lines, rows = 32, 4096
	data := make([][]Point, lines)
	for j := range data {
		tag := fmt.Sprint(j)
		for i := range rows {
			x := float64(i%125+j*7) / 100
			ts := int64(i * 1000)
			switch j % 4 {
			case 1:
				x = math.Nextafter(x, math.Inf(1))
			case 2:
				x = math.Float64frombits(uint64(i+1) * 0x9e3779b97f4a7c15)
				ts += int64(i % 11)
			case 3:
				x = 3
			}
			data[j] = append(data[j], Point{tag, ts, x})
		}
	}
	results := map[string]any{}
	for _, compact := range []bool{false, true} {
		dir := filepath.Join(root, fmt.Sprint(compact))
		opts := Options{FlushInterval: -1, CompactFloats: compact}
		if os.Getenv("BUILD_DB") != "" {
			db, e := openTestTable(dir, opts)
			ck(e)
			for _, batch := range data {
				ck(db.WriteBatch(batch))
			}
			ck(db.Flush())
			ck(db.Close())
			continue
		}
		for _, limit := range []int{0, -1} {
			opts.FrameCacheBytes = limit
			db, e := openTestTable(dir, opts)
			ck(e)
			snap := db.acquire()
			var bytes atomic.Int64
			if len(snap.parts) != 1 {
				t.Fatal(len(snap.parts))
			}
			for _, p := range snap.parts {
				p.f = countedWindowFile{p.f, &bytes}
			}
			db.release(snap)
			run := func(label string, count, width, threads int) {
				var m, n runtime.MemStats
				times := make([]int64, count)
				bytes.Store(0)
				runtime.ReadMemStats(&m)
				start := ticks()
				var wg sync.WaitGroup
				for worker := range threads {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := worker; i < count; i += threads {
							j := i % lines
							a := (i * 43) % (rows - width + 1)
							if label == "moving" {
								j = (i / 128) % lines
								a = (i % 128) * 27
							}
							if label == "hot" {
								j = i % 4
								a = 1022
							}
							w := data[j][a : a+width]
							begin := ticks()
							v, err := db.Query(w[0].Tag, w[0].Timestamp, w[width-1].Timestamp)
							times[i] = (ticks() - begin) * 1e9 / freq
							if err != nil || len(v) != width {
								t.Errorf("length %d %v", len(v), err)
								return
							}
							for k, p := range v {
								if p.Tms != w[k].Timestamp || math.Float64bits(p.V) != math.Float64bits(w[k].Value) {
									t.Error("wrong row")
									return
								}
							}
						}
					}()
				}
				wg.Wait()
				elapsed := float64(ticks()-start) / float64(freq)
				runtime.ReadMemStats(&n)
				slices.Sort(times)
				results[fmt.Sprint(compact, "/", limit, "/", label)] = map[string]any{"ns50": times[count/2], "ns95": times[count*95/100], "B": (n.TotalAlloc - m.TotalAlloc) / uint64(count), "read": bytes.Load() / int64(count), "qps": float64(count) / elapsed, "n": count}
			}
			run("first", 32, 4, 1)
			run("full", 128, rows, 1)
			run("hot", 2048, 4, 1)
			run("moving", 4096, 64, 1)
			run("cross", 2048, 4, 1)
			run("parallel", 4096, 64, 4)
			run("line", 256, rows, 1)
			ck(db.Close())
		}
	}
	raw, e := json.MarshalIndent(results, "", "  ")
	ck(e)
	ck(os.WriteFile(os.Getenv("RESULT"), raw, 0600))
}
