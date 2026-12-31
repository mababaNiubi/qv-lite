// Manual end-to-end driver. Run via run.py against its disposable instance.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
)

var table = client.Table{DB: "plant", Name: "temperature", Kind: "float"}

const batch = 1024

var ctx = context.Background()
var opt client.Options

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func open() *client.Client { c, e := client.Open(ctx, opt); must(e); return c }
func tags(k int) []string {
	a := make([]string, 64)
	if k == 0 {
		a = a[:1]
	}
	for i := range a {
		a[i] = fmt.Sprintf("line-%02d-%02d", k, i)
	}
	return a
}
func point(k int, a []string, i int64) client.Point {
	n := int64(len(a))
	return client.Float(a[i%n], (i/n)*1000000, float64((i*137+int64(k)*701)%100003)/100)
}

type hist [20001]atomic.Int64

func (h *hist) add(d time.Duration) { h[min(20000, d.Microseconds()/100)].Add(1) }
func (h *hist) report() []float64 {
	var n int64
	v := make([]int64, len(h))
	for i := range h {
		v[i] = h[i].Swap(0)
		n += v[i]
	}
	out := []float64{float64(n)}
	for _, p := range []int64{50, 95, 99, 100} {
		var s int64
		for i, x := range v {
			s += x
			if s*100 >= p*n {
				out = append(out, float64(i+1)/10)
				break
			}
		}
	}
	return out
}
func emit(v any) { b, e := json.Marshal(v); must(e); fmt.Println(string(b)) }
func busy(e error) bool {
	var p *client.Error
	return errors.As(e, &p) && p.Status == 429 && !errors.Is(e, client.ErrUnknown)
}
func main() {
	if db := os.Getenv("QV_SOAK_DB"); db != "" {
		table.DB = db
	}
	b, e := os.ReadFile(os.Args[1])
	must(e)
	opt.Token = strings.TrimSpace(string(b))
	if os.Args[2] == "verify" {
		verify(os.Args[3])
		return
	}
	n, e := strconv.Atoi(os.Args[2])
	must(e)
	seconds, e := strconv.Atoi(os.Args[3])
	must(e)
	reads, e := strconv.Atoi(os.Args[4])
	must(e)
	offsets := make([]atomic.Int64, n)
	var wg sync.WaitGroup
	var write, read, allWrite, logicalWrite, latest, windows hist
	var lateness, latestRPC, windowRPC, tailLate, tailRPC hist
	var writeNS, busyLatest atomic.Int64
	var busyW, busyR, miss, unknown, disconnect, scheduled atomic.Int64
	var stopped atomic.Bool
	start := time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
	fail := func(e error) {
		if time.Now().Before(end.Add(-3 * time.Second)) {
			panic(e)
		}
		stopped.Store(true)
		disconnect.Add(1)
	}
	for k := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := open()
			defer c.Close()
			pts := make([]client.Point, batch)
			a := tags(k)
			var first time.Time
			for !stopped.Load() && time.Now().Before(end.Add(5*time.Second)) {
				off := offsets[k].Load()
				for i := range pts {
					pts[i] = point(k, a, off+int64(i))
				}
				from := time.Now()
				if first.IsZero() {
					first = from
				}
				e := c.Write(ctx, table, pts)
				if busy(e) {
					busyW.Add(1)
					time.Sleep(time.Millisecond)
					continue
				}
				if e != nil {
					if errors.Is(e, client.ErrUnknown) {
						unknown.Add(1)
					}
					fail(e)
					return
				}
				offsets[k].Add(batch)
				elapsed := time.Since(from)
				write.add(elapsed)
				allWrite.add(elapsed)
				logicalWrite.add(time.Since(first))
				first = time.Time{}
				writeNS.Add(elapsed.Nanoseconds())
			}
		}()
	}
	if reads > 0 {
		c := open()
		defer c.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			var pool sync.WaitGroup
			defer pool.Wait()
			gate := make(chan struct{}, 4)
			for i := 0; ; i++ {
				due := start.Add(time.Second + time.Duration(i)*time.Second/time.Duration(reads))
				if !due.Before(end) || stopped.Load() {
					return
				}
				time.Sleep(time.Until(due))
				scheduled.Add(1)
				select {
				case gate <- struct{}{}:
				default:
					miss.Add(1)
					continue
				}
				pool.Add(1)
				go func() {
					defer pool.Done()
					defer func() { <-gate }()
					k := i % n
					a := tags(k)
					stride := int64(len(a))
					off := offsets[k].Load()
					if off == 0 {
						miss.Add(1)
						return
					}
					sent := time.Now()
					var err error
					if (i/n)%2 == 0 {
						var items []client.LatestItem
						items, err = c.Latest(ctx, table, a[:1])
						if err == nil {
							if items[0].Status != "found" || items[0].Time.UnixNano() < point(k, a, off-stride).Time {
								panic("stale latest")
							}
						}
					} else {
						first := max(int64(0), off-64*stride)
						cursor := first
						err = c.Scan(ctx, table, a[0], point(k, a, first).Time, point(k, a, off).Time, func(rows []client.Point) error {
							for _, p := range rows {
								if p != point(k, a, cursor) {
									panic("incorrect window")
								}
								cursor += stride
							}
							return nil
						})
						if err == nil && cursor != off {
							panic("missing window")
						}
					}
					if busy(err) {
						busyR.Add(1)
						if (i/n)%2 == 0 {
							busyLatest.Add(1)
						}
						return
					}
					if err != nil {
						fail(err)
						return
					}
					done := time.Now()
					d := done.Sub(due)
					rpc := done.Sub(sent)
					lateness.add(sent.Sub(due))
					if d >= 10*time.Millisecond {
						tailLate.add(sent.Sub(due))
						tailRPC.add(rpc)
					}
					if (i/n)%2 == 0 {
						latestRPC.add(rpc)
					} else {
						windowRPC.add(rpc)
					}
					read.add(d)
					if (i/n)%2 == 0 {
						latest.add(d)
					} else {
						windows.add(d)
					}
				}()
			}
		}()
		if seconds >= 30 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for t := 15; t < seconds-7; t += 30 {
					time.Sleep(time.Until(start.Add(time.Duration(t) * time.Second)))
					if stopped.Load() {
						return
					}
					off := offsets[0].Load()
					var rows int
					from := time.Now()
					err := c.Scan(ctx, table, tags(0)[0], 0, off*1000000, func(p []client.Point) error {
						if rows == 0 {
							time.Sleep(5 * time.Second)
						}
						rows += len(p)
						return nil
					})
					emit(map[string]any{"stall": t, "rows": rows, "target": off, "error": fmt.Sprint(err), "elapsed": time.Since(from).Seconds()})
					if err == nil && int64(rows) != off {
						panic("false complete")
					}
				}
			}()
		}
	}
	snapshot := func(final bool) {
		v := make([]int64, n)
		var sum int64
		for i := range v {
			v[i] = offsets[i].Load()
			sum += v[i]
		}
		emit(map[string]any{"s": time.Since(start).Seconds(), "confirmed": sum, "offsets": v, "write": write.report(), "read": read.report(), "busyW": busyW.Load(), "busyR": busyR.Load(), "miss": miss.Load(), "scheduled": scheduled.Load(), "disconnect": disconnect.Load(), "unknown": unknown.Load(), "final": final})
	}
	for i := 5; i < seconds; i += 5 {
		time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second)))
		snapshot(false)
	}
	wg.Wait()
	snapshot(true)
	emit(map[string]any{"late": lateness.report(), "latestRPC": latestRPC.report(), "windowRPC": windowRPC.report(), "over10Late": tailLate.report(), "over10RPC": tailRPC.report(), "writeAll": allWrite.report(), "includingRetries": logicalWrite.report(), "latest": latest.report(), "windows": windows.report(), "busyLatest": busyLatest.Load(), "writeNS": writeNS.Load()})
}
func verify(path string) {
	b, e := os.ReadFile(path)
	must(e)
	var offsets []int64
	must(json.Unmarshal(b, &offsets))
	c := open()
	defer c.Close()
	var total int64
	start := time.Now()
	for k, n := range offsets {
		a := tags(k)
		stride := int64(len(a))
		for j, tag := range a {
			cursor := int64(j)
			for cursor < n {
				stop := min(n, cursor+2000000*stride)
				high := (stop / stride) * 1000000
				must(c.Scan(ctx, table, tag, (cursor/stride)*1000000, high, func(rows []client.Point) error {
					for _, p := range rows {
						if cursor >= n || p != point(k, a, cursor) {
							panic(fmt.Sprintf("bad %s %d %v", tag, cursor, math.Float64frombits(p.Bits)))
						}
						cursor += stride
						total++
					}
					return nil
				}))
				if cursor != stop && cursor != n+int64(j) {
					panic(fmt.Sprintf("gap %d %d %s", cursor, stop, tag))
				}
			}
		}
	}
	emit(map[string]any{"verified": total, "seconds": time.Since(start).Seconds()})
}
