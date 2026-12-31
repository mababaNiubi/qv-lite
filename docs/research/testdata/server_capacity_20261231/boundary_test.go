package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

var sysTimes = syscall.NewLazyDLL("kernel32.dll").NewProc("GetSystemTimes")

func clockSample() (float64, float64) {
	var a, b, k, u, i syscall.Filetime
	sec := func(t syscall.Filetime) float64 {
		return float64(uint64(t.HighDateTime)<<32|uint64(t.LowDateTime)) / 1e7
	}
	h, e := syscall.GetCurrentProcess()
	if e != nil {
		panic(e)
	}
	if e = syscall.GetProcessTimes(h, &a, &b, &k, &u); e != nil {
		panic(e)
	}
	me := sec(k) + sec(u)
	ok, _, e := sysTimes.Call(uintptr(unsafe.Pointer(&i)), uintptr(unsafe.Pointer(&k)), uintptr(unsafe.Pointer(&u)))
	if ok == 0 {
		panic(e)
	}
	return me, sec(k) + sec(u) - sec(i)
}

// Same process, table, sample formula and warm clients. Each barrier test
// waits for the real table sync group. End-only runs have no durable receipt
// until an explicit final Sync. No production API exposes this option.
func TestBoundaries(t *testing.T) {
	const writers = 12
	const count = 1 << 17
	ctx := context.Background()
	f := fixtureFor(t)
	s := f.s
	must := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	must(s.Configure(Limits{IdleSeconds: 600}))
	db, e := s.store.Database("main")
	must(e)
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	f.req(true, f.admin, "POST users", response{"username": "device", "kind": "service"}, 200)
	f.manage("POST grants", response{"username": "device", "db": "main", "table": "a", "action": "both"}, 200)
	h := s.Handler(false)
	o := sdkOptions(t, h)
	o.Token = f.manage("POST keys", response{"username": "device", "name": "one", "db": "main", "table": "a", "action": "both", "days": 2}, 200)["access_token"].(string)
	var cs [2][writers]*client.Client
	for path := range cs {
		for j := range writers {
			c, err := client.Open(ctx, o)
			must(err)
			defer c.Close()
			if path == 0 {
				c.UseDiagnosticHandler(h)
			}
			cs[path][j] = c
			_, err = c.Latest(ctx, tab, []string{"x"})
			must(err)
		}
	}
	steps := 0
	run := func(kind, n int, staged bool) {
		wire.StudyEnd.Store(staged)
		var errs [writers]error
		var refused [writers]int
		var ready, done sync.WaitGroup
		ready.Add(writers)
		done.Add(writers)
		gate := make(chan struct{})
		off := steps * count
		for k := range writers {
			go func() {
				defer done.Done()
				tags := names(k)
				raw := make([]tsdb.Point, n)
				pts := make([]client.Point, n)
				ready.Done()
				<-gate
				for j := off; j < off+count; j += n {
					for ix := range n {
						i := j + ix
						tag, ts, v := tags[i%len(tags)], int64(i/len(tags))*1000000, value(k, i)
						if kind == 0 {
							raw[ix] = tsdb.Point{Tag: tag, Timestamp: ts, Value: v}
						} else {
							pts[ix] = client.Float(tag, ts, v)
						}
					}
					var err error
					if kind == 0 {
						err = db.WriteFloatBatch("a", raw)
						if err == nil && !staged {
							err = s.commits.confirm(db, "a")
						}
					} else {
						for {
							err = cs[kind-1][k].Write(ctx, tab, pts)
							var remote *client.Error
							if err == nil || errors.Is(err, client.ErrUnknown) || !errors.As(err, &remote) || remote.Status != 429 || refused[k] >= 5 {
								break
							}
							refused[k]++
							time.Sleep(5 * time.Millisecond)
						}
					}
					if err != nil {
						errs[k] = err
						return
					}
				}
			}()
		}
		ready.Wait()
		g := &s.commits
		rounds, wait, elapsed, pub := g.rounds.Load(), g.waitNS.Load(), g.roundNS.Load(), g.publishNS.Load()
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		m, r := clockSample()
		start := time.Now()
		close(gate)
		done.Wait()
		submitted := time.Since(start)
		for _, err := range errs {
			must(err)
		}
		if staged {
			must(db.Sync())
		}
		wall := time.Since(start)
		mm, rr := clockSample()
		runtime.ReadMemStats(&b)
		retries := 0
		for _, n := range refused {
			retries += n
		}
		t.Logf("stage=%d kind=%s n=%d staged=%t points=%d submit_us=%d us=%d rounds=%d sync_us=%d publish_us=%d wait_us=%d cpu_ms=%.3f othercores=%.2f alloc=%d gc=%d rejected=%d",
			steps, []string{"direct", "local", "tls"}[kind], n, staged, writers*count, submitted.Microseconds(), wall.Microseconds(), g.rounds.Load()-rounds, (g.roundNS.Load()-elapsed)/1000, (g.publishNS.Load()-pub)/1000, (g.waitNS.Load()-wait)/1000, (mm-m)*1000, (rr-r-mm+m)/wall.Seconds(), b.TotalAlloc-a.TotalAlloc, b.NumGC-a.NumGC, retries)
		steps++
	}
	for pass := range 2 {
		for _, n := range [][]int{{1024, 4096}, {4096, 1024}}[pass] {
			for _, staged := range [][]bool{{true, false}, {false, true}}[pass] {
				for _, k := range [][]int{{0, 1, 2}, {2, 1, 0}}[pass] {
					run(k, n, staged)
				}
			}
		}
	}
	wire.StudyEnd.Store(false)
	for k := range writers {
		tags := names(k)
		for j, tag := range tags {
			i := j
			must(db.VisitRange(ctx, "a", tag, 0, math.MaxInt64, func(ts int64, bits uint64, _ string) error {
				if i >= steps*count || ts != int64(i/len(tags))*1000000 || bits != math.Float64bits(value(k, i)) {
					return fmt.Errorf("mismatch %d %d", k, i)
				}
				i += len(tags)
				return nil
			}))
			if i != steps*count+j {
				t.Fatal("gap", k, j, i)
			}
		}
	}
	t.Logf("verified %d", writers*steps*count)
}
