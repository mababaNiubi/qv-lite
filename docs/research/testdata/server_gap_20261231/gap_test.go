package server

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

const batchSize = 1024
const batches = 192

func names(k int) []string {
	n := 64
	if k == 0 {
		n = 1
	}
	a := make([]string, n)
	for i := range a {
		a[i] = fmt.Sprintf("line-%02d-%02d", k, i)
	}
	return a
}
func value(k, i int) float64 { return float64((i*137+k*701)%100003) / 100 }

func TestServerGap(t *testing.T) {
	for _, n := range []int{1, 12} {
		for i, mode := range []string{"end", "durable", "local", "tls", "tls", "local", "durable", "end"} {
			t.Run(fmt.Sprintf("%d-%d-%s", n, i, mode), func(t *testing.T) {
				measureGap(t, n, mode, n == 12 && i == 0)
			})
		}
	}
}

func TestPipelineGap(t *testing.T) {
	for _, n := range []int{1, 12} {
		for i, mode := range []string{"tls", "serial", "pipeline", "pipeline", "serial", "tls"} {
			t.Run(fmt.Sprintf("%d-%d-%s", n, i, mode), func(t *testing.T) { measureGap(t, n, mode, n == 12 && i == 0) })
		}
	}
}

func measureGap(t *testing.T, n int, mode string, read bool) {
	ctx := context.Background()
	f := fixtureFor(t)
	s := f.s
	check := func(e error) {
		if e != nil {
			t.Fatal(e)
		}
	}
	check(s.Configure(Limits{IdleSeconds: 600}))
	db, e := s.store.Database("main")
	check(e)
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	f.req(true, f.admin, "POST users", response{"username": "device", "kind": "service"}, 200)
	f.manage("POST grants", response{"username": "device", "db": "main", "table": "a", "action": "both"}, 200)
	if mode == "serial" {
		s.pipelineCredits = nil
	} // Same SDK Writer, no interim replies.
	h := s.Handler(false)
	o := sdkOptions(t, h)
	o.Token = f.manage("POST keys", response{"username": "device", "name": "one", "db": "main", "table": "a", "action": "both", "days": 2}, 200)["access_token"].(string)
	open := func(local bool) *client.Client {
		c, err := client.Open(ctx, o)
		check(err)
		if local {
			c.UseDiagnosticHandler(h)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	if mode == "shared" {
		paired(t, db, s, func() *client.Client { return open(false) })
		return
	}
	var wg, ready sync.WaitGroup
	ready.Add(n)
	start := make(chan struct{})
	failures := make(chan error, n)
	for k := range n {
		tags := names(k)
		c := open(mode == "local")
		direct := make([]tsdb.Point, batchSize)
		rows := make([]client.Point, batchSize)
		fill := func(ix int, wire bool) {
			for j := 0; j < batchSize; j++ {
				i := ix*batchSize + j
				name, ts, v := tags[i%len(tags)], int64(i/len(tags))*1000000, value(k, i)
				if wire {
					rows[j] = client.Float(name, ts, v)
				} else {
					direct[j] = tsdb.Point{Tag: name, Timestamp: ts, Value: v}
				}
			}
		}
		fill(0, true)
		check(c.Write(ctx, tab, rows))
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready.Done()
			<-start
			remote := mode == "tls" || mode == "local" || mode == "pipeline" || mode == "serial"
			var w *client.Writer
			if mode == "pipeline" || mode == "serial" {
				var e error
				w, e = c.NewWriter(tab, client.WriterOptions{BatchRows: batchSize})
				if e != nil {
					failures <- e
					return
				}
			}
			for j := 1; j <= batches; j++ {
				fill(j, remote)
				var err error
				if w != nil {
					err = w.Append(ctx, rows)
				} else if remote {
					err = c.Write(ctx, tab, rows)
				} else {
					err = db.WriteFloatBatch("a", direct)
					if err == nil && mode == "durable" {
						err = s.commits.confirm(db, "a")
					}
				}
				if err != nil {
					failures <- err
					return
				}
			}
			if w != nil {
				if err := w.Close(ctx); err != nil {
					failures <- err
				} else if w.Confirmed() != batches*batchSize {
					failures <- fmt.Errorf("receipt gap")
				}
			}
		}()
	}
	ready.Wait()
	g := &s.commits
	rounds, wait, elapsed := g.rounds.Load(), g.waitNS.Load(), g.roundNS.Load()
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	begin := time.Now()
	close(start)
	wg.Wait()
	accepted := time.Since(begin)
	if mode == "end" {
		check(db.Sync())
	}
	duration := time.Since(begin)
	runtime.ReadMemStats(&b)
	close(failures)
	for err := range failures {
		check(err)
	}
	count := float64(n * batches)
	nr := g.rounds.Load() - rounds
	t.Logf("write writers=%d mode=%s batches=%.0f submit_ms=%.2f wall_ms=%.2f Mpts_s=%.4f rounds=%d wait_ms_per_req=%.4f sum_round_ms=%.2f alloc_B_per_req=%.0f", n, mode, count, accepted.Seconds()*1000, duration.Seconds()*1000, count*batchSize/duration.Seconds()/1e6, nr, float64(g.waitNS.Load()-wait)/1e6/count, float64(g.roundNS.Load()-elapsed)/1e6, float64(b.TotalAlloc-a.TotalAlloc)/count)
	// Validate the complete visible prefix, including the untimed first batch.
	const size = (batches + 1) * batchSize
	for k := range n {
		tags := names(k)
		for j, tag := range tags {
			i := j
			check(db.VisitRange(ctx, "a", tag, 0, math.MaxInt64, func(ts int64, bits uint64, _ string) error {
				if i >= size || ts != int64(i/len(tags))*1000000 || bits != math.Float64bits(value(k, i)) {
					return fmt.Errorf("mismatch %d %d", k, i)
				}
				i += len(tags)
				return nil
			}))
			if i != size+j {
				t.Fatal("gap", k, j, i)
			}
		}
	}
	if !read {
		return
	}
	local, remote := open(true), open(false)
	for _, op := range []string{"latest1", "latest32", "scan64"} {
		tags := names(1)[:32]
		if op == "latest1" {
			tags = tags[:1]
		}
		for _, mode := range []string{"direct", "local", "tls", "tls", "local", "direct"} {
			c := map[string]*client.Client{"local": local, "tls": remote}[mode]
			run := func() {
				if op == "scan64" {
					i := size - 64
					accept := func(ts int64, bits uint64, _ string) error {
						if ts != int64(i)*1000000 || bits != math.Float64bits(value(0, i)) {
							return fmt.Errorf("scan mismatch")
						}
						i++
						return nil
					}
					const lo = (size - 64) * 1000000
					const hi = size * 1000000
					if c == nil {
						check(db.VisitRange(ctx, "a", "line-00-00", lo, hi-1, accept))
					} else {
						check(c.Scan(ctx, tab, "line-00-00", lo, hi, func(ps []client.Point) error {
							for _, p := range ps {
								if e := accept(p.Time, p.Bits, ""); e != nil {
									return e
								}
							}
							return nil
						}))
					}
					if i != size {
						t.Fatal("incomplete scan")
					}
				} else {
					const last = (size/64 - 1) * 1000000
					if c == nil {
						for _, name := range tags {
							v, ok, e := db.QueryLatestFloat("a", name)
							check(e)
							if !ok || v.Tms != last {
								t.Fatal("bad latest")
							}
						}
					} else {
						got, e := c.Latest(ctx, tab, tags)
						check(e)
						for _, v := range got {
							if v.Status != "found" || v.Time.UnixNano() != last {
								t.Fatal("bad latest")
							}
						}
					}
				}
			}
			for range 10 {
				run()
			}
			runtime.ReadMemStats(&a)
			begin := time.Now()
			repeats := 1000
			if mode == "direct" {
				repeats = 20000
			}
			for range repeats {
				run()
			}
			d := time.Since(begin)
			runtime.ReadMemStats(&b)
			t.Logf("read op=%s mode=%s count=%d mean_us=%.3f alloc_B_per_req=%.0f", op, mode, repeats, d.Seconds()*1e6/float64(repeats), float64(b.TotalAlloc-a.TotalAlloc)/float64(repeats))
		}
	}
}

func TestShortGap(t *testing.T) { measureGap(t, 12, "tls", true) }

func TestSharedGap(t *testing.T) { measureGap(t, 12, "shared", false) }

// Direct and SDK callers enter the SAME tableSync rounds. Swap tag sets
// between phases. Each writer has one outstanding request, no retry.
func paired(t *testing.T, db *tsdb.Database, s *Server, open func() *client.Client) {
	ctx := context.Background()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	var clients [12]*client.Client
	var offsets [12]int
	for k := range clients {
		clients[k] = open()
		if _, err := clients[k].Latest(ctx, tab, []string{"warmup"}); err != nil {
			t.Fatal(err)
		}
	}
	for phase := range 2 {
		var gate, done sync.WaitGroup
		start := make(chan struct{})
		var until time.Time
		var errs [12]error
		var counts [12]int
		var total, wait [12]time.Duration
		for k := range clients {
			gate.Add(1)
			done.Add(1)
			go func() {
				defer done.Done()
				tags := names(k + 1)
				pts := make([]tsdb.Point, batchSize)
				rows := make([]client.Point, batchSize)
				direct := k%2 == phase
				gate.Done()
				<-start
				begin := time.Now()
				for time.Now().Before(until) {
					for j := range batchSize {
						i := offsets[k] + j
						tag, ts, v := tags[i%64], int64(i/64)*1000000, value(k, i)
						if direct {
							pts[j] = tsdb.Point{Tag: tag, Timestamp: ts, Value: v}
						} else {
							rows[j] = client.Float(tag, ts, v)
						}
					}
					if direct {
						if errs[k] = db.WriteFloatBatch("a", pts); errs[k] == nil {
							before := time.Now()
							errs[k] = s.commits.confirm(db, "a")
							wait[k] += time.Since(before)
						}
					} else {
						errs[k] = clients[k].Write(ctx, tab, rows)
					}
					if errs[k] != nil {
						return
					}
					offsets[k] += batchSize
					counts[k]++
				}
				total[k] = time.Since(begin)
			}()
		}
		gate.Wait()
		g := &s.commits
		requests, rounds, elapsed, waiting := g.requests.Load(), g.rounds.Load(), g.roundNS.Load(), g.waitNS.Load()
		begin := time.Now()
		until = begin.Add(5 * time.Second)
		close(start)
		done.Wait()
		wall := time.Since(begin)
		var count [2]int
		var latency [2]time.Duration
		var directWait time.Duration
		for k, e := range errs {
			if e != nil {
				t.Fatal(e)
			}
			i := (k + phase) % 2
			count[i] += counts[k]
			latency[i] += total[k]
			directWait += wait[k]
		}
		if int(g.requests.Load()-requests) != count[0]+count[1] {
			t.Fatal("confirmation count")
		}
		t.Logf("phase=%d elapsed_s=%.4f rounds=%d sum_round_ms=%.2f counts=%v direct=%d sdk=%d mean_ms=%.4f/%.4f approx_wait_ms=%.4f/%.4f", phase, wall.Seconds(), g.rounds.Load()-rounds, float64(g.roundNS.Load()-elapsed)/1e6, counts, count[0], count[1], latency[0].Seconds()*1e3/float64(count[0]), latency[1].Seconds()*1e3/float64(count[1]), directWait.Seconds()*1e3/float64(count[0]), (time.Duration(g.waitNS.Load()-waiting)-directWait).Seconds()*1e3/float64(count[1]))
	}
	for k, n := range offsets {
		for j, tag := range names(k + 1) {
			i := j
			err := db.VisitRange(ctx, "a", tag, 0, math.MaxInt64, func(ts int64, bits uint64, _ string) error {
				if i >= n || ts != int64(i/64)*1000000 || bits != math.Float64bits(value(k, i)) {
					return fmt.Errorf("paired mismatch %d %d", k, i)
				}
				i += 64
				return nil
			})
			if err != nil || i != n+j {
				t.Fatal("paired scan", i, n, j, err)
			}
		}
	}
}
