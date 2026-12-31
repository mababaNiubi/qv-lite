package server

// Shared A/B benchmark overlay. Runs unchanged on the pre-change snapshot and
// on the new source tree using only public SDK APIs plus existing test fixtures.

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

var archSysTimes = syscall.NewLazyDLL("kernel32.dll").NewProc("GetSystemTimes")

func archClock() (proc, busy float64) {
	var a, b, pk, pu syscall.Filetime
	sec := func(t syscall.Filetime) float64 {
		return float64(uint64(t.HighDateTime)<<32|uint64(t.LowDateTime)) / 1e7
	}
	h, _ := syscall.GetCurrentProcess()
	syscall.GetProcessTimes(h, &a, &b, &pk, &pu)
	proc = sec(pk) + sec(pu)
	var i, sk, su syscall.Filetime
	archSysTimes.Call(uintptr(unsafe.Pointer(&i)), uintptr(unsafe.Pointer(&sk)), uintptr(unsafe.Pointer(&su)))
	busy = sec(sk) + sec(su) - sec(i)
	return proc, busy
}

type archCounts struct {
	postReqs   atomic.Int64
	streamReqs atomic.Int64
	batchesOK  atomic.Int64
}

func (c *archCounts) wrap(h http.Handler, blockStream bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/batches":
			c.postReqs.Add(1)
		case "/api/v2/stream":
			if blockStream {
				w.Header().Set("X-Request-ID", "nostream")
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(404)
				w.Write([]byte(`{"code":"NOT_FOUND","outcome":"rejected","request_id":"nostream"}`))
				return
			}
			c.streamReqs.Add(1)
		}
		h.ServeHTTP(w, r)
	})
}

func archValue(k, i int) float64 {
	// Deterministic pseudo-smooth meter-like values with fraction bits.
	x := uint64((k*1315423911 + i*2654435761) ^ (i >> 3))
	return float64(x%1000000)/1000.0 + float64(i%37)*0.013
}

func TestArchBench(t *testing.T) {
	const writers = 12
	ctx := context.Background()
	f := fixtureFor(t)
	s := f.s
	s.Configure(Limits{IdleSeconds: 600})
	db, err := s.store.Database("main")
	if err != nil {
		t.Fatal(err)
	}
	f.req(true, f.admin, "POST users", response{"username": "benchdev", "kind": "service"}, 200)
	f.manage("POST grants", response{"username": "benchdev", "db": "main", "table": "a", "action": "both"}, 200)
	tok := f.manage("POST keys", response{"username": "benchdev", "name": "k", "db": "main", "table": "a", "action": "both", "days": 2}, 200)["access_token"].(string)

	// names per writer (writer 0 long single line, others 64 lines like capacity study).
	writerTags := make([][]string, writers)
	for k := 0; k < writers; k++ {
		if k == 0 {
			writerTags[k] = []string{"bench-long-series"}
		} else {
			tags := make([]string, 64)
			for i := range tags {
				tags[i] = fmt.Sprintf("writer-%02d-tag-%02d", k, i)
			}
			writerTags[k] = tags
		}
	}

	setup := func(blockStream, local bool, clientCount int) (*archCounts, []*client.Client, func()) {
		counts := &archCounts{}
		h := counts.wrap(s.Handler(false), blockStream)
		srv := httptest.NewUnstartedServer(h)
		srv.EnableHTTP2 = true
		srv.StartTLS()
		cleanup := func() { srv.Close() }
		var o client.Options
		if local {
			// Dummy cert for Open; immediately replaced by local transport.
			o = sdkOptions(t, h)
			o.Token = tok
			cleanup = func() {}
		} else {
			p := localapi.Profile{DB: "main", Table: "a", Kind: "float", Port: uint16(srv.Listener.Addr().(*net.TCPAddr).Port), AdminPort: 1, KeyID: localapi.NewKeyID(), Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))}
			_ = x509.NewCertPool()
			raw, _ := json.Marshal(p)
			prof := filepath.Join(t.TempDir(), "c.json")
			os.WriteFile(prof, raw, 0600)
			o = client.Options{Profile: prof, Token: tok}
		}
		cs := make([]*client.Client, clientCount)
		for i := range cs {
			c, err := client.Open(ctx, o)
			if err != nil {
				t.Fatal(err)
			}
			if local {
				c.UseLocalHandler(h)
			}
			cs[i] = c
		}
		return counts, cs, cleanup
	}

	report := func(label string, n int, pts, reqs int64, rounds uint64, elapsed time.Duration, cpu, alloc, gc uint64, otherCores float64, extra string) {
		t.Logf("ARCH label=%s n=%d pts=%d wall_ms=%.3f pps=%.0f pps_10k=%.2f reqs=%d rounds=%d pts_per_round=%.1f cpu_ns_per_pt=%.1f alloc_b_per_pt=%.1f gc=%d other_cores=%.2f %s",
			label, n, pts, float64(elapsed.Nanoseconds())/1e6, float64(pts)/elapsed.Seconds(), float64(pts)/elapsed.Seconds()/1e4,
			reqs, rounds, func() float64 {
				if rounds == 0 {
					return 0
				}
				return float64(pts) / float64(rounds)
			}(),
			float64(cpu)*1e9/float64(pts), float64(alloc)/float64(pts), gc, otherCores, extra)
	}

	// 1) Three-tier boundary with fixed batch n, 12 writers synchronous calls.
	bound := func(n int, kind string) {
		local := kind == "local"
		counts, cs, cleanup := setup(true, local, writers)
		perWriter := 1920 * 1024 // ~2.36M points per writer -> ~28M points per run
		g := &s.commits
		raw := make([][]tsdb.Point, writers)
		sdk := make([][]client.Point, writers)
		for k := 0; k < writers; k++ {
			raw[k] = make([]tsdb.Point, n)
			sdk[k] = make([]client.Point, n)
			tags := writerTags[k]
			for i := 0; i < n; i++ {
				tag := tags[i%len(tags)]
				ts := int64(k)*10_000_000_000_000 + int64(i/len(tags))*1000
				v := archValue(k, i)
				raw[k][i] = tsdb.Point{Tag: tag, Timestamp: ts, Value: v}
				sdk[k][i] = client.Float(tag, ts, v)
			}
		}
		table := client.Table{DB: "main", Name: "a", Kind: "float"}
		var wg sync.WaitGroup
		wg.Add(writers)
		gate := make(chan struct{})
		r0, _, _, _ := g.rounds.Load(), 0, 0, 0
		var msA, msB runtime.MemStats
		runtime.ReadMemStats(&msA)
		c0, b0 := archClock()
		var retries atomic.Int64
		start := time.Now()
		close(gate)
		for k := 0; k < writers; k++ {
			go func(k int) {
				defer wg.Done()
				tags := writerTags[k]
				var nextTS int64 = int64(k) * 100_000_000_000
				for off := 0; off < perWriter; off += n {
					idx := off % 4096
					if idx+n > 4096 {
						idx = 0
					}
					if kind != "direct" {
						for i := 0; i < n; i++ {
							ts := nextTS + int64(i/len(tags))*1000
							sdk[k][idx+i].Time = ts
						}
						nextTS += int64(n/len(tags)+1) * 1000
					}
					if kind == "direct" {
						for i := range raw[k][idx : idx+n] {
							raw[k][idx+i].Timestamp = nextTS + int64(i/len(tags))*1000
						}
						nextTS += int64(n/len(tags)+1) * 1000
						if err := db.WriteFloatBatch("a", raw[k][idx:idx+n]); err != nil {
							t.Error(err)
							return
						}
						if err := g.confirm(db, "a"); err != nil {
							t.Error(err)
							return
						}
					} else {
						okDone := false
						for tries := 0; tries < 40; tries++ {
							err := cs[k].Write(ctx, table, sdk[k][idx:idx+n])
							var re *client.Error
							if err == nil || errors.Is(err, client.ErrUnknown) || !errors.As(err, &re) || re.Status != 429 {
								if err != nil {
									t.Errorf("%s write: %v", kind, err)
								} else {
									okDone = true
								}
								break
							}
							retries.Add(1)
							time.Sleep(time.Duration(1+tries) * time.Millisecond)
						}
						if !okDone {
							t.Errorf("%s exhausted retries", kind)
							return
						}
					}
				}
			}(k)
		}
		wg.Wait()
		el := time.Since(start)
		c1, b1 := archClock()
		runtime.ReadMemStats(&msB)
		rounds := g.rounds.Load() - r0
		pts := int64(writers * perWriter)
		for _, c := range cs {
			c.Close()
		}
		cleanup()
		report("bound_"+kind, n, pts, counts.postReqs.Load(), rounds, el, uint64(c1-c0), msB.TotalAlloc-msA.TotalAlloc, uint64(msB.NumGC-msA.NumGC), (b1-b0-(c1-c0))/el.Seconds(), fmt.Sprintf("retries=%d", retries.Load()))
	}

	// 2) Writer full-load through Stream (blockStream=false) or POST-only (blockStream=true).
	fullW := func(n int, blockStream bool, sharedClient bool) {
		cc := writers
		if sharedClient {
			cc = 1
		}
		counts, cs, cleanup := setup(blockStream, false, cc)
		label := "writer_stream"
		if blockStream {
			label = "writer_post"
		}
		if sharedClient {
			label += "_1c"
		} else {
			label += "_12c"
		}
		ws := make([]*client.Writer, writers)
		bufs := make([][]client.Point, writers)
		for k := 0; k < writers; k++ {
			w, err := cs[k%len(cs)].NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 4096, FlushInterval: 10 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			ws[k] = w
			tags := writerTags[k]
			bufs[k] = make([]client.Point, n)
			for i := 0; i < n; i++ {
				bufs[k][i] = client.Float(tags[i%len(tags)], int64(i/len(tags))*1000+1, archValue(k, i))
			}
		}
		perWriter := 786432 // ~786k per writer -> ~9.4M points per segment
		batches := perWriter / n
		var wg sync.WaitGroup
		wg.Add(writers)
		g := &s.commits
		r0 := g.rounds.Load()
		var msA, msB runtime.MemStats
		runtime.ReadMemStats(&msA)
		c0, b0 := archClock()
		start := time.Now()
		for k := 0; k < writers; k++ {
			go func(k int) {
				defer wg.Done()
				ctxW, cancel := context.WithTimeout(ctx, 120*time.Second)
				defer cancel()
				for b := 0; b < batches; b++ {
					for i := range bufs[k] {
						bufs[k][i].Time = int64(b*n+i) * 1000
					}
					if err := ws[k].Append(ctxW, bufs[k]); err != nil {
						t.Errorf("writer append: %v", err)
						return
					}
				}
				if err := ws[k].Close(ctxW); err != nil {
					t.Errorf("writer close: %v", err)
				}
			}(k)
		}
		wg.Wait()
		el := time.Since(start)
		c1, b1 := archClock()
		runtime.ReadMemStats(&msB)
		rounds := g.rounds.Load() - r0
		var confirmed uint64
		for _, w := range ws {
			confirmed += w.Confirmed()
		}
		for _, c := range cs {
			c.Close()
		}
		cleanup()
		reqs := counts.postReqs.Load() + counts.streamReqs.Load()
		report(label, n, int64(confirmed), reqs, rounds, el, uint64(c1-c0), msB.TotalAlloc-msA.TotalAlloc, uint64(msB.NumGC-msA.NumGC), (b1-b0-(c1-c0))/el.Seconds(),
			fmt.Sprintf("post_reqs=%d stream_conns=%d", counts.postReqs.Load(), counts.streamReqs.Load()))
	}

	// 3) Paced 12 sources, 6 Writers x 2 sources each, or 12 Writers x 1 source each.
	paced := func(writerCount int, blockStream bool) {
		counts, cs, cleanup := setup(blockStream, false, 1)
		ws := make([]*client.Writer, writerCount)
		for i := range ws {
			w, err := cs[i%len(cs)].NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{})
			if err != nil {
				t.Fatal(err)
			}
			ws[i] = w
		}
		// 12 sources each submit 1024 points every 30 ms -> 409,600 pts/s target.
		// 6000 inputs/source = 73,728,000 pts total, 180 s cap (scaled down to 2000 inputs = 24.58M pts, 60 s).
		const inputsPerSource = 1800
		const interval = 30 * time.Millisecond
		const perInput = 1024
		const sources = 12
		totalPlanned := int64(inputsPerSource * perInput * sources)
		_ = totalPlanned
		buf := make([]client.Point, perInput)
		for i := range buf {
			buf[i] = client.Float("p", 0, 1.25)
		}
		// Shared writer pool per writer: create dedicated buffers per writer.
		g := &s.commits
		r0 := g.rounds.Load()
		var msA, msB runtime.MemStats
		runtime.ReadMemStats(&msA)
		c0, b0 := archClock()
		start := time.Now()
		var appendLatSum atomic.Int64
		var oldestMax atomic.Int64

		var wg sync.WaitGroup
		// Each source runs on a ticker and appends into its assigned Writer.
		// Track oldest unconfirmed per source via confirmed sampling.
		for src := 0; src < sources; src++ {
			wg.Add(1)
			wi := src % writerCount
			go func(src, wi int) {
				defer wg.Done()
				tags := []string{fmt.Sprintf("paced-%02d-a", src)}
				if src%2 == 0 {
					tags = make([]string, 64)
					for i := range tags {
						tags[i] = fmt.Sprintf("paced-%02d-%02d", src, i)
					}
				}
				localBuf := make([]client.Point, perInput)
				for i := range localBuf {
					localBuf[i] = client.Float(tags[i%len(tags)], 0, archValue(src, i))
				}
				next := start
				for k := 0; k < inputsPerSource; k++ {
					next = next.Add(interval)
					if d := time.Until(next); d > 0 {
						time.Sleep(d)
					}
					base := int64(k*perInput) * 1_000_000
					for i := range localBuf {
						localBuf[i].Time = base + int64(i/len(tags))
					}
					wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
					err := ws[wi].Append(wctx, localBuf)
					cancel()
					if err != nil {
						t.Errorf("paced append writer=%d: %v", wi, err)
						return
					}
				}
			}(src, wi)
		}
		// Sample oldest unconfirmed age while feeding.
		sampleStop := make(chan struct{})
		var samplerDone sync.WaitGroup
		samplerDone.Add(1)
		go func() {
			defer samplerDone.Done()
			t := time.NewTicker(50 * time.Millisecond)
			defer t.Stop()
			lastConfirmed := make([]uint64, writerCount)
			lastChange := make([]time.Time, writerCount)
			now := time.Now()
			for i := range lastChange {
				lastChange[i] = now
			}
			for {
				select {
				case <-sampleStop:
					return
				case now = <-t.C:
					for i, w := range ws {
						c := w.Confirmed()
						if c != lastConfirmed[i] {
							lastConfirmed[i] = c
							lastChange[i] = now
						} else {
							age := now.Sub(lastChange[i])
							for {
								old := oldestMax.Load()
								if age.Nanoseconds() <= old || oldestMax.CompareAndSwap(old, age.Nanoseconds()) {
									break
								}
							}
						}
					}
				}
			}
		}()
		wg.Wait()
		feedDone := time.Now()
		for _, w := range ws {
			cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			if err := w.Close(cctx); err != nil {
				t.Errorf("paced close: %v", err)
			}
			cancel()
		}
		close(sampleStop)
		samplerDone.Wait()
		el := time.Since(start)
		c1, b1 := archClock()
		runtime.ReadMemStats(&msB)
		var confirmed uint64
		for _, w := range ws {
			confirmed += w.Confirmed()
		}
		rounds := g.rounds.Load() - r0
		label := fmt.Sprintf("paced_w%d_stream", writerCount)
		if blockStream {
			label = fmt.Sprintf("paced_w%d_post", writerCount)
		}
		feedS := feedDone.Sub(start).Seconds()
		report(label, perInput, int64(confirmed), counts.postReqs.Load()+counts.streamReqs.Load(), rounds, el, uint64(c1-c0), msB.TotalAlloc-msA.TotalAlloc, uint64(msB.NumGC-msA.NumGC), (b1-b0-(c1-c0))/el.Seconds(),
			fmt.Sprintf("feed_s=%.3f total_s=%.3f drain_ms=%.1f planned_pps_10k=%.2f post_reqs=%d stream_conns=%d oldest_unconf_age_max_ms=%.1f",
				feedS, el.Seconds(), float64(el.Nanoseconds()-int64(feedS*1e9))/1e6, float64(totalPlanned)/feedS/1e4,
				counts.postReqs.Load(), counts.streamReqs.Load(), float64(oldestMax.Load())/1e6))
		_ = appendLatSum
		for _, c := range cs {
			c.Close()
		}
		cleanup()
	}

	// 4) Hot reads microbenchmark (idle engine, warm clients).
	reads := func(blockStream bool) {
		_ = blockStream
		db, err := s.store.Database("main")
		if err != nil {
			t.Fatal(err)
		}
		// Ensure series exist.
		if err := db.WriteFloatBatch("a", []tsdb.Point{{Tag: "read-tag", Timestamp: 100000, Value: 42}}); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
		for k := 0; k < 32; k++ {
			db.WriteFloatBatch("a", []tsdb.Point{{Tag: fmt.Sprintf("rtag-%02d", k), Timestamp: 100000, Value: float64(k)}})
		}
		db.Sync()
		o := sdkOptions(t, s.Handler(false))
		o.Token = tok
		c, err := client.Open(ctx, o)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		tab := client.Table{DB: "main", Name: "a", Kind: "float"}
		tags32 := make([]string, 32)
		for i := range tags32 {
			tags32[i] = fmt.Sprintf("rtag-%02d", i)
		}
		measure := func(name string, calls int, fn func()) {
			fn() // warm
			var a, b runtime.MemStats
			runtime.ReadMemStats(&a)
			c0, _ := archClock()
			start := time.Now()
			for i := 0; i < calls; i++ {
				fn()
			}
			el := time.Since(start)
			c1, _ := archClock()
			runtime.ReadMemStats(&b)
			t.Logf("READ name=%s calls=%d us_mean=%.2f us_per_tag=%.3f cpu_ns_per_call=%.0f alloc_b_per_call=%.1f",
				name, calls, float64(el.Nanoseconds())/float64(calls)/1e3, float64(el.Nanoseconds())/float64(calls)/1e3/float64(len(tags32)), (c1-c0)*1e9/float64(calls), float64(b.TotalAlloc-a.TotalAlloc)/float64(calls))
		}
		measure("latest1", 1500, func() { c.Latest(ctx, tab, []string{"read-tag"}) })
		measure("latest32", 1000, func() { c.Latest(ctx, tab, tags32) })
		if m := reflect.ValueOf(c).MethodByName("LatestValues"); m.IsValid() {
			measure("latest_values32", 1000, func() { m.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(tab), reflect.ValueOf(tags32)}) })
		}
		if m := reflect.ValueOf(c).MethodByName("Range"); m.IsValid() {
			measure("range64", 1000, func() {
				m.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(tab), reflect.ValueOf([]string{"read-tag"}), reflect.ValueOf(int64(0)), reflect.ValueOf(int64(200000)), reflect.ValueOf(64)})
			})
		}
		if m := reflect.ValueOf(c).MethodByName("Windows"); m.IsValid() {
			measure("windows32", 600, func() {
				m.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(tab), reflect.ValueOf(tags32), reflect.ValueOf(int64(0)), reflect.ValueOf(int64(200000)), reflect.ValueOf(time.Second), reflect.ValueOf("avg"), reflect.ValueOf(16)})
			})
			// Compare against 32 separate JSON Query window calls on baseline/new.
			measure("json_windows32", 300, func() {
				for _, tag := range tags32 {
					c.Query(ctx, tab, client.Query{Tag: tag, Start: 0, End: 200000, Op: "window", Fn: "avg", Every: "1s", Paging: client.Paging{Size: 16}})
				}
			})
		}
	}

	order := os.Getenv("QV_ARCH_MODES")
	if order == "" {
		order = "full"
	}
	switch order {
	case "boundary":
		bound(4096, "direct")
		bound(4096, "local")
		bound(4096, "tls")
		bound(4096, "tls")
		bound(4096, "local")
		bound(4096, "direct")
	case "writer":
		fullW(4096, true, false)
		fullW(4096, false, false)
		fullW(4096, false, false)
		fullW(4096, true, false)
	case "writer1024":
		fullW(1024, true, false)
		fullW(1024, false, false)
		fullW(1024, false, false)
		fullW(1024, true, false)
	case "writer1c":
		fullW(4096, true, true)
		fullW(4096, false, true)
		fullW(4096, false, true)
		fullW(4096, true, true)
	case "paced6":
		for _, bs := range []bool{true, false} {
			paced(6, bs)
		}
	case "paced12":
		for _, bs := range []bool{true, false, false, true} {
			paced(12, bs)
		}
	case "reads":
		reads(false)
	}
}
