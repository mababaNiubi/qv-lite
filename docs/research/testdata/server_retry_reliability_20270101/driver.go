//go:build ignore

// Standalone A/B driver using only public SDK APIs present in both the pre-fix
// working-tree snapshot and the post-fix working tree.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/client"
)

var kernel32 = syscall.NewLazyDLL("kernel32.dll")
var getProcTimes = kernel32.NewProc("GetProcessTimes")

func procCPUSeconds() float64 {
	var a, b, k, u syscall.Filetime
	h, _ := syscall.GetCurrentProcess()
	getProcTimes.Call(uintptr(h), uintptr(unsafe.Pointer(&a)), uintptr(unsafe.Pointer(&b)), uintptr(unsafe.Pointer(&k)), uintptr(unsafe.Pointer(&u)))
	sec := func(t syscall.Filetime) float64 { return float64(uint64(t.HighDateTime)<<32|uint64(t.LowDateTime)) / 1e7 }
	return sec(k) + sec(u)
}

func writerTagList(k int) []string {
	if k == 0 {
		return []string{"live-long-00"}
	}
	a := make([]string, 64)
	for i := range a {
		a[i] = fmt.Sprintf("live-%02d-%02d", k, i)
	}
	return a
}

func valBits(k int, pos int64) uint64 {
	return math.Float64bits(float64((pos*137+int64(k)*701)%100003)/100.0 + float64(pos%17)*0.001)
}

func pointAt(k int, pos int64, tags []string) client.Point {
	idx := int(pos % int64(len(tags)))
	ts := (pos/int64(len(tags)))*1_000_000 + 1
	return client.Point{Kind: "float", Tag: tags[idx], Time: ts, Bits: valBits(k, pos)}
}

func sumU(a []uint64) uint64 {
	var s uint64
	for _, v := range a {
		s += v
	}
	return s
}
func sumI(a []int64) int64 {
	var s int64
	for _, v := range a {
		s += v
	}
	return s
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "DRIVER_FATAL:", err)
		os.Exit(2)
	}
}

type latencyHist struct{ b [64]atomic.Int64 }

func (h *latencyHist) add(d time.Duration) {
	ms := d.Milliseconds()
	var idx int
	switch {
	case ms < 50:
		idx = int(ms) / 2
	case ms < 500:
		idx = 25 + int(ms-50)/25
	case ms < 2000:
		idx = 43 + int(ms-500)/200
	default:
		idx = 51
	}
	h.b[idx].Add(1)
}
func (h *latencyHist) pct(p int64) int64 {
	var vals [64]int64
	var n int64
	for i := range vals {
		vals[i] = h.b[i].Load()
		n += vals[i]
	}
	if n == 0 {
		return 0
	}
	target := n*p/100 + 1
	var s int64
	for i, v := range vals {
		s += v
		if s >= target {
			if i < 25 {
				return int64(i*2 + 2)
			}
			if i < 43 {
				return 50 + int64((i-24)*25)
			}
			if i < 51 {
				return 500 + int64((i-42)*200)
			}
			return 2001
		}
	}
	return 2001
}

type queryStats struct {
	planned  atomic.Int64
	sent     atomic.Int64
	ok       atomic.Int64
	n429     atomic.Int64
	nTimeout atomic.Int64
	nOther   atomic.Int64
	okHist   latencyHist // ONLY successful requests, measured from planned due time
}

func main() {
	mode := os.Args[1]
	tb, err := os.ReadFile(os.Args[2])
	must(err)
	opt := client.Options{Profile: os.Getenv("QV_PROFILE"), Token: strings.TrimSpace(string(tb))}
	ctx := context.Background()

	if mode == "verify" {
		raw, e := os.ReadFile(os.Args[3])
		must(e)
		var st struct {
			DBs       []string `json:"dbs"`
			Tables    []string `json:"tables"`
			Confirmed []uint64 `json:"confirmed"`
			Submitted []int64  `json:"submitted"`
			Extra     int64    `json:"extra_allow"`
		}
		must(json.Unmarshal(raw, &st))
		c, e := client.Open(ctx, opt)
		must(e)
		defer c.Close()
		t0 := time.Now()
		var verified uint64
		for k := range st.Confirmed {
			dbName, tblName := "plant", "temperature"
			if len(st.DBs) > 0 {
				dbName, tblName = st.DBs[k], st.Tables[k]
			}
			tags := writerTagList(k)
			L := int64(len(tags))
			tbl := client.Table{DB: dbName, Name: tblName, Kind: "float"}
			for idx := int64(0); idx < L; idx++ {
				cConf := st.Confirmed[k]
				var wantPrefix int64
				if cConf > uint64(idx) {
					wantPrefix = int64((cConf - uint64(idx) + uint64(L) - 1) / uint64(L))
				}
				maxRow := (st.Submitted[k] + st.Extra + L - 1) / L
				hi := maxRow*1_000_000 + 2
				gotPrefix := int64(0)
				rowsTotal := 0
				err := c.Scan(ctx, tbl, tags[idx], 0, hi, func(rows []client.Point) error {
					tolerateTail := os.Getenv("QV_TOLERATE_UNCONFIRMED_TAIL") == "1"
					for _, r := range rows {
						j := int64(rowsTotal)
						if j < wantPrefix || !tolerateTail {
							wantTS := j*1_000_000 + 1
							pos := j*L + idx
							if r.Time != wantTS || r.Bits != valBits(k, pos) {
								return fmt.Errorf("mismatch k=%d tag=%d row=%d got(%d,%x) want(%d,%x)", k, idx, rowsTotal, r.Time, r.Bits, wantTS, valBits(k, pos))
							}
							if j < wantPrefix {
								gotPrefix++
							}
						} else {
							// Unconfirmed tail after server kill: verify the row is a genuine
							// exact bit-pattern point generated for this tag, never corrupted.
							if r.Time < 1 || (r.Time-1)%1_000_000 != 0 {
								return fmt.Errorf("unexpected unconfirmed timestamp k=%d tag=%d ts=%d", k, idx, r.Time)
							}
							pos := ((r.Time - 1) / 1_000_000)*L + idx
							if r.Bits != valBits(k, pos) {
								return fmt.Errorf("corrupted unconfirmed value k=%d tag=%d ts=%d bits=%x", k, idx, r.Time, r.Bits)
							}
						}
						rowsTotal++
					}
					return nil
				})
				var remote *client.Error
				if err != nil && errors.As(err, &remote) && remote.Status == 404 && wantPrefix == 0 {
					err = nil
					gotPrefix = 0
				}
				if err != nil {
					must(fmt.Errorf("verify scan error k=%d tag=%s idx=%d wantPrefix=%d err=%w", k, tags[idx], idx, wantPrefix, err))
				}
				if gotPrefix != wantPrefix {
					must(fmt.Errorf("confirmed prefix missing k=%d tagIdx=%d got=%d want=%d", k, idx, gotPrefix, wantPrefix))
				}
				verified += uint64(gotPrefix)
			}
		}
		b, _ := json.Marshal(map[string]any{"verified": verified, "confirm_sum": sumU(st.Confirmed), "verify_s": time.Since(t0).Seconds()})
		fmt.Println(string(b))
		return
	}

	seconds, _ := strconv.Atoi(os.Args[3])
	readRate, _ := strconv.Atoi(os.Args[4])
	nWriters, batchRows := 12, 1024
	cleanClose := false
	supplyS := float64(seconds)
	switch mode {
	case "writer":
	case "qburst":
		nWriters = 4
	case "sync":
	case "multi":
		cleanClose = true
		nWriters, batchRows = 16, 512
		supplyS = 45
	case "singlec":
		nWriters = 12
	case "lowload":
		nWriters, batchRows, cleanClose = 1, 1, true
		supplyS = 12
	case "throttle", "throttlekill":
		nWriters, batchRows = 4, 256
		if mode == "throttle" {
			cleanClose = true
			supplyS = 28
		} else {
			supplyS = 10
		}
	default:
		must(fmt.Errorf("unknown mode %s", mode))
	}

	// Warmup on separate warm-sep-* tags.
	warmCtx, warmCancel := context.WithTimeout(ctx, 15*time.Second)
	func() {
		defer warmCancel()
		c, e := client.Open(warmCtx, opt)
		if e != nil {
			return
		}
		defer c.Close()
		warmPts := make([]client.Point, 256)
		for i := range warmPts {
			warmPts[i] = client.Float(fmt.Sprintf("warm-sep-%d", i%32), int64(i+1), float64(i))
		}
		_ = c.Write(warmCtx, client.Table{DB: "plant", Name: "temperature", Kind: "float"}, warmPts)
	}()

	var sharedClient *client.Client
	if mode == "singlec" {
		sharedClient, err = client.Open(ctx, opt)
		must(err)
		defer sharedClient.Close()
	}

	writerDB, writerTbl := make([]string, nWriters), make([]string, nWriters)
	var writers []*client.Writer
	var syncClients []*client.Client
	offsets := make([]atomic.Int64, nWriters)
	for k := 0; k < nWriters; k++ {
		dbName, tblName := "plant", "temperature"
		if mode == "multi" {
			// 16 writers across 4 DBs (db0..db3), distinct tables per DB so tags never collide.
			dbName = fmt.Sprintf("db%d", k%4)
			tblName = fmt.Sprintf("t%d", (k/4)%3)
		}
		writerDB[k], writerTbl[k] = dbName, tblName
		if mode == "sync" {
			c, e := client.Open(ctx, opt)
			must(e)
			defer c.Close()
			syncClients = append(syncClients, c)
			continue
		}
		c := sharedClient
		if c == nil {
			c, err = client.Open(ctx, opt)
			must(err)
			defer c.Close()
		}
		w, e := c.NewWriter(client.Table{DB: dbName, Name: tblName, Kind: "float"}, client.WriterOptions{})
		must(e)
		writers = append(writers, w)
	}

	if mode == "lowload" {
		runLowLoad(ctx, writers[0], writerDB[0], writerTbl[0], supplyS, readRate)
		return
	}
	if mode == "qburst" {
		runQBurst(ctx, opt, writers, writerDB, writerTbl, offsets, supplyS, readRate)
		return
	}
	if mode == "throttle" || mode == "throttlekill" {
		runThrottle(ctx, opt, writers, writerDB, writerTbl, offsets, mode == "throttle")
		return
	}
	start := time.Now()
	writeEnd := start.Add(time.Duration(supplyS) * time.Second)

	var (
		latestQ, rangeQ queryStats
		appendHist      latencyHist
		unknownWrites   atomic.Int64
		failWrites      atomic.Int64
	)

	var readLoopWG sync.WaitGroup
	if readRate > 0 {
		qc, e := client.Open(ctx, opt)
		must(e)
		defer qc.Close()
		// Planned read count strictly rate * read window (up to writeEnd-2s).
		readWindowS := supplyS - 2
		perOp := int(readWindowS * float64(readRate) / 2)
		latestQ.planned.Store(int64(perOp))
		rangeQ.planned.Store(int64(perOp))
		// Spawn fixed workers for Latest and Range alternating by time slot.
		runReader := func(qs *queryStats, isLatest bool, offsetInCycle time.Duration, cycle time.Duration) {
			defer readLoopWG.Done()
			for k := 0; k < int(qs.planned.Load()); k++ {
				due := start.Add(time.Second + time.Duration(k)*cycle + offsetInCycle)
				if d := time.Until(due); d > 0 {
					time.Sleep(d)
				}
				sent := time.Now()
				qs.sent.Add(1)
				qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				var qerr error
				tbl := client.Table{DB: writerDB[0], Name: writerTbl[0], Kind: "float"}
				if isLatest {
					_, qerr = qc.Latest(qctx, tbl, []string{writerTagList(0)[0]})
				} else {
					// Recent 64 points range (bounded span avoids heavy unindexed full scan).
					_, qerr = qc.Query(qctx, tbl, client.Query{Tag: writerTagList(0)[0], Start: 0, End: 1 << 62, Op: "range", Paging: client.Paging{Size: 64}})
				}
				cancel()
				_ = sent
				if qerr != nil {
					if errors.Is(qctx.Err(), context.DeadlineExceeded) || errors.Is(qerr, context.DeadlineExceeded) {
						qs.nTimeout.Add(1)
					} else {
						var re *client.Error
						if errors.As(qerr, &re) && re.Status == 429 {
							qs.n429.Add(1)
						} else {
							qs.nOther.Add(1)
						}
					}
				} else {
					qs.ok.Add(1)
					qs.okHist.add(time.Since(due))
				}
			}
		}
		cycle := 2 * time.Second / time.Duration(max(1, readRate))
		readLoopWG.Add(2)
		go runReader(&latestQ, true, 0, cycle)
		go runReader(&rangeQ, false, cycle/2, cycle)
	}

	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for now := range t.C {
			if now.After(writeEnd) {
				return
			}
			var conf int64
			if mode != "sync" {
				for _, w := range writers {
					conf += int64(w.Confirmed())
				}
			}
			b, _ := json.Marshal(map[string]any{"type": "tick", "t": time.Since(start).Seconds(), "confirmed": conf})
			fmt.Println(string(b))
		}
	}()

	var wg sync.WaitGroup
	for k := 0; k < nWriters; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			tags := writerTagList(k)
			pos := int64(0)
			tbl := client.Table{DB: writerDB[k], Name: writerTbl[k], Kind: "float"}
			for time.Now().Before(writeEnd) {
				pts := make([]client.Point, batchRows)
				for i := range pts {
					pts[i] = pointAt(k, pos+int64(i), tags)
				}
				aStart := time.Now()
				if mode == "sync" {
					err := syncClients[k].Write(ctx, tbl, pts)
					appendHist.add(time.Since(aStart))
					if err != nil {
						if errors.Is(err, client.ErrUnknown) {
							unknownWrites.Add(1)
						}
						if time.Now().Before(writeEnd.Add(-2 * time.Second)) {
							failWrites.Add(1)
						}
						return
					}
					offsets[k].Add(int64(batchRows))
					pos += int64(batchRows)
				} else {
					wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
					err := writers[k].Append(wctx, pts)
					cancel()
					appendHist.add(time.Since(aStart))
					if err != nil {
						if errors.Is(err, client.ErrUnknown) {
							unknownWrites.Add(1)
						}
						if time.Now().Before(writeEnd.Add(-2 * time.Second)) {
							failWrites.Add(1)
						}
						return
					}
					pos += int64(batchRows)
					offsets[k].Add(int64(batchRows))
				}
			}
		}(k)
	}

	wg.Wait()
	feedEnd := time.Now()

	confirmed := make([]uint64, nWriters)
	subm := make([]int64, nWriters)
	var extra int64

	if cleanClose {
		// Drain writers in parallel and measure drain wall time.
		drainStart := time.Now()
		var cwg sync.WaitGroup
		for _, w := range writers {
			cwg.Add(1)
			go func(w *client.Writer) {
				defer cwg.Done()
				cctx, cancel := context.WithTimeout(ctx, 40*time.Second)
				defer cancel()
				if err := w.Close(cctx); err != nil {
					must(fmt.Errorf("clean close drain: %w", err))
				}
			}(w)
		}
		cwg.Wait()
		drainS := time.Since(drainStart).Seconds()
		readLoopWG.Wait()
		for k := 0; k < nWriters; k++ {
			confirmed[k] = writers[k].Confirmed()
			subm[k] = offsets[k].Load()
		}
		// Observe idle resource release for 38s after writeEnd (exceeds 30s idle timeout).
		idleUntil := start.Add(time.Duration(supplyS+38) * time.Second)
		idleObsS := 0.0
		if time.Now().Before(idleUntil) {
			time.Sleep(time.Until(idleUntil))
			idleObsS = time.Since(feedEnd).Seconds() - drainS
		}
		var msA runtime.MemStats
		runtime.ReadMemStats(&msA)
		e2eS := time.Since(start).Seconds()
		submittedSum := sumI(subm)
		b, _ := json.Marshal(map[string]any{
			"type": "final", "clean_close": true,
			"supply_s": supplyS, "drain_s": drainS, "idle_obs_s": idleObsS, "e2e_s": e2eS,
			"confirmed": sumU(confirmed), "submitted": submittedSum,
			"supply_pps": float64(submittedSum) / supplyS,
			"confirmed_supply_pps": float64(sumU(confirmed)) / supplyS,
			"confirmed_e2e_pps":    float64(sumU(confirmed)) / (supplyS + drainS),
			"latest_q": queryReport(&latestQ), "range_q": queryReport(&rangeQ),
			"fail_writes": failWrites.Load(), "unknown_writes": unknownWrites.Load(),
			"client_cpu_s": procCPUSeconds(), "client_total_alloc": msA.TotalAlloc, "client_num_gc": msA.NumGC,
			"extra_allow": 0,
		})
		fmt.Println(string(b))
		out := map[string]any{"dbs": writerDB, "tables": writerTbl, "confirmed": confirmed, "submitted": subm, "extra_allow": 0}
		if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
			raw, _ := json.Marshal(out)
			os.WriteFile(p, raw, 0600)
		}
		return
	}

	// Writer / sync kill modes: server is killed externally at writeEnd; the
	// writers exit on connection error or writeEnd and read goroutines exit at
	// their fixed schedule. Wait without leaking goroutines per loop.
	wg.Wait()
	readLoopWG.Wait()
	for k := 0; k < nWriters; k++ {
		subm[k] = offsets[k].Load()
		if mode != "sync" {
			confirmed[k] = writers[k].Confirmed()
		} else {
			confirmed[k] = uint64(offsets[k].Load())
		}
	}
	if mode == "sync" {
		extra = int64(batchRows)
	}
	var msA runtime.MemStats
	runtime.ReadMemStats(&msA)
	b, _ := json.Marshal(map[string]any{
		"type": "final", "clean_close": false,
		"supply_s": time.Since(start).Seconds(), "confirmed": sumU(confirmed), "submitted": sumI(subm),
		"supply_pps": float64(sumI(subm)) / time.Since(start).Seconds(),
		"latest_q": queryReport(&latestQ), "range_q": queryReport(&rangeQ),
		"fail_writes": failWrites.Load(), "unknown_writes": unknownWrites.Load(),
		"client_cpu_s": procCPUSeconds(), "client_total_alloc": msA.TotalAlloc, "client_num_gc": msA.NumGC,
		"extra_allow": extra,
	})
	fmt.Println(string(b))
	out := map[string]any{"confirmed": confirmed, "submitted": subm, "extra_allow": extra}
	if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
		raw, _ := json.Marshal(out)
		os.WriteFile(p, raw, 0600)
	}
}


// runLowLoad measures single-point persistence confirmation latency on a quiet
// lane (no batch backlog). Each iteration: Append 1 point + Flush with a fresh
// timer, measure latency from Append call to Flush return.
func runLowLoad(ctx context.Context, w *client.Writer, dbName, tblName string, seconds float64, _ int) {
	var hist latencyHist
	var maxMs atomic.Int64
	var okN, failN atomic.Int64
	end := time.Now().Add(time.Duration(seconds * float64(time.Second)))
	idx := 0
	for time.Now().Before(end) {
		idx++
		t0 := time.Now()
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := w.Append(wctx, []client.Point{pointAt(0, int64(idx-1), writerTagList(0))})
		if err == nil {
			err = w.Flush(wctx)
		}
		cancel()
		d := time.Since(t0)
		if err != nil {
			failN.Add(1)
		} else {
			okN.Add(1)
			hist.add(d)
			if ms := d.Milliseconds(); ms > maxMs.Load() {
				maxMs.Store(ms)
			}
		}
		// Sleep remainder of 200ms period.
		sleep := 200*time.Millisecond - time.Since(t0)
		if sleep > 0 {
			time.Sleep(sleep)
		}
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	cerr := w.Close(cctx)
	cancel()
	confirmed := w.Confirmed()
	b, _ := json.Marshal(map[string]any{
		"type": "final", "clean_close": true, "mode_detail": "lowload",
		"confirmed": confirmed, "submitted": confirmed,
		"supply_s": seconds, "confirmed_supply_pps": float64(confirmed) / seconds,
		"lowload_ok": okN.Load(), "lowload_fail": failN.Load(), "lowload_close_err": fmt.Sprint(cerr),
		"lowload_max_ms": maxMs.Load(),
		"lowload_p50_ms": hist.pct(50), "lowload_p95_ms": hist.pct(95), "lowload_p99_ms": hist.pct(99),
	})
	fmt.Println(string(b))
	out := map[string]any{"dbs": []string{dbName}, "tables": []string{tblName}, "confirmed": []uint64{confirmed}, "submitted": []int64{int64(confirmed)}, "extra_allow": 0}
	
	
	if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
		raw, _ := json.Marshal(out)
		os.WriteFile(p, raw, 0600)
	}
	_ = dbName
}

// runQBurst runs fixed-rate, bounded-concurrency query load:
// workers concurrent in-flight max; at each scheduled tick if all slots busy
// (or previous request on that slot still outstanding), the arrival is counted
// as dropped_unsent (never silently excluded). Separately measures service
// latency (actual send -> completion) and total latency (planned due -> completion).
func runQBurst(ctx context.Context, opt client.Options, writers []*client.Writer, writerDB, writerTbl []string, offsets []atomic.Int64, seconds float64, _ int) {
	// 4 writers keep table warm while fixed-arrival queries run.
	writeEnd := time.Now().Add(time.Duration(seconds) * time.Second)
	var wwg sync.WaitGroup
	for k := 0; k < len(writers); k++ {
		wwg.Add(1)
		go func(k int) {
			defer wwg.Done()
			tags := writerTagList(k)
			pos := int64(0)
			for time.Now().Before(writeEnd) {
				pts := make([]client.Point, 1024)
				for i := range pts {
					pts[i] = pointAt(k, pos+int64(i), tags)
				}
				wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
				err := writers[k].Append(wctx, pts)
				cancel()
				if err != nil {
					return
				}
				pos += int64(len(pts))
				offsets[k].Add(int64(len(pts)))
			}
		}(k)
	}

	const workers = 8
	qcs := make([]*client.Client, workers)
	for i := 0; i < workers; i++ {
		c, e := client.Open(ctx, opt)
		must(e)
		defer c.Close()
		qcs[i] = c
	}
	type stats struct {
		planned, sent, ok, n429, nTimeout, nOther, overrun atomic.Int64
		svcHist, totHist                                   latencyHist
	}
	var latestS, rangeS stats
	// Fixed arrival schedule: 40 QPS total per op type (80 QPS combined), 12s window.
	readWindowS := seconds - 2
	ratePerKind := 40
	perWorker := int(readWindowS * float64(ratePerKind) / workers)
	start := time.Now()
	var qwg sync.WaitGroup
	runKind := func(st *stats, isLatest bool) {
		defer qwg.Done()
		st.planned.Store(int64(perWorker * workers))
		var sem = make(chan int, workers)
		for i := 0; i < workers; i++ {
			sem <- i
		}
		for k := 0; k < perWorker*workers; k++ {
			due := start.Add(time.Second + time.Duration(k)*time.Second/time.Duration(ratePerKind))
			d := time.Until(due)
			if d > 0 {
				time.Sleep(d)
			}
			// Non-blocking acquire of a worker slot: if none free, count overrun and skip.
			select {
			case w := <-sem:
				st.sent.Add(1)
				go func(w int, due time.Time) {
					defer func() { sem <- w }()
					actualSent := time.Now()
					qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
					tbl := client.Table{DB: writerDB[0], Name: writerTbl[0], Kind: "float"}
					var qerr error
					if isLatest {
						_, qerr = qcs[w].Latest(qctx, tbl, []string{writerTagList(0)[0]})
					} else {
						_, qerr = qcs[w].Query(qctx, tbl, client.Query{Tag: writerTagList(0)[0], Start: 0, End: 1 << 62, Op: "range", Paging: client.Paging{Size: 64}})
					}
					cancel()
					if qerr != nil {
						if errors.Is(qerr, context.DeadlineExceeded) {
							st.nTimeout.Add(1)
						} else {
							var re *client.Error
							if errors.As(qerr, &re) && re.Status == 429 {
								st.n429.Add(1)
							} else {
								st.nOther.Add(1)
							}
						}
					} else {
						st.ok.Add(1)
						st.svcHist.add(time.Since(actualSent))
						st.totHist.add(time.Since(due))
					}
				}(w, due)
			default:
				st.overrun.Add(1)
			}
		}
	}
	qwg.Add(2)
	go runKind(&latestS, true)
	go runKind(&rangeS, false)
	qwg.Wait()
	time.Sleep(500 * time.Millisecond)
	wwg.Wait()
	for _, w := range writers {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		w.Close(cctx)
		cancel()
	}
	confirmed := make([]uint64, len(writers))
	subm := make([]int64, len(writers))
	for k := 0; k < len(writers); k++ {
		confirmed[k] = writers[k].Confirmed()
		subm[k] = offsets[k].Load()
	}
	b, _ := json.Marshal(map[string]any{
		"type": "final", "clean_close": true, "mode_detail": "qburst",
		"confirmed": sumU(confirmed), "submitted": sumI(subm), "supply_s": seconds,
		"qburst_latest": map[string]any{
			"planned": latestS.planned.Load(), "sent": latestS.sent.Load(), "overrun": latestS.overrun.Load(),
			"ok": latestS.ok.Load(), "n429": latestS.n429.Load(), "timeout": latestS.nTimeout.Load(), "other": latestS.nOther.Load(),
			"svc_p50_ms": latestS.svcHist.pct(50), "svc_p95_ms": latestS.svcHist.pct(95), "svc_p99_ms": latestS.svcHist.pct(99),
			"tot_p50_ms": latestS.totHist.pct(50), "tot_p95_ms": latestS.totHist.pct(95), "tot_p99_ms": latestS.totHist.pct(99),
		},
		"qburst_range": map[string]any{
			"planned": rangeS.planned.Load(), "sent": rangeS.sent.Load(), "overrun": rangeS.overrun.Load(),
			"ok": rangeS.ok.Load(), "n429": rangeS.n429.Load(), "timeout": rangeS.nTimeout.Load(), "other": rangeS.nOther.Load(),
			"svc_p50_ms": rangeS.svcHist.pct(50), "svc_p95_ms": rangeS.svcHist.pct(95), "svc_p99_ms": rangeS.svcHist.pct(99),
			"tot_p50_ms": rangeS.totHist.pct(50), "tot_p95_ms": rangeS.totHist.pct(95), "tot_p99_ms": rangeS.totHist.pct(99),
		},
	})
	fmt.Println(string(b))
	out := map[string]any{"dbs": writerDB[:len(writers)], "tables": writerTbl[:len(writers)], "confirmed": confirmed, "submitted": subm, "extra_allow": 0}
	// Keep only 4 DB/table entries; writerDB has nWriters (4) entries already since nWriters default 12 -> slice!
	if len(out["dbs"].([]string)) > 4 {
	}
	if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
		raw, _ := json.Marshal(out)
		os.WriteFile(p, raw, 0600)
	}
}

// runThrottle exercises sustained 429 QUOTA refusals (external squeeze workers
// occupy table write quota 1s..11s) followed by full recovery 11s..28s.
// Squeeze writes go ONLY to dedicated tags squeeze-* (ts=1, constant value),
// never touching live-* verified series.
func runThrottle(ctx context.Context, opt client.Options, writers []*client.Writer, writerDB, writerTbl []string, offsets []atomic.Int64, cleanDrain bool) {
	const squeezeDurS = 10.0
	const supplyTotalS = 28.0
	squeezeEnd := time.Now().Add(time.Duration(squeezeDurS * float64(time.Second)))
	stopSqueeze := make(chan struct{})
	var sqWG sync.WaitGroup
	var sqOK atomic.Int64
	// External quota holders saturate per-table write quota (acquireBatch tickets)
	// via streaming Writers on the SAME table with large 4096-row batches.
	for sIdx := 0; sIdx < 8; sIdx++ {
		sqWG.Add(1)
		go func(sIdx int) {
			defer sqWG.Done()
			c, e := client.Open(ctx, opt)
			if e != nil {
				return
			}
			defer c.Close()
			w, e := c.NewWriter(client.Table{DB: "plant", Name: "temperature", Kind: "float"}, client.WriterOptions{BatchRows: 4096, FlushInterval: time.Millisecond})
			if e != nil {
				return
			}
			tag := fmt.Sprintf("squeeze-%02d", sIdx)
			pts := make([]client.Point, 4096)
			for i := range pts {
				pts[i] = client.Float(tag, int64(i+1), float64(i))
			}
			defer w.Close(context.Background())
			for {
				select {
				case <-stopSqueeze:
					return
				default:
				}
				wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				err := w.Append(wctx, pts)
				cancel()
				if err != nil {
					return
				}
				sqOK.Add(1)
				time.Sleep(2 * time.Millisecond)
			}
		}(sIdx)
	}
	supplyEnd := time.Now().Add(time.Duration(supplyTotalS * float64(time.Second)))
	throttlePhaseEnd := squeezeEnd
	var wg sync.WaitGroup
	for k := 0; k < len(writers); k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			tags := writerTagList(k)
			pos := int64(0)
			for time.Now().Before(supplyEnd) {
				pts := make([]client.Point, 256)
				for i := range pts {
					pts[i] = pointAt(k, pos+int64(i), tags)
				}
				wctx, cancel := context.WithTimeout(ctx, 4*time.Second)
				err := writers[k].Append(wctx, pts)
				cancel()
				if err != nil {
					return
				}
				pos += int64(len(pts))
				offsets[k].Add(int64(len(pts)))
			}
		}(k)
	}
	// Snapshot confirmed at end of squeeze phase vs end of supply.
	samples := []map[string]any{}
	snapDone := make(chan struct{})
	go func() {
		defer close(snapDone)
		for time.Now().Before(supplyEnd) {
			time.Sleep(2 * time.Second)
			var c uint64
			for _, w := range writers {
				c += w.Confirmed()
			}
			samples = append(samples, map[string]any{"t": time.Since(squeezeEnd.Add(-time.Duration(squeezeDurS * float64(time.Second)))).Seconds(), "confirmed": c})
		}
	}()

	// For throttlekill, exit write loop EARLY during throttle phase (at 8s) so
	// server is killed WHILE retries are actively ongoing.
	if !cleanDrain {
		// Close squeeze holders at 8s so in-flight server state settles slightly, then external killer kills at 9s.
		go func() {
			time.Sleep(7 * time.Second)
			close(stopSqueeze)
		}()
		wg.Wait()
		<-snapDone
		// Do NOT close writers; report Confirmed() prefixes observed before server kill.
		confirmed := make([]uint64, len(writers))
		subm := make([]int64, len(writers))
		for k := 0; k < len(writers); k++ {
			confirmed[k] = writers[k].Confirmed()
			subm[k] = offsets[k].Load()
		}
		b, _ := json.Marshal(map[string]any{
			"type": "final", "clean_close": false, "mode_detail": "throttlekill",
			"confirmed": sumU(confirmed), "submitted": sumI(subm), "supply_s": time.Since(supplyEnd.Add(-time.Duration(supplyTotalS * float64(time.Second)))).Seconds(),
		})
		fmt.Println(string(b))
		out := map[string]any{"dbs": writerDB[:len(writers)], "tables": writerTbl[:len(writers)], "confirmed": confirmed, "submitted": subm, "extra_allow": sumI(subm) / int64(len(writers))}
		if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
			raw, _ := json.Marshal(out)
			os.WriteFile(p, raw, 0600)
		}
		return
	}

	// Close squeeze holders at throttlePhaseEnd (10s into supply) so the
	// remaining 18s measures genuine post-refusal recovery throughput.
	go func() {
		time.Sleep(time.Duration(squeezeDurS * float64(time.Second)))
		close(stopSqueeze)
	}()
	<-snapDone
	sqWG.Wait()
	_ = throttlePhaseEnd
	wg.Wait()
	feedEnd := time.Now()
	drainStart := time.Now()
	var cwg sync.WaitGroup
	for _, w := range writers {
		cwg.Add(1)
		go func(w *client.Writer) {
			defer cwg.Done()
			cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			_ = w.Close(cctx)
		}(w)
	}
	cwg.Wait()
	drainS := time.Since(drainStart).Seconds()
	confirmed := make([]uint64, len(writers))
	subm := make([]int64, len(writers))
	for k := 0; k < len(writers); k++ {
		confirmed[k] = writers[k].Confirmed()
		subm[k] = offsets[k].Load()
	}
	// Idle 35s to allow stream release before restart verification.
	idleUntil := feedEnd.Add(35 * time.Second)
	if time.Now().Before(idleUntil) {
		time.Sleep(time.Until(idleUntil))
	}
	b, _ := json.Marshal(map[string]any{
		"type": "final", "clean_close": true, "mode_detail": "throttle",
		"supply_s": supplyTotalS, "drain_s": drainS, "idle_obs_s": time.Since(feedEnd).Seconds() - drainS,
		"e2e_s": time.Since(feedEnd.Add(-time.Duration(supplyTotalS * float64(time.Second)))).Seconds() + drainS,
		"confirmed": sumU(confirmed), "submitted": sumI(subm),
		"supply_pps": float64(sumI(subm)) / supplyTotalS,
		"confirmed_supply_pps": float64(sumU(confirmed)) / supplyTotalS,
		"confirmed_e2e_pps": float64(sumU(confirmed)) / (supplyTotalS + drainS),
		"throttle_samples": samples, "recovery_pps": recoveryRate(samples),
		"sq_ok": sqOK.Load(),
	})
	fmt.Println(string(b))
	out := map[string]any{"dbs": writerDB[:len(writers)], "tables": writerTbl[:len(writers)], "confirmed": confirmed, "submitted": subm, "extra_allow": 0}
	if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
		raw, _ := json.Marshal(out)
		os.WriteFile(p, raw, 0600)
	}
}


func recoveryRate(samples []map[string]any) float64 {
	// samples are appended at t=2,4,...,28 relative to supply start.
	// Use confirmed delta between t=12 (index 5) and end (index 13) over 16s window (includes 2s drain margin).
	if len(samples) < 14 {
		return 0
	}
	c12 := toF(samples[5]["confirmed"])
	cLast := toF(samples[len(samples)-1]["confirmed"])
	dt := float64(len(samples)-1-5) * 2.0
	if dt <= 0 {
		return 0
	}
	return (cLast - c12) / dt
}

func toF(v any) float64 {
	switch x := v.(type) {
	case uint64:
		return float64(x)
	case float64:
		return x
	case int:
		return float64(x)
	}
	return 0
}

func queryReport(q *queryStats) map[string]any {
	return map[string]any{
		"planned": q.planned.Load(), "sent": q.sent.Load(), "ok": q.ok.Load(),
		"n429": q.n429.Load(), "timeout": q.nTimeout.Load(), "other": q.nOther.Load(),
		"p50_ms": q.okHist.pct(50), "p95_ms": q.okHist.pct(95), "p99_ms": q.okHist.pct(99),
	}
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
