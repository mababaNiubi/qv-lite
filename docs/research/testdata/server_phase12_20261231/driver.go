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
					for _, r := range rows {
						j := int64(rowsTotal)
						wantTS := j*1_000_000 + 1
						pos := j*L + idx
						if r.Time != wantTS || r.Bits != valBits(k, pos) {
							return fmt.Errorf("mismatch k=%d tag=%d row=%d got(%d,%x) want(%d,%x)", k, idx, rowsTotal, r.Time, r.Bits, wantTS, valBits(k, pos))
						}
						if j < wantPrefix {
							gotPrefix++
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
	case "sync":
	case "multi":
		cleanClose = true
		nWriters, batchRows = 16, 512
		supplyS = 45
	case "singlec":
		// One Client, 12 Writers on the same table.
		nWriters = 12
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
