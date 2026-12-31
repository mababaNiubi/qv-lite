//go:build ignore

// Standalone end-to-end driver for independent qv-server processes.
// Uses only public client APIs shared by baseline and new trees.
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

func tagsFor(k int) []string {
	if k == 0 {
		return []string{"long-line-00"}
	}
	a := make([]string, 64)
	for i := range a {
		a[i] = fmt.Sprintf("line-%02d-%02d", k, i)
	}
	return a
}

func valBits(k int, pos int64) uint64 {
	return math.Float64bits(float64((pos*137+int64(k)*701)%100003) / 100.0)
}

func pointFor(k int, pos int64, tags []string) client.Point {
	idx := int(pos % int64(len(tags)))
	ts := (pos/int64(len(tags)))*1_000_000 + 1
	return client.Point{Kind: "float", Tag: tags[idx], Time: ts, Bits: valBits(k, pos)}
}

var (
	qOK       atomic.Int64
	qPlan     atomic.Int64
	qMiss     atomic.Int64
	qRej      atomic.Int64
	qUnknownW atomic.Int64
	qBuckets  [25]atomic.Int64
)

func recordQ(ms int64) {
	b := int(ms / 50)
	if b >= 20 {
		b = 20
	}
	qBuckets[b].Add(1)
}

func qHistSnap(pct float64) int64 {
	var tot int64
	var vals [25]int64
	for i := range vals {
		vals[i] = qBuckets[i].Load()
		tot += vals[i]
	}
	if tot == 0 {
		return 0
	}
		target := int64(float64(tot)*pct/100.0) + 1
	var seen int64
	for i, v := range vals {
		seen += v
		if seen >= target {
			if i == 20 {
				return 1000
			}
			return int64(i*50 + 50)
		}
	}
	return 1000
}

func sumU(a []uint64) uint64 {
	var s uint64
	for _, v := range a {
		s += v
	}
	return s
}

func must(e error) {
	if e != nil {
		fmt.Fprintln(os.Stderr, "FATAL:", e)
		os.Exit(2)
	}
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
		for k := 0; k < len(st.Confirmed); k++ {
			tags := tagsFor(k)
			L := int64(len(tags))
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
				err := c.Scan(ctx, table, tags[idx], 0, hi, func(rows []client.Point) error {
					for _, r := range rows {
						j := int64(rowsTotal)
						wantTS := j*1_000_000 + 1
						pos := j*L + idx
						if r.Time != wantTS || r.Bits != valBits(k, pos) {
							return fmt.Errorf("mismatch writer=%d tag=%d row=%d got(ts=%d,bits=%x) want(ts=%d,bits=%x)", k, idx, rowsTotal, r.Time, r.Bits, wantTS, valBits(k, pos))
						}
						if j < wantPrefix {
							gotPrefix++
						} else if pos >= st.Submitted[k]+st.Extra {
							return fmt.Errorf("phantom row beyond submitted writer=%d pos=%d submitted=%d", k, pos, st.Submitted[k])
						}
						rowsTotal++
					}
					return nil
				})
				must(err)
				if gotPrefix != wantPrefix {
					must(fmt.Errorf("confirmed prefix incomplete writer=%d tagIdx=%d got=%d want=%d", k, idx, gotPrefix, wantPrefix))
				}
				verified += uint64(gotPrefix)
			}
		}
		b, _ := json.Marshal(map[string]any{"verified": verified, "confirm_sum": sumU(st.Confirmed), "verify_ms": time.Since(t0).Milliseconds()})
		fmt.Println(string(b))
		return
	}

	n, _ := strconv.Atoi(os.Args[3])
	seconds, _ := strconv.Atoi(os.Args[4])
	rate, _ := strconv.Atoi(os.Args[5])

	var confirmedSum atomic.Int64
	var writers []*client.Writer
	var syncClients []*client.Client
	offsets := make([]atomic.Int64, n)
	submitted := make([]atomic.Int64, n)
	for k := 0; k < n; k++ {
		c, e := client.Open(ctx, opt)
		must(e)
		defer c.Close()
		if mode == "sync" {
			syncClients = append(syncClients, c)
		} else {
			w, e := c.NewWriter(table, client.WriterOptions{})
			must(e)
			writers = append(writers, w)
		}
	}

	stopMon := make(chan struct{})
	var monWG sync.WaitGroup
	start := time.Now()
	monWG.Add(1)
	go func() {
		defer monWG.Done()
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		prevConfirmed := int64(0)
		prevTime := start
		for {
			select {
			case <-stopMon:
				return
			case <-t.C:
				var s int64
				if mode != "sync" {
					for _, w := range writers {
						s += int64(w.Confirmed())
					}
					confirmedSum.Store(s)
				} else {
					s = confirmedSum.Load()
				}
				now := time.Now()
				if now.Sub(prevTime) >= 5*time.Second {
					cur := confirmedSum.Load()
					r10 := float64(cur-prevConfirmed) / now.Sub(prevTime).Seconds() / 1e4
					out := map[string]any{
						"type": "tick", "t": now.Sub(start).Seconds(),
						"confirmed": cur, "win_pps_10k": math.Round(r10*100) / 100,
						"q_ok": qOK.Load(), "q_planned": qPlan.Load(),
						"q_missed": qMiss.Load(), "q_rej": qRej.Load(),
						"q_p50_ms": qHistSnap(50), "q_p95_ms": qHistSnap(95), "q_p99_ms": qHistSnap(99),
					}
					b, _ := json.Marshal(out)
					fmt.Println(string(b))
					prevConfirmed = cur
					prevTime = now
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for k := 0; k < n; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			tags := tagsFor(k)
			pos := int64(0)
			deadline := start.Add(time.Duration(seconds) * time.Second)
			for time.Now().Before(deadline) {
				pts := make([]client.Point, 1024)
				for i := range pts {
					pts[i] = pointFor(k, pos+int64(i), tags)
				}
				if mode == "sync" {
					e := syncClients[k].Write(ctx, table, pts)
					if e != nil {
						if errors.Is(e, client.ErrUnknown) {
							qUnknownW.Add(1)
						}
						if time.Now().After(deadline.Add(-3 * time.Second)) {
							return // expected server kill window
						}
						return
					}
					confirmedSum.Add(int64(len(pts)))
					offsets[k].Add(int64(len(pts)))
					pos += int64(len(pts))
				} else {
					wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
					e := writers[k].Append(wctx, pts)
					cancel()
					if e != nil {
						if errors.Is(e, client.ErrUnknown) {
							qUnknownW.Add(1)
						}
						if time.Now().After(deadline.Add(-4 * time.Second)) {
							return // server killed while writing
						}
						return
					}
					pos += int64(len(pts))
					offsets[k].Add(int64(len(pts)))
				}
				submitted[k].Add(1024)
			}
		}(k)
	}

	if rate > 0 {
		qc, e := client.Open(ctx, opt)
		must(e)
		defer qc.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			qrpc := 0.0
			_ = qrpc
			deadlineQ := start.Add(time.Duration(seconds-2) * time.Second)
			for i := 0; ; i++ {
				if time.Now().After(deadlineQ) {
					return
				}
				due := start.Add(time.Second + time.Duration(i)*time.Second/time.Duration(rate))
				if d := time.Until(due); d > 0 {
					time.Sleep(d)
				}
				qPlan.Add(1)
				actual := time.Now()
				late := actual.Sub(due).Milliseconds()
				cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				var qerr error
				if i%2 == 0 {
					_, qerr = qc.Latest(cctx, table, []string{"long-line-00"})
				} else {
					_, qerr = qc.Query(cctx, table, client.Query{Tag: "long-line-00", Start: 0, End: 1 << 62, Op: "range", Paging: client.Paging{Size: 64}})
				}
				cancel()
				lat := time.Since(actual).Milliseconds() + late
				if qerr != nil {
					var re *client.Error
					if errors.As(qerr, &re) && re.Status == 429 {
						qRej.Add(1)
					} else {
						qMiss.Add(1)
					}
					continue
				}
				qOK.Add(1)
				recordQ(lat)
			}
		}()
	}

	wg.Wait()
	for _, w := range writers {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := w.Close(cctx)
		cancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "writer close error:", err)
		}
	}
	close(stopMon)
	monWG.Wait()

	confirmed := make([]uint64, n)
	subm := make([]int64, n)
	for k := 0; k < n; k++ {
		subm[k] = offsets[k].Load()
		if mode != "sync" {
			confirmed[k] = writers[k].Confirmed()
		} else {
			confirmed[k] = uint64(offsets[k].Load())
		}
	}
	b, _ := json.Marshal(map[string]any{
		"type": "final", "confirmed": sumU(confirmed), "submitted": sumI(subm),
		"q_planned": qPlan.Load(), "q_ok": qOK.Load(), "q_miss": qMiss.Load(), "q_rej": qRej.Load(), "q_unknown_w": qUnknownW.Load(),
	})
	fmt.Println(string(b))
	out := map[string]any{"confirmed": confirmed, "submitted": subm}
	if mode == "sync" {
		out["extra_allow"] = int64(1024)
	}
	if p := os.Getenv("QV_CONFIRMED_OUT"); p != "" {
		raw, _ := json.Marshal(out)
		os.WriteFile(p, raw, 0600)
	}
}

func sumI(a []int64) int64 {
	var s int64
	for _, v := range a {
		s += v
	}
	return s
}
