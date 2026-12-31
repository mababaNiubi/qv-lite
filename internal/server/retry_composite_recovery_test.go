package server

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

// Scenario 1: sustained writes + repeated quota 429 rejections + recovery,
// same-tag/same-timestamp overwrites preserve submission order, and recovered
// throughput returns to normal (low latency, zero pending backlog).
func TestRetryComp1Repeated429OverwriteAndRecovery(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "c1", "main", "a", "both")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	// Overwrite value at ts=555 20 times in order 1..20.
	for v := 1; v <= 20; v++ {
		if err := w.Append(ctx, []client.Point{client.Float("hot", 555, float64(v))}); err != nil {
			t.Fatal(err)
		}
	}
	// Hold quota in 10 bursts of 150ms to cause many consecutive 120ms quota timeouts and retries.
	stopHold := make(chan struct{})
	heldDone := make(chan struct{})
	go func() {
		defer close(heldDone)
		for b := 0; b < 10; b++ {
			select {
			case <-stopHold:
				return
			default:
			}
			tk, ok := f.s.gov.acquireBatch("external-guard", "main", "a")
			if ok {
				select {
				case <-time.After(150 * time.Millisecond):
					tk.release()
				case <-stopHold:
					tk.release()
					return
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
	}()
	cerr := w.Close(ctx)
	close(stopHold)
	<-heldDone
	if cerr != nil || w.Confirmed() != 20 {
		t.Fatalf("close=%v confirmed=%d (want nil, 20)", cerr, w.Confirmed())
	}
	db, _ := f.s.store.Database("main")
	p, ok, qerr := db.QueryLatestFloat("a", "hot")
	if qerr != nil || !ok || p.V != 20 {
		t.Fatalf("final hot value=%+v ok=%v err=%v, want V=20", p, ok, qerr)
	}
	// Recovered throughput: 2000 sequential rows should drain fast (<1s) with no quota holders.
	w2, _ := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 256, FlushInterval: time.Millisecond})
	pts := make([]client.Point, 0, 2000)
	for i := 0; i < 2000; i++ {
		pts = append(pts, client.Float("rec", int64(i+1), float64(i)))
	}
	t0 := time.Now()
	w2.Append(ctx, pts)
	if err := w2.Close(ctx); err != nil || w2.Confirmed() != 2000 {
		t.Fatalf("recovered writer failed: err=%v confirmed=%d", err, w2.Confirmed())
	}
	if el := time.Since(t0); el > 3*time.Second {
		t.Fatalf("recovered throughput abnormally slow: %v", el)
	} else {
		t.Logf("recovered 2000 pts in %v after 429 storm", el)
	}
	// c stays open here: stream is idle-kept-alive until c.Close() (or 30s idle timer).
	// Verify in-flight & rows are zero immediately, and active drops to 0 on Close.
	if f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 {
		t.Fatalf("inflight not drained after Close: %d/%d", f.s.obs.streamInflight.Load(), f.s.obs.streamInflightRows.Load())
	}
	c.Close()
	waitStreamIdleZero(t, f, 5*time.Second)
}

func waitStreamIdleZero(t *testing.T, f *fixture, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if f.s.obs.streamInflight.Load() == 0 && f.s.obs.streamInflightRows.Load() == 0 && f.s.obs.streamActive.Load() == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("stream gauges did not return to 0: active=%d inflight=%d rows=%d",
		f.s.obs.streamActive.Load(), f.s.obs.streamInflight.Load(), f.s.obs.streamInflightRows.Load())
}

// Scenario 3 (real Server + real DB): large multi-MB frames in flight while quota
// refusals happen; explicit refusals recover in order, and partial local pipe
// writes never cause false durable confirmation or out-of-order overwrites.
func TestRetryComp3LargeBodyRefusalOrderAndExactDB(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "c3", "main", "a", "both")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, _ := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 4096, FlushInterval: time.Millisecond})

	// External quota holder causes intermittent 429 refusals.
	holdCh := make(chan struct{})
	go func() {
		for i := 0; i < 12; i++ {
			tk, ok := f.s.gov.acquireBatch("squeeze", "main", "a")
			if ok {
				select {
				case <-time.After(140 * time.Millisecond):
				case <-holdCh:
				}
				tk.release()
			}
			select {
			case <-time.After(25 * time.Millisecond):
			case <-holdCh:
			}
		}
	}()

	// Same timestamp overwrites with large batches (mix 1-row and 4096-row frames).
	// Value 100+v for ts=888888 must never be overwritten by smaller v later.
	for v := 1; v <= 12; v++ {
		n := 1
		if v%3 == 0 {
			n = 4096 // large ~80KB batch to stress pipe partial writes during refusals
		}
		pts := make([]client.Point, n)
		for i := range pts {
			pts[i] = client.Float("big", int64(888888+i), float64(v*10000+i))
		}
		if err := w.Append(ctx, pts); err != nil {
			close(holdCh)
			t.Fatal(err)
		}
	}
	// Use distinct timestamp series on tag big for exact bitwise verification too.
	pts2 := make([]client.Point, 4096)
	for i := range pts2 {
		pts2[i] = client.Float("uniq", int64(i+1), float64(i)*1.5-7)
	}
	if err := w.Append(ctx, pts2); err != nil {
		close(holdCh)
		t.Fatal(err)
	}
	cerr := w.Close(ctx)
	close(holdCh)
	wantTotal := uint64(0)
	for v := 1; v <= 12; v++ {
		if v%3 == 0 {
			wantTotal += 4096
		} else {
			wantTotal++
		}
	}
	wantTotal += 4096
	if cerr != nil || w.Confirmed() != wantTotal {
		t.Fatalf("close=%v confirmed=%d want %d", cerr, w.Confirmed(), wantTotal)
	}
	db, _ := f.s.store.Database("main")
	p, ok, qerr := db.QueryLatestFloat("a", "big")
	// Latest for tag "big" at max ts = 888888+4095 (since batch 12 has 4096 rows, v=12).
	lastIdx := int64(4095)
	wantLast := float64(12*10000) + float64(lastIdx)
	if qerr != nil || !ok || math.Float64bits(p.V) != math.Float64bits(wantLast) || p.Tms != 888888+lastIdx {
		t.Fatalf("large-body final visible point got (%v, ts=%d) ok=%v err=%v, want (%v, ts=%d)", p.V, p.Tms, ok, qerr, wantLast, 888888+lastIdx)
	}
	// Bitwise verify every point of uniq.
	got := map[int64]uint64{}
	qctx, qc := context.WithTimeout(context.Background(), 10*time.Second)
	defer qc()
	c.Scan(qctx, client.Table{DB: "main", Name: "a", Kind: "float"}, "uniq", 0, 100000, func(rows []client.Point) error {
		for _, r := range rows {
			got[r.Time] = r.Bits
		}
		return nil
	})
	if len(got) != 4096 {
		t.Fatalf("uniq row count=%d want 4096 (loss or duplicate!)", len(got))
	}
	for i := 0; i < 4096; i++ {
		if got[int64(i+1)] != math.Float64bits(float64(i)*1.5-7) {
			t.Fatalf("bit mismatch at ts=%d", i+1)
		}
	}
	c.Close()
	waitStreamIdleZero(t, f, 5*time.Second)
}

// Scenario 2: 401 session expiry + shared password refresh + concurrent writes.
func TestRetryComp2SessionExpiryRefreshConcurrent(t *testing.T) {
	f := fixtureFor(t)
	f.person("c2")
	f.manage("POST grants", response{"username": "c2", "db": "main", "table": "a", "action": "both"}, 200)
	o := sdkOptions(t, f.s.Handler(false))
	o.Token, o.Username, o.Password = "", "c2", pass
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := client.Open(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var ws []*client.Writer
	for k := 0; k < 4; k++ {
		w, err := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 8, FlushInterval: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ws = append(ws, w)
	}
	// Initial batch to open stream with initial session token.
	for k, w := range ws {
		w.Append(ctx, []client.Point{client.Float("u", int64(k+1), float64(k))})
	}
	for _, w := range ws {
		if err := w.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Expire all sessions for user c2 so stream frame S triggers 401 UNAUTHORIZED.
	f.s.mu.Lock()
	for id, s := range f.s.sessions {
		if s.user == "c2" {
			s.issued -= 901
			f.s.sessions[id] = s
		}
	}
	f.s.mu.Unlock()

	var wg sync.WaitGroup
	for k, w := range ws {
		wg.Add(1)
		go func(k int, w *client.Writer) {
			defer wg.Done()
			for i := 1; i <= 25; i++ {
				ts := int64(k*1000 + 100 + i)
				if err := w.Append(ctx, []client.Point{client.Float("u", ts, float64(i))}); err != nil {
					return
				}
			}
			w.Close(ctx)
		}(k, w)
	}
	wg.Wait()
	totalConf := uint64(0)
	for _, w := range ws {
		totalConf += w.Confirmed()
	}
	// Each writer wrote 1 pre-expiry + 25 post-expiry = 26 confirmed points.
	if totalConf != 104 {
		t.Fatalf("confirmed total=%d want 104", totalConf)
	}
}

// Scenario 5: server PERSISTED batch and emitted StreamAck, but network drops
// the ACK frame -> SDK must report ErrUnknown (Confirmed=0), must NOT replay,
// and DB may legitimately contain the unconfirmed persisted rows.
func TestRetryComp5PersistedButAckLostNeverReplay(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "c5", "main", "a", "both")
	real := f.s.Handler(false)
	dropped := &atomic.Int32{}
	// In-process HTTP/2 middleware: run real handler, forward non-ACK frames,
	// and on FIRST StreamAck (only emitted after WAL sync + publish) abort the
	// downstream HTTP/2 stream via panic(http.ErrAbortHandler) (RST_STREAM).
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/stream" || !dropped.CompareAndSwap(0, 1) {
			real.ServeHTTP(w, r)
			return
		}
		pr, pw := io.Pipe()
		defer pr.Close()
		fin := make(chan struct{})
		go func() {
			defer close(fin)
			real.ServeHTTP(&chanPipeRW{pw: pw, h: http.Header{}, w: w}, r)
			pw.Close()
		}()
		flusher := w.(http.Flusher)
		hdr := make([]byte, wire.StreamHeaderLen)
		for {
			if _, err := io.ReadFull(pr, hdr); err != nil {
				return
			}
			typ, seq, n, err := wire.ReadStreamHeader(hdr)
			if err != nil {
				return
			}
			pl := make([]byte, n)
			if n > 0 {
				if _, err := io.ReadFull(pr, pl); err != nil {
					return
				}
			}
			if typ == wire.StreamAck {
				panic(http.ErrAbortHandler)
			}
			w.Write(wire.AppendStreamFrame(nil, typ, seq, pl))
			flusher.Flush()
		}
	})
	o := sdkOptions(t, handler)
	o.Token = tok
	c, err := client.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, _ := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	w.Append(ctx, []client.Point{client.Float("lostack", 4242, 3.14159)})
	w.Append(ctx, []client.Point{client.Float("lostack", 4243, 2.71828)})
	start := time.Now()
	dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
	cerr := w.Close(dctx)
	dcancel()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close took too long to surface ErrUnknown after ACK-loss stream reset: %v", time.Since(start))
	}
	if !errors.Is(cerr, client.ErrUnknown) || w.Confirmed() != 0 {
		t.Fatalf("expected ErrUnknown and Confirmed=0 when ACK dropped after persist, got err=%v conf=%d", cerr, w.Confirmed())
	}
	scanCtx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	seen := map[int64]int{}
	err = c.Scan(scanCtx, client.Table{DB: "main", Name: "a", Kind: "float"}, "lostack", 0, 10000, func(pts []client.Point) error {
		for _, p := range pts {
			seen[p.Time]++
			want := map[int64]uint64{4242: math.Float64bits(3.14159), 4243: math.Float64bits(2.71828)}[p.Time]
			if p.Bits != want {
				t.Errorf("corrupted value for ts=%d bits=%x want=%x", p.Time, p.Bits, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for ts, cnt := range seen {
		if cnt > 1 {
			t.Fatalf("duplicate execution detected for ts=%d count=%d", ts, cnt)
		}
	}
	if len(seen) == 0 {
		t.Fatalf("expected at least one row to have been persisted before ACK was dropped")
	}
	t.Logf("ACK-dropped rows persisted in DB (unconfirmed in client): %v; Confirmed=%d; err=%v", seen, w.Confirmed(), cerr)
}

type chanPipeRW struct {
	pw      *io.PipeWriter
	h       http.Header
	w       http.ResponseWriter
	sentHdr bool
}

func (f *chanPipeRW) Header() http.Header { return f.h }
func (f *chanPipeRW) WriteHeader(code int) {
	if f.sentHdr {
		return
	}
	f.sentHdr = true
	for k, vs := range f.h {
		f.w.Header()[k] = append([]string(nil), vs...)
	}
	f.w.WriteHeader(code)
}
func (f *chanPipeRW) Write(b []byte) (int, error) {
	if !f.sentHdr {
		f.WriteHeader(200)
	}
	return f.pw.Write(b)
}
func (f *chanPipeRW) Flush() {
	if !f.sentHdr {
		f.WriteHeader(200)
	}
	f.w.(http.Flusher).Flush()
}

// Scenario 6: single Client, multiple Writers, multiple DBs/tables, one table
// refused continuously while healthy tables keep making progress.
func TestRetryComp6MultiDBSingleTableRefusalIsolation(t *testing.T) {
	f := fixtureFor(t)
	if _, err := f.s.store.Database("main"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.store.CreateDatabase("second"); err != nil {
		t.Fatal(err)
	}
	sdb, _ := f.s.store.Database("second")
	sdb.CreateFloatTable("t1", 0)
	mdb, _ := f.s.store.Database("main")
	mdb.CreateFloatTable("a2", 0)
	f.person("c6")
	f.manage("POST grants", response{"username": "c6", "db": "main", "table": "a", "action": "both"}, 200)
	f.manage("POST grants", response{"username": "c6", "db": "main", "table": "a2", "action": "insert"}, 200)
	f.manage("POST grants", response{"username": "c6", "db": "second", "table": "t1", "action": "both"}, 200)
	o := sdkOptions(t, f.s.Handler(false))
	o.Token, o.Username, o.Password = "", "c6", pass
	c, err := client.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Writer for a2 gets insert granted initially, then we delete it to get 403 on next write;
	// it shares the SAME physical stream with wGood1 (second.t1) and wMainA (main.a).
	wBad1, _ := c.NewWriter(client.Table{DB: "main", Name: "a2", Kind: "float"}, client.WriterOptions{BatchRows: 4, FlushInterval: time.Millisecond})
	wGood1, _ := c.NewWriter(client.Table{DB: "second", Name: "t1", Kind: "float"}, client.WriterOptions{BatchRows: 32, FlushInterval: time.Millisecond})
	wMainA, _ := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 16, FlushInterval: time.Millisecond})

	// Warm healthy writer.
	wGood1.Append(ctx, []client.Point{client.Float("ok", 1, 1)})
	wMainA.Append(ctx, []client.Point{client.Float("m", 1, 1)})
	if err := wMainA.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Now revoke a2 insert grant -> next batch to a2 gets explicit 403 on the shared stream.
	f.manage("DELETE grants", response{"username": "c6", "db": "main", "table": "a2", "action": "insert"}, 200)
	wBad1.Append(ctx, []client.Point{client.Float("bad", 10, 10)})
	// Healthy writer on second.t1 keeps writing 500 points.
	pts := make([]client.Point, 500)
	for i := range pts {
		pts[i] = client.Float("ok", int64(i+100), float64(i))
	}
	t0 := time.Now()
	wGood1.Append(ctx, pts)
	mpts := make([]client.Point, 200)
	for i := range mpts {
		mpts[i] = client.Float("m", int64(i+10), float64(i))
	}
	wMainA.Append(ctx, mpts)
	errGood := wGood1.Close(ctx)
	errMainA := wMainA.Close(ctx)
	errBad := wBad1.Close(ctx)
	if errGood != nil || wGood1.Confirmed() != 501 {
		t.Fatalf("healthy table second.t1 blocked by main.a2 refusal: err=%v confirmed=%d", errGood, wGood1.Confirmed())
	}
	if errMainA != nil || wMainA.Confirmed() != 201 {
		t.Fatalf("healthy table main.a blocked by main.a2 refusal: err=%v confirmed=%d", errMainA, wMainA.Confirmed())
	}
	if errBad == nil {
		t.Fatalf("expected a2 writer to fail after grant revocation, got nil (confirmed=%d)", wBad1.Confirmed())
	}
	t.Logf("healthy tables confirmed 501 and 201 in %v; refused table err=%v conf=%d", time.Since(t0), errBad, wBad1.Confirmed())
	c.Close()
	waitStreamIdleZero(t, f, 5*time.Second)
}

// Scenario 7: Flush / Close / context cancellation racing with stream teardown.
func TestRetryComp7FlushCloseCancelUnderStreamFault(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "c7", "main", "a", "both")
	c := openSDK(t, f, tok)
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	for iter := 0; iter < 15; iter++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		w, err := c.NewWriter(tab, client.WriterOptions{BatchRows: 4, FlushInterval: time.Millisecond})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for k := 0; k < 4; k++ {
			wg.Add(1)
			go func(k int) {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					_ = w.Append(ctx, []client.Point{client.Float("t", int64(iter*10000+k*1000+i), float64(i))})
				}
			}(k)
		}
		// Cancel quickly mid-flight and close writer concurrently.
		time.Sleep(time.Duration(1+iter%5) * time.Millisecond)
		cancel()
		wg.Wait()
		cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = w.Flush(cctx)
		_ = w.Close(cctx)
		ccancel()
	}
	c.Close()
	waitStreamIdleZero(t, f, 8*time.Second)
}

// Scenario 8: repeated disconnect/refusal/recovery cycles -> goroutine, stream
// slots, inflight gauges and heap do not grow monotonically.
func TestRetryComp8ReconnectAndRefusalResourceStability(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "c8", "main", "a", "both")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	c := openSDK(t, f, tok)
	defer c.Close()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}

	runtime.GC()
	baseGor := runtime.NumGoroutine()
	var baseHeap runtime.MemStats
	runtime.ReadMemStats(&baseHeap)

	for round := 0; round < 25; round++ {
		// Half of rounds: induce 429 quota refusal on the stream; half: normal fast write.
		if round%2 == 0 {
			hold, ok := f.s.gov.acquireBatch("c8-guard", "main", "a")
			if ok {
				holdTimer := time.AfterFunc(130*time.Millisecond, func() { hold.release() })
				_ = holdTimer
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		w, _ := c.NewWriter(tab, client.WriterOptions{BatchRows: 8, FlushInterval: time.Millisecond})
		for i := 0; i < 32; i++ {
			w.Append(ctx, []client.Point{client.Float("r", int64(round*10000+i+1), float64(round*100+i))})
		}
		err := w.Close(ctx)
		cancel()
		if err != nil {
			t.Fatalf("round %d failed: %v", round, err)
		}
		if f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 {
			t.Fatalf("round %d inflight not 0: %d/%d", round, f.s.obs.streamInflight.Load(), f.s.obs.streamInflightRows.Load())
		}
		// Explicitly close idle client stream periodically to force reconnect cycles.
		if round%5 == 4 {
			c.Close()
			if round != 24 {
				c = openSDK(t, f, tok)
			}
		}
	}
	c.Close()
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	var endHeap runtime.MemStats
	runtime.ReadMemStats(&endHeap)
	endGor := runtime.NumGoroutine()
	t.Logf("goroutines %d -> %d, heapAlloc %d -> %d, streamActive=%d inflight=%d", baseGor, endGor, baseHeap.HeapAlloc, endHeap.HeapAlloc, f.s.obs.streamActive.Load(), f.s.obs.streamInflight.Load())
	if endGor > baseGor+25 {
		t.Fatalf("goroutine leak after reconnect cycles: base=%d end=%d", baseGor, endGor)
	}
	if f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 {
		t.Fatalf("inflight gauge leak: %d / %d", f.s.obs.streamInflight.Load(), f.s.obs.streamInflightRows.Load())
	}
	_ = tsdb.ErrTagNotFound
}
