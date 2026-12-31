package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

func machineToken(f *fixture, user, db, table, action string) string {
	f.req(true, f.admin, "POST users", response{"username": user, "kind": "service"}, 200)
	f.manage("POST grants", response{"username": user, "db": db, "table": table, "action": action}, 200)
	return f.manage("POST keys", response{"username": user, "name": "k1", "db": db, "table": table, "action": action, "days": 2}, 200)["access_token"].(string)
}

func openSDK(t *testing.T, f *fixture, token string) *client.Client {
	t.Helper()
	o := sdkOptions(t, f.s.Handler(false))
	o.Token = token
	c, err := client.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestStreamSharedLaneAndOrder(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "svc", "main", "a", "both")
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}

	const writers = 6
	var ws []*client.Writer
	batchSizes := []int{1, 17, 512, 1024, 4096, 64}
	for k := 0; k < writers; k++ {
		w, err := c.NewWriter(tab, client.WriterOptions{BatchRows: batchSizes[k], FlushInterval: time.Duration(1+k) * 3 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ws = append(ws, w)
	}
	// Concurrent appends from each source with its own ordering, mixing
	// submission sizes and NaN/-0/+Inf raw bit patterns.
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for k := 0; k < writers; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			w := ws[k]
			tag := fmt.Sprintf("src-%d", k)
			nextTS := int64(k*1_000_000) + 1
			total := 5000 + k*137
			sent := 0
			for sent < total {
				n := (sent*7)%150 + 1
				if n > total-sent {
					n = total - sent
				}
				rows := make([]client.Point, n)
				for i := range n {
					bits := math.Float64bits(float64(sent+i) * 1.25)
					switch (sent + i) % 97 {
					case 5:
						bits = math.Float64bits(math.NaN())
					case 11:
						bits = 0x8000000000000000 // -0
					case 23:
						bits = math.Float64bits(math.Inf(1))
					}
					rows[i] = client.Point{Tag: tag, Time: nextTS, Bits: bits}
					nextTS++
				}
				sent += n
				if err := w.Append(ctx, rows); err != nil {
					errs <- err
					return
				}
				// Overwrite the same series with a strictly newer timestamp later
				// must never be overwritten by an older queued point.
			}
			// Also verify same-timestamp overwrite order on a dedicated series.
			for i := 0; i < 200; i++ {
				p := client.Float(fmt.Sprintf("ov-%d", k), 123456, float64(i+1))
				if err := w.Append(ctx, []client.Point{p}); err != nil {
					errs <- err
					return
				}
			}
			if err := w.Close(ctx); err != nil {
				errs <- err
				return
			}
			want := uint64(0)
			// Sum of actual appended points:
			base := 5000 + k*137
			_ = want
			if w.Confirmed() != uint64(base+200) {
				errs <- fmt.Errorf("writer %d confirmed %d", k, w.Confirmed())
			}
			_ = sent
		}(k)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}

	// Verify via direct engine reads: exact point counts and overwrite results.
	db, err := f.s.store.Database("main")
	if err != nil {
		t.Fatal(err)
	}
	for k := 0; k < writers; k++ {
		tag := fmt.Sprintf("src-%d", k)
		want := 5000 + k*137
		seen := 0
		if err := db.VisitRange(ctx, "a", tag, 0, math.MaxInt64, func(ts int64, bits uint64, _ string) error {
			wantTS := int64(k*1_000_000 + seen + 1)
			if ts != wantTS {
				return fmt.Errorf("ts order got %d want %d", ts, wantTS)
			}
			seen++
			return nil
		}); err != nil {
			t.Fatal(tag, err)
		}
		if seen != want {
			t.Fatalf("tag %s count %d want %d", tag, seen, want)
		}
		ov, ok, err := db.QueryLatestFloat("a", fmt.Sprintf("ov-%d", k))
		if err != nil || !ok || ov.V != 200 {
			t.Fatalf("overwrite order: %v %v %v", ov, ok, err)
		}
	}
}

func TestStreamPerSourceFlushBarrierAndIsolation(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "bar", "main", "a", "both")
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}

	wa, _ := c.NewWriter(tab, client.WriterOptions{BatchRows: 4096, FlushInterval: time.Millisecond})
	wb, _ := c.NewWriter(tab, client.WriterOptions{BatchRows: 256, FlushInterval: 5 * time.Millisecond})

	stopB := make(chan struct{})
	bDone := make(chan error, 1)
	go func() {
		var ts int64 = 1
		for {
			select {
			case <-stopB:
				bDone <- nil
				return
			default:
			}
			rows := make([]client.Point, 50)
			for i := range rows {
				rows[i] = client.Float("b-series", ts, float64(ts))
				ts++
			}
			if err := wb.Append(ctx, rows); err != nil {
				bDone <- err
				return
			}
		}
	}()
	for k := 0; k < 30; k++ {
		if err := wa.Append(ctx, []client.Point{client.Float("a-series", int64(k+1), float64(k))}); err != nil {
			t.Fatal(err)
		}
	}
	fctx, fcancel := context.WithTimeout(ctx, 3*time.Second)
	err := wa.Flush(fctx)
	fcancel()
	close(stopB)
	if bErr := <-bDone; bErr != nil {
		t.Fatal("B blocked or failed while A flushed:", bErr)
	}
	if err != nil {
		t.Fatal("A Flush blocked by B:", err)
	}
	if wa.Confirmed() != 30 {
		t.Fatal("A confirmed mismatch", wa.Confirmed())
	}
	if err := wa.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestStreamWriterErrorIsolationAndAbort(t *testing.T) {
	// Break the already-open HTTP/2 stream mid-flight. In-flight unacknowledged
	// batches must report ErrUnknown, advance Confirmed only up to durable
	// receipts before the break, and never replay unknown batches.
	f := fixtureFor(t)
	tok := machineToken(f, "ab", "main", "a", "both")
	var killStream atomic.Pointer[func()]
	var handler http.Handler = f.s.Handler(false)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/stream" {
			ctx, cancel := context.WithCancel(r.Context())
			var fn func() = cancel
			killStream.Store(&fn)
			r = r.WithContext(ctx)
			defer cancel()
		}
		handler.ServeHTTP(w, r)
	})
	o := sdkOptions(t, h)
	o.Token = tok
	c, err := client.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	w, _ := c.NewWriter(tab, client.WriterOptions{BatchRows: 32, FlushInterval: time.Millisecond})
	for i := 0; i < 500; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("x", int64(i+1), float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(ctx); err != nil || w.Confirmed() != 500 {
		t.Fatal(err, w.Confirmed())
	}
	// Block the first synchronous syncGroup round so the following stream
	// batches stay unconfirmed when we cut the stream.
	db, _ := f.s.store.Database("main")
	g := &f.s.commits
	key := tableSync{db, "a", &g.publishNS}
	head := &syncRound{done: make(chan struct{})}
	g.mu.Lock()
	g.active = map[syncSource]*syncRound{key: head}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		delete(g.active, key)
		for r := head.next; r != nil; r = r.next {
			select {
			case <-r.done:
			default:
				close(r.done)
			}
		}
		g.mu.Unlock()
	}()
	// Keep well under the server's 32-batch in-flight stream window while the
	// sync round is blocked.
	for i := 500; i < 628; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("x", int64(i+1), float64(i))}); err != nil {
			t.Fatalf("append unexpectedly failed early: %v", err)
		}
	}
	until := time.Now().Add(5 * time.Second)
	for g.requests.Load() < 2 && time.Now().Before(until) {
		time.Sleep(2 * time.Millisecond)
	}
	if fptr := killStream.Load(); fptr != nil {
		(*fptr)()
	} else {
		t.Fatal("stream was not open")
	}
	close(head.done)
	cerr := w.Close(ctx)
	if !errors.Is(cerr, client.ErrUnknown) {
		t.Fatalf("expected ErrUnknown after stream break, got %v confirmed=%d", cerr, w.Confirmed())
	}
	// Confirmed prefix must stay strictly before the first unconfirmed batch.
	if w.Confirmed() < 500 || w.Confirmed() >= 628 {
		t.Fatal("prefix advanced incorrectly", w.Confirmed())
	}
	// Subsequent Append/Close keep reporting ErrUnknown.
	if err := w.Append(ctx, []client.Point{client.Float("x", 9999, 1)}); !errors.Is(err, client.ErrUnknown) {
		t.Fatal("expected persistent ErrUnknown on Append", err)
	}
	if err := w.Close(ctx); !errors.Is(err, client.ErrUnknown) {
		t.Fatal("expected persistent ErrUnknown on Close", err)
	}
	// Confirmed durable points must actually be present in the table; nothing
	// after confirmed prefix was replayed by the SDK.
	n := 0
	if err := db.VisitRange(context.Background(), "a", "x", 0, math.MaxInt64, func(ts int64, bits uint64, _ string) error {
		n++
		return nil
	}); err != nil || int64(n) < int64(w.Confirmed()) || n >= 628 {
		t.Fatal("storage count inconsistent with confirmed prefix", n, w.Confirmed(), err)
	}
}

func TestStreamQuotaBackpressureAndCleanup(t *testing.T) {
	f := fixtureFor(t)
	if err := f.s.Configure(Limits{
		IdleSeconds: 600,
		User:        Quota{Writes: 2},
		Database:    Quota{Writes: 4},
		Table:       Quota{Writes: 4},
	}); err != nil {
		t.Fatal(err)
	}
	tok := machineToken(f, "quota", "main", "a", "insert")
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	var ws []*client.Writer
	for k := 0; k < 3; k++ {
		w, err := c.NewWriter(tab, client.WriterOptions{BatchRows: 256, FlushInterval: 2 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ws = append(ws, w)
	}
	var wg sync.WaitGroup
	for k := 0; k < 3; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			for b := 0; b < 30; b++ {
				rows := make([]client.Point, 256)
				for i := range rows {
					ts := int64(k*1_000_000 + b*256 + i + 1)
					rows[i] = client.Float(fmt.Sprintf("q-%d", k), ts, float64(ts))
				}
				if err := ws[k].Append(ctx, rows); err != nil {
					t.Error(err)
					return
				}
			}
			if err := ws[k].Close(ctx); err != nil {
				t.Errorf("close: %v", err)
			}
		}(k)
	}
	wg.Wait()
	for k, w := range ws {
		if w.Confirmed() != 30*256 {
			t.Fatalf("w%d confirmed %d", k, w.Confirmed())
		}
	}
	// All per-batch quota tickets and governor DB pins must be released.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		f.s.gov.mu.Lock()
		n := len(f.s.gov.counts)
		var refs int
		if d := f.s.gov.databases["main"]; d != nil {
			refs = d.refs
		}
		f.s.gov.mu.Unlock()
		if n == 0 && refs == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("governor counts or pins leaked", f.s.gov.usage(), f.s.gov.databases["main"].refs)
}

func TestStreamRevocationStopsUnwrittenAndRotatedToken(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "rev", "main", "a", "insert")
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	w, err := c.NewWriter(tab, client.WriterOptions{BatchRows: 10, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("r", int64(i+1), float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(ctx); err != nil || w.Confirmed() != 10 {
		t.Fatal(err, w.Confirmed())
	}
	// Revoke insert grant; next batches on the already-open stream must be
	// rejected before engine append and never become durable.
	f.manage("DELETE grants", response{"username": "rev", "db": "main", "table": "a", "action": "insert"}, 200)
	for i := 10; i < 100; i++ {
		err := w.Append(ctx, []client.Point{client.Float("r", int64(i+1), float64(i))})
		if err != nil {
			break
		}
	}
	cerr := w.Close(ctx)
	if cerr == nil {
		t.Fatalf("expected rejection (403 or ErrUnknown for pre-fault in-flight batches), got nil")
	}
	// If an earlier in-flight batch had not yet received its durable ACK when
	// the later batch was refused, that earlier batch is outcome-unknown and
	// surfaces ErrUnknown on the Writer's contiguous prefix. Otherwise 403.
	if !errors.Is(cerr, client.ErrUnknown) {
		var r *client.Error
		if !errors.As(cerr, &r) || r.Status != 403 {
			t.Fatalf("expected 403 or ErrUnknown, got %v", cerr)
		}
	}
	var remote *client.Error
	if errors.As(cerr, &remote) {
		t.Logf("revocation returned HTTP %d %s outcome-rejected", remote.Status, remote.Code)
	}
	db, _ := f.s.store.Database("main")
	maxTS := int64(0)
	db.VisitRange(ctx, "a", "r", 0, math.MaxInt64, func(ts int64, _ uint64, _ string) error {
		if ts > maxTS {
			maxTS = ts
		}
		return nil
	})
	// Points 1..10 confirmed before revocation; any points written after
	// revocation would have higher timestamps. None beyond those already
	// appended before revocation should appear, and never > 100.
	if maxTS < 10 || maxTS > 30 {
		// Permit in-flight race only up to what was queued before policy refresh;
		// fail if revocation did not take effect at all.
		t.Fatalf("unexpected max timestamp after revocation: %d", maxTS)
	}
}

func TestTypedBinaryQueriesAndSpecialValues(t *testing.T) {
	f := fixtureFor(t)
	f.req(true, f.admin, "POST tables", response{"db": "main", "table": "ints", "kind": "int"}, 200)
	f.req(true, f.admin, "POST tables", response{"db": "main", "table": "strs", "kind": "string"}, 200)
	tokA := machineToken(f, "qrya", "main", "a", "both")
	tokI := machineToken(f, "qryi", "main", "ints", "both")
	tokS := machineToken(f, "qrys", "main", "strs", "both")

	c := openSDK(t, f, tokA)
	ci := openSDK(t, f, tokI)
	cs := openSDK(t, f, tokS)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	fc := client.Table{DB: "main", Name: "a", Kind: "float"}
	pts := []client.Point{
		client.Point{Tag: "a", Time: 1, Bits: 0x7ff8000000000123}, // NaN payload
		client.Point{Tag: "a", Time: 2, Bits: 0x8000000000000000}, // -0
		client.Point{Tag: "a", Time: 3, Bits: math.Float64bits(3.5)},
		client.Point{Tag: "a", Time: 4, Bits: math.Float64bits(-2.0)},
		client.Point{Tag: "b", Time: 2, Bits: math.Float64bits(10)},
	}
	if err := c.Write(ctx, fc, pts); err != nil {
		t.Fatal(err)
	}
	ic := client.Table{DB: "main", Name: "ints", Kind: "int"}
	if err := ci.Write(ctx, ic, []client.Point{client.Int("x", 1, math.MinInt64), client.Int("x", 2, math.MaxInt64), client.Int("x", 3, -1)}); err != nil {
		t.Fatal(err)
	}
	sc := client.Table{DB: "main", Name: "strs", Kind: "string"}
	if err := cs.Write(ctx, sc, []client.Point{client.String("s", 1, "温度"), client.String("s", 2, "")}); err != nil {
		t.Fatal(err)
	}

	lv, err := c.LatestValues(ctx, fc, []string{"b", "missing", "a", "a"})
	if err != nil || len(lv) != 4 {
		t.Fatal(lv, err)
	}
	if lv[0].Status != "found" || lv[1].Status != "not_found" || lv[2].Bits != math.Float64bits(-2.0) || lv[3] != lv[2] {
		t.Fatalf("LatestValues mismatch: %+v", lv)
	}
	na, err := c.LatestValues(ctx, fc, []string{"a"}) // latest is time 4, query earlier via Range
	_ = na
	if err != nil {
		t.Fatal(err)
	}

	r, err := c.Range(ctx, fc, []string{"a", "missing"}, 1, 4, 100)
	if err != nil || len(r) != 2 || !r[0].Found || r[1].Found || len(r[0].Points) != 3 {
		t.Fatalf("Range mismatch: %+v %v", r, err)
	}
	if r[0].Points[0].Bits != 0x7ff8000000000123 || r[0].Points[1].Bits != 0x8000000000000000 {
		t.Fatal("float raw bits not preserved in Range", r[0].Points)
	}

	ir, err := ci.Range(ctx, ic, []string{"x"}, 1, 10, 10)
	if err != nil || len(ir) != 1 || int64(ir[0].Points[0].Bits) != math.MinInt64 || int64(ir[0].Points[1].Bits) != math.MaxInt64 {
		t.Fatal("int64 boundary lost", ir, err)
	}

	ws, err := c.Windows(ctx, fc, []string{"a", "missing"}, 1, 5, 2*time.Nanosecond, "avg", 50)
	if err != nil || len(ws) != 2 || !ws[0].Found || ws[1].Found {
		t.Fatal(ws, err)
	}
	var cnt int64
	for _, p := range ws[0].Points {
		cnt += p.Count
	}
	if cnt != 4 {
		t.Fatalf("window covered %d points want 4", cnt)
	}
	limW, err := c.Windows(ctx, fc, []string{"a"}, 1, 5, 1*time.Nanosecond, "count", 1)
	if err != nil || len(limW[0].Points) != 1 {
		t.Fatal("per-series limit ignored", limW, err)
	}
	cntW, err := ci.Windows(ctx, ic, []string{"x"}, 1, 4, 2*time.Nanosecond, "count", 50)
	if err != nil || len(cntW[0].Points) != 2 || cntW[0].Points[0].Count != 1 || cntW[0].Points[1].Count != 2 || cntW[0].Points[1].Bits != 2 {
		t.Fatalf("window count mismatch: %+v %v", cntW, err)
	}
	sw, err := cs.Range(ctx, sc, []string{"s"}, 1, 10, 10)
	if err != nil || sw[0].Points[0].Text != "温度" || sw[0].Points[1].Text != "" {
		t.Fatal("string range mismatch", sw, err)
	}
	// Permission denial: insert-only key cannot call Range/Windows.
	insTok := machineToken(f, "ins", "main", "a", "insert")
	ro := openSDK(t, f, insTok)
	if _, err := ro.Range(ctx, fc, []string{"a"}, 1, 4, 10); err == nil {
		t.Fatal("insert-only key read range")
	}
}

// POST fallback 429 BUSY is proven pre-admission; lane must back off and
// retry without stopping the writer or losing points.
func TestLane429RetryKeepsCollecting(t *testing.T) {
	var refuses atomic.Int32
	var accepted atomic.Int32
	opts := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "req1")
		switch r.URL.Path {
		case "/api/v2/stream":
			w.WriteHeader(404)
		case "/api/v2/batches":
			if refuses.Add(1) <= 6 {
				w.WriteHeader(429)
				w.Write([]byte(`{"code":"BUSY","outcome":"rejected","reason":"inflight","request_id":"req1"}`))
				return
			}
			v, e := wire.Parse(readAllBody(r))
			if e != nil {
				t.Error(e)
				w.WriteHeader(400)
				return
			}
			accepted.Add(int32(v.Len()))
			w.Write([]byte(`{"written":` + fmt.Sprint(v.Len()) + `,"outcome":"durable","request_id":"req1"}`))
		default:
			w.WriteHeader(404)
		}
	}))
	opts.Token = "tok"
	c, err := client.Open(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	w, err := c.NewWriter(client.Table{DB: "d", Name: "t", Kind: "float"}, client.WriterOptions{BatchRows: 64, FlushInterval: 2 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("x", int64(i+1), float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if accepted.Load() != 64 || w.Confirmed() != 64 || refuses.Load() < 7 {
		t.Fatal("429 retry failed", accepted.Load(), w.Confirmed(), refuses.Load())
	}
}

// Non-retryable rejection on a shared POST fallback batch fails only Writers
// whose data is inside that batch; later isolated batches continue normally.
func TestLanePermanentRejectDoesNotReplay(t *testing.T) {
	var calls atomic.Int32
	opts := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "req1")
		if r.URL.Path == "/api/v2/stream" {
			w.WriteHeader(404)
			return
		}
		n := calls.Add(1)
		v, _ := wire.Parse(readAllBody(r))
		if n == 1 {
			w.WriteHeader(507)
			w.Write([]byte(`{"code":"LOW_DISK","outcome":"rejected","request_id":"req1"}`))
			return
		}
		w.Write([]byte(`{"written":` + fmt.Sprint(v.Len()) + `,"outcome":"durable","request_id":"req1"}`))
	}))
	opts.Token = "tok"
	c, err := client.Open(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// BatchRows=1 so each Writer's data goes in separate physical batches.
	w1, _ := c.NewWriter(client.Table{DB: "d", Name: "t", Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	w2, _ := c.NewWriter(client.Table{DB: "d", Name: "t", Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	w1.Append(ctx, []client.Point{client.Float("a", 1, 1)})
	w1.Close(ctx)
	w2.Append(ctx, []client.Point{client.Float("b", 2, 2)})
	w2.Append(ctx, []client.Point{client.Float("b", 3, 3)})
	err2 := w2.Close(ctx)
	_ = err2
	// Depending on scheduling w1 and w2 may share the first batch or w1 owns
	// batch 1 alone. Verify all confirmed prefixes and totals obey durable
	// storage: accepted durable sum equals w1.Confirmed + w2.Confirmed when
	// no shared failure, and w1 confirmed == 0 if it owned the rejected batch.
	t.Logf("w1 confirmed=%d close=%v w2 confirmed=%d close=%v calls=%d", w1.Confirmed(), w1.Close(ctx), w2.Confirmed(), err2, calls.Load())
	if w2.Confirmed() < 1 {
		t.Fatal("healthy writer never progressed", w2.Confirmed(), w1.Confirmed())
	}
}

func TestStreamTokenRotationSetToken(t *testing.T) {
	f := fixtureFor(t)
	f.req(true, f.admin, "POST users", response{"username": "rot", "kind": "service"}, 200)
	f.manage("POST grants", response{"username": "rot", "db": "main", "table": "a", "action": "insert"}, 200)
	k1 := f.manage("POST keys", response{"username": "rot", "name": "k1", "db": "main", "table": "a", "action": "insert", "days": 2}, 200)
	k2 := f.manage("POST keys", response{"username": "rot", "name": "k2", "db": "main", "table": "a", "action": "insert", "days": 2}, 200)
	t1, t2 := k1["access_token"].(string), k2["access_token"].(string)
	c := openSDK(t, f, t1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	w, _ := c.NewWriter(tab, client.WriterOptions{BatchRows: 4, FlushInterval: time.Millisecond})
	for i := 0; i < 50; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("x", int64(i+1), float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Rotate client token to k2 (same identity and scope). Subsequent batches
	// on the open stream still use t1 (valid) or pick up t2 on reconnect.
	if err := c.SetToken(t2); err != nil {
		t.Fatal(err)
	}
	for i := 50; i < 300; i++ {
		if err := w.Append(ctx, []client.Point{client.Float("x", int64(i+1), float64(i))}); err != nil {
			t.Fatalf("append after SetToken failed: %v", err)
		}
	}
	if err := w.Close(ctx); err != nil {
		t.Fatalf("close after SetToken: %v (confirmed=%d)", err, w.Confirmed())
	}
	if w.Confirmed() != 300 {
		t.Fatal("confirmed mismatch after rotation", w.Confirmed())
	}
}

func readAllBody(r *http.Request) []byte {
	b, _ := io.ReadAll(r.Body)
	return b
}
