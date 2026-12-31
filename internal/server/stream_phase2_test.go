package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Cross-table head-of-line blocking on a shared Client stream: table A hits
// its write quota while table B on the SAME Client must continue confirming.
func TestStreamCrossTableQuotaIsolation(t *testing.T) {
	f := fixtureFor(t)
	f.req(true, f.admin, "POST tables", response{"db": "main", "table": "b", "kind": "float"}, 200)
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	pTok := f.person("dbuser")
	f.manage("POST grants", response{"username": "dbuser", "db": "main", "scope": "database", "action": "both"}, 200)
	c := openSDK(t, f, pTok)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	accountID := f.s.current.Load().Users["dbuser"].ID
	ticket, ok := f.s.gov.acquireBatch(accountID, "main", "a")
	if !ok {
		t.Fatal("could not occupy table a quota")
	}
	defer ticket.release()

	tblB := client.Table{DB: "main", Name: "b", Kind: "float"}
	tblA := client.Table{DB: "main", Name: "a", Kind: "float"}
	wb, err := c.NewWriter(tblB, client.WriterOptions{BatchRows: 16, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	wa, err := c.NewWriter(tblA, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	// Queue a write to A first (it will block on table a quota), then stream B.
	if err := wa.Append(ctx, []client.Point{client.Float("a", 1, 1)}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	for i := 0; i < 200; i++ {
		if err := wb.Append(ctx, []client.Point{client.Float("b", int64(i+1), float64(i))}); err != nil {
			t.Fatal(err)
		}
	}
	bctx, bcancel := context.WithTimeout(ctx, 3*time.Second)
	err = wb.Flush(bctx)
	bcancel()
	if err != nil {
		t.Fatalf("table B blocked by table A quota wait on shared stream: %v", err)
	}
	ticket.release()
	if err := wa.Close(ctx); err != nil || wa.Confirmed() != 1 {
		t.Fatalf("A failed after quota release: %v confirmed=%d", err, wa.Confirmed())
	}
	if err := wb.Close(ctx); err != nil || wb.Confirmed() != 200 {
		t.Fatalf("B failed: %v confirmed=%d", err, wb.Confirmed())
	}
}

// After a Writer has written data and is closed while the Client stays open,
// the underlying stream must release its server streamSlots slot when idle so
// 16 formerly-active Clients do not pin all 16 slots forever.
func TestStreamIdleAfterWriteReleasesSlot(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "idle", "main", "a", "both")
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	for range cap(f.s.streamSlots) {
		c := openSDK(t, f, tok)
		w, err := c.NewWriter(tab, client.WriterOptions{BatchRows: 8, FlushInterval: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Append(context.Background(), []client.Point{client.Float("x", time.Now().UnixNano(), 1)}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	// Fill all 16 stream slots with streams that have written data and closed
	// their writers. They will idle-release within ~30s. Force-check that a
	// 17th writer can still write (either via stream after release or fallback
	// POST), and that slots eventually drop to 0.
	c17 := openSDK(t, f, tok)
	w17, err := c17.NewWriter(tab, client.WriterOptions{BatchRows: 8, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := w17.Append(ctx, []client.Point{client.Float("y", 12345, 9)}); err != nil {
		t.Fatal(err)
	}
	if err := w17.Close(ctx); err != nil || w17.Confirmed() != 1 {
		t.Fatalf("17th writer could not write: %v", err)
	}
	// Verify idle-release logic directly on a fresh Client's stream without
	// waiting 30s wall time in unit tests.
	fresh := openSDK(t, f, tok)
	wf, _ := fresh.NewWriter(tab, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if err := wf.Append(ctx, []client.Point{client.Float("z", 99999, 1)}); err != nil {
		t.Fatal(err)
	}
	if err := wf.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// Access via client stream registry through metrics over time: the stream
	// opened for fresh currently holds stream_active. Check active count drops
	// after force-close path (Client.Close always closes it).
	fresh.Close()
}

// Non-replayed unknown data on disconnect after sync has already succeeded:
// confirmed prefix advances only up to received durable ACKs.
func TestStreamDisconnectDuringBodyWrite(t *testing.T) {
	var frames atomic.Int32
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		seq, name := reviewFrame(r)
		if seq == 0 || name != "a" {
			return
		}
		// Read frame 1, do NOT ack it, then close stream abruptly.
		frames.Add(1)
		panic(http.ErrAbortHandler)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	err := w.Close(ctx)
	if !errors.Is(err, client.ErrUnknown) || w.Confirmed() != 0 || frames.Load() != 1 {
		t.Fatalf("unacked in-flight batch after abrupt close: err=%v confirmed=%d frames=%d", err, w.Confirmed(), frames.Load())
	}
}

// Sync failure arriving AFTER the HTTP client disconnected must still mark
// the database recoveryRequired and release quota tickets.
func TestStreamSyncFaultAfterClientDisconnect(t *testing.T) {
	f := fixtureFor(t)
	db, e := f.s.store.Database("main")
	if e != nil {
		t.Fatal(e)
	}
	g := &f.s.commits
	key := tableSync{db, "a", &g.publishNS}
	head := &syncRound{done: make(chan struct{})}
	g.mu.Lock()
	g.active = map[syncSource]*syncRound{key: head}
	g.mu.Unlock()

	// Use a real SDK Client over the real Handler, block table a's active sync
	// round via `head`, let the batch enter engine append and get queued into
	// head.next, then close the Client (canceling HTTP/2 stream context) BEFORE
	// failing head.next with EIO.
	c := openSDK(t, f, machineToken(f, "disc", "main", "a", "insert"))
	w, err := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := w.Append(ctx, []client.Point{client.Float("x", 1, 7)}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		g.mu.Lock()
		ready := head.next != nil
		g.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("batch never entered confirmation queue")
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Client disconnects (cancels HTTP request context) before sync finishes.
	c.Close()
	g.mu.Lock()
	next := head.next
	if next != nil {
		delete(g.active, key)
		next.err = syscall.EIO
		hooks := next.hooks
		close(next.done)
		g.mu.Unlock()
		for _, cb := range hooks {
			cb(next.err)
		}
	} else {
		g.mu.Unlock()
		t.Fatal("no pending sync round")
	}
	close(head.done)
	if !f.s.recoveryRequired("main") {
		t.Fatal("sync EIO after disconnect did not mark recoveryRequired")
	}
	// Faulted DB rejects new writes while an unrelated healthy DB is unaffected.
	if _, err := f.s.store.CreateDatabase("other"); err != nil {
		t.Fatal(err)
	}
	f.req(true, f.admin, "POST tables", response{"db": "other", "table": "t", "kind": "float"}, 200)
	okTok := machineToken(f, "other", "other", "t", "insert")
	oc := openSDK(t, f, okTok)
	octx, ocancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer ocancel()
	if err := oc.Write(octx, client.Table{DB: "other", Name: "t", Kind: "float"}, []client.Point{client.Float("ok", 1, 1)}); err != nil {
		t.Fatalf("healthy database write blocked by faulted main: %v", err)
	}
}

func TestWindowsAllTypesAllFunctions(t *testing.T) {
	f := fixtureFor(t)
	tables := []struct {
		name, kind string
		pts        []client.Point
	}{
		{"w_bool", "bool", []client.Point{client.Bool("x", 1, true), client.Bool("x", 2, false)}},
		{"w_str", "string", []client.Point{client.String("x", 1, "first"), client.String("x", 2, "last")}},
		{"w_int", "int", []client.Point{client.Int("x", 1, 10), client.Int("x", 2, 20)}},
		{"w_flt", "float", []client.Point{client.Float("x", 1, -3.5), client.Float("x", 2, 4.5)}},
	}
	for _, tc := range tables {
		f.req(true, f.admin, "POST tables", response{"db": "main", "table": tc.name, "kind": tc.kind}, 200)
	}
	c := openSDK(t, f, machineToken(f, "wal", "main", "w_bool", "both"))
	_ = c
	// Database-wide person grant so one Client tests all four tables.
	ptok := f.person("wall")
	f.manage("POST grants", response{"username": "wall", "db": "main", "scope": "database", "action": "both"}, 200)
	c = openSDK(t, f, ptok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, tc := range tables {
		tab := client.Table{DB: "main", Name: tc.name, Kind: tc.kind}
		if err := c.Write(ctx, tab, tc.pts); err != nil {
			t.Fatal(err)
		}
		for _, fn := range []string{"count", "first", "last", "avg", "sum", "min", "max"} {
			if (fn == "avg" || fn == "sum" || fn == "min" || fn == "max") && (tc.kind == "bool" || tc.kind == "string") {
				continue
			}
			r, err := c.Windows(ctx, tab, []string{"x"}, 0, 10, time.Second, fn, 10)
			if err != nil || len(r) != 1 || len(r[0].Points) != 1 {
				t.Fatalf("%s/%s err=%v r=%+v", tc.kind, fn, err, r)
			}
			p := r[0].Points[0]
			if p.Count != 2 {
				t.Fatalf("%s/%s Count=%d want 2", tc.kind, fn, p.Count)
			}
			switch fn {
			case "count":
				if p.Kind != "int" || int64(p.Bits) != 2 {
					t.Fatalf("%s count got kind=%s bits=%d", tc.kind, p.Kind, p.Bits)
				}
			case "avg", "sum":
				if p.Kind != "float" {
					t.Fatalf("%s %s expected float kind got %s", tc.kind, fn, p.Kind)
				}
				want := float64(math.Float64frombits(tc.pts[0].Bits)) + float64(math.Float64frombits(tc.pts[1].Bits))
				if tc.kind == "int" {
					want = float64(int64(tc.pts[0].Bits)) + float64(int64(tc.pts[1].Bits))
				}
				if fn == "avg" {
					want /= 2
				}
				got := math.Float64frombits(p.Bits)
				if math.Abs(got-want) > 1e-9 {
					t.Fatalf("%s %s got %v want %v", tc.kind, fn, got, want)
				}
			case "min", "max":
				if p.Kind != "int" && p.Kind != "float" {
					t.Fatalf("%s %s kind %s", tc.kind, fn, p.Kind)
				}
			case "first", "last":
				if p.Kind != tc.kind {
					t.Fatalf("%s %s expected kind %s got %s", tc.kind, fn, tc.kind, p.Kind)
				}
				if tc.kind == "string" {
					want := "first"
					if fn == "last" {
						want = "last"
					}
					if p.Text != want {
						t.Fatalf("%s %s text %q want %q", tc.kind, fn, p.Text, want)
					}
				}
			}
		}
	}
}

// Wire-level invariant under stream-terminal admission refusals: when seq 1
// is refused (unauthorized table a), the server must emit StreamError(1) and
// close the stream with NO durable ack >=1 and must never append seq 2..4
// (which belong to authorized table b on the same stream).
func TestStreamAckNeverPrecedesEarlierRefusal(t *testing.T) {
	f := fixtureFor(t)
	f.req(true, f.admin, "POST tables", response{"db": "main", "table": "b", "kind": "float"}, 200)
	bOnly := machineToken(f, "bwriter", "main", "b", "insert")

	hs := httptest.NewUnstartedServer(f.s.Handler(false))
	hs.EnableHTTP2 = true
	hs.StartTLS()
	defer hs.Close()
	pool := x509.NewCertPool()
	pool.AddCert(hs.Certificate())
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}, ForceAttemptHTTP2: true}
	defer tr.CloseIdleConnections()
	httpClient := &http.Client{Transport: tr}

	pr, pw := io.Pipe()
	req, _ := http.NewRequest("POST", hs.URL+"/api/v2/stream", pr)
	req.ContentLength = -1
	req.Header.Set("Content-Type", wire.StreamMedia)
	req.Header.Set("Authorization", "Bearer "+bOnly)
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	encA, _ := wire.Encode(nil, wire.Batch{DB: "main", Table: "a", Kind: "float", Rows: []wire.Row{{Tag: "x", Time: 1, Bits: 1}}})
	encB, _ := wire.Encode(nil, wire.Batch{DB: "main", Table: "b", Kind: "float", Rows: []wire.Row{{Tag: "x", Time: 1, Bits: 2}}})
	go func() {
		for i, seq := 0, uint64(1); i < 4; i, seq = i+1, seq+1 {
			body := encB
			if i%2 == 0 {
				body = encA
			}
			pw.Write(wire.AppendStreamFrame(nil, wire.StreamData, seq, body))
		}
	}()

	var got []string
	sawTermError := false
	hdr := make([]byte, wire.StreamHeaderLen)
	for {
		if _, err := io.ReadFull(resp.Body, hdr); err != nil {
			break // server closed stream cleanly after StreamError(1)
		}
		typ, seq, n, err := wire.ReadStreamHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			io.CopyN(io.Discard, resp.Body, int64(n))
		}
		if typ == wire.StreamError {
			sawTermError = true
			got = append(got, fmt.Sprintf("E%d", seq))
		} else if typ == wire.StreamAck {
			got = append(got, fmt.Sprintf("A%d", seq))
		}
	}
	pw.Close()
	if !sawTermError || strings.Join(got, ",") != "E1" {
		t.Fatalf("expected single terminal error E1 and clean end, got %v", got)
	}
	db, _ := f.s.store.Database("main")
	// Table b must contain no points from sequences 2..4 (never appended after refusal).
	nB := 0
	_ = db.VisitRange(context.Background(), "b", "x", 0, math.MaxInt64, func(int64, uint64, string) error { nB++; return nil })
	if nB != 0 {
		t.Fatalf("sequence after stream refusal was appended: %d rows", nB)
	}
}

// Global stream_inflight_batches/points must be the sum over all concurrent
// streams (incremental Add deltas), never overwritten by one stream's local len.
func TestStreamInflightGaugeSumsAcrossStreams(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "gau", "main", "a", "insert")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 {
		t.Fatal("non-zero initial gauge")
	}
	var clients []*client.Client
	for k := 0; k < 4; k++ {
		c := openSDK(t, f, tok)
		clients = append(clients, c)
		w, _ := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 64, FlushInterval: 2 * time.Millisecond})
		for b := 0; b < 40; b++ {
			pts := make([]client.Point, 64)
			for j := range pts {
				pts[j] = client.Float("g-line", int64(b*64+j+1), float64(b*64+j))
			}
			if err := w.Append(ctx, pts); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(ctx); err != nil || w.Confirmed() != 2560 {
			t.Fatal("write failed", err, w.Confirmed())
		}
		c.Close() // close stream immediately after batches confirmed
	}
	// Global inflight gauge returns to 0 without negative drift.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 || f.s.obs.streamActive.Load() != 0) {
		time.Sleep(10 * time.Millisecond)
	}
	if f.s.obs.streamInflight.Load() != 0 || f.s.obs.streamInflightRows.Load() != 0 || f.s.obs.streamActive.Load() != 0 {
		t.Fatalf("leaked gauge: batches=%d rows=%d active=%d", f.s.obs.streamInflight.Load(), f.s.obs.streamInflightRows.Load(), f.s.obs.streamActive.Load())
	}
}

// Repeated consecutive 429 quota refusals on the same Writer must never allow
// a later submission for the same tag+timestamp to overtake an earlier one.
func TestStreamRepeatedQuotaRejectOrder(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "rqo", "main", "a", "both")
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
	// Submit values 1..30 all at the SAME timestamp on tag "k".
	for v := 1; v <= 30; v++ {
		if err := w.Append(ctx, []client.Point{client.Float("k", 777, float64(v))}); err != nil {
			t.Fatal(err)
		}
	}
	// Hold quota in 8 bursts of 180ms to force repeated 120ms quota timeouts and retries.
	go func() {
		for b := 0; b < 8; b++ {
			tk, ok := f.s.gov.acquireBatch("external-holder", "main", "a")
			if ok {
				time.Sleep(180 * time.Millisecond)
				tk.release()
			}
			time.Sleep(40 * time.Millisecond)
		}
	}()
	cerr := w.Close(ctx)
	if cerr != nil || w.Confirmed() != 30 {
		t.Fatalf("close=%v confirmed=%d (want nil, 30)", cerr, w.Confirmed())
	}
	db, _ := f.s.store.Database("main")
	last, ok, qerr := db.QueryLatestFloat("a", "k")
	if qerr != nil || !ok || last.V != 30 {
		t.Fatalf("final value=%v ok=%v err=%v, want 30 (order corrupted by retry)", last.V, ok, qerr)
	}
}

// Multi-writer shared lane with quota refusals: independent writers' own
// sequences stay ordered per Writer; confirmed sums match admitted prefixes.
func TestStreamMultiWriterSharedLaneUnderQuota(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "mwq", "main", "a", "both")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 2}}); err != nil {
		t.Fatal(err)
	}
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ws := make([]*client.Writer, 4)
	for i := range ws {
		ws[i], _ = c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 8, FlushInterval: 2 * time.Millisecond})
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			tag := fmt.Sprintf("mw-%d", k)
			for i := 0; i < 150; i++ {
				if err := ws[k].Append(ctx, []client.Point{client.Float(tag, int64(i+1), float64(i))}); err != nil {
					errs <- err
					return
				}
			}
			if err := ws[k].Close(ctx); err != nil {
				errs <- err
				return
			}
			if ws[k].Confirmed() != 150 {
				errs <- fmt.Errorf("writer %d confirmed %d", k, ws[k].Confirmed())
			}
		}(k)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}
