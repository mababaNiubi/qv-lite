package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// mockEngine is a deterministic admission/persistence oracle driven via an
// HTTP RoundTripper. It enforces the real QV HTTP batch contract (X-Request-ID,
// RFC problem JSON, outcome=rejected) and records every ADMITTED row in order.
type mockEngine struct {
	mu            sync.Mutex
	admitted      []float64 // admitted point values in exact engine append order
	perKeyLast    map[string]float64
	reject429Left map[string]int // tag -> remaining 429 rejections
	reject401Left map[string]int
	dropNextN     atomic.Int32  // simulate connection drop AFTER body read (outcome unknown)
	blockCh       chan struct{} // optional gate before admitting
	calls         atomic.Int64
	notBefore     map[string]time.Time
}

func newMockEngine() *mockEngine {
	return &mockEngine{
		perKeyLast:    make(map[string]float64),
		reject429Left: make(map[string]int),
		reject401Left: make(map[string]int),
	}
}

func problemJSONClient(status int, code, reason, reqID string) string {
	b, _ := json.Marshal(map[string]any{
		"type": "about:blank", "status": status, "title": "err", "code": code,
		"outcome": "rejected", "reason": reason, "request_id": reqID,
	})
	return string(b)
}

func (m *mockEngine) RoundTrip(req *http.Request) (*http.Response, error) {
	rid := "mock-req-" + strconv.FormatInt(m.calls.Add(1), 10)
	hdr := http.Header{}
	hdr.Set("X-Request-ID", rid)
	hdr.Set("Content-Type", "application/problem+json")
	if req.URL.Path != "/api/v2/batches" {
		if req.URL.Path == "/api/v2/login" {
			hdr["Content-Type"] = []string{"application/json"}
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(`{"access_token":"fresh-token"}`))}, nil
		}
		return &http.Response{StatusCode: 404, Header: hdr, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	// Optional 102 early admission marker? Only send when explicitly configured;
	// by default POST succeeds with 200 durable JSON (no 102 header).
	v, perr := wire.Parse(body)
	if perr != nil {
		return &http.Response{StatusCode: 400, Header: hdr, Body: io.NopCloser(strings.NewReader(problemJSONClient(400, "INVALID_BATCH", "format", rid)))}, nil
	}
	rows, derr := v.DecodeInto(nil)
	if derr != nil || len(rows) == 0 {
		return &http.Response{StatusCode: 400, Header: hdr, Body: io.NopCloser(strings.NewReader(problemJSONClient(400, "INVALID_BATCH", "rows", rid)))}, nil
	}
	// Inspect first row's tag for fault plan.
	tag := rows[0].Tag

	if m.dropNextN.Load() > 0 && m.dropNextN.Add(-1) >= 0 {
		// Connection dropped after receiving full request: result is UNKNOWN.
		return nil, io.ErrUnexpectedEOF
	}

	m.mu.Lock()
	if n := m.reject401Left[tag]; n > 0 {
		m.reject401Left[tag] = n - 1
		m.mu.Unlock()
		return &http.Response{StatusCode: 401, Header: hdr, Body: io.NopCloser(strings.NewReader(problemJSONClient(401, "UNAUTHORIZED", "expired", rid)))}, nil
	}
	if n := m.reject429Left[tag]; n > 0 {
		m.reject429Left[tag] = n - 1
		m.mu.Unlock()
		// Optional varying delay before responding 429.
		return &http.Response{StatusCode: 429, Header: hdr, Body: io.NopCloser(strings.NewReader(problemJSONClient(429, "QUOTA", "batch_quota", rid)))}, nil
	}
	gate := m.blockCh
	m.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}

	m.mu.Lock()
	for _, r := range rows {
		m.admitted = append(m.admitted, math.Float64frombits(r.Bits))
		m.perKeyLast[r.Tag+":"+strconv.FormatInt(r.Time, 10)] = math.Float64frombits(r.Bits)
	}
	m.mu.Unlock()

	hdr.Set("Content-Type", "application/json")
	respBody := `{"written":` + strconv.Itoa(len(rows)) + `,"outcome":"durable","request_id":"` + rid + `"}`
	return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(respBody))}, nil
}

func newMockLaneClient(m *mockEngine) (*Client, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	hc := &http.Client{Transport: m, Timeout: 5 * time.Second}
	c := &Client{
		http:       hc,
		streamHTTP: &http.Client{Transport: m, Timeout: 5 * time.Second},
		url:        "https://mock.local/api/v2/",
		token:      "tok-1",
		root:       ctx,
		cancel:     cancel,
		lanes:      make(map[Table]*tableLane),
		streamOff:  true, // drive real POST fallback lane path
	}
	return c, cancel
}

// P0-1: A (ts=100, value=7) followed by B (ts=100, value=9) on the SAME Writer,
// with A refused by 429 MANY times consecutively while B must never overtake A.
// Verifies real encoded batches, real lane queue, real retry scheduling, and
// exact final DB value (= 9, NOT 7).
func TestRetryOrderContinuousRefusals(t *testing.T) {
	m := newMockEngine()
	m.reject429Left["k"] = 12 // heavy consecutive 429 storm
	c, cancel := newMockLaneClient(m)
	defer cancel()
	defer c.Close()

	ctx, cctx := context.WithTimeout(context.Background(), 15*time.Second)
	defer cctx()
	w, err := c.NewWriter(Table{DB: "d", Name: "t", Kind: "float"}, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(ctx, []Point{Float("k", 100, 7)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(ctx, []Point{Float("k", 100, 9)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Close failed after consecutive 429 retries: %v (confirmed=%d)", err, w.Confirmed())
	}
	if w.Confirmed() != 2 {
		t.Fatalf("confirmed=%d want 2", w.Confirmed())
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if got := m.perKeyLast["k:100"]; got != 9 {
		t.Fatalf("out-of-order overwrite: final value=%v, want 9 (admitted sequence=%v)", got, m.admitted)
	}
	// Every admitted point must be 7 first, then 9 (no admitted 9 before 7).
	for i, v := range m.admitted {
		if i == 0 && v != 7 || i > 0 && v != 9 {
			t.Fatalf("engine admission order violated at idx %d: %v (all=%v)", i, v, m.admitted)
		}
	}
}

// P0-1b: Mixed interleaving — retrying older A gets another 429 AFTER newer B
// was already enqueued, and 401 token rotation happens in between.
func TestRetryOrderMixed429And401Refresh(t *testing.T) {
	m := newMockEngine()
	m.reject401Left["k"] = 1
	m.reject429Left["k"] = 3
	c, cancel := newMockLaneClient(m)
	defer cancel()
	defer c.Close()
	c.login = true // exercise real shared refresh() path

	ctx, cctx := context.WithTimeout(context.Background(), 15*time.Second)
	defer cctx()
	w, _ := c.NewWriter(Table{DB: "d", Name: "t", Kind: "float"}, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	for i, v := range []float64{1, 2, 3, 4} {
		if err := w.Append(ctx, []Point{Float("k", int64(100+i), v)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(ctx); err != nil || w.Confirmed() != 4 {
		t.Fatalf("close=%v confirmed=%d want 4", err, w.Confirmed())
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.admitted) != 4 || m.admitted[0] != 1 || m.admitted[3] != 4 {
		t.Fatalf("admitted order not preserved across 401+429: %v", m.admitted)
	}
}

// P0-1c: Retry budget exhaustion must NOT silently skip an older batch and let
// a later batch for the same tag/timestamp commit; Writer must stop with ErrUnknown.
func TestRetryBudgetExhaustionStopsWriter(t *testing.T) {
	m := newMockEngine()
	c, cancel := newMockLaneClient(m)
	defer cancel()
	defer c.Close()

	l := &tableLane{c: c, wake: make(chan struct{}, 1)}
	pbOld := &laneBatch{lane: l, rows: 1, retryStart: time.Now().Add(-retryBudgetWindow - time.Second)}
	pbOld.state.Store(stUnwritten)
	pbOld.err = &Error{Status: 429, Code: "QUOTA", rejected: true}
	pbNew := &laneBatch{lane: l, rows: 1}
	pbNew.state.Store(stUnwritten)
	l.pending = []*laneBatch{pbOld, pbNew}
	if ok := l.scheduleUnwritten(pbOld, time.Now()); ok || pbOld.state.Load() != stUnknown {
		t.Fatalf("expected budget exhaustion to mark stUnknown, ok=%v state=%d", ok, pbOld.state.Load())
	}
	// Old batch surfaces ErrUnknown via advanceWriter and fails the Writer so
	// pbNew (later write on same writer) is NOT falsely confirmed or sent.
	w := &Writer{slots: make(chan struct{}, 4), done: make(chan struct{}), segs: []segItem{{b: pbOld, n: 1}, {b: pbNew, n: 1}}}
	l.active = []*Writer{w}
	l.advanceWriters()
	if !w.doneClosed || !errors.Is(w.err, ErrUnknown) || w.Confirmed() != 0 {
		t.Fatalf("writer should fail with ErrUnknown and 0 confirmed: closed=%v err=%v confirmed=%d", w.doneClosed, w.err, w.Confirmed())
	}
}

// P0-3: reapPending uses ONE state snapshot; concurrent stUnwritten publication
// must NEVER cause a non-terminal batch to lose its lane owner. Run with -race
// under heavy interleaving with sendRefs still active and released.
func TestReapOutstandingNoLostBatch(t *testing.T) {
	for batchIdx := 0; batchIdx < 400; batchIdx++ {
		l := &tableLane{wake: make(chan struct{}, 1)}
		const N = 64
		batches := make([]*laneBatch, N)
		l.pending = append([]*laneBatch(nil), batches[:0]...)
		for i := 0; i < N; i++ {
			pb := &laneBatch{lane: l, buf: make([]byte, 32), attemptID: 1, pendingSegs: 1}
			pb.sendRefs.Store(1)
			pb.state.Store(stQueued)
			batches[i] = pb
		}
		l.pending = append([]*laneBatch(nil), batches...)
		var wg sync.WaitGroup
		start := make(chan struct{})
		stopReap := make(chan struct{})
		reaperDone := make(chan struct{})
		// Exactly ONE owner goroutine calls reapPending (the real lane model),
		// while concurrent transport goroutines publish stUnwritten / drop refs.
		go func() {
			defer close(reaperDone)
			for {
				select {
				case <-stopReap:
					l.reapPending()
					return
				default:
					l.reapPending()
				}
			}
		}()
		for i, pb := range batches {
			wg.Add(1)
			go func(i int, pb *laneBatch) {
				defer wg.Done()
				<-start
				pb.setResultForAttempt(nil, stUnwritten, 1)
				if i%3 == 0 {
					pb.sendRefs.Add(-1) // transport ref release
				}
			}(i, pb)
		}
		close(start)
		wg.Wait()
		close(stopReap)
		<-reaperDone
		// Finish any remaining -> all must be recycled and pending empty.
		for _, pb := range batches {
			pb.setResultForAttempt(nil, stDurable, 1)
			pb.state.Store(stDurable)
			pb.pendingSegs = 0
			for pb.sendRefs.Load() > 0 {
				pb.sendRefs.Add(-1)
			}
		}
		l.reapPending()
		if len(l.pending) != 0 {
			t.Fatalf("expected empty pending after final reap, got %d", len(l.pending))
		}
	}
}

// P0-2: two consecutive REAL writeStream attempts on the SAME laneBatch.
// Attempt 1 sends fully and is refused (429) -> stUnwritten. Attempt 2 only
// gets its header read when a bogus early ACK(1) arrives -> MUST NOT become durable.
func TestRetrySendStateIsolatedPerAttempt(t *testing.T) {
	l := &tableLane{wake: make(chan struct{}, 1)}
	pb := &laneBatch{lane: l, buf: make([]byte, 4096), pendingSegs: 1}
	pb.state.Store(stUnwritten)

	pr1, pw1 := io.Pipe()
	s1 := &writeStream{
		pr: pr1, pw: pw1, done: make(chan struct{}), cancel: func() {},
		sendCh: make(chan *inflightBatch, 4), infl: make(map[uint64]*inflightBatch), reqID: "r1",
	}
	go s1.sendLoop()
	if !testSubmitStream(s1, pb) {
		t.Fatal("submit 1 failed")
	}
	var hdr [wire.StreamHeaderLen]byte
	io.ReadFull(pr1, hdr[:])
	io.CopyN(io.Discard, pr1, 4096)
	errBody := []byte(problemForClient(429, "QUOTA", "batch_quota", "r1"))
	s1.recvLoop(&http.Response{
		Header: http.Header{"X-Request-Id": []string{"r1"}},
		Body:   io.NopCloser(bytes.NewReader(wire.AppendStreamFrame(nil, wire.StreamError, 1, errBody))),
	})
	if pb.state.Load() != stUnwritten {
		s1.shutdown(nil)
		t.Fatalf("attempt 1 expected stUnwritten, got %d", pb.state.Load())
	}

	pr2, pw2 := io.Pipe()
	s2 := &writeStream{
		pr: pr2, pw: pw2, done: make(chan struct{}), cancel: func() {},
		sendCh: make(chan *inflightBatch, 4), infl: make(map[uint64]*inflightBatch), reqID: "r2",
	}
	go s2.sendLoop()
	defer s2.shutdown(nil)
	defer pw2.Close()
	if !testSubmitStream(s2, pb) {
		t.Fatal("submit 2 failed")
	}
	io.ReadFull(pr2, hdr[:]) // ONLY header consumed on retry
	s2.recvLoop(&http.Response{
		Header: http.Header{"X-Request-Id": []string{"r2"}},
		Body:   io.NopCloser(bytes.NewReader(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil))),
	})
	if pb.state.Load() != stUnknown {
		t.Fatalf("FAIL P0-2: retry body unread (0/4096), expected stUnknown, got state=%d (1=durable)", pb.state.Load())
	}

	// Late event from OLD stream s1 AFTER attempt 2 is active must not touch s2's attempt.
	pb3 := &laneBatch{lane: l, buf: make([]byte, 64), pendingSegs: 1}
	pb3.attemptID = 5
	pb3.state.Store(stQueued)
	if pb3.setResultForAttempt(nil, stDurable, 3) { // stale attemptID=3
		t.Fatal("stale attempt result must be ignored")
	}
	if pb3.state.Load() != stQueued {
		t.Fatal("stale attempt mutated current state")
	}
	_ = pw1.Close()
	_ = pw2.Close()
}

// testSubmitStream simulates lane's per-attempt generation assignment for direct stream tests.
func testSubmitStream(s *writeStream, pb *laneBatch) bool {
	pb.resMu.Lock()
	pb.attemptID++
	att := pb.attemptID
	pb.state.Store(stQueued)
	pb.resMu.Unlock()
	return s.submitAttempt(pb, att)
}
