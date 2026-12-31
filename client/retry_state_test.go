package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Early ACK arrives before pipe body write completes -> stays stQueued while
// sendDone is false, then becomes stDurable once body write finishes, and the
// lane receives its notification after stDurable is published.
func TestEarlyAckSettlesAfterBodyWriteAndNotifiesLane(t *testing.T) {
	prIn, pwIn := io.Pipe()
	prOut, pwOut := io.Pipe()
	s := &writeStream{
		done: make(chan struct{}), cancel: func() {}, reqID: "ack-r",
		infl: make(map[uint64]*inflightBatch), pr: prOut, pw: pwOut,
		sendCh: make(chan *inflightBatch, 4),
	}
	l := &tableLane{wake: make(chan struct{}, 8)}
	pb := &laneBatch{lane: l, buf: make([]byte, 128), pendingSegs: 1}
	go s.sendLoop()
	testSubmitStream(s, pb)

	hdr := make([]byte, wire.StreamHeaderLen)
	if _, err := io.ReadFull(prOut, hdr); err != nil {
		t.Fatal(err)
	}
	// Feed ACK(1) through real recvLoop; keep response body open so stream stays live.
	go func() { pwIn.Write(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil)) }()
	go s.recvLoop(&http.Response{Header: http.Header{}, Body: prIn})

	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		acked := s.infl[1] != nil && s.infl[1].acked
		s.mu.Unlock()
		if acked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ACK not processed")
		}
		time.Sleep(time.Millisecond)
	}
	if pb.state.Load() == stDurable {
		t.Fatal("batch became durable before body write completed")
	}
	// Drain remaining body -> sendLoop finishes pw.Write and settles ACK.
	rest, err := io.CopyN(io.Discard, prOut, int64(len(pb.buf)))
	if err != nil || rest != int64(len(pb.buf)) {
		t.Fatalf("body read len=%d err=%v", rest, err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-l.wake:
			if pb.state.Load() == stDurable {
				goto sawDurableOnWake
			}
		case <-time.After(5 * time.Millisecond):
			if pb.state.Load() == stDurable {
				goto sawDurableOnWake
			}
		}
	}
	t.Fatalf("lane never observed stDurable after early ACK + body write")
sawDurableOnWake:
	s.shutdown(nil)
	pwIn.Close()
	pwOut.Close()
}

// Early ACK followed by pipe write failure must yield stUnknown (never durable).
func TestEarlyAckThenPipeWriteFailureIsUnknown(t *testing.T) {
	prIn, pwIn := io.Pipe()
	prOut, pwOut := io.Pipe()
	s := &writeStream{
		done: make(chan struct{}), cancel: func() {}, reqID: "f1",
		infl: make(map[uint64]*inflightBatch), pr: prOut, pw: pwOut,
		sendCh: make(chan *inflightBatch, 4),
	}
	l := &tableLane{wake: make(chan struct{}, 4)}
	pb := &laneBatch{lane: l, buf: make([]byte, 4096), pendingSegs: 1}
	go s.sendLoop()
	testSubmitStream(s, pb)
	hdr := make([]byte, wire.StreamHeaderLen)
	io.ReadFull(prOut, hdr)
	// Record ACK(1) while body is stuck in pipe.
	s.mu.Lock()
	s.acks = 1
	s.infl[1].acked = true
	s.settleReadyAcksListLocked()
	s.mu.Unlock()
	if pb.state.Load() != stQueued {
		t.Fatalf("must not be durable before sendDone, got %d", pb.state.Load())
	}
	pwOut.CloseWithError(io.ErrClosedPipe)
	prIn.Close()
	pwIn.Close()
	s.shutdown(nil)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && pb.state.Load() != stUnknown {
		time.Sleep(time.Millisecond)
	}
	if pb.state.Load() != stUnknown {
		t.Fatalf("expected stUnknown after pipe failure with early ACK, got %d", pb.state.Load())
	}
}

func newClosedPipe(t *testing.T) (*io.PipeReader, *io.PipeWriter) {
	t.Helper()
	pr, pw := io.Pipe()
	pw.Close()
	t.Cleanup(func() { pr.Close() })
	return pr, pw
}

func TestStreamAckBoundsAndRegressions(t *testing.T) {
	// Over-range ACK (seq=5 > s.seq=2) via recvLoop -> unconfirmed batch becomes ErrUnknown.
	pb3 := &laneBatch{lane: &tableLane{wake: make(chan struct{}, 1)}, buf: make([]byte, 8), attemptID: 1}
	pb3.state.Store(stQueued)
	pr3, pw3 := newClosedPipe(t)
	s3 := &writeStream{done: make(chan struct{}), cancel: func() {}, reqID: "q", seq: 2,
		pr: pr3, pw: pw3, infl: map[uint64]*inflightBatch{1: {seq: 1, attemptID: 1, pb: pb3, sendDone: true}}}
	s3.recvLoop(&http.Response{Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(wire.AppendStreamFrame(nil, wire.StreamAck, 5, nil)))})
	if pb3.state.Load() != stUnknown {
		t.Fatalf("over-range ACK must cause ErrUnknown, got %d", pb3.state.Load())
	}

	// ACK 1 (settles A durable) followed by regressive ACK 0 -> A stays durable, B becomes unknown on close.
	pbA := &laneBatch{lane: &tableLane{wake: make(chan struct{}, 1)}, buf: make([]byte, 8), attemptID: 11}
	pbB := &laneBatch{lane: &tableLane{wake: make(chan struct{}, 1)}, buf: make([]byte, 8), attemptID: 12}
	pbA.state.Store(stQueued)
	pbB.state.Store(stQueued)
	pr4, pw4 := newClosedPipe(t)
	s4 := &writeStream{done: make(chan struct{}), cancel: func() {}, reqID: "q", seq: 2,
		pr: pr4, pw: pw4, infl: map[uint64]*inflightBatch{1: {seq: 1, attemptID: 11, pb: pbA, sendDone: true}, 2: {seq: 2, attemptID: 12, pb: pbB, sendDone: true}}}
	frames := append(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil), wire.AppendStreamFrame(nil, wire.StreamAck, 0, nil)...)
	s4.recvLoop(&http.Response{Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(frames))})
	if pbA.state.Load() != stDurable || pbB.state.Load() != stUnknown {
		t.Fatalf("ACK 1 then regressing ACK 0: A must stay durable, B unknown; got A=%d B=%d", pbA.state.Load(), pbB.state.Load())
	}

	// Contradictory StreamError(seq=1) AFTER ACK(1) already settled A durable -> B must be ErrUnknown, never replayed.
	pbC := &laneBatch{lane: &tableLane{wake: make(chan struct{}, 1)}, buf: make([]byte, 8), attemptID: 21}
	pbD := &laneBatch{lane: &tableLane{wake: make(chan struct{}, 1)}, buf: make([]byte, 8), attemptID: 22}
	pbC.state.Store(stQueued)
	pbD.state.Store(stQueued)
	pr5, pw5 := newClosedPipe(t)
	s5 := &writeStream{done: make(chan struct{}), cancel: func() {}, reqID: "q", seq: 2,
		pr: pr5, pw: pw5, infl: map[uint64]*inflightBatch{1: {seq: 1, attemptID: 21, pb: pbC, sendDone: true}, 2: {seq: 2, attemptID: 22, pb: pbD, sendDone: true}}}
	frames2 := append(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil), wire.AppendStreamFrame(nil, wire.StreamError, 1, []byte(problemForClient(429, "QUOTA", "q", "q")))...)
	s5.recvLoop(&http.Response{Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(frames2))})
	if pbC.state.Load() != stDurable || pbD.state.Load() != stUnknown {
		t.Fatalf("ACK(1) then Error(1): expected A durable, B unknown, got A=%d B=%d", pbC.state.Load(), pbD.state.Load())
	}
}

// Client context cancel with blocked POSTs + concurrent writer Close must all
// terminate within bounded time.
func TestCloseAndCancelWithNetworkResetNoHang(t *testing.T) {
	m := newMockEngine()
	c, cancel := newMockLaneClient(m)
	defer c.Close()
	m.blockCh = make(chan struct{})
	ctx := context.Background()
	tab := Table{DB: "d", Name: "t", Kind: "float"}
	w1, _ := c.NewWriter(tab, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	w2, _ := c.NewWriter(tab, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})

	var wg sync.WaitGroup
	for _, w := range []*Writer{w1, w2} {
		wg.Add(1)
		go func(w *Writer) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if err := w.Append(ctx, []Point{Float("k", int64(i+1), float64(i))}); err != nil {
					return
				}
			}
		}(w)
	}
	time.Sleep(20 * time.Millisecond)
	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Append goroutines hung after Client context cancel")
	}
	close(m.blockCh)
	for _, w := range []*Writer{w1, w2} {
		cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = w.Close(cctx)
		ccancel()
	}
}

// One Writer's non-retryable refusal (403) must not block another Writer on the same lane.
func TestFailedBatchDoesNotHangOtherWriters(t *testing.T) {
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rid := "r403"
		hdr := http.Header{}
		hdr.Set("X-Request-ID", rid)
		b, _ := io.ReadAll(req.Body)
		v, _ := wire.Parse(b)
		rows, _ := v.DecodeInto(nil)
		if len(rows) > 0 && rows[0].Tag == "bad" {
			hdr.Set("Content-Type", "application/problem+json")
			return &http.Response{StatusCode: 403, Header: hdr, Body: io.NopCloser(bytes.NewReader([]byte(problemJSONClient(403, "ACCESS_DENIED", "forbidden", rid))))}, nil
		}
		hdr.Set("Content-Type", "application/json")
		body := `{"written":` + itoa(len(rows)) + `,"outcome":"durable","request_id":"` + rid + `"}`
		return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(bytes.NewReader([]byte(body)))}, nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &Client{http: hc, streamHTTP: hc, url: "https://mock.local/api/v2/", token: "t", root: ctx, cancel: cancel, lanes: make(map[Table]*tableLane), streamOff: true}
	defer c.Close()
	tab := Table{DB: "d", Name: "t", Kind: "float"}
	wb, _ := c.NewWriter(tab, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	wg, _ := c.NewWriter(tab, WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer ccancel()
	wb.Append(cctx, []Point{Float("bad", 1, 1)})
	wg.Append(cctx, []Point{Float("good", 1, 1)})
	wg.Append(cctx, []Point{Float("good", 2, 2)})
	eBad := wb.Close(cctx)
	eGood := wg.Close(cctx)
	if eGood != nil || wg.Confirmed() != 2 {
		t.Fatalf("healthy writer on same lane was blocked by another writer's 403: err=%v confirmed=%d", eGood, wg.Confirmed())
	}
	var re *Error
	if !errors.As(eBad, &re) || re.Status != 403 || wb.Confirmed() != 0 {
		t.Fatalf("bad writer expected explicit 403 with 0 confirmed, got err=%v confirmed=%d", eBad, wb.Confirmed())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
