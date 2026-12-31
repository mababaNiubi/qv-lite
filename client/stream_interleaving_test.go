package client

import (
	"bytes"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// ACK arriving before local sendLoop publishes sendDone is deferred until
// sendDone becomes true; and an error boundary pointing at a batch whose body
// has NOT finished local pipe write must NOT trigger replay (ErrUnknown).
func TestStreamEarlyAckAndPartialSendInvariants(t *testing.T) {
	// Case A: ACK arrives for batch 1 while sendDone == false.
	{
		pr, pw := io.Pipe()
		s := &writeStream{
			done: make(chan struct{}), cancel: func() {}, reqID: "r1",
			infl: make(map[uint64]*inflightBatch), pr: pr, pw: pw,
		}
		s.seq = 1
		l := &tableLane{wake: make(chan struct{}, 1)}
		pb := &laneBatch{lane: l, buf: make([]byte, 32), pendingSegs: 1}
		pb.state.Store(stQueued)
		s.infl[1] = &inflightBatch{seq: 1, attemptID: 1, pb: pb}

		// Preload StreamAck(1) and close the body stream so recvLoop returns.
		resp := &http.Response{
			Header: http.Header{"X-Request-Id": []string{"r1"}},
			Body:   io.NopCloser(bytes.NewReader(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil))),
		}
		s.recvLoop(resp) // recvLoop's deferred shutdown runs before sendDone is set -> batch is stUnknown, never durable!
		if pb.state.Load() == stDurable {
			t.Fatal("batch became durable without local sendDone")
		}
	}

	// Case B: direct deferred-settlement unit check (recvLoop keeps connection open while ACK arrives).
	{
		prIn, pwIn := io.Pipe() // peer -> client response
		_, pwOut := io.Pipe()   // unused client request pipe
		prOut, _ := io.Pipe()
		s := &writeStream{
			done: make(chan struct{}), cancel: func() {}, reqID: "r2",
			infl: make(map[uint64]*inflightBatch), pr: prOut, pw: pwOut,
		}
		l := &tableLane{wake: make(chan struct{}, 1)}
		pb := &laneBatch{lane: l, buf: make([]byte, 16)}
		pb.attemptID = 1
		pb.state.Store(stQueued)
		s.seq = 1
		s.infl[1] = &inflightBatch{seq: 1, attemptID: 1, pb: pb}

		go func() {
			pwIn.Write(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil))
			time.Sleep(60 * time.Millisecond)
			pwIn.Close()
		}()
		go s.recvLoop(&http.Response{Header: http.Header{"X-Request-Id": []string{"r2"}}, Body: prIn})
		time.Sleep(20 * time.Millisecond) // ACK processed, sendDone still false
		if pb.state.Load() != stQueued {
			t.Fatalf("expected stQueued while sendDone false, got %d", pb.state.Load())
		}
		s.mu.Lock()
		s.infl[1].sendDone = true
		_ = s.settleReadyAcksListLocked()
		s.mu.Unlock()
		if pb.state.Load() != stDurable {
			t.Fatalf("expected stDurable once sendDone published, got %d", pb.state.Load())
		}
		s.shutdown(nil)
	}

	// Case C: A (seq=1) and B (seq=2) in flight; server refuses S=1 with a
	// trusted 429 problem AFTER reading frame 1 (our real server's contract).
	// Even if local PipeWriter.Write epilogue for frame 1 (and body of frame 2)
	// has not returned yet, the server's single sequential reader proves S=1
	// was refused before engine append and S>1 never read -> S=1 and S>1 are
	// proven unexecuted (stUnwritten), NOT downgraded to ErrUnknown by partial
	// local pipe progress. Conversely, an UNTRUSTED error body -> ErrUnknown.
	{
		pr, pw := io.Pipe()
		s := &writeStream{
			pr: pr, pw: pw, done: make(chan struct{}), cancel: func() {},
			sendCh: make(chan *inflightBatch, 1), infl: make(map[uint64]*inflightBatch), reqID: "req",
		}
		l := &tableLane{wake: make(chan struct{}, 1)}
		pb := &laneBatch{lane: l, buf: make([]byte, 4096), pendingSegs: 1}
		done := make(chan struct{})
		go func() { defer close(done); s.sendLoop() }()
		if !testSubmitStream(s, pb) {
			t.Fatal("submit failed")
		}
		var hdr [wire.StreamHeaderLen]byte
		io.ReadFull(pr, hdr[:])           // header left pipe; body partially in pipe
		go io.CopyN(io.Discard, pr, 1024) // read HALF of body (2048 bytes) only? read 1024 to keep sendDone=false

		respBody := wire.AppendStreamFrame(nil, wire.StreamError, 1, []byte(problemForClient(429, "QUOTA", "batch_quota", "req")))
		resp := &http.Response{
			Header: http.Header{"X-Request-Id": []string{"req"}, "Content-Type": []string{wire.StreamMedia}},
			Body:   io.NopCloser(bytes.NewReader(respBody)),
		}
		s.reqID = "req"
		s.recvLoop(resp)
		<-done
		if pb.state.Load() != stUnwritten {
			t.Fatalf("P1-1: explicit refusal at S=1 downgraded by partial pipe epilogue: state=%d, want stUnwritten(2)", pb.state.Load())
		}
		if pb.resultErr() == nil || pb.resultErr().Error() == "" {
			t.Fatal("S=1 should carry the explicit 429 error for lane retry policy")
		}
		_ = pw
	}

	// Untrusted error body (wrong request_id or WRITE_UNKNOWN) -> ErrUnknown, never replay.
	{
		l := &tableLane{wake: make(chan struct{}, 1)}
		pb := &laneBatch{lane: l, buf: make([]byte, 16), attemptID: 1, pendingSegs: 1}
		pb.state.Store(stQueued)
		pr, pw := io.Pipe()
		s := &writeStream{pr: pr, pw: pw, done: make(chan struct{}), cancel: func() {}, reqID: "good",
			seq: 1, infl: map[uint64]*inflightBatch{1: {seq: 1, attemptID: 1, pb: pb, sendDone: true}}}
		s.shutdown(parseStreamError([]byte(problemForClient(503, "WRITE_UNKNOWN", "sync", "good")), "good", 1, "good"))
		if pb.state.Load() != stUnknown {
			t.Fatalf("WRITE_UNKNOWN must be stUnknown, got %d", pb.state.Load())
		}

		pb2 := &laneBatch{lane: l, buf: make([]byte, 16), attemptID: 1, pendingSegs: 1}
		pb2.state.Store(stQueued)
		pr2, pw2 := io.Pipe()
		s2 := &writeStream{pr: pr2, pw: pw2, done: make(chan struct{}), cancel: func() {}, reqID: "good",
			seq: 1, acks: 0, infl: map[uint64]*inflightBatch{1: {seq: 1, attemptID: 1, pb: pb2, sendDone: true}}}
		// Wrong request_id in problem body -> parseStreamError marks unknown.
		s2.shutdown(parseStreamError([]byte(problemForClient(429, "QUOTA", "quota", "WRONG")), "good", 1, "good"))
		if pb2.state.Load() != stUnknown {
			t.Fatalf("mismatched request_id must be stUnknown, got %d", pb2.state.Load())
		}
	}
}

func problemForClient(status int, code, reason, id string) string {
	return `{"type":"about:blank","status":` + itoa(status) + `,"title":"x","code":"` + code + `","outcome":"rejected","reason":"` + reason + `","request_id":"` + id + `"}`
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
