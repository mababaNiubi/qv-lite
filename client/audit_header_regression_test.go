package client

import (
	"bytes"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"io"
	"net/http"
	"testing"
	"time"
)

// The reader consumes only the frame header. The body cannot possibly have
// reached the server. Simulate an invalid ACK at exactly this boundary.
func TestAuditHeaderOnly(t *testing.T) {
	pr, pw := io.Pipe()
	s := &writeStream{pr: pr, pw: pw, done: make(chan struct{}), cancel: func() {},
		sendCh: make(chan *inflightBatch, 1), infl: make(map[uint64]*inflightBatch)}
	l := &tableLane{wake: make(chan struct{}, 1)}
	pb := &laneBatch{lane: l, buf: make([]byte, 4096), pendingSegs: 1}
	done := make(chan struct{})
	go func() { defer close(done); s.sendLoop() }()
	defer s.shutdown(nil)
	if !testSubmitStream(s, pb) {
		t.Fatal("not submitted")
	}
	var hdr [wire.StreamHeaderLen]byte
	if _, e := io.ReadFull(pr, hdr[:]); e != nil {
		t.Fatal(e)
	}
	response := &http.Response{Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(wire.AppendStreamFrame(nil, wire.StreamAck, 1, nil)))}
	s.recvLoop(response)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("sender did not exit")
	}
	t.Logf("body consumed=0/4096 durable=%v unknown=%v", pb.state.Load() == stDurable, pb.state.Load() == stUnknown)
	if pb.state.Load() != stUnknown {
		t.Fail()
	}
}
