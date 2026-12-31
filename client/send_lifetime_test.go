package client

import (
	"io"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Keep the pipe open at the header/body boundary. A dropped response
// publishes stUnknown. The lane can then retire its last segment immediately.
func TestReviewSendLifetime(t *testing.T) {
	pr, pw := io.Pipe()
	s := &writeStream{
		pr: pr, pw: pw, done: make(chan struct{}), cancel: func() {},
		sendCh: make(chan *inflightBatch, 1), infl: make(map[uint64]*inflightBatch),
	}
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
	// In the ordinary SDK this call runs on the response/close goroutine.
	s.shutdown(nil)
	if pb.state.Load() != stUnknown {
		t.Fatal("write outcome must remain unknown")
	}
	pb.pendingSegs--
	l.retireIfDone(pb)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sender failed to exit")
	}
}
