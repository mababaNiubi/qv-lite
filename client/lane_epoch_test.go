package client

import (
	"math"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

func TestLaneRejectDuringReopen(t *testing.T) {
	c, cancel := newMockLaneClient(newMockEngine())
	defer cancel()
	c.streamOff = false
	l := &tableLane{c: c, wake: make(chan struct{}, 1)}
	a, b := &laneBatch{lane: l}, &laneBatch{lane: l}
	l.pending = []*laneBatch{a, b}
	b.state.Store(stUnwritten)
	mk := func() *writeStream {
		return &writeStream{done: make(chan struct{}), sendCh: make(chan *inflightBatch, 4), infl: make(map[uint64]*inflightBatch)}
	}
	old, next := mk(), mk()
	c.stream = old
	if !l.trySend(a) {
		t.Fatal("initial submit")
	}
	ib := <-old.sendCh
	old.seq = 1
	ib.seq = 1
	ib.sendDone = true
	old.infl[1] = ib
	old.releaseSendRef(a)
	// Hold connection acquisition until B has passed A in the dispatch scan.
	c.streamOpenMu.Lock()
	done := make(chan struct{})
	go func() { l.dispatchPending(); close(done) }()
	until := time.Now().Add(time.Second)
	for b.state.Load() != stQueued {
		if time.Now().After(until) {
			c.streamOpenMu.Unlock()
			t.Fatal("not queued")
		}
		time.Sleep(time.Millisecond)
	}
	old.shutdown(&streamFault{seq: 1, rejected: true, err: &Error{Status: 429, rejected: true}})
	c.streamMu.Lock()
	c.stream = next
	c.streamMu.Unlock()
	c.streamOpenMu.Unlock()
	<-done
	if len(next.sendCh) > 0 || a.state.Load() != stUnwritten {
		t.Fatal("B submitted on new stream before rejected A")
	}
	l.dispatchPending()
	a.nextAt = time.Now().Add(-time.Second)
	b.nextAt = a.nextAt
	l.dispatchPending()
	if len(next.sendCh) != 2 || (<-next.sendCh).pb != a || (<-next.sendCh).pb != b {
		t.Fatal("expected replay A then B")
	}
}

func TestLaneFallbackWithPendingRetries(t *testing.T) {
	m := newMockEngine()
	c, cancel := newMockLaneClient(m)
	defer cancel()
	l := &tableLane{c: c, wake: make(chan struct{}, 1)}
	for _, v := range []float64{7, 9} {
		buf, err := wire.Encode(nil, wire.Batch{DB: "d", Table: "t", Kind: "float", Rows: []wire.Row{{Tag: "k", Time: 100, Bits: math.Float64bits(v)}}})
		if err != nil {
			t.Fatal(err)
		}
		p := &laneBatch{lane: l, buf: buf, rows: 1}
		p.state.Store(stUnwritten)
		l.pending = append(l.pending, p)
	}
	until := time.Now().Add(time.Second)
	for len(l.pending) > 0 {
		l.step()
		if time.Now().After(until) {
			t.Fatalf("POST stalled, pending=%d", len(l.pending))
		}
		if len(l.pending) > 0 {
			select {
			case <-l.wake:
			case <-time.After(time.Millisecond * 10):
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.admitted) != 2 || m.admitted[0] != 7 || m.admitted[1] != 9 {
		t.Fatal(m.admitted)
	}
}

func TestLaneUnavailableBudget(t *testing.T) {
	c, cancel := newMockLaneClient(newMockEngine())
	defer cancel()
	l := &tableLane{c: c, usePOST: true, postIn: []*postSlot{{}}}
	a := &laneBatch{lane: l, retryStart: time.Now().Add(-time.Minute), nextAt: time.Now().Add(-time.Second)}
	a.state.Store(stUnwritten)
	l.pending = []*laneBatch{a}
	l.dispatchPending()
	if a.state.Load() != stUnknown {
		t.Fatal("expired queued retry still pending")
	}
}

// A sender can dequeue B just before shutdown and reach the closed check
// after the rest of the stream is drained. A and C are already retryable.
// Starting A on the new connection too early lets its fast path skip B.
func TestLaneWaitsForDequeuedAttempt(t *testing.T) {
	c, cancel := newMockLaneClient(newMockEngine())
	defer cancel()
	c.streamOff = false
	next := &writeStream{sendCh: make(chan *inflightBatch, 3)}
	c.stream = next
	l := &tableLane{c: c, wake: make(chan struct{}, 1)}
	a, b, d := &laneBatch{lane: l}, &laneBatch{lane: l}, &laneBatch{lane: l}
	a.state.Store(stUnwritten)
	d.state.Store(stUnwritten)
	l.pending = []*laneBatch{a, b, d}
	l.dispatchPending()
	if len(next.sendCh) != 0 {
		t.Fatal("entered new stream before B was classified")
	}
	b.setResultForAttempt(nil, stUnwritten, 0)
	a.nextAt = time.Now().Add(-time.Second)
	l.dispatchPending()
	if len(next.sendCh) != 3 {
		t.Fatal("incomplete replay")
	}
	for i, pb := range l.pending {
		if (<-next.sendCh).pb != pb {
			t.Fatalf("replay out of order at %d", i)
		}
	}
}
