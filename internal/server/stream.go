package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Persistent binary ingest stream over HTTP/2 (QVS1).
//
// Single admission-outcome model:
//   - One reader goroutine reads data frames strictly in sequence (seq=1,2,...)
//     and calls engine Write*Batch synchronously before reading the next frame.
//   - StreamAck(seq=K) acknowledges that all appended batches with sequence
//     <= K are persisted. Because every admission refusal is stream-terminal,
//     there are NO skipped sequence holes in durable acks: ackSeq advances
//     contiguously across non-refused appended sequences 1..K.
//   - The FIRST admission refusal at sequence S (quota timeout, permission
//     denied, type mismatch, etc.) or a fatal write/sync error terminates the
//     stream. The handler persists and sends StreamAck(S-1) for all appended
//     earlier batches BEFORE emitting StreamError(S) (with rejected or unknown
//     outcome) and returning, which immediately releases streamSlots.
//     Neither batch S nor any later batch receives a durable ACK and none of
//     batch S or later batches were passed to engine ingest.
//   - Because admission and engine append for a given sequence happen strictly
//     before reading sequence+1, a later batch on the stream NEVER crosses
//     an earlier refused batch. Resuming lane batches reschedules only proven
//     unexecuted sequences (>=S) in original order on a fresh connection.
//   - Every batch passes finalWriteCheck AFTER all blocking waits (quota and
//     processing slot) and immediately before engine append.
//   - Synchronous persistence failures are registered in the database fault
//     guard from the completion hook regardless of client connection state.
const (
	maxStreamInFlight   = 32
	streamDrainTimeout  = 30 * time.Second
	streamReadIdle      = 45 * time.Second
	streamReadBody      = 15 * time.Second
	streamWriteDeadline = 15 * time.Second
)

type streamSlot struct {
	seq    uint64
	rows   int
	ticket quotaTicket
	err    error
}

type streamFault struct {
	status  int
	code    string
	reason  string
	seq     uint64 // first sequence not persisted by server
	eof     bool   // client half-closed; drain everything submitted
	unknown bool
}

type streamResult struct {
	idx int
	err error
}

func problemJSON(status int, code, reason, id string) []byte {
	outcome := "rejected"
	if code == "WRITE_UNKNOWN" || code == "COMMIT_UNKNOWN" {
		outcome = "unknown"
	}
	m := response{
		"type": "about:blank", "status": status, "title": http.StatusText(status),
		"code": code, "outcome": outcome, "request_id": id,
	}
	if reason != "" {
		m["reason"] = reason
	}
	b, _ := json.Marshal(m)
	return b
}

func (s *Server) serveStream(o reply, r *http.Request, hash string) {
	if _, ok := s.identity(hash, false); !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	slots := s.streamSlots
	if slots == nil {
		slots = make(chan struct{}, 16)
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		s.obs.busyInflight.Add(1)
		o.fail(429, "BUSY", "streams")
		return
	}
	s.obs.streamActive.Add(1)
	defer s.obs.streamActive.Add(-1)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	rc := http.NewResponseController(o.w)
	_ = rc.EnableFullDuplex()
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})
	o.w.Header().Set("Content-Type", wire.StreamMedia)
	o.w.WriteHeader(200)
	if err := rc.Flush(); err != nil {
		return
	}

	var (
		ring      = make([]streamSlot, maxStreamInFlight)
		doneFlags = make([]bool, maxStreamInFlight)
		ringFree  = make(chan int, maxStreamInFlight)
		doneCh    = make(chan streamResult, maxStreamInFlight)
		newSubs   = make(chan int, maxStreamInFlight)
		pingCh    = make(chan struct{}, 1)
		faultCh   = make(chan streamFault, 1)
		readDone  = make(chan struct{})
		pending   []int // sequence-ordered indices of appended unacknowledged batches
		ackSeq    uint64
		lastSent  uint64
		terminal  *streamFault
		lastTouch = time.Now()
	)
	inflightG := &streamInflightTracker{rows: make(map[int]int)}
	for i := 0; i < maxStreamInFlight; i++ {
		ringFree <- i
	}

	go func() {
		defer close(readDone)
		s.streamRead(ctx, r, rc, hash, ring, ringFree, doneCh, newSubs, pingCh, faultCh, inflightG)
	}()

	// Always wait on the reader before touching ring tickets; readDone is a
	// separate local channel variable (never overwritten to nil), so after
	// normal reader exit this select returns immediately without a 2s stall.
	defer func() {
		cancel()
		_ = r.Body.Close()
		select {
		case <-readDone:
		case <-time.After(2 * time.Second):
		}
		// Release local in-flight gauge contribution accurately by computing
		// remaining owned slot rows tracked in pending/inflightG under handler.
		inflightG.removeAll(s)
		for i := range ring {
			ring[i].ticket.release()
		}
	}()

	fc := faultCh
	drainTimer := time.NewTimer(streamDrainTimeout)
	drainTimer.Stop()
	defer drainTimer.Stop()
	// Normal acks/refusals/terminations wake the loop immediately via channels;
	// tick is only a slow safety heartbeat for idle keepalive.
	tick := time.NewTicker(3 * time.Second)
	defer tick.Stop()
	frameBuf := make([]byte, 0, 256)

	writeFrame := func(typ byte, seq uint64, payload []byte) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(streamWriteDeadline))
		frameBuf = wire.AppendStreamFrame(frameBuf[:0], typ, seq, payload)
		if _, err := o.w.Write(frameBuf); err != nil {
			return false
		}
		if err := rc.Flush(); err != nil {
			return false
		}
		lastTouch = time.Now()
		return true
	}

	// releaseSlot returns slot index to pool and removes its row contribution
	// from the server-wide stream inflight gauge.
	releaseLocalSlot := func(idx int) {
		ring[idx].ticket.release()
		inflightG.remove(s, idx, ring[idx].rows)
		doneFlags[idx] = false
		ringFree <- idx
	}

	// drainReady moves contiguous durable completions into cumulative acks.
	// Since admissions are stream-terminal, ackSeq advances contiguously
	// through 1,2,... for all appended batches before any refused sequence.
	drainReady := func() bool {
		progressed := false
		for len(pending) > 0 {
			head := pending[0]
			seq := ring[head].seq
			if doneFlags[head] && ring[head].err != nil {
				if ackSeq > lastSent {
					if !writeFrame(wire.StreamAck, ackSeq, nil) {
						return false
					}
					lastSent = ackSeq
				}
				s.obs.unknown.Add(1)
				_ = writeFrame(wire.StreamError, seq, problemJSON(503, "WRITE_UNKNOWN", "sync", o.id))
				o.trace.status = 503
				// Release all local slots without acking this or higher seq.
				for _, idx := range pending {
					releaseLocalSlot(idx)
				}
				pending = nil
				return false
			}
			if terminal != nil && !terminal.eof && seq >= terminal.seq {
				// Past the rejection boundary: never emit durable ack, release slot.
				pending = pending[1:]
				releaseLocalSlot(head)
				progressed = true
				continue
			}
			if !doneFlags[head] {
				break
			}
			pending = pending[1:]
			s.obs.confirmed.Add(uint64(ring[head].rows))
			s.obs.batches.Add(1)
			ackSeq = seq
			releaseLocalSlot(head)
			progressed = true
		}
		if ackSeq > lastSent && (progressed || lastSent == 0) {
			if !writeFrame(wire.StreamAck, ackSeq, nil) {
				return false
			}
			lastSent = ackSeq
		}
		return true
	}

	for {
		if !drainReady() {
			return
		}
		if terminal != nil {
			// Emit StreamError(S) once all appended batches with seq < S are acked.
			if ackSeq == lastSent && (terminal.eof || ackSeq >= terminal.seq-1) && !hasBeforeTerminal(pending, ring, terminal.seq) {
				if terminal.eof {
					o.trace.status = 200
					return
				}
				payload := problemJSON(terminal.status, terminal.code, terminal.reason, o.id)
				if terminal.unknown || terminal.code == "WRITE_UNKNOWN" {
					payload = problemJSON(503, "WRITE_UNKNOWN", terminal.reason, o.id)
				}
				_ = writeFrame(wire.StreamError, terminal.seq, payload)
				o.trace.status = terminal.status
				if terminal.status == 401 || terminal.status == 403 {
					s.obs.denied.Add(1)
				} else if terminal.status == 429 || terminal.status == 507 {
					s.obs.limited.Add(1)
				}
				// Immediately release streamSlots and streamActive via defer.
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case fcSlot := <-fc:
			f := fcSlot
			terminal = &f
			fc = nil
			if terminal.eof {
				terminal.seq = ^uint64(0)
			}
			drainTimer.Reset(streamDrainTimeout)
		case <-readDone:
			select {
			case f := <-faultCh:
				fc = nil
				fCopy := f
				terminal = &fCopy
				if terminal.eof {
					terminal.seq = ^uint64(0)
				}
				drainTimer.Reset(streamDrainTimeout)
			default:
			}
			// NOTE: never set readDone = nil; defer waits on the same channel
			// and must not block for 2s.
			if terminal == nil {
				return
			}
		case <-drainTimer.C:
			return
		case <-pingCh:
			if !writeFrame(wire.StreamPing, 0, nil) {
				return
			}
		case <-tick.C:
			if !drainReady() {
				return
			}
			if time.Since(lastTouch) >= 9*time.Second {
				if !writeFrame(wire.StreamAck, lastSent, nil) {
					return
				}
			}
		case res := <-doneCh:
			doneFlags[res.idx] = true
			ring[res.idx].err = res.err
		case idx := <-newSubs:
			pending = append(pending, idx)
			inflightG.add(s, idx, ring[idx].rows)
		}
	}
}

func hasBeforeTerminal(pending []int, ring []streamSlot, termSeq uint64) bool {
	for _, idx := range pending {
		if ring[idx].seq < termSeq {
			return true
		}
	}
	return false
}

// streamInflightTracker tracks which ring slot indices owned by THIS stream
// are currently counted in the server-wide streamInflight gauge. Each stream
// updates the global gauge with Add deltas (never Store of a local value).
type streamInflightTracker struct {
	rows map[int]int
}

func (t *streamInflightTracker) add(s *Server, idx int, rows int) {
	t.rows[idx] = rows
	s.obs.streamInflight.Add(1)
	s.obs.streamInflightRows.Add(int64(rows))
}

func (t *streamInflightTracker) remove(s *Server, idx int, rows int) {
	if r, ok := t.rows[idx]; ok {
		delete(t.rows, idx)
		s.obs.streamInflight.Add(-1)
		s.obs.streamInflightRows.Add(-int64(r))
	}
}

func (t *streamInflightTracker) removeAll(s *Server) {
	for idx, r := range t.rows {
		s.obs.streamInflight.Add(-1)
		s.obs.streamInflightRows.Add(-int64(r))
		delete(t.rows, idx)
	}
}

func (s *Server) processStreamFrame(ctx context.Context, seq uint64, body []byte, hash string, ring []streamSlot, ringFree chan int, doneCh chan<- streamResult, newSubs chan<- int, faultCh chan<- streamFault, infl *streamInflightTracker) (keepReading bool) {
	var slotIdx int
	select {
	case slotIdx = <-ringFree:
	case <-ctx.Done():
		return false
	}
	owned := false
	ticket := quotaTicket{}
	defer func() {
		if !owned {
			ringFree <- slotIdx
			ticket.release()
		}
	}()

	failStream := func(st int, code, reason string, unknown bool) bool {
		s.obs.streamRejected.Add(1)
		faultCh <- streamFault{status: st, code: code, seq: seq, reason: reason, unknown: unknown}
		return false
	}

	b, e := wire.Parse(body)
	if e != nil {
		return failStream(400, "INVALID_BATCH", "format", false)
	}
	u, ok := s.identity(hash, false)
	if !ok {
		faultCh <- streamFault{status: 401, code: "UNAUTHORIZED", seq: seq, reason: "revoked", unknown: false}
		return false
	}
	h, scope, status, code := s.resolve(nil, u, b.DB, b.Table, insertRows, "ACCESS_DENIED")
	if status != 0 {
		return failStream(status, code, resolveReason(status), false)
	}
	if string(h.kind) != b.Kind {
		return failStream(422, "TYPE_MISMATCH", "kind", false)
	}

	qctx := context.WithValue(ctx, quotaAbortKey{}, func() bool {
		if ctx.Err() != nil {
			return false
		}
		return s.identityStillValid(hash, u.account.ID)
	})
	t, qerr := s.gov.waitBatchQuota(qctx, u.account.ID, b.DB, b.Table)
	if qerr != nil {
		if ctx.Err() != nil {
			return false
		}
		if !s.identityStillValid(hash, u.account.ID) {
			faultCh <- streamFault{status: 401, code: "UNAUTHORIZED", seq: seq, reason: "revoked", unknown: false}
			return false
		}
		// Stream-terminal 429 QUOTA: caller lane reschedules this and all
		// higher unexecuted sequences on a fresh stream in original order.
		return failStream(429, "QUOTA", "batch_quota", false)
	}
	ticket = t

	slotStart := time.Now()
	if s.dataSlots != nil {
		select {
		case s.dataSlots <- struct{}{}:
			s.obs.streamSlotWaitNS.Add(uint64(time.Since(slotStart)))
		case <-ctx.Done():
			return false
		}
	}
	slotHeld := s.dataSlots != nil
	releaseSlot := func() {
		if slotHeld {
			<-s.dataSlots
			slotHeld = false
		}
	}

	// Unified final admission check after ALL blocking waits, before engine.
	st, cd := s.finalWriteCheck(ctx, hash, u.account.ID, b.DB, b.Table, h, scope)
	if st != 0 || ctx.Err() != nil {
		releaseSlot()
		ticket.release()
		ticket = quotaTicket{}
		if ctx.Err() != nil {
			return false
		}
		return failStream(st, cd, resolveReason(st), false)
	}

	err := s.appendView(h, b)
	releaseSlot()
	if err != nil {
		ticket.release()
		ticket = quotaTicket{}
		s.recordWriteError(b.DB, err)
		s.obs.unknown.Add(1)
		faultCh <- streamFault{status: 503, code: "WRITE_UNKNOWN", seq: seq, reason: "append", unknown: true}
		return false
	}

	ring[slotIdx].seq = seq
	ring[slotIdx].rows = b.Len()
	ring[slotIdx].err = nil
	ring[slotIdx].ticket = ticket
	ticket = quotaTicket{}
	owned = true

	dbName := b.DB
	s.commits.submitRows(tableSync{h.db, h.table, &s.commits.publishNS}, uint64(b.Len()), func(syncErr error) {
		if syncErr != nil {
			s.recordWriteError(dbName, syncErr)
		}
		doneCh <- streamResult{idx: slotIdx, err: syncErr}
	})
	newSubs <- slotIdx
	return true
}

func (s *Server) streamRead(ctx context.Context, r *http.Request, rc *http.ResponseController, hash string, ring []streamSlot, ringFree chan int, doneCh chan<- streamResult, newSubs chan<- int, pingCh chan<- struct{}, faultCh chan<- streamFault, infl *streamInflightTracker) {
	expected := uint64(1)
	var body []byte
	hdr := make([]byte, wire.StreamHeaderLen)
	for {
		if ctx.Err() != nil {
			return
		}
		_ = rc.SetReadDeadline(time.Now().Add(streamReadIdle))
		if _, err := io.ReadFull(r.Body, hdr); err != nil {
			if ctx.Err() != nil {
				return
			}
			faultCh <- streamFault{eof: true}
			return
		}
		typ, seq, n, err := wire.ReadStreamHeader(hdr)
		if err != nil {
			faultCh <- streamFault{status: 400, code: "INVALID_STREAM", seq: expected, reason: "header"}
			return
		}
		if typ == wire.StreamPing {
			if n != 0 {
				faultCh <- streamFault{status: 400, code: "INVALID_STREAM", seq: expected, reason: "ping"}
				return
			}
			select {
			case pingCh <- struct{}{}:
			default:
			}
			continue
		}
		if typ != wire.StreamData || seq != expected {
			faultCh <- streamFault{status: 400, code: "INVALID_STREAM", seq: expected, reason: "seq"}
			return
		}
		_ = rc.SetReadDeadline(time.Now().Add(streamReadBody))
		if cap(body) < int(n) {
			body = make([]byte, n)
		}
		body = body[:n]
		if _, err := io.ReadFull(r.Body, body); err != nil {
			if ctx.Err() != nil {
				return
			}
			faultCh <- streamFault{status: 400, code: "BODY", seq: seq, reason: "short_body", unknown: true}
			return
		}
		expected++
		if !s.processStreamFrame(ctx, seq, body, hash, ring, ringFree, doneCh, newSubs, faultCh, infl) {
			return
		}
	}
}

func (s *Server) identityStillValid(hash, subject string) bool {
	u, ok := s.identity(hash, false)
	return ok && u.account.ID == subject
}

func (s *Server) recoveryRequired(db string) bool {
	if list := s.recovery.Load(); list != nil {
		return slices.Contains(*list, db)
	}
	return false
}

func resolveReason(status int) string {
	switch status {
	case 429:
		return "db_table_quota"
	case 403:
		return "forbidden"
	case 503:
		return "database_unavailable"
	case 404:
		return "not_found"
	}
	return ""
}
