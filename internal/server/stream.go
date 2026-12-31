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
// Invariants:
//   - One reader goroutine reads frames strictly in sequence and calls
//     appendView (engine Write*Batch) synchronously before reading the next
//     data frame. A later batch can never enter engine ingest before an
//     earlier one, without HTTP 102 or per-batch HTTP round trips.
//   - The handler goroutine alone writes response frames (StreamAck / StreamError).
//   - At most maxStreamInFlight batches are unconfirmed per stream, bounded by
//     fixed slots (ringFree) and by HTTP/2 flow control. Memory stays bounded
//     even when WAL sync is slow.
//   - Durable progress comes only from syncGroup round results; acks carry the
//     contiguous durable prefix of submitted batch sequence numbers.
//   - When the client half-closes cleanly, the server confirms and acks every
//     batch it read from the body before ending the response. Clean end of
//     response body therefore means every written batch is durable.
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
	seq     uint64 // failed batch sequence (or next expected sequence)
	eof     bool   // client half-closed; drain everything submitted
	unknown bool   // batch may have been appended; outcome uncertain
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
		pending   []int
		ackSeq    uint64
		lastSent  uint64
		terminal  *streamFault
		lastTouch = time.Now()
	)
	for i := 0; i < maxStreamInFlight; i++ {
		ringFree <- i
	}

	go func() {
		defer close(readDone)
		s.streamRead(ctx, r, rc, hash, ring, ringFree, doneCh, newSubs, pingCh, faultCh)
	}()

	// Stop the reader and wait for it before releasing every held per-batch
	// quota ticket. After readDone, the reader no longer touches ring/newSubs,
	// so this cleanup is race-free; release is idempotent for already-acked slots.
	defer func() {
		cancel()
		_ = r.Body.Close()
		select {
		case <-readDone:
		case <-time.After(2 * time.Second):
		}
		for i := range ring {
			ring[i].ticket.release()
		}
	}()

	fc := faultCh
	drainTimer := time.NewTimer(streamDrainTimeout)
	drainTimer.Stop()
	defer drainTimer.Stop()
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

	// drainReady moves contiguous durable completions into cumulative acks
	// and stops at the first failed round without crossing the gap.
	drainReady := func() bool {
		for {
			select {
			case idx := <-newSubs:
				pending = append(pending, idx)
			default:
				goto drainedSubs
			}
		}
	drainedSubs:
		for {
			select {
			case res := <-doneCh:
				doneFlags[res.idx] = true
				ring[res.idx].err = res.err
			default:
				goto drainedDone
			}
		}
	drainedDone:
		for len(pending) > 0 {
			head := pending[0]
			if !doneFlags[head] {
				break
			}
			if ring[head].err != nil {
				seq := ring[head].seq
				s.obs.unknown.Add(1)
				_ = writeFrame(wire.StreamError, seq, problemJSON(503, "WRITE_UNKNOWN", "sync", o.id))
				o.trace.status = 503
				return false
			}
			pending = pending[1:]
			doneFlags[head] = false
			s.obs.confirmed.Add(uint64(ring[head].rows))
			s.obs.batches.Add(1)
			ring[head].ticket.release()
			ackSeq = ring[head].seq
			ringFree <- head
		}
		if ackSeq > lastSent {
			if !writeFrame(wire.StreamAck, ackSeq, nil) {
				return false
			}
			lastSent = ackSeq
		}
		return true
	}

	for {
		if terminal != nil {
			// Reader stopped at terminal.seq and never appended it (or any
			// higher sequence). All preceding sequences are in pending and
			// are either still confirming or already acked above.
			if len(pending) == 0 {
				if terminal.eof {
					// Clean half-close: every batch read from body is durable.
					o.trace.status = 200
					return
				}
				payload := problemJSON(terminal.status, terminal.code, terminal.reason, o.id)
				if terminal.unknown {
					payload = problemJSON(503, "WRITE_UNKNOWN", terminal.reason, o.id)
				}
				_ = writeFrame(wire.StreamError, terminal.seq, payload)
				o.trace.status = terminal.status
				if terminal.status == 401 || terminal.status == 403 {
					s.obs.denied.Add(1)
				} else if terminal.status == 429 || terminal.status == 507 {
					s.obs.limited.Add(1)
				}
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
			if !drainReady() {
				return
			}
		case <-readDone:
			// Ensure a fault or EOF queued just before reader exit is handled.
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
			if terminal == nil {
				// Reader exited without a fault (ctx canceled).
				return
			}
			if !drainReady() {
				return
			}
			readDone = nil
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
			if !drainReady() {
				return
			}
		case idx := <-newSubs:
			pending = append(pending, idx)
		}
	}
}

func (s *Server) streamRead(ctx context.Context, r *http.Request, rc *http.ResponseController, hash string, ring []streamSlot, ringFree chan int, doneCh chan<- streamResult, newSubs chan<- int, pingCh chan<- struct{}, faultCh chan<- streamFault) {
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
			faultCh <- streamFault{status: 400, code: "BODY", seq: seq, reason: "short_body"}
			return
		}
		expected++

		// Acquire one bounded in-flight slot before engine append. Slots are
		// only recycled on StreamAck, so ring slot contents cannot be overwritten
		// before the ack writer consumed them.
		var slotIdx int
		select {
		case slotIdx = <-ringFree:
		case <-ctx.Done():
			return
		}

		b, e := wire.Parse(body)
		if e != nil {
			faultCh <- streamFault{status: 400, code: "INVALID_BATCH", seq: seq, reason: "format"}
			return
		}
		u, ok := s.identity(hash, false)
		if !ok {
			faultCh <- streamFault{status: 401, code: "UNAUTHORIZED", seq: seq, reason: "revoked"}
			return
		}
		ticket, qerr := s.gov.waitBatchQuota(ctx, u.account.ID, b.DB, b.Table)
		if qerr != nil {
			if ctx.Err() != nil {
				return
			}
			s.obs.streamRejected.Add(1)
			faultCh <- streamFault{status: 429, code: "QUOTA", seq: seq, reason: "batch_quota"}
			return
		}
		h, _, status, code := s.resolve(nil, u, b.DB, b.Table, insertRows, "ACCESS_DENIED")
		if status != 0 {
			ticket.release()
			s.obs.streamRejected.Add(1)
			faultCh <- streamFault{status: status, code: code, seq: seq, reason: resolveReason(status)}
			return
		}
		if string(h.kind) != b.Kind {
			ticket.release()
			faultCh <- streamFault{status: 422, code: "TYPE_MISMATCH", seq: seq}
			return
		}
		if s.draining.Load() || s.failed.Load() || s.recoveryRequired(b.DB) || s.storageBlocked.Load() {
			ticket.release()
			st, cd := 503, "RECOVERY_REQUIRED"
			if s.storageBlocked.Load() {
				st, cd = 507, "LOW_DISK"
			} else if s.draining.Load() {
				cd = "DRAINING"
			}
			faultCh <- streamFault{status: st, code: cd, seq: seq}
			return
		}
		if ctx.Err() != nil {
			ticket.release()
			return
		}

		// Bound concurrent engine append across POST and stream writers.
		// Wait on the stream context instead of rejecting with 429.
		if s.dataSlots != nil {
			select {
			case s.dataSlots <- struct{}{}:
			case <-ctx.Done():
				ticket.release()
				return
			}
		}
		err = s.appendView(h, b)
		if s.dataSlots != nil {
			<-s.dataSlots
		}
		if err != nil {
			ticket.release()
			s.recordWriteError(b.DB, err)
			s.obs.unknown.Add(1)
			faultCh <- streamFault{status: 503, code: "WRITE_UNKNOWN", seq: seq, unknown: true}
			return
		}

		ring[slotIdx].seq = seq
		ring[slotIdx].rows = b.Len()
		ring[slotIdx].err = nil
		ring[slotIdx].ticket = ticket
		s.commits.submit(tableSync{h.db, h.table, &s.commits.publishNS}, func(syncErr error) {
			doneCh <- streamResult{idx: slotIdx, err: syncErr}
		})
		// Non-blocking by construction: newSubs capacity equals the maximum
		// number of simultaneously borrowed ring slots.
		newSubs <- slotIdx
	}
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
