package server

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func (s *Server) binaryWrite(o reply, r *http.Request, hash string, body []byte, permit *requestPermit) {
	b, e := wire.Parse(body)
	if e != nil {
		o.fail(400, "INVALID_BATCH")
		return
	}
	u, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, g, status, code := s.resolve(o.trace, u, b.DB, b.Table, insertRows, "ACCESS_DENIED")
	if status != 0 {
		o.fail(status, code)
		return
	}
	if string(h.kind) != b.Kind {
		o.fail(422, "TYPE_MISMATCH")
		return
	}
	if u.allowed(b.DB, b.Table, g)&insertRows == 0 {
		o.fail(403, "FORBIDDEN")
		return
	}
	if r.Context().Err() != nil {
		return
	}
	if s.rejectFailedDatabase(o, b.DB) {
		return
	}
	if s.storageBlocked.Load() {
		o.fail(507, "LOW_DISK")
		return
	}
	// Early-102 requests still hold writeInFlight (cap 16), and at most
	// pipelineCreditCap of them can run ahead without a durable receipt.
	// Quota scopes need pipelineCreditCap spare slots beyond current usage;
	// smaller quotas simply fall back to serial final receipts.
	if r.ProtoMajor == 2 && r.Header.Get("X-QV-Pipeline") == "1" &&
		s.gov.pipelineOK(o.trace) {
		select {
		case s.pipelineCredits <- struct{}{}:
			defer func() { <-s.pipelineCredits }()
			permit.accepted = o.w
		default:
		}
	}
	if e = s.writeView(permit, h, b); e != nil {
		s.recordWriteError(b.DB, e)
		o.fail(503, "WRITE_UNKNOWN")
		return
	}
	o.durable(b.Len())
}

type scanBlock struct {
	data  []byte
	count int
}

var errStreamBusy = errors.New("no streaming permit")

// Stream one snapshot. At most one queued block, one being sent and one
// being assembled. A stalled connection cannot pin the snapshot indefinitely.
func (s *Server) scan(o reply, r *http.Request, hash string, body []byte, singleBlock bool) {
	var req struct{ DB, Table, Tag, Start, End string }
	if !strictJSON(body) || !parse(body, &req) || !wire.Name(req.DB) || !wire.Name(req.Table) || !wire.Name(req.Tag) {
		o.fail(400, "INVALID_QUERY")
		return
	}
	start, e1 := timestamp(req.Start)
	end, e2 := timestamp(req.End)
	if e1 != nil || e2 != nil || start >= end {
		o.fail(400, "INVALID_RANGE")
		return
	}
	u, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, g, status, code := s.resolve(o.trace, u, req.DB, req.Table, selectRows, "ACCESS_DENIED")
	if status != 0 {
		o.fail(status, code)
		return
	}
	kind := string(h.kind)
	if !wire.ValidKind(kind) {
		o.fail(422, "UNSUPPORTED_DATA_KIND")
		return
	}
	allowed := func() bool {
		u, ok := s.identity(hash, false)
		return ok && u.allowed(req.DB, req.Table, g)&selectRows != 0
	}
	if !allowed() {
		o.fail(403, "FORBIDDEN")
		return
	}
	limits := s.gov.limits
	if limits.tooWide(start, end-1) {
		o.fail(413, "QUERY_SPAN")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	finish := s.track(o, cancel, req.DB, req.Table, "scan")
	var rows, encoded uint64
	var queue chan scanBlock
	var done chan struct{}
	var scanErr error
	var stopped bool
	defer func() {
		finish()
		if queue != nil {
			close(queue)
			<-done
		}
		s.obs.scanned.Add(rows)
		if o.trace.status != 200 {
			s.obs.aborted.Add(1)
		}
		if errors.Is(scanErr, tsdb.ErrQueryLimitExceeded) {
			s.obs.limited.Add(1)
		}
	}()
	rc := http.NewResponseController(o.w)
	var total uint64
	var header [12]byte
	writeBlock := func(block scanBlock) bool {
		if !allowed() || ctx.Err() != nil {
			if total == 0 {
				if ctx.Err() == context.Canceled {
					o.fail(409, "QUERY_CANCELLED")
				} else if ctx.Err() != nil {
					o.fail(504, "QUERY_TIMEOUT")
				} else {
					o.fail(403, "STREAM_STOPPED")
				}
			}
			return false
		}
		o.w.Header().Set("Content-Type", wire.Media)
		_ = rc.SetWriteDeadline(time.Now().Add(3 * time.Second))
		binary.LittleEndian.PutUint32(header[:], uint32(len(block.data)))
		binary.LittleEndian.PutUint64(header[4:], total)
		if _, e := o.w.Write(header[:]); e != nil {
			return false
		}
		if _, e := o.w.Write(block.data); e != nil {
			return false
		}
		// Flush before checking cancellation and permission for the terminal record.
		if rc.Flush() != nil {
			return false
		}
		// The network stall deadline should not time out disk reads between blocks.
		if deadline, ok := ctx.Deadline(); ok {
			_ = rc.SetWriteDeadline(deadline)
		}
		s.obs.streamBytes.Add(uint64(len(block.data)))
		total += uint64(block.count)
		return true
	}
	b := wire.Batch{DB: req.DB, Table: req.Table, Kind: kind, Rows: make([]wire.Row, 0, 64)}
	textBytes := 0
	send := func(final bool) error {
		if len(b.Rows) == 0 {
			return nil
		}
		data, err := wire.Encode(nil, b)
		if err != nil {
			return err
		}
		encoded += uint64(len(data))
		if limits.ScanBytes > 0 && encoded > limits.ScanBytes {
			return tsdb.ErrQueryLimitExceeded
		}
		part := scanBlock{data, len(b.Rows)}
		clear(b.Rows)
		b.Rows = b.Rows[:0]
		textBytes = 0
		if queue == nil {
			if final {
				// VisitRange released its snapshot. No worker or queue for short scans.
				stopped = !writeBlock(part)
				return nil
			}
			queue = make(chan scanBlock, 1)
			done = make(chan struct{})
			go func() {
				defer close(done)
				for block := range queue {
					if !writeBlock(block) {
						stopped = true
						cancel()
						return
					}
				}
			}()
		}
		select {
		case queue <- part:
			return nil
		default:
		}
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case queue <- part:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			s.obs.stalls.Add(1)
			return context.DeadlineExceeded
		}
	}
	scanErr = h.db.VisitRange(ctx, req.Table, req.Tag, start, end-1, func(ts int64, bits uint64, text string) error {
		if limits.ScanRows > 0 && rows >= limits.ScanRows {
			return tsdb.ErrQueryLimitExceeded
		}
		if singleBlock && (len(b.Rows) == 2048 || textBytes+len(text) > 128<<10) {
			return errStreamBusy
		}
		rows++
		// Jump to block capacity after the short window to avoid a
		// chain of reallocations and copies for a long stream.
		if len(b.Rows) == cap(b.Rows) && cap(b.Rows) < 2048 {
			full := make([]wire.Row, len(b.Rows), 2048)
			copy(full, b.Rows)
			b.Rows = full
		}
		b.Rows = append(b.Rows, wire.Row{Tag: req.Tag, Time: ts, Bits: bits, Text: text})
		textBytes += len(text)
		if !singleBlock && (len(b.Rows) == 2048 || textBytes >= 128<<10) {
			return send(false)
		}
		return nil
	})
	if scanErr == nil {
		scanErr = send(true)
	}

	if queue != nil {
		close(queue)
		<-done
		queue = nil
	}
	if stopped {
		return
	}
	// Interrupted streams never emit the terminal record.
	if scanErr != nil || ctx.Err() != nil || !allowed() {
		if total == 0 {
			switch {
			case errors.Is(scanErr, errStreamBusy):
				o.fail(429, "BUSY")
			case errors.Is(scanErr, tsdb.ErrQueryLimitExceeded):
				o.fail(413, "SCAN_LIMIT")
			case errors.Is(scanErr, tsdb.ErrTagNotFound):
				o.fail(404, "TAG_NOT_FOUND")
			case !allowed():
				o.fail(403, "FORBIDDEN")
			case ctx.Err() == context.Canceled:
				o.fail(409, "QUERY_CANCELLED")
			case ctx.Err() != nil:
				o.fail(504, "QUERY_TIMEOUT")
			default:
				o.fail(503, "SCAN_FAILED")
			}
		}
		return
	}
	o.w.Header().Set("Content-Type", wire.Media)
	binary.LittleEndian.PutUint32(header[:], 0)
	binary.LittleEndian.PutUint64(header[4:], total)
	if _, err := o.w.Write(header[:]); err == nil {
		o.trace.status = 200
	}
}
