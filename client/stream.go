package client

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Logical laneBatch states (atomic). A laneBatch belongs to exactly ONE place
// at any time: tableLane.pending, where it stays until it reaches a terminal
// business outcome and its transport buffer references are released.
const (
	stQueued    int32 = 0 // currently handed to a specific transport attempt (in-flight)
	stUnwritten int32 = 2 // proven never appended by engine; stays in l.pending for retry
	stDurable   int32 = 1 // proven persisted AND fully sent on the matching attempt
	stUnknown   int32 = 3 // outcome uncertain; never replay
	stFailed    int32 = 4 // proven refused with non-retryable rejection; fail writers
)

// laneBatch represents the LOGICAL write lifecycle across retries/connections.
type laneBatch struct {
	lane      *tableLane
	holder    *[]byte
	buf       []byte
	rows      int
	state     atomic.Int32
	err       error
	resMu     sync.Mutex // guards err, attemptID and transitions out of stQueued
	attemptID uint64     // current active attempt generation (owned by lane / resMu)
	recycled  bool       // owned by lane goroutine
	token     string     // owned by lane goroutine

	sendRefs atomic.Int32 // active references by transport I/O to pb.buf

	// Owned by lane goroutine:
	pendingSegs int
	authRetries int
	retryCount  int
	backoff     time.Duration
	nextAt      time.Time
	retryStart  time.Time
}

type streamFault struct {
	status    int
	code      string
	reason    string
	requestID string
	seq       uint64
	rejected  bool
	unknown   bool
	err       error
}

// inflightBatch represents ONE specific network send attempt on ONE writeStream.
// Its fields are touched ONLY under that writeStream's mu. Old stream events
// can never write into a newer stream's inflightBatch because objects are distinct.
type inflightBatch struct {
	attemptID uint64 // matches pb.attemptID at submission time
	seq       uint64
	pb        *laneBatch
	sendDone  bool // this attempt's PipeWriter finished writing body without error
	acked     bool // peer sent StreamAck covering this attempt's seq
}

// setResultForAttempt updates the logical batch ONLY IF it is still stQueued
// and its current attempt generation matches attemptID. Stale events from an
// older stream or an already-settled attempt are ignored (return false).
func (pb *laneBatch) setResultForAttempt(err error, st int32, attemptID uint64) bool {
	pb.resMu.Lock()
	defer pb.resMu.Unlock()
	if pb.state.Load() != stQueued || pb.attemptID != attemptID {
		return false
	}
	pb.err = err
	pb.state.Store(st)
	if st == stUnwritten && pb.lane != nil {
		pb.lane.retryGen.Add(1)
	}
	return true
}

func (pb *laneBatch) setResult(err error, st int32) bool {
	pb.resMu.Lock()
	defer pb.resMu.Unlock()
	if pb.state.Load() != stQueued {
		return false
	}
	pb.err = err
	pb.state.Store(st)
	return true
}

func (pb *laneBatch) resultErr() error {
	pb.resMu.Lock()
	defer pb.resMu.Unlock()
	return pb.err
}

// writeStream is one full-duplex HTTP/2 POST stream per Client, shared across
// table lanes. Invariants:
//   - All infl entries belong to THIS stream and carry immutable attemptID +
//     independent sendDone/acked flags. Never stored on laneBatch.
//   - A batch becomes durable only after both ib.acked and ib.sendDone are true
//     (and attemptID still matches the logical batch's current attempt).
//   - StreamError(seq=S) with strict validated rejection body is accepted as a
//     proven-unexecuted boundary for sequences >= S when S == s.acks+1 and the
//     infl window [S, s.seq] has no missing sequence numbers.
//     Proof from server implementation: streamRead is a single sequential
//     goroutine; a trusted rejection (status 400..599 with outcome=rejected) is
//     only produced after ReadFull of frame S succeeded, admission refused S
//     BEFORE appendView, and streamRead returned immediately. Server handler
//     only emits StreamError(S) after writing and flushing StreamAck(S-1).
//     Therefore on an ordered HTTP/2 response body: s.acks is already S-1,
//     frame S is proven refused before engine append, and NO frame > S was
//     ever read or executed — regardless of whether local PipeWriter.Write
//     has finished its epilogue. Sequences > S become stUnwritten (nil err),
//     S becomes stUnwritten with f.err. If S itself is not in s.infl (or holes
//     exist), we conservatively mark remaining infl stUnknown.
type writeStream struct {
	c      *Client
	token  string
	reqID  string
	mu     sync.Mutex
	closed bool
	seq    uint64 // highest sequence assigned by sendLoop
	acks   uint64 // highest cumulative durable sequence acknowledged by peer
	infl   map[uint64]*inflightBatch

	sendCh chan *inflightBatch
	done   chan struct{}
	pr     *io.PipeReader
	pw     *io.PipeWriter
	cancel context.CancelFunc

	closeOnce sync.Once
	idleStop  atomic.Bool
	lastUsed  atomic.Int64
}

func (s *writeStream) touch() {
	s.lastUsed.Store(time.Now().UnixNano())
}

func (c *Client) streamClient() *http.Client {
	return c.streamHTTP
}

func (c *Client) peekStream() *writeStream {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	if c.streamOff || c.stream == nil {
		return nil
	}
	c.stream.mu.Lock()
	closed := c.stream.closed
	c.stream.mu.Unlock()
	if closed {
		return nil
	}
	return c.stream
}

func (c *Client) getStream() *writeStream {
	c.streamOpenMu.Lock()
	defer c.streamOpenMu.Unlock()
	c.streamMu.Lock()
	if c.streamOff || c.root.Err() != nil || time.Now().Before(c.streamRetryAt) {
		c.streamMu.Unlock()
		return nil
	}
	existing := c.stream
	c.streamMu.Unlock()
	if existing != nil {
		existing.mu.Lock()
		closed := existing.closed
		existing.mu.Unlock()
		if !closed {
			return existing
		}
	}
	s, unsupported := c.openStream()

	c.streamMu.Lock()
	if unsupported {
		c.streamOff = true
		c.streamMu.Unlock()
		return nil
	}
	if s == nil {
		if c.streamRetryAt.IsZero() || time.Since(c.streamRetryAt) >= time.Second-50*time.Millisecond {
			c.streamRetryAt = time.Now().Add(time.Second)
		}
		c.streamMu.Unlock()
		return nil
	}
	s.touch()
	c.stream = s
	c.streamRetryAt = time.Time{}
	c.streamMu.Unlock()
	c.armStreamIdleTimer()
	return s
}

func (c *Client) armStreamIdleTimer() {
	c.streamIdleMu.Lock()
	defer c.streamIdleMu.Unlock()
	if c.streamIdleTimer != nil {
		c.streamIdleTimer.Stop()
	}
	wait := c.streamIdleAfter
	if wait <= 0 {
		wait = streamIdleAfter
	}
	c.streamIdleTimer = time.AfterFunc(wait, func() {
		if st := c.peekStream(); st != nil {
			if !st.closeIfIdle(wait-minDuration(wait/10, 2*time.Second)) && c.root.Err() == nil {
				c.armStreamIdleTimer()
			}
		}
	})
}

func (c *Client) openStream() (s *writeStream, unsupported bool) {
	token := c.getToken()
	ctx, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(c.root, cancel)
	pr, pw := io.Pipe()

	s = &writeStream{
		c: c, token: token, infl: make(map[uint64]*inflightBatch),
		sendCh: make(chan *inflightBatch, 64), done: make(chan struct{}),
		pr: pr, pw: pw, cancel: func() { cancel(); stop() },
	}

	respCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		req, e := http.NewRequestWithContext(ctx, "POST", c.url+"stream", pr)
		if e != nil {
			errCh <- e
			return
		}
		req.ContentLength = -1
		req.GetBody = nil
		req.Header.Set("Content-Type", wire.StreamMedia)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		r, e := c.streamClient().Do(req)
		if e != nil {
			errCh <- e
			return
		}
		respCh <- r
	}()

	var resp *http.Response
	select {
	case resp = <-respCh:
	case <-errCh:
		s.cancel()
		pr.Close()
		pw.Close()
		return nil, false
	case <-time.After(8 * time.Second):
		s.cancel()
		pr.Close()
		pw.Close()
		return nil, false
	}
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != wire.StreamMedia {
		if resp.StatusCode == 401 && c.login {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
			var p struct {
				Code, Outcome string
				ID            string `json:"request_id"`
			}
			hdrID := resp.Header.Get("X-Request-ID")
			okAuth := json.Unmarshal(b, &p) == nil && hdrID != "" && p.ID == hdrID &&
				p.Code == "UNAUTHORIZED" && p.Outcome == "rejected"
			resp.Body.Close()
			if okAuth {
				ctx2, cancel2 := context.WithTimeout(c.root, 10*time.Second)
				refErr := c.refresh(ctx2, token)
				cancel2()
				if refErr == nil {
					s.cancel()
					pr.Close()
					pw.Close()
					return c.openStream()
				}
			}
		} else {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
		}
		unsupported := resp.StatusCode == 200 || resp.StatusCode == 404 || resp.StatusCode == 405 || resp.StatusCode == 415 || resp.StatusCode == 426
		s.cancel()
		pr.Close()
		pw.Close()
		return nil, unsupported
	}
	s.reqID = resp.Header.Get("X-Request-ID")
	if s.reqID == "" {
		resp.Body.Close()
		s.cancel()
		pr.Close()
		pw.Close()
		return nil, false
	}
	go s.sendLoop()
	go s.recvLoop(resp)
	return s, false
}

func (c *Client) getToken() string {
	c.auth.RLock()
	defer c.auth.RUnlock()
	return c.token
}

func (c *Client) streamPolicyState() (bool, time.Time) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	return c.streamOff, c.streamRetryAt
}

// submitAttempt hands a fresh per-attempt inflightBatch to this stream.
// Called ONLY by the lane goroutine when assigning a new attempt generation.
func (s *writeStream) submitAttempt(pb *laneBatch, attemptID uint64) bool {
	ib := &inflightBatch{attemptID: attemptID, pb: pb}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.idleStop.Load() {
		return false
	}
	pb.sendRefs.Add(1)
	select {
	case s.sendCh <- ib:
		s.touch()
		return true
	default:
		pb.sendRefs.Add(-1)
		return false
	}
}

func (s *writeStream) releaseSendRef(pb *laneBatch) {
	if pb.sendRefs.Add(-1) == 0 {
		pb.lane.notifyTransport()
	}
}

func (s *writeStream) sendLoop() {
	ticker := time.NewTicker(12 * time.Second)
	defer ticker.Stop()
	hdrBuf := make([]byte, 0, wire.StreamHeaderLen)
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			frame := wire.AppendStreamFrame(hdrBuf[:0], wire.StreamPing, 0, nil)
			if _, err := s.pw.Write(frame); err != nil {
				s.shutdown(nil)
				return
			}
		case ib := <-s.sendCh:
			pb := ib.pb
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				// Never written to pipe in this attempt: safe unexecuted result
				// for THIS attempt only.
				pb.setResultForAttempt(nil, stUnwritten, ib.attemptID)
				pb.lane.notifyTransport()
				s.releaseSendRef(pb)
				continue
			}
			s.seq++
			ib.seq = s.seq
			s.infl[ib.seq] = ib
			s.mu.Unlock()

			frameHdr := wire.AppendStreamFrame(hdrBuf[:0], wire.StreamData, ib.seq, nil)[:wire.StreamHeaderLen]
			binary.LittleEndian.PutUint32(frameHdr[12:16], uint32(len(pb.buf)))
			_, err := s.pw.Write(frameHdr)
			if err == nil {
				_, err = s.pw.Write(pb.buf)
			}

			s.mu.Lock()
			if err == nil {
				// Mark THIS attempt's sendDone, never laneBatch's field.
				ib.sendDone = true
				// Only THIS batch can newly satisfy (acked && sendDone): any
				// other infl entry with both flags true was already settled
				// when its ACK arrived. Avoid O(infl) map scan + slice alloc.
				var touched []*tableLane
				if ib.acked && s.acks >= ib.seq {
					ib.pb.setResultForAttempt(nil, stDurable, ib.attemptID)
					delete(s.infl, ib.seq)
					touched = append(touched, pb.lane)
				}
				s.mu.Unlock()
				// Release sendRef AFTER stDurable is visible so any wake sees
				// the final state already published.
				s.releaseSendRef(pb)
				notifyLanes(touched)
			} else {
				s.mu.Unlock()
				s.releaseSendRef(pb)
			}

			if err != nil {
				// Local pipe write failed most often because the server's HTTP/2
				// transport closed the request body after emitting a terminal
				// StreamError (e.g. 401/429/403). The response bytes (StreamError)
				// are already in flight in resp.Body while recvLoop reads them;
				// let recvLoop's shutdown(f) win closeOnce first. Give a bounded
				// grace window ONLY on this error path, then fall back to
				// conservative ErrUnknown via shutdown(nil).
				timer := time.NewTimer(200 * time.Millisecond)
				select {
				case <-s.done:
					timer.Stop()
				case <-timer.C:
					s.shutdown(nil)
				}
				return
			}
		}
	}
}

func (s *writeStream) recvLoop(resp *http.Response) {
	defer resp.Body.Close()
	defer s.shutdown(nil)
	hdr := make([]byte, wire.StreamHeaderLen)
	for {
		if _, err := io.ReadFull(resp.Body, hdr); err != nil {
			return
		}
		typ, seq, n, err := wire.ReadStreamHeader(hdr)
		if err != nil {
			return
		}
		switch typ {
		case wire.StreamAck:
			s.mu.Lock()
			if seq < s.acks || seq > s.seq {
				s.mu.Unlock()
				return // contradictory/out-of-range ACK -> unknown
			}
			s.acks = seq
			for k, ib := range s.infl {
				if k <= s.acks {
					ib.acked = true
				}
			}
			touched := s.settleReadyAcksListLocked()
			s.mu.Unlock()
			notifyLanes(touched)
		case wire.StreamPing:
			if n != 0 {
				return
			}
		case wire.StreamError:
			buf := make([]byte, n)
			if _, err := io.ReadFull(resp.Body, buf); err != nil {
				return
			}
			f := parseStreamError(buf, resp.Header.Get("X-Request-ID"), seq, s.reqID)
			s.shutdown(f)
			return
		default:
			return
		}
	}
}

func (s *writeStream) settleReadyAcksListLocked() []*tableLane {
	var touched []*tableLane
	for k, ib := range s.infl {
		if k <= s.acks && ib.acked && ib.sendDone {
			ib.pb.setResultForAttempt(nil, stDurable, ib.attemptID)
			delete(s.infl, k)
			touched = append(touched, ib.pb.lane)
		}
	}
	return touched
}

func parseStreamError(b []byte, hdrReqID string, seq uint64, streamReqID string) *streamFault {
	var p struct {
		Status  int    `json:"status"`
		Code    string `json:"code"`
		Outcome string `json:"outcome"`
		Reason  string `json:"reason"`
		ID      string `json:"request_id"`
	}
	f := &streamFault{status: 503, code: "WRITE_UNKNOWN", seq: seq, unknown: true}
	expectedID := hdrReqID
	if expectedID == "" {
		expectedID = streamReqID
	}
	if err := json.Unmarshal(b, &p); err == nil &&
		expectedID != "" && p.ID == expectedID &&
		(streamReqID == "" || hdrReqID == streamReqID) &&
		p.Status >= 400 && p.Status <= 599 &&
		p.Code != "" && p.Code != "WRITE_UNKNOWN" && p.Code != "COMMIT_UNKNOWN" &&
		(p.Status != 429 || p.Code == "QUOTA" || p.Code == "BUSY") &&
		(p.Status != 401 || p.Code == "UNAUTHORIZED") &&
		p.Outcome == "rejected" {
		f.status, f.code, f.reason = p.Status, p.Code, p.Reason
		f.rejected = true
		f.unknown = false
	}
	f.requestID = hdrReqID
	if f.requestID == "" {
		f.requestID = streamReqID
	}
	f.err = &Error{Status: f.status, Code: f.code, RequestID: f.requestID, rejected: f.rejected}
	return f
}

func (s *writeStream) shutdown(f *streamFault) {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.done)
		if s.cancel != nil {
			s.cancel()
		}

		var touched []*tableLane
		notify := func(b *laneBatch) { touched = append(touched, b.lane) }

		// Items still in sendCh have NEVER been written to this stream's pipe.
		// They are provably unexecuted for this attempt (regardless of stream
		// fault reason); attribute no error so lane reschedules them in order.
		for {
			select {
			case ib := <-s.sendCh:
				if ib.pb.setResultForAttempt(nil, stUnwritten, ib.attemptID) {
					notify(ib.pb)
				}
				s.releaseSendRef(ib.pb)
			default:
				goto drainedSend
			}
		}
	drainedSend:
		// Boundary proof (see type comment):
		//  - Trusted rejection problem body (f.rejected == true).
		//  - f.seq == s.acks + 1 (immediately after contiguous durable prefix).
		//  - Contiguous infl entries for [f.seq, s.seq] with no holes.
		// Given those hold, server refused f.seq before engine append after
		// reading full frame f.seq, and stopped reading further frames; hence
		// NO frame >= f.seq was ever appended. (f.seq.sendDone may lag by a
		// scheduler quantum behind the peer having already read all bytes.)
		validBoundary := false
		if f != nil && f.rejected && f.seq > 0 && f.seq <= s.seq && f.seq == s.acks+1 {
			validBoundary = true
			for k := f.seq; k <= s.seq; k++ {
				if _, ok := s.infl[k]; !ok {
					validBoundary = false
					break
				}
			}
		}

		for k, ib := range s.infl {
			if validBoundary && k == f.seq {
				if ib.pb.setResultForAttempt(f.err, stUnwritten, ib.attemptID) {
					notify(ib.pb)
				}
			} else if validBoundary && k > f.seq {
				// Proven never appended by server single-reader sequential rule,
				// even if local pipe body is still partially in-flight.
				if ib.pb.setResultForAttempt(nil, stUnwritten, ib.attemptID) {
					notify(ib.pb)
				}
			} else {
				if ib.pb.setResultForAttempt(ErrUnknown, stUnknown, ib.attemptID) {
					notify(ib.pb)
				}
			}
			delete(s.infl, k)
		}
		s.mu.Unlock()
		// Unblock any in-progress PipeWriter.Write on this stream.
		if s.pw != nil {
			s.pw.CloseWithError(io.ErrClosedPipe)
		}
		if s.pr != nil {
			s.pr.Close()
		}
		notifyLanes(touched)
	})
}

func (s *writeStream) closeIfIdle(idleAfter time.Duration) bool {
	s.mu.Lock()
	if s.closed || len(s.infl) != 0 || len(s.sendCh) != 0 {
		s.mu.Unlock()
		return false
	}
	idle := time.Since(time.Unix(0, s.lastUsed.Load())) >= idleAfter
	if !idle {
		s.mu.Unlock()
		return false
	}
	s.idleStop.Store(true)
	s.mu.Unlock()
	if s.pw != nil {
		s.pw.Close()
	}
	return true
}

func notifyLanes(ls []*tableLane) {
	for i, l := range ls {
		dup := false
		for j := 0; j < i; j++ {
			if ls[j] == l {
				dup = true
				break
			}
		}
		if !dup && l != nil {
			l.notifyTransport()
		}
	}
}

func isRejectedError(err error) bool {
	var remote *Error
	return errors.As(err, &remote) && remote.rejected
}
