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

// laneBatch lifecycle states (atomic):
const (
	stQueued    int32 = 0 // owned by transport queue or in flight; outcome pending
	stDurable   int32 = 1 // durable persistence confirmed
	stUnwritten int32 = 2 // proven never appended by the server; safe to send again
	stUnknown   int32 = 3 // outcome unknown; never replay
	stFailed    int32 = 4 // proven not written, non-retryable error in pb.err
)

type laneBatch struct {
	lane     *tableLane
	holder   *[]byte
	buf      []byte
	rows     int
	state    atomic.Int32
	err      error
	recycled bool   // owned by lane goroutine
	token    string // token used on the stream that carried this batch

	// Owned by lane goroutine once handed to lane.
	pendingSegs int
	authRetries int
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

type inflightBatch struct {
	seq uint64
	b   *laneBatch
}

// writeStream is one full-duplex HTTP/2 POST stream per Client. It is shared
// across table lanes (each QVB1 batch carries its own DB/Table/Kind) and owned
// by two goroutines: a single pipe writer and a single response reader.
type writeStream struct {
	c      *Client
	token  string
	mu     sync.Mutex
	closed bool
	seq    uint64
	acks   uint64
	infl   map[uint64]*inflightBatch

	sendCh chan *laneBatch
	done   chan struct{} // closed by shutdown
	pr     *io.PipeReader
	pw     *io.PipeWriter
	cancel context.CancelFunc

	closeOnce sync.Once
}

func (c *Client) streamClient() *http.Client {
	return c.streamHTTP
}

// getStream returns a live shared write stream, or nil when the server does
// not support QVS1 (in which case lane falls back to HTTP POST batches).
func (c *Client) getStream(l *tableLane) *writeStream {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	if c.streamOff || c.root.Err() != nil || time.Now().Before(c.streamRetryAt) {
		return nil
	}
	if c.stream != nil {
		c.stream.mu.Lock()
		closed := c.stream.closed
		c.stream.mu.Unlock()
		if !closed {
			return c.stream
		}
	}
	s, unsupported := c.openStream()
	if unsupported {
		// Endpoint unsupported by server/proxy: use POST batches permanently.
		c.streamOff = true
		return nil
	}
	if s == nil {
		// Transient open failure: cool down and let lanes use POST batches now.
		c.streamRetryAt = time.Now().Add(time.Second)
		return nil
	}
	c.stream = s
	return s
}

func (c *Client) openStream() (s *writeStream, unsupported bool) {
	token := c.getToken()
	ctx, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(c.root, cancel)
	pr, pw := io.Pipe()

	s = &writeStream{
		c: c, token: token, infl: make(map[uint64]*inflightBatch),
		sendCh: make(chan *laneBatch, 64), done: make(chan struct{}),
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
		// Explicit -1 keeps streaming DATA frames open until PipeWriter closes.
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
			resp.Body.Close()
			if refreshTokenFromBody(c, token, b) {
				s.cancel()
				pr.Close()
				pw.Close()
				return c.openStream()
			}
		} else {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		}
		unsupported := resp.StatusCode == 200 || resp.StatusCode == 404 || resp.StatusCode == 405 || resp.StatusCode == 415 || resp.StatusCode == 426
		resp.Body.Close()
		s.cancel()
		pr.Close()
		pw.Close()
		return nil, unsupported
	}
	go s.sendLoop()
	go s.recvLoop(resp)
	return s, false
}

// refreshTokenFromBody handles 401 rejected on stream open for password clients.
func refreshTokenFromBody(c *Client, oldToken string, b []byte) bool {
	var p struct {
		Code, Outcome string
		ID            string `json:"request_id"`
	}
	// Reuse decode semantics without a Response body round trip.
	if err := json.Unmarshal(b, &p); err != nil || p.Code != "UNAUTHORIZED" || p.Outcome != "rejected" {
		return false
	}
	ctx, cancel := context.WithTimeout(c.root, 10*time.Second)
	defer cancel()
	return c.refresh(ctx, oldToken) == nil
}

func (c *Client) getToken() string {
	c.auth.RLock()
	defer c.auth.RUnlock()
	return c.token
}

// trySubmit enqueues a laneBatch for sending on the stream without blocking
// the lane coordinator. Returns false if the stream is closed or its bounded
// queue is full.
func (s *writeStream) trySubmit(pb *laneBatch) bool {
	pb.state.Store(stQueued)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	select {
	case s.sendCh <- pb:
		return true
	default:
		return false
	}
}

func (s *writeStream) sendLoop() {
	ticker := time.NewTicker(12 * time.Second)
	defer ticker.Stop()
	hdrBuf := make([]byte, 0, wire.StreamHeaderLen+wire.MaxBytes)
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
		case pb := <-s.sendCh:
			// Check stream liveness under lock and assign sequence before pipe write.
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				// Never written to pipe: proven unwritten.
				pb.state.Store(stUnwritten)
				pb.lane.notifyTransport()
				continue
			}
			s.seq++
			seq := s.seq
			s.infl[seq] = &inflightBatch{seq: seq, b: pb}
			s.mu.Unlock()

			if cap(hdrBuf) < wire.StreamHeaderLen+len(pb.buf) {
				hdrBuf = make([]byte, 0, wire.StreamHeaderLen+len(pb.buf))
			}
			hdrBuf = hdrBuf[:0]
			// Write header and body separately so pb.buf is borrowed without copy.
			frameHdr := wire.AppendStreamFrame(hdrBuf, wire.StreamData, seq, nil)
			frameHdr = frameHdr[:wire.StreamHeaderLen]
			// Fill size field in header.
			binary.LittleEndian.PutUint32(frameHdr[12:16], uint32(len(pb.buf)))
			if _, err := s.pw.Write(frameHdr); err == nil {
				_, err = s.pw.Write(pb.buf)
				if err != nil {
					s.shutdown(nil)
					return
				}
			} else {
				s.shutdown(nil)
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
			if seq > s.acks {
				s.acks = seq
			}
			var touched []*tableLane
			for k, ib := range s.infl {
				if k <= s.acks {
					ib.b.state.Store(stDurable)
					delete(s.infl, k)
					touched = append(touched, ib.b.lane)
				}
			}
			s.mu.Unlock()
			notifyLanes(touched)
		case wire.StreamPing:
			if n != 0 {
				return
			}
		case wire.StreamError:
			var buf []byte
			if n > 0 {
				buf = make([]byte, n)
				if _, err := io.ReadFull(resp.Body, buf); err != nil {
					return
				}
			}
			f := parseStreamError(buf, resp.Header.Get("X-Request-ID"), seq)
			s.shutdown(f)
			return
		default:
			return
		}
	}
}

func parseStreamError(b []byte, reqID string, seq uint64) *streamFault {
	var p struct {
		Status  int    `json:"status"`
		Code    string `json:"code"`
		Outcome string `json:"outcome"`
		Reason  string `json:"reason"`
		ID      string `json:"request_id"`
	}
	f := &streamFault{status: 503, code: "WRITE_UNKNOWN", seq: seq, unknown: true}
	if err := json.Unmarshal(b, &p); err == nil && p.Code != "" {
		f.status, f.code, f.reason = p.Status, p.Code, p.Reason
		if f.status == 0 {
			f.status = 503
		}
		f.rejected = p.Outcome == "rejected" && p.Status >= 400
		f.unknown = p.Outcome != "rejected"
	}
	f.requestID = reqID
	f.err = &Error{Status: f.status, Code: f.code, RequestID: f.requestID, rejected: f.rejected}
	return f
}

// shutdown transitions every outstanding stream batch exactly once and wakes
// affected lanes. Batches still in sendCh were never written to the pipe and
// are marked stUnwritten; batches written to the pipe become stUnwritten only
// when an explicit pre-admission rejection proves they were not appended.
func (s *writeStream) shutdown(f *streamFault) {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.done)
		s.cancel()

		var touched []*tableLane
		notify := func(b *laneBatch) { touched = append(touched, b.lane) }

		// Batches queued in memory and never written to pipe: certainly unsent.
		for {
			select {
			case pb := <-s.sendCh:
				pb.state.Store(stUnwritten)
				notify(pb)
			default:
				goto drainedSend
			}
		}
	drainedSend:
		for k, ib := range s.infl {
			if f != nil && f.rejected && k >= f.seq {
				// Server rejected seq f.seq before engine append and read nothing
				// past it. Sequence k (>= f.seq) was never appended.
				ib.b.err = f.err
				ib.b.state.Store(stUnwritten)
			} else {
				if f != nil && f.err != nil && f.rejected {
					// Preceding batches already received durable acks; keep
					// conservative ErrUnknown only for impossible leftovers.
					ib.b.err = ErrUnknown
				} else {
					ib.b.err = ErrUnknown
				}
				ib.b.state.Store(stUnknown)
			}
			delete(s.infl, k)
			notify(ib.b)
		}
		s.mu.Unlock()
		s.pw.Close()
		s.pr.Close()
		notifyLanes(touched)
	})
}

func notifyLanes(ls []*tableLane) {
	// Dedupe small slice to avoid redundant channel sends.
	for i, l := range ls {
		dup := false
		for j := 0; j < i; j++ {
			if ls[j] == l {
				dup = true
				break
			}
		}
		if !dup {
			l.notifyTransport()
		}
	}
}

func isRejectedError(err error) bool {
	var remote *Error
	return errors.As(err, &remote) && remote.rejected
}
