package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wire"
)

const (
	laneStreamWindow  = 64
	laneHTTPWindow    = 4
	laneByteBudget    = wire.MaxBytes - 16384
	retryBudgetWindow = 30 * time.Second
)

type admissionKey struct{}
type admission struct {
	ready  chan struct{}
	seen   atomic.Bool
	notify func()
}

func (a *admission) trace(req *http.Request) *http.Request {
	req.Header.Set("X-QV-Pipeline", "1")
	return req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		Got1xxResponse: func(code int, h textproto.MIMEHeader) error {
			if code == http.StatusProcessing && h.Get("X-QV-Accepted") == "1" && h.Get("X-Request-ID") != "" && !a.seen.Swap(true) {
				close(a.ready)
				if a.notify != nil {
					a.notify()
				}
			}
			return nil
		},
	}))
}

type stageSeg struct {
	w    *Writer
	n    int
	size int
}

type postSlot struct {
	pb       *laneBatch
	a        *admission
	done     chan struct{}
	err      error
	accepted bool
}

// tableLane coalesces writes from all Writers of one (Client, Table).
// Fields above mu are concurrency-protected; everything below belongs solely
// to the lane goroutine after it starts.
type tableLane struct {
	c     *Client
	table Table

	wake   chan struct{} // cap 1, coalesced notification for any state change
	joinCh chan *Writer  // joined writers, guarded by mu only for dead flag
	mu     sync.Mutex
	dead   bool

	// Lane-goroutine-owned state:
	active        []*Writer
	stageRows     []Point
	stageSegs     []stageSeg
	stageBytes    int
	stageOldest   time.Time
	targetRows    int
	flushInterval time.Duration
	outstanding   []*laneBatch
	resend        []*laneBatch
	postIn        []*postSlot
	timer         *time.Timer
}

func (c *Client) tableLane(t Table) *tableLane {
	c.lanesMu.Lock()
	defer c.lanesMu.Unlock()
	if c.lanes == nil {
		c.lanes = make(map[Table]*tableLane)
	}
	for {
		if l := c.lanes[t]; l != nil {
			l.mu.Lock()
			dead := l.dead
			l.mu.Unlock()
			if !dead {
				return l
			}
			delete(c.lanes, t)
		}
		l := &tableLane{
			c: c, table: t,
			wake:          make(chan struct{}, 1),
			joinCh:        make(chan *Writer, 64),
			targetRows:    wire.MaxRows,
			flushInterval: 10 * time.Millisecond,
			timer:         time.NewTimer(time.Hour),
		}
		l.timer.Stop()
		c.lanes[t] = l
		go l.run()
		return l
	}
}

func (l *tableLane) addWriter(w *Writer) {
	for {
		l.mu.Lock()
		if !l.dead {
			select {
			case l.joinCh <- w:
				l.mu.Unlock()
				l.notifyTransport()
				return
			default:
			}
		}
		l.mu.Unlock()
		// Either lane exited between lookup and add (retry on fresh lane) or
		// join queue is briefly full; retry after a short pause.
		time.Sleep(time.Millisecond)
		if l.deadFlag() {
			l = l.c.tableLane(w.table)
			w.lane = l
		}
	}
}

func (l *tableLane) deadFlag() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dead
}

func (l *tableLane) notifyTransport() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *tableLane) run() {
	defer func() {
		l.timer.Stop()
		l.c.lanesMu.Lock()
		l.mu.Lock()
		l.dead = true
		l.mu.Unlock()
		if l.c.lanes[l.table] == l {
			delete(l.c.lanes, l.table)
		}
		l.c.lanesMu.Unlock()
	}()

	for {
		l.step()
		if l.c.root.Err() != nil {
			l.failAll(ErrClosed)
			return
		}
		// Idle exit when no writers, stage rows, or outstanding batches remain.
		if len(l.active) == 0 && len(l.stageRows) == 0 && len(l.outstanding) == 0 && len(l.resend) == 0 && len(l.postIn) == 0 {
			l.mu.Lock()
			empty := len(l.joinCh) == 0
			if empty {
				l.dead = true
			}
			l.mu.Unlock()
			if empty {
				return
			}
		}

		now := time.Now()
		delay := time.Duration(-1)
		if len(l.stageRows) > 0 {
			rem := time.Until(l.stageOldest.Add(l.flushInterval))
			if rem < 0 {
				rem = 0
			}
			delay = rem
		}
		if len(l.resend) > 0 {
			next := l.resend[0].nextAt
			if next.IsZero() {
				next = now.Add(20 * time.Millisecond)
			}
			rem := time.Until(next)
			if rem < 0 {
				rem = 0
			}
			if delay < 0 || rem < delay {
				delay = rem
			}
		}
		// Safety wakeup alongside transport completion push notifications.
		if delay < 0 && (len(l.outstanding) > 0 || len(l.postIn) > 0) {
			delay = 50 * time.Millisecond
		}

		if delay >= 0 {
			l.timer.Reset(delay)
			select {
			case <-l.wake:
				l.stopTimer()
			case <-l.timer.C:
			case <-l.c.root.Done():
				l.stopTimer()
			}
		} else {
			select {
			case <-l.wake:
			case <-l.c.root.Done():
			}
		}
	}
}

func (l *tableLane) stopTimer() {
	if !l.timer.Stop() {
		select {
		case <-l.timer.C:
		default:
		}
	}
}

func (l *tableLane) recomputeLimits() {
	tr, fi := wire.MaxRows, time.Duration(0)
	for _, w := range l.active {
		if w.doneClosed {
			continue
		}
		if w.opt.BatchRows < tr {
			tr = w.opt.BatchRows
		}
		if fi == 0 || w.opt.FlushInterval < fi {
			fi = w.opt.FlushInterval
		}
	}
	l.targetRows = tr
	l.flushInterval = fi
	if l.flushInterval <= 0 {
		l.flushInterval = 10 * time.Millisecond
	}
}

func (l *tableLane) step() {
	for {
		select {
		case w := <-l.joinCh:
			l.active = append(l.active, w)
		default:
			goto joined
		}
	}
joined:
	l.recomputeLimits()
	l.collectHTTP()

	out := l.outstanding[:0]
	for _, pb := range l.outstanding {
		switch pb.state.Load() {
		case stUnwritten:
			l.handleUnwritten(pb)
		case stDurable, stFailed, stUnknown:
			l.retireIfDone(pb)
		default:
			out = append(out, pb)
		}
	}
	l.outstanding = out
	if len(l.outstanding) == 0 {
		l.outstanding = nil
	}

	l.advanceWriters()
	l.sendResend()
	l.pumpJobs()
	// pumpJobs may have just appended barrier/stop segments with no further
	// outstanding batch to wake us; evaluate the ledger immediately.
	l.advanceWriters()
}

func (l *tableLane) handleUnwritten(pb *laneBatch) {
	now := time.Now()
	var re *Error
	if errors.As(pb.err, &re) && re.Status == 401 && pb.token != "" && pb.token != l.c.getToken() && pb.authRetries < 3 {
		pb.authRetries++
		pb.err = nil
		pb.nextAt = time.Time{}
		l.resend = append(l.resend, pb)
		return
	}
	if pb.retryStart.IsZero() {
		pb.retryStart = now
	}
	if pb.err != nil && is429(pb.err) && now.Sub(pb.retryStart) < retryBudgetWindow {
		if pb.backoff < 2*time.Millisecond {
			pb.backoff = 2 * time.Millisecond
		} else {
			pb.backoff *= 2
			if pb.backoff > 100*time.Millisecond {
				pb.backoff = 100 * time.Millisecond
			}
		}
		pb.nextAt = now.Add(pb.backoff)
		l.resend = append(l.resend, pb)
		return
	}
	// Non-transient explicit rejection: batch proven unwritten, sources with
	// data in it fail with the explicit *Error; other sources continue.
	pb.state.Store(stFailed)
}

func (l *tableLane) retireIfDone(pb *laneBatch) {
	// Never recycle the encoded buffer while the batch may still be read by
	// a transport (stQueued) or may be re-sent (stUnwritten).
	st := pb.state.Load()
	if pb.pendingSegs == 0 && !pb.recycled && st != stQueued && st != stUnwritten {
		l.recycleBatch(pb)
	}
}

var bytePool = sync.Pool{New: func() any { b := make([]byte, 0, 64<<10); return &b }}

func (l *tableLane) recycleBatch(pb *laneBatch) {
	if pb.recycled {
		return
	}
	pb.recycled = true
	if pb.holder != nil {
		*pb.holder = (*pb.holder)[:0]
		bytePool.Put(pb.holder)
		pb.holder = nil
	}
	pb.buf = nil
}

func (l *tableLane) sendBatch(pb *laneBatch) bool {
	st := l.c.getStream(l)
	if st != nil {
		pb.token = st.token
		return st.trySubmit(pb)
	}
	return l.sendHTTP(pb)
}

func (l *tableLane) sendHTTP(pb *laneBatch) bool {
	if !l.canSubmitHTTP() {
		return false
	}
	a := &admission{ready: make(chan struct{}), notify: l.notifyTransport}
	ps := &postSlot{pb: pb, a: a, done: make(chan struct{})}
	l.postIn = append(l.postIn, ps)
	go func() {
		ctx := context.WithValue(l.c.root, admissionKey{}, a)
		err := l.c.writeBatch(ctx, pb.buf, pb.rows)
		ps.err = err
		close(ps.done)
		l.notifyTransport()
	}()
	return true
}

func (l *tableLane) canSubmitHTTP() bool {
	if len(l.postIn) >= laneHTTPWindow {
		return false
	}
	for _, ps := range l.postIn {
		if !ps.accepted {
			return false
		}
	}
	return true
}

func (l *tableLane) collectHTTP() {
	for _, ps := range l.postIn {
		if !ps.accepted {
			select {
			case <-ps.a.ready:
				ps.accepted = true
			case <-ps.done:
				ps.accepted = true
			default:
			}
		}
	}
	keep := l.postIn[:0]
	for _, ps := range l.postIn {
		select {
		case <-ps.done:
			switch {
			case ps.err == nil:
				ps.pb.state.Store(stDurable)
			case isRejectedError(ps.err):
				ps.pb.err = ps.err
				ps.pb.state.Store(stUnwritten)
			default:
				if ps.err == nil {
					ps.err = ErrUnknown
				}
				ps.pb.err = ps.err
				ps.pb.state.Store(stUnknown)
			}
		default:
			keep = append(keep, ps)
		}
	}
	l.postIn = keep
}

func (l *tableLane) sendResend() {
	for len(l.resend) > 0 {
		pb := l.resend[0]
		now := time.Now()
		if !pb.nextAt.IsZero() && now.Before(pb.nextAt) {
			return
		}
		pb.state.Store(stQueued)
		if !l.sendBatch(pb) {
			pb.state.Store(stUnwritten)
			return
		}
		l.outstanding = append(l.outstanding, pb)
		l.resend = l.resend[1:]
	}
	if len(l.resend) == 0 {
		l.resend = nil
	}
}

// flushStage encodes current stageRows and submits them. stageRows, stageSegs
// and Writer seg lists are only modified after submission succeeded.
func (l *tableLane) flushStage() bool {
	l.pruneStage()
	if len(l.stageRows) == 0 {
		return true
	}
	if len(l.resend) > 0 {
		return false
	}
	st := l.c.getStream(l)
	if st != nil {
		st.mu.Lock()
		closed := st.closed
		st.mu.Unlock()
		if closed {
			return false // old stream is closing; fresh stream opens next wake
		}
	} else if !l.canSubmitHTTP() {
		return false
	}

	holder := bytePool.Get().(*[]byte)
	buf, err := wire.Encode((*holder)[:0], wire.Batch{DB: l.table.DB, Table: l.table.Name, Kind: l.table.Kind, Rows: l.stageRows})
	if err != nil {
		*holder = (*holder)[:0]
		bytePool.Put(holder)
		// Rows were validated per submission and target batch, so encoding
		// failure is an internal invariant error, not a partial write.
		l.failAll(err)
		return false
	}
	*holder = buf
	pb := &laneBatch{lane: l, holder: holder, buf: buf, rows: len(l.stageRows)}
	if st != nil {
		pb.token = st.token
	}
	pb.state.Store(stQueued)

	if !l.sendBatch(pb) {
		l.recycleBatch(pb)
		return false
	}
	for _, sg := range l.stageSegs {
		sg.w.segs = append(sg.w.segs, segItem{b: pb, n: sg.n})
		pb.pendingSegs++
	}
	l.outstanding = append(l.outstanding, pb)
	l.stageRows = l.stageRows[:0]
	l.stageSegs = l.stageSegs[:0]
	l.stageBytes = 0
	l.stageOldest = time.Time{}
	return true
}

func (l *tableLane) popJob(w *Writer) (job, bool) {
	w.qmu.Lock()
	if w.jhead >= len(w.jobs) {
		w.qmu.Unlock()
		return job{}, false
	}
	j := w.jobs[w.jhead]
	w.jobs[w.jhead] = job{}
	w.jhead++
	if w.jhead == len(w.jobs) {
		w.jobs = w.jobs[:0]
		w.jhead = 0
	} else if w.jhead >= 32 {
		n := copy(w.jobs, w.jobs[w.jhead:])
		clear(w.jobs[n:])
		w.jobs = w.jobs[:n]
		w.jhead = 0
	}
	w.qmu.Unlock()
	return j, true
}

func (l *tableLane) pushFrontJob(w *Writer, j job) {
	w.qmu.Lock()
	if w.jhead > 0 {
		w.jhead--
		w.jobs[w.jhead] = j
	} else {
		w.jobs = append(w.jobs, job{})
		copy(w.jobs[1:], w.jobs[:len(w.jobs)-1])
		w.jobs[0] = j
	}
	w.qmu.Unlock()
}

func (l *tableLane) pumpJobs() {
	for pass := 0; pass < 64; pass++ {
		if len(l.resend) > 0 {
			return
		}
		progress := false
		for _, w := range l.active {
			if w.doneClosed {
				continue
			}
			if w.inflightRows >= 4*max(1, w.opt.BatchRows) {
				continue
			}
			for {
				// When transport is stalled and nothing is staged yet, leave
				// the job in w.jobs so the source's 4-job admission bound is
				// respected (matches serial POST behavior).
				if len(l.stageRows) == 0 && !l.canSendNow() {
					break
				}
				j, ok := l.popJob(w)
				if !ok {
					break
				}
				progress = true
				if j.bar != nil || j.stop {
					if !l.flushStage() {
						l.pushFrontJob(w, j)
						return
					}
					<-w.slots
					if j.bar != nil {
						w.segs = append(w.segs, segItem{bar: j.bar})
					} else {
						w.segs = append(w.segs, segItem{stop: true})
					}
					continue
				}
				if len(l.stageRows) > 0 && (len(l.stageRows)+len(j.rows) > l.targetRows || l.stageBytes+j.size > laneByteBudget) {
					if !l.flushStage() {
						l.pushFrontJob(w, j)
						return
					}
				}
				if len(l.stageRows) == 0 {
					l.stageOldest = j.arriv
				}
				l.stageRows = append(l.stageRows, j.rows...)
				l.stageBytes += j.size
				w.inflightRows += len(j.rows)
				if len(l.stageSegs) > 0 && l.stageSegs[len(l.stageSegs)-1].w == w {
					l.stageSegs[len(l.stageSegs)-1].n += len(j.rows)
					l.stageSegs[len(l.stageSegs)-1].size += j.size
				} else {
					l.stageSegs = append(l.stageSegs, stageSeg{w: w, n: len(j.rows), size: j.size})
				}
				returnRows(j.holder)
				<-w.slots
				if len(l.stageRows) >= l.targetRows || l.stageBytes >= laneByteBudget {
					if !l.flushStage() {
						break
					}
				}
			}
		}
		if !progress {
			break
		}
	}
	if len(l.stageRows) > 0 && time.Since(l.stageOldest) >= l.flushInterval {
		l.flushStage()
	}
}

func (l *tableLane) canSendNow() bool {
	st := l.c.getStream(l)
	if st != nil {
		st.mu.Lock()
		closed := st.closed
		st.mu.Unlock()
		return !closed
	}
	return l.canSubmitHTTP()
}

// pruneStage removes rows whose Writer has already terminated so failed
// sources cannot leak staged data into later healthy batches.
func (l *tableLane) pruneStage() {
	if len(l.stageSegs) == 0 {
		return
	}
	pruned := false
	for _, sg := range l.stageSegs {
		if sg.w.doneClosed {
			pruned = true
			break
		}
	}
	if !pruned {
		return
	}
	rows := l.stageRows[:0]
	segs := l.stageSegs[:0]
	bytes := 0
	offset := 0
	for _, sg := range l.stageSegs {
		src := l.stageRows[offset : offset+sg.n]
		offset += sg.n
		if sg.w.doneClosed {
			continue
		}
		rows = append(rows, src...)
		segs = append(segs, sg)
		bytes += sg.size
	}
	clear(l.stageRows[len(rows):])
	l.stageRows = rows
	l.stageSegs = segs
	l.stageBytes = bytes
	if len(rows) == 0 {
		l.stageOldest = time.Time{}
	}
}

func (l *tableLane) advanceWriters() {
	keep := l.active[:0]
	for _, w := range l.active {
		done := l.advanceWriter(w)
		if !done && !w.doneClosed {
			keep = append(keep, w)
		}
	}
	l.active = keep
}

func (l *tableLane) advanceWriter(w *Writer) bool {
	for len(w.segs) > 0 {
		s := w.segs[0]
		if s.bar != nil {
			close(s.bar)
			w.segs[0] = segItem{}
			w.segs = w.segs[1:]
			continue
		}
		if s.stop {
			l.failWriter(w, nil)
			return true
		}
		st := s.b.state.Load()
		switch st {
		case stDurable:
			w.confirmed.Add(uint64(s.n))
			w.inflightRows -= s.n
			s.b.pendingSegs--
			w.segs[0] = segItem{}
			w.segs = w.segs[1:]
			l.retireIfDone(s.b)
		case stFailed, stUnknown:
			err := s.b.err
			if err == nil {
				if st == stUnknown {
					err = ErrUnknown
				} else {
					err = ErrInvalid
				}
			}
			l.failWriter(w, err)
			return true
		default:
			return false
		}
	}
	if cap(w.segs) > 64 {
		w.segs = nil
	} else {
		w.segs = w.segs[:0]
	}
	return false
}

func (l *tableLane) failWriter(w *Writer, err error) {
	if w.doneClosed {
		return
	}
	// Drop all remaining unpopped segs of this Writer so batch reference counts
	// reflect only remaining live consumers.
	for _, s := range w.segs {
		if s.b != nil {
			s.b.pendingSegs--
			l.retireIfDone(s.b)
		}
	}
	clear(w.segs)
	w.segs = nil
	w.inflightRows = 0

	w.qmu.Lock()
	for _, j := range w.jobs[w.jhead:] {
		returnRows(j.holder)
	}
	n := len(w.jobs) - w.jhead
	w.jobs = w.jobs[:0]
	w.jhead = 0
	w.err = err
	w.qmu.Unlock()
	for i := 0; i < n; i++ {
		<-w.slots
	}
	w.doneClosed = true
	close(w.done)
}

func (l *tableLane) failAll(err error) {
	for _, pb := range l.outstanding {
		if pb.state.Load() == stQueued {
			pb.err = ErrUnknown
			pb.state.Store(stUnknown)
		}
	}
	for _, w := range l.active {
		if !w.doneClosed {
			l.failWriter(w, err)
		}
	}
	l.active = nil
}

func is429(err error) bool {
	var remote *Error
	return errors.As(err, &remote) && remote.Status == 429
}
