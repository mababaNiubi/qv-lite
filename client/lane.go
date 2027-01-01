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
	streamIdleAfter   = 30 * time.Second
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
	pb        *laneBatch
	attemptID uint64
	a         *admission
	done      chan struct{}
	err       error
	accepted  bool
}

// tableLane coalesces writes from all Writers of one (Client, Table).
//
// Ordering & ownership invariant: EVERY submitted physical laneBatch lives in
// ONE ordered logical list l.pending from creation until it is terminal AND
// all transport sendRefs are released. Retries NEVER move a batch to the tail
// of another queue — a batch that becomes stUnwritten stays at its original
// position in l.pending. The dispatch scan walks l.pending in order and stops
// at the first stUnwritten batch whose backoff/timer has not expired (or whose
// submission is blocked), so a later logical batch can never overtake an
// earlier batch that needs re-sending. Batches already in-flight (stQueued)
// were sent in order on their stream/POST cohort and keep their wire order.
type tableLane struct {
	c     *Client
	table Table

	wake   chan struct{}
	joinCh chan *Writer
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
	pending       []*laneBatch // single ordered logical queue (in-flight + retry)
	postIn        []*postSlot
	usePOST       bool
	lastStream    *writeStream // lane-owned, last successful QVS submission
	timer         *time.Timer
	nextAttemptID uint64
	retryGen      atomic.Uint64 // incremented on EVERY transition into stUnwritten
	seenRetryGen  uint64        // lane-owned snapshot consumed by dispatchPending
}

func (c *Client) tableLane(t Table) *tableLane {
	c.lanesMu.Lock()
	defer c.lanesMu.Unlock()
	if c.lanes == nil {
		c.lanes = make(map[Table]*tableLane)
	}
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

// pendingOrder returns a snapshot for test inspection.
func (l *tableLane) pendingOrder() []*laneBatch { return l.pending }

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
		if len(l.active) == 0 && len(l.stageRows) == 0 && len(l.pending) == 0 && len(l.postIn) == 0 {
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
		addDeadline := func(d time.Time) {
			rem := time.Until(d)
			if rem < 0 {
				rem = 0
			}
			if delay < 0 || rem < delay {
				delay = rem
			}
		}
		if len(l.stageRows) > 0 {
			addDeadline(l.stageOldest.Add(l.flushInterval))
		}
		// Nearest retry deadline among stUnwritten batches in pending.
		for _, pb := range l.pending {
			if pb.state.Load() == stUnwritten {
				next := pb.nextAt
				if next.IsZero() {
					next = now.Add(5 * time.Millisecond)
				}
				addDeadline(next)
				break // only earliest blocking retry matters
			}
		}
		offFlag, retryAt := l.c.streamPolicyState()
		if l.usePOST && !offFlag {
			if !now.Before(retryAt) {
				addDeadline(now.Add(25 * time.Millisecond))
			} else {
				addDeadline(retryAt.Add(5 * time.Millisecond))
			}
		}
		if delay < 0 {
			if l.countActiveBatches() > 0 || len(l.postIn) > 0 {
				// Low-frequency safety net alongside push notifications.
				addDeadline(now.Add(50 * time.Millisecond))
			} else {
				addDeadline(now.Add(5 * time.Second))
			}
		}

		if delay < 0 {
			delay = 50 * time.Millisecond
		}
		l.timer.Reset(delay)
		select {
		case <-l.wake:
			l.stopTimer()
		case <-l.timer.C:
		case <-l.c.root.Done():
			l.stopTimer()
		}
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < 0 || b < a {
		return b
	}
	return a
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

// countActiveBatches counts batches still awaiting business/transport resolution.
func (l *tableLane) countActiveBatches() int {
	n := 0
	for _, pb := range l.pending {
		st := pb.state.Load()
		if st == stQueued || st == stUnwritten || pb.pendingSegs > 0 || pb.sendRefs.Load() > 0 {
			n++
		}
	}
	return n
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
	l.advanceWriters()
	l.reapPending() // single scan: recycle finished batches (state snapshot per batch)
	l.updateTransportEpoch()
	l.dispatchPending()
	l.pumpJobs()
	l.advanceWriters()
	l.reapPending()
}

// updateTransportEpoch switches between stream and POST ONLY when the lane has
// no in-flight or retry-pending logical batches. Since l.pending never reorders,
// switching after complete drain cannot reorder earlier vs later writes.
func (l *tableLane) updateTransportEpoch() {
	clean := l.countActiveBatches() == 0 && len(l.postIn) == 0
	off, retryAt := l.c.streamPolicyState()
	if l.usePOST {
		if !off && clean && time.Now().After(retryAt) {
			l.usePOST = false
		}
		return
	}
	if off {
		if clean {
			l.usePOST = true
		}
		return
	}
	if l.c.peekStream() != nil {
		return
	}
	if time.Now().Before(retryAt) && clean {
		l.usePOST = true
	}
}

func (l *tableLane) reapPending() {
	keep := l.pending[:0]
	for _, pb := range l.pending {
		// SINGLE consistent snapshot for deciding ownership.
		st := pb.state.Load()
		stillPending := st == stQueued || st == stUnwritten || pb.pendingSegs > 0 || pb.sendRefs.Load() > 0
		if stillPending {
			keep = append(keep, pb)
		} else {
			l.recycleBatch(pb)
		}
	}
	// Zero tail pointers to avoid retaining references.
	for i := len(keep); i < len(l.pending); i++ {
		l.pending[i] = nil
	}
	l.pending = keep
	if len(keep) == 0 {
		l.lastStream = nil
	}
	if len(l.pending) == 0 && cap(l.pending) > 128 {
		l.pending = nil
	}
}

var bytePool = sync.Pool{New: func() any { b := make([]byte, 0, 64<<10); return &b }}

const maxPooledByteCap = 2 << 20

func (l *tableLane) recycleBatch(pb *laneBatch) {
	if pb.recycled {
		return
	}
	pb.recycled = true
	if pb.holder != nil {
		if cap(*pb.holder) <= maxPooledByteCap {
			*pb.holder = (*pb.holder)[:0]
			bytePool.Put(pb.holder)
		}
		pb.holder = nil
	}
	pb.buf = nil
}

// handleUnwritten prepares pb for retry IN PLACE (it never leaves l.pending).
// Sets pb.nextAt (backoff before next attempt) or transitions pb to stFailed/stUnknown
// when retries are exhausted or the error is permanent. Returns false when the
// dispatch of later batches must pause until this earlier batch is resolved.
func (l *tableLane) scheduleUnwritten(pb *laneBatch, now time.Time) bool {
	err := pb.resultErr()

	// 401 explicit pre-engine rejection: refresh token/session if allowed.
	if errorsIs401(err) {
		if l.c.login && pb.authRetries < 3 {
			ctx, cancel := context.WithTimeout(l.c.root, 15*time.Second)
			refErr := l.c.refresh(ctx, pb.token)
			cancel()
			if refErr == nil {
				pb.authRetries++
				pb.nextAt = now // eligible immediately on new token
				pb.backoff = 0
				return true
			}
			// Refresh failed: do NOT blindly retry; fail this batch explicitly.
			l.markFailed(pb, err)
			return false
		}
		if !l.c.login && pb.token != "" && pb.token != l.c.getToken() && pb.authRetries < 3 {
			pb.authRetries++
			pb.nextAt = now
			pb.backoff = 0
			return true
		}
	}

	if pb.retryStart.IsZero() {
		pb.retryStart = now
	}
	// Retryable 429 refusals or proven-unexecuted unmarked batches:
	if err == nil || is429(err) {
		if now.Sub(pb.retryStart) < retryBudgetWindow {
			if err == nil {
				// Proven-unexecuted (never appended by server): retry immediately.
				// Head-of-line order in l.pending still ensures any earlier
				// refused batch is dispatched before this one.
				pb.nextAt = now
			} else {
				if pb.backoff < 2*time.Millisecond {
					pb.backoff = 2 * time.Millisecond
				} else {
					pb.backoff *= 2
					if pb.backoff > 100*time.Millisecond {
						pb.backoff = 100 * time.Millisecond
					}
				}
				pb.retryCount++
				pb.nextAt = now.Add(pb.backoff)
			}
			return true
		}
		// Retry budget exhausted: report ErrUnknown (outcome cannot be asserted
		// for caller's business sequence without risking silent overwrite skip).
		l.markUnknown(pb, ErrUnknown)
		return false
	}

	// Non-retryable refusal (403, 507, 422, etc.): fail this batch.
	l.markFailed(pb, err)
	return false
}

func (l *tableLane) markFailed(pb *laneBatch, err error) {
	pb.resMu.Lock()
	pb.err = err
	pb.state.Store(stFailed)
	pb.resMu.Unlock()
}

func (l *tableLane) markUnknown(pb *laneBatch, err error) {
	pb.resMu.Lock()
	pb.err = err
	pb.state.Store(stUnknown)
	pb.resMu.Unlock()
}

// reapOutstanding is kept for direct unit-test interleaving calls; production
// path is reapPending. Uses the SAME single-snapshot ownership rule.
func (l *tableLane) reapOutstanding() { l.reapPending() }

// retireIfDone is used by direct unit tests after dropping their segment ref;
// batch is retained in l.pending (single owner) until reapPending recycles it.
func (l *tableLane) retireIfDone(pb *laneBatch) {
	if pb.state.Load() != stQueued && pb.state.Load() != stUnwritten &&
		pb.pendingSegs == 0 && pb.sendRefs.Load() == 0 {
		l.recycleBatch(pb)
	}
}

// dispatchPending walks l.pending in original logical order:
//   - stQueued entries are currently on the wire (from an earlier ordered send).
//   - stUnwritten entries are proven unexecuted and must be re-sent IN ORDER.
//     If its nextAt is in the future or sendAttempt fails, STOP immediately so
//     no later batch can overtake it.
func (l *tableLane) dispatchPending() {
	now := time.Now()
	seenGen := l.retryGen.Load() // snapshot BEFORE dispatching stUnwritten items
	inFlightQueued := 0
	for _, pb := range l.pending {
		st := pb.state.Load() // single snapshot per entry
		if st == stQueued {
			inFlightQueued++
			continue
		}
		if st != stUnwritten {
			continue
		}
		// A failed handoff sets nextAt without going through scheduleUnwritten
		// again. Enforce the budget even when no transport accepts the retry.
		if !pb.nextAt.IsZero() && !pb.retryStart.IsZero() && now.Sub(pb.retryStart) >= retryBudgetWindow {
			l.markUnknown(pb, ErrUnknown)
			continue
		}
		if !pb.nextAt.IsZero() && now.Before(pb.nextAt) {
			return // earlier retry still backing off: block all later dispatches
		}
		if pb.nextAt.IsZero() {
			if !l.scheduleUnwritten(pb, now) {
				continue // batch moved to stFailed/stUnknown; later healthy work continues
			}
		}
		if !pb.nextAt.IsZero() && now.Before(pb.nextAt) {
			return
		}
		if inFlightQueued >= laneStreamWindow || !l.canTransportNow() {
			return
		}
		if !l.trySend(pb) {
			// Transport momentarily unavailable/full: retry shortly WITHOUT
			// changing batch position or losing ownership.
			pb.nextAt = now.Add(5 * time.Millisecond)
			return
		}
		inFlightQueued++
	}
	l.seenRetryGen = seenGen
}

func (l *tableLane) canTransportNow() bool {
	if l.usePOST {
		return l.canSubmitHTTP()
	}
	st := l.c.peekStream()
	if st != nil {
		st.mu.Lock()
		closed := st.closed
		st.mu.Unlock()
		return !closed
	}
	off, retryAt := l.c.streamPolicyState()
	if off {
		return l.canSubmitHTTP()
	}
	_ = retryAt
	return true // allow getStream attempt on demand; trySend handles failures
}

// At a transport boundary recheck the prefix AFTER getting the new stream.
// An earlier queued attempt can still publish a refusal (including a sender
// between dequeue and registration). Terminal results cannot become retryable.
// Only this lane submits batches. A concurrent close on the same stream is
// serialized with submitAttempt by the stream mutex.
// Check the suffix too: a sender may have taken an item from the old
// queue without registering it yet. Until that item is classified we must
// not start a new epoch, even at the head of the retry queue.
func (l *tableLane) canStartEpoch(target *laneBatch) bool {
	before := true
	for _, pb := range l.pending {
		if pb == target {
			before = false
			continue
		}
		st := pb.state.Load()
		if st == stQueued || (before && st == stUnwritten) {
			return false
		}
	}
	return !before
}

func (l *tableLane) trySend(pb *laneBatch) bool {
	// Assign new attempt generation under resMu so stale old-attempt callbacks
	// (already queued or arriving later) cannot mutate this attempt's result.
	pb.resMu.Lock()
	l.nextAttemptID++
	attID := l.nextAttemptID
	pb.attemptID = attID
	pb.token = l.c.getToken()
	pb.err = nil
	pb.nextAt = time.Time{}
	pb.state.Store(stQueued)
	pb.resMu.Unlock()

	if l.usePOST {
		if l.sendHTTPAttempt(pb, attID) {
			return true
		}
	} else {
		st := l.c.getStream()
		if st != nil && (st == l.lastStream || l.canStartEpoch(pb)) {
			pb.token = st.token
			if st.submitAttempt(pb, attID) {
				l.lastStream = st
				return true
			}
		}
		// Stream unavailable or queue full. Only fall back to POST for this
		// batch if there are NO in-flight stream batches anywhere on this lane
		// (never cross POST and stream with unconfirmed earlier batches).
		if len(l.postIn) == 0 && l.canStartEpoch(pb) {
			l.lastStream = nil
			l.usePOST = true
			if l.sendHTTPAttempt(pb, attID) {
				return true
			}
		}
	}
	// Restore stUnwritten for retry if attempt could not be submitted.
	pb.resMu.Lock()
	if pb.state.Load() == stQueued && pb.attemptID == attID {
		if pb.retryStart.IsZero() {
			pb.retryStart = time.Now()
		}
		pb.state.Store(stUnwritten)
		l.retryGen.Add(1)
	}
	pb.resMu.Unlock()
	return false
}

func (l *tableLane) sendHTTPAttempt(pb *laneBatch, attID uint64) bool {
	if !l.canSubmitHTTP() {
		return false
	}
	a := &admission{ready: make(chan struct{}), notify: l.notifyTransport}
	ps := &postSlot{pb: pb, attemptID: attID, a: a, done: make(chan struct{})}
	l.postIn = append(l.postIn, ps)
	pb.sendRefs.Add(1)
	go func() {
		ctx := context.WithValue(l.c.root, admissionKey{}, a)
		err := l.c.writeBatch(ctx, pb.buf, pb.rows)
		ps.err = err // synchronized with reader via close(ps.done) happens-before
		close(ps.done)
		l.notifyTransport()
		// Keep sendRefs held until collectHTTP has read ps.err and settled pb,
		// so pb.buf is never recycled while writeBatch could still touch it.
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
			// ps.err is published before close(ps.done); pb.buf is not recycled
			// because sendRefs is only decremented AFTER setResultForAttempt.
			switch {
			case ps.err == nil:
				ps.pb.setResultForAttempt(nil, stDurable, ps.attemptID)
			case isRejectedError(ps.err):
				ps.pb.setResultForAttempt(ps.err, stUnwritten, ps.attemptID)
			default:
				ps.pb.setResultForAttempt(ErrUnknown, stUnknown, ps.attemptID)
			}
			ps.pb.sendRefs.Add(-1)
		default:
			keep = append(keep, ps)
		}
	}
	l.postIn = keep
	if len(l.postIn) == 0 {
		l.postIn = nil
	}
}

func (l *tableLane) canTransportSend() bool {
	if len(l.pending) >= laneStreamWindow+32 {
		return false
	}
	return l.canTransportNow()
}

func (l *tableLane) flushStage() bool {
	l.pruneStage()
	if len(l.stageRows) == 0 {
		return true
	}
	if !l.canTransportSend() {
		return false
	}
	// Do not start new batches while an earlier retry is waiting to preserve order.
	if !l.canSendNewPastRetries() {
		return false
	}

	holder := bytePool.Get().(*[]byte)
	buf, err := wire.Encode((*holder)[:0], wire.Batch{DB: l.table.DB, Table: l.table.Name, Kind: l.table.Kind, Rows: l.stageRows})
	if err != nil {
		if cap(*holder) <= maxPooledByteCap {
			*holder = (*holder)[:0]
			bytePool.Put(holder)
		}
		l.failAll(err)
		return false
	}
	*holder = buf
	pb := &laneBatch{lane: l, holder: holder, buf: buf, rows: len(l.stageRows)}
	l.nextAttemptID++
	pb.attemptID = l.nextAttemptID
	pb.state.Store(stUnwritten)
	l.pending = append(l.pending, pb) // enters unified ordered queue ONCE

	if !l.trySend(pb) {
		l.retryGen.Add(1)
		// trySend restored state to stUnwritten; batch remains owned in l.pending
		// and will be retried by dispatchPending. Still register its segs now so
		// ownership & Writer ledger are established exactly once.
		for _, sg := range l.stageSegs {
			sg.w.segs = append(sg.w.segs, segItem{b: pb, n: sg.n})
			pb.pendingSegs++
		}
		l.resetStage()
		return true
	}
	for _, sg := range l.stageSegs {
		sg.w.segs = append(sg.w.segs, segItem{b: pb, n: sg.n})
		pb.pendingSegs++
	}
	l.resetStage()
	return true
}

// canSendNewPastRetries returns false when there is an stUnwritten retry batch
// in l.pending whose nextAt is still pending; prevents new batches from being
// put on the wire before older refused batches have been dispatched.
func (l *tableLane) canSendNewPastRetries() bool {
	// O(1) and race-free: retryGen increments on every transition into stUnwritten.
	// seenRetryGen is set ONLY after dispatchPending has dispatched all stUnwritten
	// batches that existed at its entry snapshot. Any new refusal during or after
	// dispatch makes retryGen != seenRetryGen, blocking all new batches immediately.
	return l.seenRetryGen == l.retryGen.Load()
}

func (l *tableLane) resetStage() {
	clear(l.stageRows)
	l.stageRows = l.stageRows[:0]
	l.stageSegs = l.stageSegs[:0]
	l.stageBytes = 0
	l.stageOldest = time.Time{}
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
		progress := false
		for _, w := range l.active {
			if w.doneClosed {
				continue
			}
			if w.inflightRows >= 4*max(1, w.opt.BatchRows) {
				continue
			}
			for {
				w.qmu.Lock()
				emptyQ := w.jhead >= len(w.jobs)
				isCtrl := !emptyQ && (w.jobs[w.jhead].bar != nil || w.jobs[w.jhead].stop)
				w.qmu.Unlock()
				if emptyQ {
					break
				}
				if !isCtrl && (len(l.stageRows) == 0 && !l.canTransportSend() || !l.canSendNewPastRetries()) {
					break
				}
				j, ok := l.popJob(w)
				if !ok {
					break
				}
				progress = true
				if j.bar != nil || j.stop {
					// Flush barrier/Close: must flush current stage AND also order
					// after any earlier retry-pending batches of this lane.
					if !l.canSendNewPastRetries() {
						l.pushFrontJob(w, j)
						return
					}
					if len(l.stageRows) > 0 && !l.flushStage() {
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

func (l *tableLane) pruneStage() {
	l.pruneStageWhere(func(w *Writer) bool { return w.doneClosed })
}

func (l *tableLane) pruneStageFor(target *Writer) {
	l.pruneStageWhere(func(w *Writer) bool { return w == target })
}

func (l *tableLane) pruneStageWhere(drop func(*Writer) bool) {
	if len(l.stageSegs) == 0 {
		return
	}
	pruned := false
	for _, sg := range l.stageSegs {
		if drop(sg.w) {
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
		if drop(sg.w) {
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
	if len(l.active) == 0 && cap(keep) > 16 {
		l.active = nil
	}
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
		case stFailed, stUnknown:
			err := s.b.resultErr()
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
			// stQueued or stUnwritten: Writer's contiguous prefix pauses here.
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
	for _, s := range w.segs {
		if s.b != nil {
			s.b.pendingSegs--
		}
	}
	clear(w.segs)
	w.segs = nil
	w.inflightRows = 0
	l.pruneStageFor(w)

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
	for _, pb := range l.pending {
		pb.resMu.Lock()
		if pb.state.Load() == stQueued || pb.state.Load() == stUnwritten {
			pb.err = ErrUnknown
			pb.state.Store(stUnknown)
		}
		pb.resMu.Unlock()
	}
	for _, w := range l.active {
		if !w.doneClosed {
			l.failWriter(w, err)
		}
	}
	l.active = nil
	l.reapPending()
}

func is429(err error) bool {
	var remote *Error
	return errors.As(err, &remote) && remote.Status == 429
}

func errorsIs401(err error) bool {
	var remote *Error
	return errors.As(err, &remote) && remote.Status == 401
}
