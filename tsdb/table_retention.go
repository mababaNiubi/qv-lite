package tsdb

import (
	"time"
)

// retention evicts the segments of one table that are older than its
// expiration window. It runs either as a background loop (async) or inline
// after every flush, never both.
type retention struct {
	locks    *tableLocks
	segments *fileSegmentList

	// expire is the window in nanoseconds; zero disables retention.
	expire   int64
	async    bool
	interval time.Duration

	// done is closed when the background loop has exited. It is nil while no
	// loop is running.
	done chan struct{}
}

// newRetention returns a sweeper for the segment list; a zero expire disables
// it.
func newRetention(locks *tableLocks, segments *fileSegmentList, expire int64, async bool, interval time.Duration) *retention {
	return &retention{
		locks:    locks,
		segments: segments,
		expire:   expire,
		async:    async,
		interval: interval,
	}
}

// start launches the background loop when async cleanup is enabled; stop ends
// it. It does nothing otherwise, leaving inline sweeps to the flush path.
func (r *retention) start(stop <-chan struct{}) {
	if !r.async {
		return
	}
	r.done = make(chan struct{})
	go r.runLoop(stop)
}

// wait blocks until the background loop has exited, and returns at once when
// no loop is running.
func (r *retention) wait() {
	if r.done != nil {
		<-r.done
	}
}

// runLoop sweeps once at start, then on every interval until stop closes.
func (r *retention) runLoop(stop <-chan struct{}) {
	defer close(r.done)
	if r.expire == 0 {
		return
	}
	interval := r.interval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	// Initial sweep: clean up files that expired while the database was down.
	r.sweep()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			r.sweep()
		}
	}
}

// sweep removes the segments older than the expiration window. It takes the
// flush lock to avoid racing with a concurrent flush: glowWrite reads the
// segment list via GetLastFragmentation without the list's lock, so a sweep
// must not restructure the list at the same time.
func (r *retention) sweep() {
	r.locks.flush.Lock()
	defer r.locks.flush.Unlock()
	r.segments.Remove(Now().UnixNano() - r.expire)
}

// inlineSweep is the flush-path variant, used when no background loop runs.
// The caller already holds the flush lock, so this must not take it again.
func (r *retention) inlineSweep() {
	if !r.async && r.expire != 0 {
		r.segments.Remove(Now().UnixNano() - r.expire)
	}
}
