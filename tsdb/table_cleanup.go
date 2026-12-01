package tsdb

import (
	"time"
)

// runCleanupLoop periodically removes expired data segments in the background.
// It exits when the table context is cancelled (e.g. on Close).
func (s *ssTable) runCleanupLoop() {
	defer close(s.cleanupDone)
	if s.expirationMinuteTime == 0 {
		return
	}
	interval := s.cleanupInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	// Initial sweep: clean up files that expired while the database was down.
	s.cleanupExpired()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.cleanupExpired()
		}
	}
}

// cleanupExpired removes segments older than the expiration window. It acquires
// locks.flush to avoid racing with a concurrent flushCache: glowWrite reads the
// segment list via GetLastFragmentation without the segment mutex, so cleanup
// must not restructure the list at the same time.
func (s *ssTable) cleanupExpired() {
	s.locks.flush.Lock()
	defer s.locks.flush.Unlock()
	s.segments.Remove(Now().UnixNano() - s.expirationMinuteTime)
}

// setAsyncErr records a failure from the async flush goroutine. The error is
// surfaced to the next write that blocks on a full WAL and by Close, since the
// goroutine itself has no caller to return it to.
func (s *ssTable) setAsyncErr(err error) {
	s.asyncErr.Store(err)
}
