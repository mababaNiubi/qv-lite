package tsdb

import (
	"testing"
	"time"
)

// newRetentionFixture returns a lock pair and a segment list holding two
// committed segments: the first is named after Now(), the second one
// nanosecond later, which is how AddTransactionSegment keeps the list ordered.
func newRetentionFixture(t *testing.T) (*tableLocks, *fileSegmentList) {
	t.Helper()
	locks := &tableLocks{}
	segments := &fileSegmentList{}
	if err := segments.BuildFragmentation(t.TempDir(), NoCompressor{}); err != nil {
		t.Fatal(err)
	}
	if err := segments.OpenTransaction(); err != nil {
		t.Fatal(err)
	}
	if _, err := segments.GetLastFragmentation().Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := segments.AddTransactionSegment(); err != nil {
		t.Fatal(err)
	}
	if _, err := segments.GetLastFragmentation().Write([]byte("second")); err != nil {
		t.Fatal(err)
	}
	if err := segments.CommitTransactionFileSegment(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, s := range segments.segments {
			_ = s.Cleanup()
		}
		segments.Close()
	})
	return locks, segments
}

// freezeClock pins the process-wide clock and restores it when the test ends.
// Tests that use it must not run in parallel.
func freezeClock(t *testing.T, now time.Time) {
	t.Helper()
	t.Cleanup(func() { RegisterClock(nil) })
	RegisterClock(fixedClock{now})
}

var retentionStart = time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC)

func TestRetentionSweepRemovesOnlyExpiredSegments(t *testing.T) {
	freezeClock(t, retentionStart)
	locks, segments := newRetentionFixture(t)
	r := newRetention(locks, segments, int64(time.Hour), false, 0)

	// Nothing is older than a one-hour window.
	r.sweep()
	if got := len(segments.segments); got != 2 {
		t.Fatalf("segments after a sweep with nothing expired = %d, want 2", got)
	}

	// Two hours later the first segment lies outside the window. The newest
	// segment is always kept.
	RegisterClock(fixedClock{retentionStart.Add(2 * time.Hour)})
	r.sweep()
	if got := len(segments.segments); got != 1 {
		t.Fatalf("segments after a sweep = %d, want 1", got)
	}
	if ts := segments.segments[0].GetMinTms(); ts != retentionStart.UnixNano()+1 {
		t.Fatalf("remaining segment starts at %d, want %d", ts, retentionStart.UnixNano()+1)
	}
}

func TestRetentionInlineSweepRunsOnlyWithoutLoopOrWindow(t *testing.T) {
	// The segments are named after Now(), so build them at the start and move
	// the clock forward afterwards.
	freezeClock(t, retentionStart)
	locks, segments := newRetentionFixture(t)
	RegisterClock(fixedClock{retentionStart.Add(2 * time.Hour)})

	// A running background loop owns the sweeps, so the flush path must not
	// sweep as well.
	newRetention(locks, segments, int64(time.Hour), true, 0).inlineSweep()
	if got := len(segments.segments); got != 2 {
		t.Fatalf("inline sweep with a background loop removed a segment: %d left, want 2", got)
	}

	// A zero window disables retention.
	newRetention(locks, segments, 0, false, 0).inlineSweep()
	if got := len(segments.segments); got != 2 {
		t.Fatalf("inline sweep without a window removed a segment: %d left, want 2", got)
	}

	// Only the flush-path configuration sweeps inline.
	newRetention(locks, segments, int64(time.Hour), false, 0).inlineSweep()
	if got := len(segments.segments); got != 1 {
		t.Fatalf("inline sweep left %d segments, want 1", got)
	}
}

func TestRetentionLoopStopsWithItsStopChannel(t *testing.T) {
	freezeClock(t, retentionStart)
	locks, segments := newRetentionFixture(t)
	stop := make(chan struct{})

	looped := newRetention(locks, segments, int64(time.Hour), true, time.Hour)
	looped.start(stop)
	if looped.done == nil {
		t.Fatal("async retention did not start its loop")
	}
	close(stop)
	looped.wait()
	select {
	case <-looped.done:
	default:
		t.Fatal("wait returned before the loop had exited")
	}

	// Without the background loop, start is a no-op and wait returns at once.
	inline := newRetention(locks, segments, int64(time.Hour), false, time.Hour)
	inline.start(stop)
	inline.wait()
	if inline.done != nil {
		t.Fatal("sync retention started a loop")
	}
}
