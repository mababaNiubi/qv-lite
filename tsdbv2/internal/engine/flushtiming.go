package engine

import "sync"

// flushTiming is what the cost tests read about the flush pipeline. It is
// always kept, because it is written once per memtable: how long the
// worker waited for room in the queue of sealed memtables, how long a
// sealed memtable waited for its flush, how long each commit took and how
// much of it went into sorting out-of-order series. The last few waits
// and commits are also kept as intervals, so that slow queries can be
// lined up against them.
type flushTiming struct {
	mu         sync.Mutex
	sealCalls  int
	sealWait   tally // the worker, in sealLocked, waiting for room
	queueWait  tally // a sealed memtable, waiting for the flush goroutine
	commit     tally // one commit, from encode to WAL truncation
	sort       tally // per commit, the sorting of out-of-order series
	waits      ring  // the times the worker waited for room
	commits    ring  // the commits
	commitsAll int
}

type tally struct {
	n     int
	total int64 // ns
	max   int64 // ns
}

func (t *tally) add(d int64) {
	t.n++
	t.total += d
	t.max = max(t.max, d)
}

// span is an interval on the monotonic clock: when it began and how long
// it lasted, both in nanoseconds.
type span struct{ start, dur int64 }

// ring keeps the last intervals it was given.
type ring struct {
	a [64]span
	i int
	n int
}

func (r *ring) add(start, dur int64) {
	r.a[r.i%len(r.a)] = span{start, dur}
	r.i++
	r.n++
}

func (r *ring) spans() []span {
	out := make([]span, 0, min(r.i, len(r.a)))
	for k := r.i - min(r.i, len(r.a)); k < r.i; k++ {
		out = append(out, r.a[k%len(r.a)])
	}
	return out
}

func (f *flushTiming) sealed(start int64, blocked bool) {
	f.mu.Lock()
	f.sealCalls++
	if blocked {
		d := monotonicNanos() - start
		f.sealWait.add(d)
		f.waits.add(start, d)
	}
	f.mu.Unlock()
}

// flushed records one commit of a memtable sealed at sealedAt and taken
// by the flush goroutine at start.
func (f *flushTiming) flushed(sealedAt, start int64, sortNanos int64) {
	d := monotonicNanos() - start
	f.mu.Lock()
	f.queueWait.add(start - sealedAt)
	f.commit.add(d)
	f.sort.add(sortNanos)
	f.commits.add(start, d)
	f.commitsAll++
	f.mu.Unlock()
}
