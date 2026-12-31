package server

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

type syncSource interface{ Sync() error }

// The group key is the database object and table name. A round captures
// publication once for the entire cohort. Other tables can publish in
// parallel and share the WAL's existing SyncThrough barrier.
type tableSync struct {
	db        *tsdb.Database
	table     string
	publishNS *atomic.Uint64
}

func (t tableSync) Sync() error {
	start := time.Now()
	point, err := t.db.SyncPoint(t.table)
	t.publishNS.Add(uint64(time.Since(start)))
	if err != nil {
		return err
	}
	return point.Sync()
}

type syncGroup struct {
	mu                                   sync.Mutex
	active                               map[syncSource]*syncRound
	failures                             atomic.Uint64
	rounds, requests, confirmedRows      atomic.Uint64
	roundNS, waitNS, appendNS, publishNS atomic.Uint64
}
type syncRound struct {
	next *syncRound
	done chan struct{}
	err  error
	rows uint64
	// hooks run after r.done is closed and outside g.mu. Callers append
	// hooks only under g.mu on rounds not yet running Sync.
	hooks []func(error)
}

func (g *syncGroup) confirm(db *tsdb.Database, table string) error {
	return g.wait(tableSync{db, table, &g.publishNS})
}

// The running round may already have sampled its accepted prefix. No
// request arriving later can rely on that receipt, even on the same table.
func (g *syncGroup) wait(source syncSource) error {
	return g.waitAccepted(source, nil)
}

func (g *syncGroup) waitAccepted(source syncSource, accepted func()) error {
	return g.waitAcceptedRows(source, 0, accepted)
}

func (g *syncGroup) waitAcceptedRows(source syncSource, rows uint64, accepted func()) error {
	start := time.Now()
	g.mu.Lock()
	g.requests.Add(1)
	head := g.active[source]
	var r *syncRound
	if head != nil {
		if head.next == nil {
			head.next = &syncRound{done: make(chan struct{})}
		}
		r = head.next
		r.rows += rows
		g.mu.Unlock()
	} else {
		if g.active == nil {
			g.active = make(map[syncSource]*syncRound)
		}
		r = &syncRound{done: make(chan struct{}), rows: rows}
		g.active[source] = r
		g.mu.Unlock()
		go g.drain(source, r)
		// For newly created round, also accumulate rows arriving in next.
	}
	// Register before signalling the writer. No queue lock spans network I/O.
	if accepted != nil {
		accepted()
	}
	<-r.done
	g.waitNS.Add(uint64(time.Since(start)))
	return r.err
}

// submit registers a completion callback without blocking the caller on disk
// durability. The callback runs after this batch's cohort round finishes and
// never implies durability for any other batch or stream sequence.
func (g *syncGroup) submitRows(source syncSource, rows uint64, hook func(error)) {
	start := time.Now()
	g.requests.Add(1)
	g.mu.Lock()
	if g.active == nil {
		g.active = make(map[syncSource]*syncRound)
	}
	wrapped := func(err error) {
		g.waitNS.Add(uint64(time.Since(start)))
		hook(err)
	}
	head := g.active[source]
	if head != nil {
		if head.next == nil {
			head.next = &syncRound{done: make(chan struct{})}
		}
		r := head.next
		r.rows += rows
		r.hooks = append(r.hooks, wrapped)
		g.mu.Unlock()
		return
	}
	r := &syncRound{done: make(chan struct{}), rows: rows, hooks: []func(error){wrapped}}
	g.active[source] = r
	g.mu.Unlock()
	go g.drain(source, r)
}

func (g *syncGroup) drain(source syncSource, r *syncRound) {
	for r != nil {
		g.rounds.Add(1)
		start := time.Now()
		r.err = source.Sync()
		if r.err == nil && r.rows > 0 {
			g.confirmedRows.Add(r.rows)
		}
		if r.err != nil {
			g.failures.Add(1)
		}
		g.roundNS.Add(uint64(time.Since(start)))
		g.mu.Lock()
		next := r.next
		if next == nil {
			delete(g.active, source)
		} else {
			g.active[source] = next
		}
		hooks := r.hooks
		r.hooks = nil
		close(r.done)
		g.mu.Unlock()
		for _, h := range hooks {
			h(r.err)
		}
		r = next
	}
}
