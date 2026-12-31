package server

import (
	"errors"
	"sync"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

type Quota struct {
	Writes  int `json:"writes"`
	Latest  int `json:"latest"`
	Queries int `json:"queries"`
	Scans   int `json:"scans"`
}
type Limits struct {
	User             Quota  `json:"per_user"`
	Database         Quota  `json:"per_database"`
	Table            Quota  `json:"per_table"`
	IdleSeconds      int    `json:"database_idle_seconds"`
	TableIdleSeconds int    `json:"table_idle_seconds"`
	SpanSeconds      int64  `json:"max_range_seconds"`
	ScanRows         uint64 `json:"scan_rows"`
	ScanBytes        uint64 `json:"scan_bytes"`
	AggregatePoints  int    `json:"aggregate_points"`
}

func (l Limits) Validate() error {
	for _, q := range []Quota{l.User, l.Database, l.Table} {
		if min(q.Writes, q.Latest, q.Queries, q.Scans) < 0 {
			return errors.New("negative service quota")
		}
	}
	if l.IdleSeconds < 0 || l.TableIdleSeconds < 0 || l.IdleSeconds > 31536000 || l.TableIdleSeconds > 31536000 || l.SpanSeconds < 0 || l.SpanSeconds > 9223372036 || l.AggregatePoints < 0 || l.AggregatePoints > 1000000 {
		return errors.New("invalid service limit")
	}
	return nil
}
func (l Limits) tooWide(lo, hi int64) bool {
	return l.SpanSeconds > 0 && hi-lo >= l.SpanSeconds*int64(time.Second)
}

type workload int

const (
	classControl workload = iota
	classWrite
	classLatest
	classQuery
	classScan
)

func (q Quota) limit(k workload) int {
	return [...]int{0, q.Writes, q.Latest, q.Queries, q.Scans}[k]
}

type resourceKey struct {
	class           workload
	user, db, table string
}
type databaseUse struct {
	name       string
	prev, next *databaseUse
	refs       int
	closing    bool
	idle       time.Time
}
type governor struct {
	limits      Limits
	mu          sync.Mutex
	counts      map[resourceKey]int
	databases   map[string]*databaseUse
	first, last *databaseUse
}

// Configure is only called before serving. Limits never change in flight.
func (s *Server) Configure(l Limits) error {
	if e := l.Validate(); e != nil {
		return e
	}
	s.gov.limits = l
	return nil
}

// Only concurrent requests have quota entries. Check account limits before
// consuming a body slot. The database and table are known after decoding.
func (t *requestTrace) take(k resourceKey, n int) bool {
	if n == 0 {
		return true
	}
	g := &t.s.gov
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.counts[k] >= n {
		return false
	}
	if g.counts == nil {
		g.counts = make(map[resourceKey]int)
	}
	g.counts[k]++
	t.keys[t.n] = k
	t.n++
	return true
}
func (t *requestTrace) user(k workload) bool {
	if t.kind != k {
		t.s.obs.calls[t.kind].active.Add(-1)
		t.s.obs.calls[k].active.Add(1)

	}
	t.kind = k
	return t.take(resourceKey{class: k, user: t.subject}, t.s.gov.limits.User.limit(k))
}
func (t *requestTrace) database(db, table string) bool {
	g := &t.s.gov
	if !t.take(resourceKey{class: t.kind, db: db}, g.limits.Database.limit(t.kind)) ||
		!t.take(resourceKey{class: t.kind, db: db, table: table}, g.limits.Table.limit(t.kind)) {
		return false
	}
	if !g.pin(db) {
		return false
	}
	t.db = db
	return true
}
func (t *requestTrace) release() {
	g := &t.s.gov
	if t.n != 0 {
		g.mu.Lock()
		for _, k := range t.keys[:t.n] {
			if g.counts[k] == 1 {
				delete(g.counts, k)
			} else {
				g.counts[k]--
			}
		}
		g.mu.Unlock()
	}
	if t.db != "" {
		g.unpin(t.db)
	}
}

func (g *governor) pin(name string) bool {
	if g.limits.IdleSeconds == 0 {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	d := g.databases[name]
	if d == nil {
		if g.databases == nil {
			g.databases = make(map[string]*databaseUse)
		}
		d = &databaseUse{name: name}
		g.databases[name] = d
	}
	if d.closing {
		return false
	}
	if d.refs == 0 && !d.idle.IsZero() {
		g.unlink(d)
	}
	d.refs++
	return true
}
func (g *governor) unpin(name string) {
	if g.limits.IdleSeconds == 0 {
		return
	}
	g.mu.Lock()
	d := g.databases[name]
	d.refs--
	if d.refs == 0 {
		d.idle = time.Now()
		d.prev = g.last
		if g.last != nil {
			g.last.next = d
		} else {
			g.first = d
		}
		g.last = d
	}
	g.mu.Unlock()
}

// Intrusive idle queue avoids a map scan under the write-path lock and
// avoids allocating a list element for every isolated batch.
func (g *governor) unlink(d *databaseUse) {
	if d.prev != nil {
		d.prev.next = d.next
	} else {
		g.first = d.next
	}
	if d.next != nil {
		d.next.prev = d.prev
	} else {
		g.last = d.prev
	}
	d.prev = nil
	d.next = nil
	d.idle = time.Time{}
}

var errRetiring = errors.New("database closing")

// Metadata callers never retain the database beyond their local operation.
func (s *Server) metadataDB(name string) (*tsdb.Database, error) {
	if _, e := s.store.DatabaseIdentity(name); e != nil {
		return nil, e
	}
	if !s.gov.pin(name) {
		return nil, errRetiring
	}
	d, e := s.store.Database(name)
	if e != nil {
		s.gov.unpin(name)
	}
	return d, e
}

// Stop starting more closes after a short maintenance slice. A close
// already running may take longer. Never hold the accounting lock across I/O.
// Concurrent open attempts see a retryable rejection until close finishes.
func (s *Server) ReapIdle(now time.Time) error {
	g := &s.gov
	deadline := time.Now().Add(100 * time.Millisecond)
	for {
		if g.limits.IdleSeconds == 0 || s.draining.Load() || s.failed.Load() || s.storageBlocked.Load() || time.Now().After(deadline) {
			return nil
		}
		g.mu.Lock()
		d := g.first
		if d == nil || now.Sub(d.idle) < time.Duration(g.limits.IdleSeconds)*time.Second {
			g.mu.Unlock()
			return nil
		}
		candidate := d.name
		g.unlink(d)
		d.closing = true
		g.mu.Unlock()
		err := s.store.CloseDatabase(candidate)
		g.mu.Lock()
		delete(g.databases, candidate)
		g.mu.Unlock()
		if err != nil {
			s.obs.closeErrors.Add(1)
			return err
		}
		s.obs.closed.Add(1)
	}
}

var workNames = [...]string{"control", "write", "latest", "query", "scan"}

type quotaUsage struct {
	Account  string `json:"account_id,omitempty"`
	Database string `json:"db,omitempty"`
	Table    string `json:"table,omitempty"`
	Kind     string `json:"kind"`
	Used     int    `json:"used"`
}

func (g *governor) usage() []quotaUsage {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]quotaUsage, 0, len(g.counts))
	for k, n := range g.counts {
		out = append(out, quotaUsage{k.user, k.db, k.table, workNames[k.class], n})
	}
	return out
}
