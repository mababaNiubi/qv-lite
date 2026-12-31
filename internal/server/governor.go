package server

import (
	"context"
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
	if t.n >= len(t.keys) {
		return false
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
	return t.databaseLimit(db, table) == 0
}

// databaseLimit returns 0 when admitted, 429 when a write quota is full, or
// 503 when the database is closing for idle reclamation. Both database and
// table keys and the database pin are acquired under one lock acquisition.
func (t *requestTrace) databaseLimit(db, table string) int {
	g := &t.s.gov
	limitDB, limitTable := g.limits.Database.limit(t.kind), g.limits.Table.limit(t.kind)
	kdb := resourceKey{class: t.kind, db: db}
	ktable := resourceKey{class: t.kind, db: db, table: table}
	g.mu.Lock()
	if t.n+2 > len(t.keys) ||
		(limitDB > 0 && g.counts[kdb] >= limitDB) ||
		(limitTable > 0 && g.counts[ktable] >= limitTable) {
		g.mu.Unlock()
		return 429
	}
	if !g.pinLocked(db) {
		g.mu.Unlock()
		return 503
	}
	if limitDB > 0 {
		if g.counts == nil {
			g.counts = make(map[resourceKey]int)
		}
		g.counts[kdb]++
		t.keys[t.n] = kdb
		t.n++
	}
	if limitTable > 0 {
		if g.counts == nil {
			g.counts = make(map[resourceKey]int)
		}
		g.counts[ktable]++
		t.keys[t.n] = ktable
		t.n++
	}
	g.mu.Unlock()
	t.db = db
	return 0
}
func (t *requestTrace) release() {
	g := &t.s.gov
	if t.n != 0 {
		g.mu.Lock()
		for i := 0; i < t.n; i++ {
			k := t.keys[i]
			if g.counts[k] <= 1 {
				delete(g.counts, k)
			} else {
				g.counts[k]--
			}
			t.keys[i] = resourceKey{}
		}
		t.n = 0
		g.mu.Unlock()
	}
	if t.db != "" {
		g.unpin(t.db)
		t.db = ""
	}
}

func (g *governor) pin(name string) bool {
	if g.limits.IdleSeconds == 0 {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pinLocked(name)
}

// pinLocked requires g.mu held.
func (g *governor) pinLocked(name string) bool {
	if g.limits.IdleSeconds == 0 {
		return true
	}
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
	defer g.mu.Unlock()
	g.unpinLocked(name)
}

func (g *governor) unpinLocked(name string) {
	if g.limits.IdleSeconds == 0 {
		return
	}
	d := g.databases[name]
	if d == nil {
		return
	}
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
}

// pipelineOK reports whether early-102 credits fit alongside the current
// holder's write quota reservations. Global pipeline credits are bounded by
// limit pipelineCreditCap, so leaving that many spare slots per key bounds
// all concurrently spawned follow-up requests without a reservation map.
const pipelineCreditCap = 4

func (g *governor) pipelineOK(t *requestTrace) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, k := range t.keys[:t.n] {
		var limit int
		switch {
		case k.user != "":
			limit = g.limits.User.limit(k.class)
		case k.table != "":
			limit = g.limits.Table.limit(k.class)
		default:
			limit = g.limits.Database.limit(k.class)
		}
		if limit > 0 && g.counts[k]+pipelineCreditCap >= limit {
			return false
		}
	}
	return true
}

// quotaTicket accounts one in-flight write batch on a persistent stream
// against the same user/database/table write quotas as one POST request.
type quotaTicket struct {
	g    *governor
	keys [3]resourceKey
	n    int
	pin  string
}

func (g *governor) acquireBatch(subject, db, table string) (quotaTicket, bool) {
	var t quotaTicket
	t.g = g
	want := [3]resourceKey{
		{class: classWrite, user: subject},
		{class: classWrite, db: db},
		{class: classWrite, db: db, table: table},
	}
	lims := [3]int{g.limits.User.Writes, g.limits.Database.Writes, g.limits.Table.Writes}
	g.mu.Lock()
	defer g.mu.Unlock()
	for i, k := range want {
		if lims[i] == 0 {
			continue
		}
		if g.counts[k] >= lims[i] {
			t.releaseLocked()
			return quotaTicket{}, false
		}
		if g.counts == nil {
			g.counts = make(map[resourceKey]int)
		}
		g.counts[k]++
		t.keys[t.n] = k
		t.n++
	}
	if !g.pinLocked(db) {
		t.releaseLocked()
		return quotaTicket{}, false
	}
	if g.limits.IdleSeconds > 0 {
		t.pin = db
	}
	return t, true
}

// waitBatchQuota waits until one batch's user/database/table write quotas and
// database pin are available. Waiting on a stream applies HTTP/2 flow-control
// backpressure instead of aborting the stream on transient quota saturation.
func (g *governor) waitBatchQuota(ctx context.Context, subject, db, table string) (quotaTicket, error) {
	var abort func() bool
	if v, ok := ctx.Value(quotaAbortKey{}).(func() bool); ok {
		abort = v
	}
	t, ok := g.acquireBatch(subject, db, table)
	if ok {
		return t, nil
	}
	timer := time.NewTimer(10 * time.Millisecond)
	defer timer.Stop()
	giveupTimeout := 120 * time.Millisecond
	if v, ok := ctx.Value(quotaTimeoutKey{}).(time.Duration); ok && v > 0 {
		giveupTimeout = v
	}
	giveup := time.NewTimer(giveupTimeout)
	defer giveup.Stop()
	for {
		select {
		case <-ctx.Done():
			return quotaTicket{}, ctx.Err()
		case <-giveup.C:
			return quotaTicket{}, errQuotaTimeout
		case <-timer.C:
			if abort != nil && !abort() {
				return quotaTicket{}, errQuotaAborted
			}
			t, ok := g.acquireBatch(subject, db, table)
			if ok {
				return t, nil
			}
			timer.Reset(10 * time.Millisecond)
		}
	}
}

type quotaAbortKey struct{}
type quotaTimeoutKey struct{}

var errQuotaTimeout = errors.New("write quota timeout")
var errQuotaAborted = errors.New("write quota wait aborted")

func (t *quotaTicket) releaseLocked() {
	g := t.g
	for _, k := range t.keys[:t.n] {
		if g.counts[k] <= 1 {
			delete(g.counts, k)
		} else {
			g.counts[k]--
		}
	}
	t.n = 0
	if t.pin != "" {
		g.unpinLocked(t.pin)
		t.pin = ""
	}
}

func (t *quotaTicket) release() {
	if t == nil || t.g == nil || t.n == 0 && t.pin == "" {
		return
	}
	t.g.mu.Lock()
	t.releaseLocked()
	t.g.mu.Unlock()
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
