package server

import (
	"context"
	"math/bits"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"
)

type calls struct {
	completed, errors, rejected, unfinished, ns atomic.Uint64
	active                                      atomic.Int64
	latency                                     [32]atomic.Uint64
}
type operation struct {
	ID      string `json:"request_id"`
	Actor   string `json:"actor"`
	DB      string `json:"db"`
	Table   string `json:"table"`
	Kind    string `json:"kind"`
	Started int64  `json:"started_ms"`
	cancel  context.CancelFunc
}
type observation struct {
	started                                                                                    time.Time
	calls                                                                                      [5]calls
	confirmed, batches, unknown, limited, loginsFailed, denied, throttled, closed, closeErrors atomic.Uint64
	waiting, waitingRows                                                                       atomic.Int64
	busyInflight, busyQueueFull, busyQueueTimeout, streamRejected                              atomic.Uint64
	streamActive, streamInflight, streamInflightRows                                           atomic.Int64
	streamSlotWaitNS                                                                           atomic.Uint64
	scanned, streamBytes, stalls, aborted, queryTimeouts, cancelRequests                       atomic.Uint64
	sockets, adminSockets                                                                      atomic.Int64
	socketReject                                                                               atomic.Uint64
	mu                                                                                         sync.Mutex
	jobs                                                                                       map[string]operation
	disk                                                                                       chan struct{}
}
type requestTrace struct {
	s           *Server
	start       time.Time
	subject, db string
	keys        [4]resourceKey // initial account, SQL write account, database and table
	n           int
	kind        workload
	status      int
}

func (t *requestTrace) finish() {
	t.release()
	m := &t.s.obs
	m.calls[t.kind].active.Add(-1)
	c := &m.calls[t.kind]
	switch {
	case t.status == 0:
		c.unfinished.Add(1)
	case t.status == 429 || t.status == 507 || t.status == 413:
		c.rejected.Add(1)
	case t.status >= 400:
		c.errors.Add(1)
	}
	d := time.Since(t.start)
	c.ns.Add(uint64(d))
	c.latency[min(31, bits.Len64(uint64(d.Microseconds())))].Add(1)
	c.completed.Add(1)
}
func (c *calls) snapshot() response {
	var buckets [32]uint64
	var n uint64
	for i := range buckets {
		buckets[i] = c.latency[i].Load()
		n += buckets[i]
	}
	percentile := func(p uint64) uint64 {
		if n == 0 {
			return 0
		}
		var seen uint64
		for i, v := range buckets {
			seen += v
			if seen*100 >= p*n {
				return 1 << i
			}
		}
		return 0
	}
	return response{"completed": c.completed.Load(), "active": c.active.Load(), "errors": c.errors.Load(), "rejected": c.rejected.Load(), "incomplete": c.unfinished.Load(), "elapsed_ns": c.ns.Load(), "p50_us": percentile(50), "p95_us": percentile(95), "p99_us": percentile(99), "buckets": buckets}
}

func (s *Server) track(o reply, cancel context.CancelFunc, db, table, kind string) func() {
	m := &s.obs
	m.mu.Lock()
	if m.jobs == nil {
		m.jobs = make(map[string]operation)
	}
	m.jobs[o.id] = operation{o.id, o.actor, db, table, kind, time.Now().UnixMilli(), cancel}
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.jobs, o.id)
		m.mu.Unlock()
		cancel()
	}
}
func (s *Server) cancelQuery(id string) bool {
	m := &s.obs
	m.mu.Lock()
	op, ok := m.jobs[id]
	m.mu.Unlock()
	if ok {
		m.cancelRequests.Add(1)
		op.cancel()
	}
	return ok
}
func (s *Server) Socket(admin bool, delta int64) {
	if admin {
		s.obs.adminSockets.Add(delta)
	} else {
		s.obs.sockets.Add(delta)
	}
}
func (s *Server) SocketRefused() { s.obs.socketReject.Add(1) }

func (s *Server) metrics() response {
	m := &s.obs
	m.mu.Lock()
	jobs := make([]operation, 0, len(m.jobs))
	for _, op := range m.jobs {
		jobs = append(jobs, op)
	}
	m.mu.Unlock()
	req := response{}
	for i, name := range workNames {
		req[name] = m.calls[i].snapshot()
	}
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	metrics.Read(samples)
	g := &s.commits
	return response{
		"started_ms": m.started.UnixMilli(), "uptime_ms": time.Since(m.started).Milliseconds(),
		"requests": req, "confirmed_points": m.confirmed.Load(), "confirmed_batches": m.batches.Load(), "unknown_batches": m.unknown.Load(),
		"sync_requests": g.requests.Load(), "sync_rounds": g.rounds.Load(), "sync_round_ns": g.roundNS.Load(), "sync_wait_ns": g.waitNS.Load(), "sync_publish_ns": g.publishNS.Load(), "write_append_ns": g.appendNS.Load(),
		"sync_pending": m.waiting.Load(), "sync_pending_points": m.waitingRows.Load(), "sync_errors": g.failures.Load(),
		"stream_active": m.streamActive.Load(), "stream_inflight_batches": m.streamInflight.Load(), "stream_inflight_points": m.streamInflightRows.Load(),
		"stream_slot_wait_ns": m.streamSlotWaitNS.Load(), "sync_confirmed_points": g.confirmedRows.Load(),
		"write_inflight": len(s.writeInFlight), "write_queued": len(s.writeQueue), "write_processing": len(s.dataSlots),
		"write_busy_inflight": m.busyInflight.Load(), "write_busy_queue_full": m.busyQueueFull.Load(), "write_busy_queue_timeout": m.busyQueueTimeout.Load(),
		"jobs": jobs, "cancel_requests": m.cancelRequests.Load(), "query_timeouts": m.queryTimeouts.Load(),
		"scan_rows": m.scanned.Load(), "scan_bytes": m.streamBytes.Load(), "scan_stalls": m.stalls.Load(), "scan_aborted": m.aborted.Load(),
		"limits": s.gov.limits, "quota_usage": s.gov.usage(), "quota_rejections": m.limited.Load(),
		"login_failures": m.loginsFailed.Load(), "auth_denied": m.denied.Load(), "login_throttled": m.throttled.Load(),
		"data_connections": m.sockets.Load(), "admin_connections": m.adminSockets.Load(), "connection_rejections": m.socketReject.Load(),
		"free_bytes": s.freeBytes.Load(), "writes_blocked": s.storageBlocked.Load(), "recovery_required": s.unhealthyDatabases(), "certificate_expires": s.expires.Load(),
		"closed_databases": m.closed.Load(), "database_close_errors": m.closeErrors.Load(),
		"goroutines": runtime.NumGoroutine(), "heap_bytes": samples[0].Value.Uint64(), "go_memory_bytes": samples[1].Value.Uint64() - samples[2].Value.Uint64(),
		"resources": s.store.Resources(),
	}
}
