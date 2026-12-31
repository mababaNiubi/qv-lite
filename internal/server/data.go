// Package server implements the authenticated local data and management APIs.
package server

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

type target struct {
	db       *tsdb.Database
	table    string
	kind     tsdb.TableKind
	identity string
	tableID  uint32
}

func (s *Server) data(o reply, r *http.Request, hash string, data []byte, write bool, permit *requestPermit) {
	fail, send := o.fail, o.send
	var q batch
	var err error
	q, err = decode(data, write)
	if err != nil {
		fail(400, "INVALID_BATCH")
		return
	}
	who, ok := s.identity(hash, false)
	if !ok {
		fail(401, "UNAUTHORIZED")
		return
	}
	need := selectRows
	if write {
		need = insertRows
	}
	h, scope, status, code := s.resolve(o.trace, who, q.db, q.table, need, "ACCESS_DENIED")
	if status != 0 {
		o.fail(status, code)
		return
	}
	switch h.kind {
	case tsdb.FloatKind, tsdb.IntKind, tsdb.BoolKind, tsdb.StringKind:
	default:
		fail(422, "UNSUPPORTED_DATA_KIND")
		return
	}
	if write {
		for i := range q.points {
			p := &q.points[i]
			match := false
			switch h.kind {
			case tsdb.IntKind:
				n, e := strconv.ParseInt(p.str, 10, 64)
				match = p.kind == 's' && e == nil && !strings.HasPrefix(p.str, "+")
				p.bits = uint64(n)
			case tsdb.FloatKind:
				match = p.kind == 'f'
			case tsdb.BoolKind:
				match = p.kind == 'b'
			case tsdb.StringKind:
				match = p.kind == 's' && len(p.str) <= tsdb.MaxTextBytes
			}
			if !match {
				fail(422, "TYPE_MISMATCH")
				return
			}
		}
	}
	authorized := func() bool {
		u, ok := s.identity(hash, false)
		return ok && u.allowed(q.db, q.table, scope)&need != 0
	}
	if !authorized() {
		fail(403, "FORBIDDEN")
		return
	}
	if r.Context().Err() != nil {
		return
	}
	if write {
		if st, code := s.finalWriteCheck(r.Context(), hash, who.account.ID, q.db, q.table, h, scope); st != 0 {
			o.fail(st, code)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		if err = s.write(permit, h, len(q.points), func(i int) wire.Row {
			p := q.points[i]
			return wire.Row{Tag: p.tag, Time: p.timestamp, Bits: p.bits, Text: p.str}
		}); err != nil {
			s.recordWriteError(q.db, err)
			fail(503, "WRITE_UNKNOWN")
			return
		}
		send(200, response{"written": len(q.points), "outcome": "durable"})
		return
	}
	var items []response
	items = make([]response, 0, len(q.points))
	budget := 1 << 20 // Bound strings before JSON escaping, even for repeated tags.
	for _, p := range q.points {
		if r.Context().Err() != nil {
			return
		}
		item, e := h.latest(p.tag)
		if e != nil {
			fail(503, "READ_FAILED")
			return
		}
		budget -= len(p.tag)
		budget -= len(item.Text)
		if h.kind == tsdb.IntKind && item.Status == "found" {
			budget -= len(strconv.FormatInt(int64(item.Bits), 10))
		}
		if budget < 0 {
			fail(413, "RESULT_TOO_LARGE")
			return
		}
		v := response{"tag": p.tag, "status": item.Status}
		if item.Status == "found" {
			v["time"] = time.Unix(0, item.Time).UTC().Format("2006-01-02T15:04:05.000000000Z")
			v["value"] = item.JSONValue(string(h.kind))
		}
		items = append(items, v)
	}
	if !authorized() {
		fail(403, "FORBIDDEN")
		return
	}
	send(200, response{"items": items})
}

func (s *Server) write(permit *requestPermit, h target, n int, at func(int) wire.Row) error {
	start := time.Now()
	if h.kind == tsdb.BoolKind {
		bp := boolPointPool.Get().(*[]tsdb.BoolPoint)
		rows := (*bp)[:n]
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.BoolPoint{Tag: p.Tag, Timestamp: p.Time, Value: p.Bits != 0}
		}
		err := h.db.WriteBoolBatch(h.table, rows)
		putBoolPoints(bp)
		if err != nil {
			return err
		}
	} else if h.kind == tsdb.StringKind {
		sp := stringPointPool.Get().(*[]tsdb.StringPoint)
		rows := (*sp)[:n]
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.StringPoint{Tag: p.Tag, Timestamp: p.Time, Value: p.Text}
		}
		err := h.db.WriteStringBatch(h.table, rows)
		putStringPoints(sp)
		if err != nil {
			return err
		}
	} else if h.kind == tsdb.IntKind {
		ip := intPointPool.Get().(*[]tsdb.IntPoint)
		rows := (*ip)[:n]
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.IntPoint{Tag: p.Tag, Timestamp: p.Time, Value: int64(p.Bits)}
		}
		err := h.db.WriteIntBatch(h.table, rows)
		putIntPoints(ip)
		if err != nil {
			return err
		}
	} else {
		fp := pointPool.Get().(*[]tsdb.Point)
		rows := (*fp)[:n]
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.Point{Tag: p.Tag, Timestamp: p.Time, Value: math.Float64frombits(p.Bits)}
		}
		err := h.db.WriteFloatBatch(h.table, rows)
		putFloatPoints(fp)
		if err != nil {
			return err
		}
	}
	s.commits.appendNS.Add(uint64(time.Since(start)))
	return s.confirmWrite(permit, h, n)
}

var (
	pointPool       = sync.Pool{New: func() any { r := make([]tsdb.Point, wire.MaxRows); return &r }}
	intPointPool    = sync.Pool{New: func() any { r := make([]tsdb.IntPoint, wire.MaxRows); return &r }}
	boolPointPool   = sync.Pool{New: func() any { r := make([]tsdb.BoolPoint, wire.MaxRows); return &r }}
	stringPointPool = sync.Pool{New: func() any { r := make([]tsdb.StringPoint, wire.MaxRows); return &r }}
)

func putFloatPoints(p *[]tsdb.Point)        { clear(*p); *p = (*p)[:0]; pointPool.Put(p) }
func putIntPoints(p *[]tsdb.IntPoint)       { clear(*p); *p = (*p)[:0]; intPointPool.Put(p) }
func putBoolPoints(p *[]tsdb.BoolPoint)     { clear(*p); *p = (*p)[:0]; boolPointPool.Put(p) }
func putStringPoints(p *[]tsdb.StringPoint) { clear(*p); *p = (*p)[:0]; stringPointPool.Put(p) }

// writeView appends a parsed QVB1 batch directly from its columns without
// constructing intermediate wire.Row values. Engine Write*Batch copies every
// row into its ingest block before returning, so pooled slices are returned
// immediately after Write*Batch returns.
func (s *Server) writeView(permit *requestPermit, h target, b wire.View) error {
	if err := s.appendView(h, b); err != nil {
		return err
	}
	return s.confirmWrite(permit, h, b.Len())
}

func (s *Server) appendView(h target, b wire.View) error {
	start := time.Now()
	n := b.Len()
	switch h.kind {
	case tsdb.BoolKind:
		bp := boolPointPool.Get().(*[]tsdb.BoolPoint)
		rows := (*bp)[:n]
		for i := 0; i < n; i++ {
			rows[i] = tsdb.BoolPoint{Tag: b.Tags()[b.TagIndex(i)], Timestamp: b.Time(i), Value: b.Bits(i) != 0}
		}
		err := h.db.WriteBoolBatch(h.table, rows)
		putBoolPoints(bp)
		if err != nil {
			return err
		}
	case tsdb.StringKind:
		sp := stringPointPool.Get().(*[]tsdb.StringPoint)
		rows := (*sp)[:n]
		for i := 0; i < n; i++ {
			rows[i] = tsdb.StringPoint{Tag: b.Tags()[b.TagIndex(i)], Timestamp: b.Time(i), Value: b.Text(i)}
		}
		err := h.db.WriteStringBatch(h.table, rows)
		putStringPoints(sp)
		if err != nil {
			return err
		}
	case tsdb.IntKind:
		ip := intPointPool.Get().(*[]tsdb.IntPoint)
		rows := (*ip)[:n]
		for i := 0; i < n; i++ {
			rows[i] = tsdb.IntPoint{Tag: b.Tags()[b.TagIndex(i)], Timestamp: b.Time(i), Value: int64(b.Bits(i))}
		}
		err := h.db.WriteIntBatch(h.table, rows)
		putIntPoints(ip)
		if err != nil {
			return err
		}
	default:
		fp := pointPool.Get().(*[]tsdb.Point)
		rows := (*fp)[:n]
		for i := 0; i < n; i++ {
			rows[i] = tsdb.Point{Tag: b.Tags()[b.TagIndex(i)], Timestamp: b.Time(i), Value: math.Float64frombits(b.Bits(i))}
		}
		err := h.db.WriteFloatBatch(h.table, rows)
		putFloatPoints(fp)
		if err != nil {
			return err
		}
	}
	s.commits.appendNS.Add(uint64(time.Since(start)))
	return nil
}

func (s *Server) confirmWrite(permit *requestPermit, h target, n int) error {
	permit.release()
	s.obs.waiting.Add(1)
	s.obs.waitingRows.Add(int64(n))
	var err error
	if permit != nil && permit.accepted != nil {
		g := &s.commits
		err = g.waitAcceptedRows(tableSync{h.db, h.table, &g.publishNS}, uint64(n), func() {
			permit.accepted.Header().Set("X-QV-Accepted", "1")
			permit.accepted.WriteHeader(http.StatusProcessing)
			permit.accepted.Header().Del("X-QV-Accepted")
		})
	} else {
		err = s.commits.waitAcceptedRows(tableSync{h.db, h.table, &s.commits.publishNS}, uint64(n), nil)
	}
	s.obs.waiting.Add(-1)
	s.obs.waitingRows.Add(-int64(n))
	if err == nil {
		s.obs.confirmed.Add(uint64(n))
		s.obs.batches.Add(1)
	}
	return err
}

func (h *target) latest(tag string) (v wire.LatestValue, err error) {
	var found bool
	switch h.kind {
	case tsdb.BoolKind:
		var s tsdb.BoolSample
		s, found, err = h.db.QueryLatestBool(h.table, tag)
		v.Time = s.Tms
		if s.V {
			v.Bits = 1
		}
	case tsdb.StringKind:
		var s tsdb.StringSample
		s, found, err = h.db.QueryLatestString(h.table, tag)
		if !utf8.ValidString(s.V) {
			return v, invalid
		}
		v.Time, v.Text = s.Tms, s.V
	case tsdb.IntKind:
		var s tsdb.IntSample
		s, found, err = h.db.QueryLatestInt(h.table, tag)
		v.Time, v.Bits = s.Tms, uint64(s.V)
	default:
		var s tsdb.Sample
		s, found, err = h.db.QueryLatestFloat(h.table, tag)
		v.Time, v.Bits = s.Tms, math.Float64bits(s.V)
	}
	switch {
	case errors.Is(err, tsdb.ErrTagNotFound):
		v.Status = "not_found"
	case err != nil:
		return v, err
	case !found:
		v.Status = "empty"
	default:
		v.Status = "found"
	}
	return v, nil
}

func (s *Server) resolve(trace *requestTrace, who principal, name, table string, need uint8, deniedCode string) (target, grant, int, string) {
	if !who.visible(name, table) {
		return target{}, grant{}, 403, deniedCode
	}
	// Reject unauthorized names and actions before opening any cold database.
	mk := metaKey{name, table}
	s.metaMu.RLock()
	me, hit := s.meta[mk]
	s.metaMu.RUnlock()
	if hit {
		scope := grant{Identity: me.identity, TableID: me.tableID}
		if who.allowed(name, table, scope)&need == 0 {
			return target{}, grant{}, 403, deniedCode
		}
		var st int
		if trace != nil {
			st = trace.databaseLimit(name, table)
		}
		if st != 0 {
			return target{}, grant{}, st, resolveCode(st, deniedCode)
		}
		db, e := s.store.Database(name)
		if e != nil {
			if trace != nil {
				trace.release()
			}
			return target{}, grant{}, 503, deniedCode
		}
		if who.allowed(name, table, scope)&need == 0 {
			if trace != nil {
				trace.release()
			}
			return target{}, grant{}, 403, deniedCode
		}
		return target{db: db, table: table, kind: me.kind, identity: me.identity, tableID: me.tableID}, scope, 0, ""
	}
	id, e := s.store.DatabaseIdentity(name)
	if e != nil {
		return target{}, grant{}, 403, deniedCode
	}
	entries := who.account.Grants[name]
	scope := grant{Identity: id, TableID: entries[table].TableID}
	if who.key != nil {
		scope.TableID = who.key.Scope.TableID
	}
	if who.allowed(name, table, scope)&need == 0 {
		return target{}, grant{}, 403, deniedCode
	}
	if trace != nil {
		if st := trace.databaseLimit(name, table); st != 0 {
			return target{}, grant{}, st, resolveCode(st, deniedCode)
		}
	}
	db, e := s.store.Database(name)
	if e != nil {
		if trace != nil {
			trace.release()
		}
		return target{}, grant{}, 503, deniedCode
	}
	scope.TableID, e = db.TableID(table)
	if e != nil {
		if trace != nil {
			trace.release()
		}
		return target{}, grant{}, 404, deniedCode
	}
	if who.allowed(name, table, scope)&need == 0 {
		if trace != nil {
			trace.release()
		}
		return target{}, grant{}, 403, deniedCode
	}
	def, e := db.DescribeTable(table)
	if e != nil {
		if trace != nil {
			trace.release()
		}
		return target{}, grant{}, 404, deniedCode
	}
	h := target{db: db, table: table, kind: def.Kind, identity: id, tableID: scope.TableID}
	s.metaMu.Lock()
	if s.meta == nil {
		s.meta = make(map[metaKey]metaEntry)
	} else if len(s.meta) >= 8192 {
		clear(s.meta)
	}
	s.meta[mk] = metaEntry{identity: id, tableID: scope.TableID, kind: def.Kind}
	s.metaMu.Unlock()
	return h, scope, 0, ""
}

func resolveCode(status int, denied string) string {
	if status == 429 {
		return "QUOTA"
	}
	if status == 503 {
		return "DATABASE_CLOSING"
	}
	return denied
}

// finalWriteCheck is the single post-wait admission check shared by POST
// (binary/JSON) and QVS1 stream writes, executed after all admission, quota
// and processing-slot waits and immediately before engine Write*Batch.
// It re-verifies current identity, account generation, live permissions and
// stable catalog identity, plus draining / failure / recovery / disk state.
// It never opens databases or acquires quota a second time.
func (s *Server) finalWriteCheck(ctx context.Context, hash string, expectSubject string, dbName, table string, h target, scope grant) (status int, code string) {
	if ctx.Err() != nil {
		return 0, "" // caller decides client-canceled handling without engine call
	}
	u, ok := s.identity(hash, false)
	if !ok || u.account.ID != expectSubject {
		return 401, "UNAUTHORIZED"
	}
	if u.allowed(dbName, table, scope)&insertRows == 0 {
		return 403, "ACCESS_DENIED"
	}
	// Confirm cached catalog identifiers still describe the open database and
	// table (cheap table-ID lookup; catches DROP/re-create identity changes).
	if tid, e := h.db.TableID(table); e != nil || tid != scope.TableID || scope.Identity != h.identity {
		return 403, "ACCESS_DENIED"
	}
	if s.draining.Load() {
		return 503, "DRAINING"
	}
	if s.failed.Load() || s.recoveryRequired(dbName) {
		return 503, "RECOVERY_REQUIRED"
	}
	if s.storageBlocked.Load() {
		return 507, "LOW_DISK"
	}
	return 0, ""
}
