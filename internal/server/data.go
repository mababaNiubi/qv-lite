// Package server implements the authenticated local data and management APIs.
package server

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

type target struct {
	db    *tsdb.Database
	table string
	kind  tsdb.TableKind
}

func (s *Server) data(o reply, r *http.Request, hash string, data []byte, write bool, permit *requestPermit) {
	fail, send := o.fail, o.send
	q, err := decode(data, write)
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
	h, scope, status := s.resolve(o.trace, who, q.db, q.table, need)
	if status == 429 {
		o.fail(429, "QUOTA")
		return
	}
	if status != 0 {
		fail(status, "ACCESS_DENIED")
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
		if s.rejectFailedDatabase(o, q.db) {
			return
		}
		if s.storageBlocked.Load() {
			fail(507, "LOW_DISK")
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
	items := make([]response, 0, len(q.points))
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
		if str, ok := item["value"].(string); ok {
			budget -= len(str)
		}
		if budget < 0 {
			fail(413, "RESULT_TOO_LARGE")
			return
		}
		items = append(items, item)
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
		rows := make([]tsdb.BoolPoint, n)
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.BoolPoint{Tag: p.Tag, Timestamp: p.Time, Value: p.Bits != 0}
		}
		if err := h.db.WriteBoolBatch(h.table, rows); err != nil {
			return err
		}
	} else if h.kind == tsdb.StringKind {
		rows := make([]tsdb.StringPoint, n)
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.StringPoint{Tag: p.Tag, Timestamp: p.Time, Value: p.Text}
		}
		if err := h.db.WriteStringBatch(h.table, rows); err != nil {
			return err
		}
	} else if h.kind == tsdb.IntKind {
		rows := make([]tsdb.IntPoint, n)
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.IntPoint{Tag: p.Tag, Timestamp: p.Time, Value: int64(p.Bits)}
		}
		if err := h.db.WriteIntBatch(h.table, rows); err != nil {
			return err
		}
	} else {
		rows := make([]tsdb.Point, n)
		for i := range rows {
			p := at(i)
			rows[i] = tsdb.Point{Tag: p.Tag, Timestamp: p.Time, Value: math.Float64frombits(p.Bits)}
		}
		if err := h.db.WriteFloatBatch(h.table, rows); err != nil {
			return err
		}
	}
	s.commits.appendNS.Add(uint64(time.Since(start)))
	permit.release()
	s.obs.waiting.Add(1)
	s.obs.waitingRows.Add(int64(n))
	err := s.commits.confirm(h.db, h.table)
	s.obs.waiting.Add(-1)
	s.obs.waitingRows.Add(-int64(n))
	if err == nil {
		s.obs.confirmed.Add(uint64(n))
		s.obs.batches.Add(1)
	}
	return err
}

func (h *target) latest(tag string) (response, error) {
	var ts int64
	var value any
	var found bool
	var err error
	if h.kind == tsdb.BoolKind {
		var s tsdb.BoolSample
		s, found, err = h.db.QueryLatestBool(h.table, tag)
		ts, value = s.Tms, s.V
	} else if h.kind == tsdb.StringKind {
		var s tsdb.StringSample
		s, found, err = h.db.QueryLatestString(h.table, tag)
		if !utf8.ValidString(s.V) {
			return nil, invalid
		}
		ts, value = s.Tms, s.V
	} else if h.kind == tsdb.IntKind {
		var s tsdb.IntSample
		s, found, err = h.db.QueryLatestInt(h.table, tag)
		ts, value = s.Tms, strconv.FormatInt(s.V, 10)
	} else {
		var s tsdb.Sample
		s, found, err = h.db.QueryLatestFloat(h.table, tag)
		ts, value = s.Tms, s.V
		if math.IsNaN(s.V) || math.IsInf(s.V, 0) || s.V == 0 && math.Signbit(s.V) {
			value = response{"float_bits": fmt.Sprintf("0x%016x", math.Float64bits(s.V))}
		}
	}
	item := response{"tag": tag}
	switch {
	case errors.Is(err, tsdb.ErrTagNotFound):
		item["status"] = "not_found"
	case err != nil:
		return nil, err
	case !found:
		item["status"] = "empty"
	default:
		item["status"] = "found"
		item["time"] = time.Unix(0, ts).UTC().Format("2006-01-02T15:04:05.000000000Z")
		item["value"] = value
	}
	return item, nil
}

func (s *Server) resolve(trace *requestTrace, who principal, name, table string, need uint8) (target, grant, int) {
	if !who.visible(name, table) {
		return target{}, grant{}, 403
	}
	// Reject unauthorized names and actions before opening any cold database.
	id, e := s.store.DatabaseIdentity(name)
	entries := who.account.Grants[name]
	scope := grant{Identity: id, TableID: entries[table].TableID}
	if who.key != nil {
		scope.TableID = who.key.Scope.TableID
	}
	if e != nil || who.allowed(name, table, scope)&need == 0 {
		return target{}, grant{}, 403
	}
	if !trace.database(name, table) {
		return target{}, grant{}, 429
	}
	db, e := s.store.Database(name)
	if e != nil {
		return target{}, grant{}, 503
	}
	scope.TableID, e = db.TableID(table)
	if e != nil {
		return target{}, grant{}, 404
	}
	if who.allowed(name, table, scope)&need == 0 {
		return target{}, grant{}, 403
	}
	def, e := db.DescribeTable(table)
	if e != nil {
		return target{}, grant{}, 404
	}
	h := target{db, table, def.Kind}
	return h, scope, 0
}
