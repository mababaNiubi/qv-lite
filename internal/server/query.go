package server

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

var functions = map[string]tsdb.AggregateFunc{"count": tsdb.AggCount, "first": tsdb.AggFirst, "last": tsdb.AggLast, "avg": tsdb.AggAvg, "sum": tsdb.AggSum, "min": tsdb.AggMin, "max": tsdb.AggMax}
var comparisons = map[string]tsdb.ConditionOperator{"=": tsdb.OpEqual, "!=": tsdb.OpNotEqual, "<": tsdb.OpLessThan, "<=": tsdb.OpLessThanOrEqual, ">": tsdb.OpGreaterThan, ">=": tsdb.OpGreaterThanOrEqual}

type queryBody struct {
	DB, Table, Tag, Start, End, Op, Fn, Every, Cursor string
	Page                                              int `json:"page_size"`
	Filter                                            *struct {
		Op    string
		Value json.RawMessage
	}
}

func (b queryBody) plan() (plan, error) {
	q := plan{db: b.DB, table: b.Table, tag: b.Tag, op: b.Op, fn: b.Fn}
	start, e := timestamp(b.Start)
	end, f := timestamp(b.End)
	if e != nil || f != nil || start >= end || b.Table == "" || b.Tag == "" {
		return q, invalid
	}
	q.lo, q.hi = start, end-1
	if b.Filter != nil {
		if _, ok := comparisons[b.Filter.Op]; !ok || len(b.Filter.Value) == 0 {
			return q, invalid
		}
		q.predicate = &predicate{cmp: b.Filter.Op, filter: b.Filter.Value}
	}
	if q.op == "" {
		q.op = "range"
	}
	if q.op != "window" && b.Every != "" {
		return q, invalid
	}
	if q.op != "range" {
		if _, ok := functions[b.Fn]; !ok {
			return q, invalid
		}
	}
	switch q.op {
	case "range":
		if b.Fn != "" {
			return q, invalid
		}
		q.fields = []projection{{"time", "time"}, {"value", "value"}}
	case "aggregate":
		q.fields = []projection{{b.Fn, b.Fn}}
	case "window":
		q.width, e = duration(b.Every)
		if e != nil {
			return q, e
		}
		q.fields = []projection{{"bucket", "bucket"}, {b.Fn, "value"}, {"count", "count"}}
	default:
		return q, invalid
	}
	return q, nil
}

type statement struct {
	DB, SQL, Mode, Cursor string
	Params                map[string]json.RawMessage
	Page                  int `json:"page_size"`
}
type continuation struct {
	Binding       string
	Next, Expires int64
	Remaining     int
}

func (s *Server) encodeCursor(c continuation) string {
	payload, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(append(s.mac(payload), payload...))
}
func (s *Server) resume(token, binding string) (continuation, bool) {
	var c continuation
	if len(token) > 512 {
		return c, false
	}
	b, e := base64.RawURLEncoding.DecodeString(token)
	if e != nil || len(b) <= 32 || !hmac.Equal(b[:32], s.mac(b[32:])) || json.Unmarshal(b[32:], &c) != nil {
		return c, false
	}
	return c, c.Binding == binding && c.Expires > time.Now().Unix()
}

func (s *Server) query(o reply, r *http.Request, hash string, b []byte, sql bool) {
	if !sql && !strictJSON(b) {
		o.fail(400, "INVALID_JSON")
		return
	}
	var q plan
	var err error
	var token string
	var page int
	var normalized []byte
	if sql {
		var a statement
		if !parse(b, &a) || a.DB == "" || a.Mode != "" && a.Mode != "read" && a.Mode != "write" {
			o.fail(400, "INVALID_SQL_REQUEST")
			return
		}
		q, err = parseSQL(a.SQL, a.Params, a.Mode == "write")
		q.db = a.DB
		if err != nil {
			o.fail(400, "INVALID_SQL")
			return
		}
		if a.Mode == "write" {
			if a.Page != 0 || a.Cursor != "" || hasPage(b) {
				o.fail(400, "INVALID_INSERT")
				return
			}
			if _, ok := s.identity(hash, false); !ok {
				o.fail(401, "UNAUTHORIZED")
				return
			}
			wire, e := json.Marshal(response{"db": a.DB, "table": q.table, "points": q.points})
			if e != nil || len(wire) > 1<<20 {
				o.fail(413, "TOO_LARGE")
				return
			}
			if !o.trace.user(classWrite) {
				o.fail(429, "QUOTA")
				return
			}
			s.data(o, r, hash, wire, true, nil)
			return
		}
		page, token = a.Page, a.Cursor
		a.Cursor = ""
		normalized, _ = json.Marshal(a)
	} else {
		var a queryBody
		if !parse(b, &a) {
			o.fail(400, "INVALID_QUERY")
			return
		}
		q, err = a.plan()
		page, token = a.Page, a.Cursor
		a.Cursor = ""
		normalized, _ = json.Marshal(a)
	}
	if err != nil || q.db == "" || page < 0 || page > 4096 || page == 0 && hasPage(b) {
		o.fail(400, "INVALID_QUERY")
		return
	}
	if page == 0 {
		page = 1000
	}
	who, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, scope, status := s.resolve(o.trace, who, q.db, q.table, selectRows)
	if status == 429 {
		o.fail(429, "QUOTA")
		return
	}
	if status != 0 {
		o.fail(status, "QUERY_DENIED")
		return
	}
	authorized := func() bool {
		u, ok := s.identity(hash, false)
		return ok && u.allowed(q.db, q.table, scope)&selectRows != 0
	}
	if h.kind == tsdb.StructureKind || h.kind == tsdb.UnknownKind {
		o.fail(422, "UNSUPPORTED_DATA_KIND")
		return
	}
	if h.kind == tsdb.StringKind {
		page = min(page, 16)
	}
	binding := digest(hash + strconv.FormatUint(s.current.Load().Revision, 10) + ":" + scope.Identity + strconv.FormatUint(uint64(scope.TableID), 10) + string(normalized))
	if token != "" {
		c, valid := s.resume(token, binding)
		if !valid {
			o.fail(410, "CURSOR_EXPIRED")
			return
		}
		q.lo, q.limit = c.Next, c.Remaining
	}
	if q.limit > 0 {
		page = min(q.limit, page)
	}
	if q.op != "latest" && s.gov.limits.tooWide(q.lo, q.hi) {
		o.fail(413, "QUERY_SPAN")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer s.track(o, cancel, q.db, q.table, q.op)()
	opts := tsdb.QueryOptions{Ctx: ctx, Limit: page + 1, MaxPoints: page + 1}
	if q.limit == page {
		opts.Limit = page
	}
	if q.predicate != nil {
		opts.Filter, err = q.predicate.condition(h.kind)
		if err != nil {
			o.fail(422, "INVALID_FILTER")
			return
		}
	}
	columns := make([]response, len(q.fields))
	for i, f := range q.fields {
		typ := map[tsdb.TableKind]string{tsdb.FloatKind: "float64", tsdb.IntKind: "int64", tsdb.BoolKind: "bool", tsdb.StringKind: "string"}[h.kind]
		switch f.src {
		case "time", "bucket":
			typ = "timestamp_ns"
		case "count":
			typ = "int64"
		case "min", "max", "sum", "avg":
			if h.kind != tsdb.IntKind && h.kind != tsdb.FloatKind {
				o.fail(422, "NOT_NUMERIC")
				return
			}
			if f.src == "sum" || f.src == "avg" {
				typ = "float64"
			}
		}
		columns[i] = response{"name": f.name, "type": typ}
	}
	if !authorized() {
		o.fail(403, "FORBIDDEN")
		return
	}
	if q.explain {
		o.send(200, response{"operator": q.op, "lower_ns": strconv.FormatInt(q.lo, 10), "upper_ns": strconv.FormatInt(q.hi, 10), "series": 1, "table": q.table, "columns": columns, "limit": q.limit, "filter": q.predicate != nil, "page_size": page})
		return
	}
	if q.op == "aggregate" {
		opts.MaxPoints = s.gov.limits.AggregatePoints
		if opts.MaxPoints == 0 {
			opts.MaxPoints = 1000000
		}
	}
	rows, next, e := q.run(h, opts, page)
	if e != nil {
		switch {
		case errors.Is(e, tsdb.ErrTagNotFound):
			o.fail(404, "TAG_NOT_FOUND")
		case errors.Is(e, tsdb.ErrQueryLimitExceeded):
			o.fail(413, "QUERY_LIMIT")
		case errors.Is(e, tsdb.ErrInvalidCondition) || errors.Is(e, invalid):
			o.fail(422, "INVALID_QUERY")
		case errors.Is(ctx.Err(), context.Canceled):
			o.fail(409, "QUERY_CANCELLED")
		case ctx.Err() != nil:
			o.fail(504, "QUERY_TIMEOUT")
		default:
			o.fail(503, "QUERY_FAILED")
		}
		return
	}
	if ctx.Err() == context.Canceled {
		o.fail(409, "QUERY_CANCELLED")
		return
	}
	if ctx.Err() != nil {
		o.fail(504, "QUERY_TIMEOUT")
		return
	}
	if !authorized() {
		o.fail(403, "FORBIDDEN")
		return
	}
	var more any
	if next >= 0 {
		more = s.encodeCursor(continuation{binding, next, time.Now().Unix() + 300, max(0, q.limit-page)})
	}
	o.send(200, response{"columns": columns, "rows": rows, "next_cursor": more})
}
func hasPage(b []byte) bool {
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(b, &fields)
	return fields["page_size"] != nil
}

func (q *predicate) condition(kind tsdb.TableKind) (tsdb.Filter, error) {
	if q.left != nil {
		left, e := q.left.condition(kind)
		if e != nil {
			return nil, e
		}
		if q.cmp == "not" {
			return tsdb.Not(left), nil
		}
		right, e := q.right.condition(kind)
		if e != nil {
			return nil, e
		}
		if q.cmp == "and" {
			return tsdb.And(left, right), nil
		}
		return tsdb.Or(left, right), nil
	}
	if kind == tsdb.BoolKind && q.cmp != "=" && q.cmp != "!=" {
		return nil, invalid
	}
	c := cursor(append(append([]byte{}, q.filter...), ' '))
	var p point
	if !c.value(&p) || c.peek() != 0 {
		return nil, invalid
	}
	var v variant.Variant
	switch {
	case kind == tsdb.FloatKind && p.kind == 'f':
		v = variant.NewFloat64(math.Float64frombits(p.bits))
	case kind == tsdb.BoolKind && p.kind == 'b':
		v = variant.NewBool(p.bits != 0)
	case kind == tsdb.StringKind && p.kind == 's':
		v = variant.NewString(p.str)
	case kind == tsdb.IntKind:
		raw := p.str
		if p.kind == 'f' {
			raw = string(q.filter)
		}
		n, e := strconv.ParseInt(raw, 10, 64)
		if e != nil {
			return nil, invalid
		}
		v = variant.NewInt64(n)
	default:
		return nil, invalid
	}
	return tsdb.Cond("", comparisons[q.cmp], v), nil
}
func numeric(v float64) any {
	if math.IsNaN(v) || math.IsInf(v, 0) || v == 0 && math.Signbit(v) {
		return response{"float_bits": fmt.Sprintf("0x%016x", math.Float64bits(v))}
	}
	return v
}
func scalar(v variant.Variant) any {
	switch v.Type() {
	case variant.TypeFloat64:
		f, _ := v.AsFloat64()
		return numeric(f)
	case variant.TypeInt64:
		i, _ := v.AsInt64()
		return strconv.FormatInt(i, 10)
	case variant.TypeBool:
		b, _ := v.AsBool()
		return b
	case variant.TypeString:
		return v.AsString()
	}
	return nil
}
func stat(a tsdb.AggregateResult, fn string) any {
	switch fn {
	case "count":
		return strconv.FormatInt(a.Count, 10)
	case "first":
		if a.Count != 0 {
			return scalar(a.First)
		}
	case "last":
		if a.Count != 0 {
			return scalar(a.Last)
		}
	default:
		if !a.HasValue {
			return nil
		}
		switch fn {
		case "min":
			return scalar(a.Min)
		case "max":
			return scalar(a.Max)
		case "avg":
			return numeric(a.Avg)
		case "sum":
			return numeric(a.Sum)
		}
	}
	return nil
}

func (q plan) run(h target, opts tsdb.QueryOptions, page int) ([][]any, int64, error) {
	rows := make([][]any, 0, min(page, 64))
	next := int64(-1)
	emit := func(t int64, v any, count int64, a *tsdb.AggregateResult) bool {
		if len(rows) == page {
			next = t
			return false
		}
		row := make([]any, len(q.fields))
		for i, f := range q.fields {
			switch {
			case a != nil:
				row[i] = stat(*a, f.src)
			case f.src == "time" || f.src == "bucket":
				row[i] = time.Unix(0, t).UTC().Format("2006-01-02T15:04:05.000000000Z")
			case f.src == "count":
				row[i] = strconv.FormatInt(count, 10)
			default:
				row[i] = v
			}
		}
		rows = append(rows, row)
		return true
	}
	switch q.op {
	case "aggregate":
		opts.Limit = 0
		a, _, e := h.db.Aggregate(q.table, q.tag, q.lo, q.hi, opts)
		if e != nil {
			return nil, -1, e
		}
		emit(0, nil, 0, &a)
	case "window":
		data, e := h.db.QueryWindow(q.table, q.tag, q.lo, q.hi, q.width, functions[q.fn], opts)
		if e != nil {
			return nil, -1, e
		}
		for _, v := range data {
			val := scalar(v.Value)
			if h.kind == tsdb.FloatKind && (q.fn == "avg" || q.fn == "sum" || q.fn == "min" || q.fn == "max") {
				if f, _ := v.Value.AsFloat64(); math.IsNaN(f) {
					val = nil
				}
			}
			if !emit(v.Tms, val, v.Count, nil) {
				break
			}
		}
	case "latest":
		v, found, e := h.db.QueryLatest(q.table, q.tag)
		if e != nil {
			return nil, -1, e
		}
		if found {
			emit(v.Tms, scalar(v.Value), 0, nil)
		}
	default:
		data, e := h.db.QueryWithOptions(q.table, q.tag, q.lo, q.hi, opts)
		if e != nil {
			return nil, -1, e
		}
		for _, v := range data {
			if !emit(v.Tms, scalar(v.Value), 0, nil) {
				break
			}
		}
	}
	if h.kind == tsdb.StringKind {
		budget := 1 << 20
		for _, row := range rows {
			for _, v := range row {
				if str, ok := v.(string); ok {
					budget -= len(str)
					if !utf8.ValidString(str) {
						return nil, -1, invalid
					}
				}
			}
		}
		if budget < 0 {
			return nil, -1, tsdb.ErrQueryLimitExceeded
		}
	}
	return rows, next, nil
}

func (s *Server) series(o reply, hash string, b []byte) {
	var q struct {
		DB, Table string
		Limit     int
	}
	if !parse(b, &q) {
		o.fail(400, "INVALID_SQL")
		return
	}
	u, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, g, status := s.resolve(o.trace, u, q.DB, q.Table, selectRows)
	if status == 429 {
		o.fail(429, "QUOTA")
		return
	}
	if status != 0 {
		o.fail(status, "QUERY_DENIED")
		return
	}
	tags, err := h.db.SampleTags(q.Table, q.Limit)
	if err != nil {
		o.fail(503, "QUERY_FAILED")
		return
	}
	rows := make([][]string, 0, len(tags))
	budget := 1 << 20
	for _, tag := range tags {
		budget -= len(tag)
		if budget < 0 || !utf8.ValidString(tag) {
			o.fail(413, "RESULT_TOO_LARGE")
			return
		}
		rows = append(rows, []string{tag})
	}
	u, ok = s.identity(hash, false)
	if !ok || u.allowed(q.DB, q.Table, g)&selectRows == 0 {
		o.fail(403, "FORBIDDEN")
		return
	}
	o.send(200, response{"columns": []response{{"name": "tag", "type": "string"}}, "rows": rows, "next_cursor": nil})
}
