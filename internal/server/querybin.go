package server

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

var errQueryRows = errors.New("query row limit reached")

func (s *Server) binaryLatest(o reply, r *http.Request, hash string, data []byte) {
	dbName, tableName, tags, err := wire.ParseLatest(data)
	if err != nil {
		o.fail(400, "INVALID_BATCH")
		return
	}
	who, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, scope, status, code := s.resolve(o.trace, who, dbName, tableName, selectRows, "ACCESS_DENIED")
	if status != 0 {
		o.fail(status, code)
		return
	}
	switch h.kind {
	case tsdb.FloatKind, tsdb.IntKind, tsdb.BoolKind, tsdb.StringKind:
	default:
		o.fail(422, "UNSUPPORTED_DATA_KIND")
		return
	}
	authorized := func() bool {
		u, ok := s.identity(hash, false)
		return ok && u.allowed(dbName, tableName, scope)&selectRows != 0
	}
	if !authorized() {
		o.fail(403, "FORBIDDEN")
		return
	}
	kind := string(h.kind)
	buf := wire.LatestReply(kind, len(tags))
	budget := 1 << 20
	for _, tag := range tags {
		if r.Context().Err() != nil || !authorized() {
			return
		}
		item, e := h.latest(tag)
		if e != nil {
			o.fail(503, "READ_FAILED")
			return
		}
		budget -= len(tag) + len(item.Text)
		if budget < 0 {
			o.fail(413, "RESULT_TOO_LARGE")
			return
		}
		buf, err = item.Append(buf, tag, kind)
		if err != nil {
			o.fail(503, "READ_FAILED")
			return
		}
	}
	if !authorized() {
		o.fail(403, "FORBIDDEN")
		return
	}
	o.w.Header().Set("Content-Type", wire.LatestMedia)
	if _, err = o.w.Write(buf); err == nil {
		o.trace.status = 200
	}
}

// queryBinary serves multi-series typed range and window queries (QWQ1/QWR1)
// on the normal /api/v2/query endpoint without JSON encoding per row.
func (s *Server) queryBinary(o reply, r *http.Request, hash string, body []byte) {
	req, err := wire.ParseQuery(body)
	if err != nil {
		o.fail(400, "INVALID_QUERY")
		return
	}
	who, ok := s.identity(hash, false)
	if !ok {
		o.fail(401, "UNAUTHORIZED")
		return
	}
	h, scope, status, code := s.resolve(o.trace, who, req.DB, req.Table, selectRows, "QUERY_DENIED")
	if status != 0 {
		o.fail(status, code)
		return
	}
	switch h.kind {
	case tsdb.FloatKind, tsdb.IntKind, tsdb.BoolKind, tsdb.StringKind:
	default:
		o.fail(422, "UNSUPPORTED_DATA_KIND")
		return
	}
	if req.Op == wire.QueryWindow {
		switch req.Fn {
		case "min", "max", "sum", "avg":
			if h.kind != tsdb.FloatKind && h.kind != tsdb.IntKind {
				o.fail(422, "NOT_NUMERIC")
				return
			}
		}
	}
	authorized := func() bool {
		u, ok := s.identity(hash, false)
		return ok && u.allowed(req.DB, req.Table, scope)&selectRows != 0
	}
	if !authorized() {
		o.fail(403, "FORBIDDEN")
		return
	}
	if s.gov.limits.tooWide(req.Start, req.End-1) {
		o.fail(413, "QUERY_SPAN")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer s.track(o, cancel, req.DB, req.Table, "q"+req.Op)()

	out := wire.NewQueryReply(string(h.kind), len(req.Tags))
	limit := int(req.Limit)
	hi := req.End - 1
	opts := tsdb.QueryOptions{Ctx: ctx, Limit: limit + 1}
	if req.Op == wire.QueryWindow {
		maxPts := s.gov.limits.AggregatePoints
		if maxPts == 0 {
			maxPts = 1000000
		}
		opts.MaxPoints = maxPts
	}

	for _, tag := range req.Tags {
		if !authorized() || ctx.Err() != nil {
			break
		}
		// Reserve 5 bytes (status + row count) to patch after encoding rows.
		secStart := len(out)
		out = wire.AppendSeriesHeader(out, wire.QueryStatusOK)
		rows := 0
		if req.Op == wire.QueryRange {
			err = h.db.VisitRange(ctx, req.Table, tag, req.Start, hi, func(ts int64, bits uint64, text string) error {
				if rows >= limit {
					return errQueryRows
				}
				var e error
				out = binary.LittleEndian.AppendUint64(out, uint64(ts))
				out, e = wire.AppendQueryValue(out, string(h.kind), bits, text)
				rows++
				if e != nil {
					return e
				}
				if len(out) > wire.MaxQueryReplyBytes {
					return tsdb.ErrQueryLimitExceeded
				}
				return nil
			})
			if errors.Is(err, errQueryRows) {
				err = nil
			}
		} else {
			var data []tsdb.WindowSample
			data, err = h.db.QueryWindow(req.Table, tag, req.Start, hi, time.Duration(req.Width), functions[req.Fn], opts)
			if err == nil {
				for _, v := range data {
					if rows >= limit {
						break
					}
					bits, text, null := windowValue(v, req.Fn, h.kind)
					vKind := aggValueKind(v, req.Fn, h.kind, bits, null)
					out, err = wire.AppendWindowRow(out, vKind, v.Tms, v.Count, null, bits, text)
					if err != nil {
						break
					}
					rows++
					if len(out) > wire.MaxQueryReplyBytes {
						err = tsdb.ErrQueryLimitExceeded
						break
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, tsdb.ErrTagNotFound) {
				// Rewrite this section as tag-not-found.
				out = out[:secStart]
				out = wire.AppendSeriesHeader(out, wire.QueryStatusMissing)
				continue
			}
			switch {
			case errors.Is(ctx.Err(), context.Canceled):
				o.fail(409, "QUERY_CANCELLED")
			case ctx.Err() != nil:
				o.fail(504, "QUERY_TIMEOUT")
			case errors.Is(err, tsdb.ErrQueryLimitExceeded):
				o.fail(413, "QUERY_LIMIT")
			case errors.Is(err, tsdb.ErrInvalidWindowSize):
				o.fail(400, "INVALID_QUERY")
			default:
				o.fail(503, "QUERY_FAILED")
			}
			return
		}
		// Patch row count in little-endian without changing buffer length.
		binary.LittleEndian.PutUint32(out[secStart+1:secStart+5], uint32(rows))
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
	o.w.Header().Set("Content-Type", wire.QueryMedia)
	if _, err = o.w.Write(out); err == nil {
		o.trace.status = 200
	}
}

func windowValue(v tsdb.WindowSample, fn string, kind tsdb.TableKind) (bits uint64, text string, null bool) {
	if fn == "count" {
		return uint64(v.Count), "", false
	}
	val := v.Value
	switch val.Type() {
	case variant.TypeFloat64:
		f, _ := val.AsFloat64()
		bits = math.Float64bits(f)
		if kind == tsdb.FloatKind && (fn == "avg" || fn == "sum" || fn == "min" || fn == "max") && math.IsNaN(f) {
			null = true
		}
	case variant.TypeInt64:
		i, _ := val.AsInt64()
		bits = uint64(i)
	case variant.TypeBool:
		b, _ := val.AsBool()
		if b {
			bits = 1
		}
	case variant.TypeString:
		text = val.AsString()
		if !utf8.ValidString(text) {
			text = ""
			null = true
		}
	default:
		return math.Float64bits(math.NaN()), "", true
	}
	return bits, text, null
}

// aggValueKind reports the value encoding kind that matches the bits/text
// produced by windowValue for this aggregate sample.
func aggValueKind(v tsdb.WindowSample, fn string, kind tsdb.TableKind, bits uint64, null bool) string {
	if fn == "count" {
		return "int"
	}
	switch v.Value.Type() {
	case variant.TypeFloat64:
		return "float"
	case variant.TypeInt64:
		return "int"
	case variant.TypeBool:
		return "bool"
	case variant.TypeString:
		return "string"
	default:
		// Null / untyped aggregate value: encode as float64 null (for non-string
		// tables) or string null when source is string to keep round-trip simple.
		if kind == tsdb.StringKind {
			return "string"
		}
		return "float"
	}
}
