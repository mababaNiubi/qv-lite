package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Page preserves exact JSON values, including integer strings and float_bits.
type Page struct {
	Columns    []struct{ Name, Type string }
	Rows       [][]json.RawMessage
	NextCursor string `json:"next_cursor"`
}
type Paging struct {
	Size   int    `json:"page_size,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}
type Filter struct {
	Op    string `json:"op"`
	Value any    `json:"value"`
}

type Query struct {
	Tag           string
	Start, End    int64
	Op, Fn, Every string
	Filter        *Filter
	Paging
}

// Query runs a range, aggregate or window request. End is exclusive.
func (c *Client) Query(ctx context.Context, t Table, q Query) (Page, error) {
	if !valid(t) || q.Start < 0 || q.End <= q.Start {
		return Page{}, ErrInvalid
	}
	args := map[string]any{"db": t.DB, "table": t.Name, "tag": q.Tag, "start": strconv.FormatInt(q.Start, 10), "end": strconv.FormatInt(q.End, 10), "op": q.Op, "fn": q.Fn, "every": q.Every}
	if q.Filter != nil {
		args["filter"] = q.Filter
	}
	return c.page(ctx, "query", args, q.Paging)
}

// SQL runs a read-only SELECT. Use parameters instead of concatenating values.
func (c *Client) SQL(ctx context.Context, db, statement string, params map[string]any, p Paging) (Page, error) {
	args := map[string]any{"db": db, "sql": statement}
	if params != nil {
		args["params"] = params
	}
	return c.page(ctx, "sql", args, p)
}

func (c *Client) page(ctx context.Context, path string, args map[string]any, p Paging) (Page, error) {
	if p.Size != 0 {
		args["page_size"] = p.Size
	}
	if p.Cursor != "" {
		args["cursor"] = p.Cursor
	}
	raw, e := json.Marshal(args)
	if e != nil {
		return Page{}, e
	}
	if len(raw) > 65536 {
		return Page{}, ErrInvalid
	}
	var out Page
	e = c.post(ctx, path, "application/json", raw, func(r *http.Response) error {
		const maxPage = 8 << 20
		body, e := io.ReadAll(io.LimitReader(r.Body, maxPage+1))
		if e != nil {
			return e
		}
		if len(body) > maxPage || json.Unmarshal(body, &out) != nil || len(out.Columns) == 0 {
			return ErrIncomplete
		}
		for _, row := range out.Rows {
			if len(row) != len(out.Columns) {
				return ErrIncomplete
			}
		}
		return nil
	})
	if e != nil {
		return Page{}, e
	}
	return out, nil
}

// LatestItem.Status is found, empty or not_found. Value uses the HTTP
// representation so int64 and special floating-point values stay lossless.
type LatestItem struct {
	Tag, Status string
	Time        time.Time
	Value       json.RawMessage
}

// Latest preserves tag order including duplicates.
func (c *Client) Latest(ctx context.Context, t Table, tags []string) ([]LatestItem, error) {
	if !valid(t) || len(tags) == 0 || len(tags) > localapi.MaxTags {
		return nil, ErrInvalid
	}
	data, e := wire.LatestRequest(t.DB, t.Name, tags)
	if e != nil {
		return nil, ErrInvalid
	}
	var items []LatestItem
	e = c.post(ctx, "latest", wire.LatestMedia, data, func(r *http.Response) error {
		if r.Header.Get("Content-Type") != wire.LatestMedia {
			return ErrIncomplete
		}
		body, e := io.ReadAll(io.LimitReader(r.Body, wire.MaxLatestBytes+1))
		if e != nil {
			return e
		}
		values, e := wire.ReadLatest(body, t.Kind, tags)
		if e != nil {
			return ErrIncomplete
		}
		items = make([]LatestItem, len(tags))
		for i, v := range values {
			a := &items[i]
			a.Tag, a.Status = tags[i], v.Status
			if v.Status == "found" {
				a.Time = time.Unix(0, v.Time).UTC()
				a.Value, e = json.Marshal(v.JSONValue(t.Kind))
				if e != nil {
					return e
				}
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return items, nil
}

// LatestValue is a typed latest sample without JSON re-encoding. Status is
// "found", "empty", or "not_found". Bits holds the raw float64/int64/bool word
// for non-string tables, preserving NaN, infinities and negative zero.
type LatestValue struct {
	Tag, Status string
	Time        int64 // Unix nanoseconds when found
	Bits        uint64
	Text        string
}

// LatestValues fetches typed latest samples for up to 256 tags in order,
// including duplicate tags. It avoids per-item JSON conversion.
func (c *Client) LatestValues(ctx context.Context, t Table, tags []string) ([]LatestValue, error) {
	if !valid(t) || len(tags) == 0 || len(tags) > localapi.MaxTags {
		return nil, ErrInvalid
	}
	data, e := wire.LatestRequest(t.DB, t.Name, tags)
	if e != nil {
		return nil, ErrInvalid
	}
	var out []LatestValue
	e = c.post(ctx, "latest", wire.LatestMedia, data, func(r *http.Response) error {
		if r.Header.Get("Content-Type") != wire.LatestMedia {
			return ErrIncomplete
		}
		body, e := io.ReadAll(io.LimitReader(r.Body, wire.MaxLatestBytes+1))
		if e != nil {
			return e
		}
		if len(body) > wire.MaxLatestBytes {
			return ErrIncomplete
		}
		values, e := wire.ReadLatest(body, t.Kind, tags)
		if e != nil {
			return ErrIncomplete
		}
		out = make([]LatestValue, len(tags))
		for i, v := range values {
			out[i] = LatestValue{Tag: tags[i], Status: v.Status, Time: v.Time, Bits: v.Bits, Text: v.Text}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}

// SeriesRange is the typed range result for one requested tag.
type SeriesRange struct {
	Tag    string
	Found  bool
	Points []Point
}

// Range fetches raw range samples for one or more tags in a single binary
// request. start is inclusive, end exclusive. Each series returns at most
// limit points in ascending time order. Found is false for an unknown tag.
func (c *Client) Range(ctx context.Context, t Table, tags []string, start, end int64, limit int) ([]SeriesRange, error) {
	if !valid(t) || start < 0 || end <= start || limit < 1 || limit > wire.MaxQueryRows {
		return nil, ErrInvalid
	}
	req, e := wire.EncodeQuery(wire.QueryRequest{
		DB: t.DB, Table: t.Name, Op: wire.QueryRange, Start: start, End: end, Limit: uint32(limit), Tags: tags,
	})
	if e != nil {
		return nil, ErrInvalid
	}
	var out []SeriesRange
	e = c.post(ctx, "query", wire.QueryMedia, req, func(r *http.Response) error {
		if r.Header.Get("Content-Type") != wire.QueryMedia {
			return ErrIncomplete
		}
		body, e := io.ReadAll(io.LimitReader(r.Body, wire.MaxQueryReplyBytes+1))
		if e != nil {
			return e
		}
		if len(body) > wire.MaxQueryReplyBytes {
			return ErrIncomplete
		}
		series, e := wire.ParseRangeReply(body, t.Kind, len(tags))
		if e != nil {
			return ErrIncomplete
		}
		out = make([]SeriesRange, len(tags))
		for i := range tags {
			s := &out[i]
			s.Tag, s.Found = tags[i], series[i].Status == wire.QueryStatusOK
			if len(series[i].Points) > 0 {
				s.Points = make([]Point, len(series[i].Points))
				for j, v := range series[i].Points {
					s.Points[j] = Point{Kind: t.Kind, Tag: tags[i], Time: v.Time, Bits: v.Bits, Text: v.Text}
				}
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}

// WindowPoint is one typed natural window bucket. Start is the bucket start in
// Unix nanoseconds, Count is the number of points in the bucket, Null marks an
// aggregate with no numeric value (also preserved in Bits as float64 NaN).
// Bits holds the raw result word (float64 bits, int64 bits, or count).
type WindowPoint struct {
	Start int64
	Count int64
	Null  bool
	Bits  uint64
	Text  string
	Kind  string // aggregate value kind: "int", "float", "bool" or "string"
}

// SeriesWindow is the typed window result for one requested tag.
type SeriesWindow struct {
	Tag    string
	Found  bool
	Points []WindowPoint
}

// Windows fetches window aggregates for one or more tags in a single binary
// request. fn is count, first, last, avg, sum, min, or max. start is inclusive,
// end exclusive. Each series returns at most limit buckets in ascending start
// order. Found is false for an unknown tag.
func (c *Client) Windows(ctx context.Context, t Table, tags []string, start, end int64, every time.Duration, fn string, limit int) ([]SeriesWindow, error) {
	if !valid(t) || start < 0 || end <= start || every <= 0 || limit < 1 || limit > wire.MaxQueryRows {
		return nil, ErrInvalid
	}
	req, e := wire.EncodeQuery(wire.QueryRequest{
		DB: t.DB, Table: t.Name, Op: wire.QueryWindow, Fn: fn, Width: int64(every),
		Start: start, End: end, Limit: uint32(limit), Tags: tags,
	})
	if e != nil {
		return nil, ErrInvalid
	}
	var out []SeriesWindow
	e = c.post(ctx, "query", wire.QueryMedia, req, func(r *http.Response) error {
		if r.Header.Get("Content-Type") != wire.QueryMedia {
			return ErrIncomplete
		}
		body, e := io.ReadAll(io.LimitReader(r.Body, wire.MaxQueryReplyBytes+1))
		if e != nil {
			return e
		}
		if len(body) > wire.MaxQueryReplyBytes {
			return ErrIncomplete
		}
		series, e := wire.ParseWindowReply(body, t.Kind, len(tags))
		if e != nil {
			return ErrIncomplete
		}
		out = make([]SeriesWindow, len(tags))
		for i := range tags {
			s := &out[i]
			s.Tag, s.Found = tags[i], series[i].Status == wire.QueryStatusOK
			if len(series[i].Points) > 0 {
				s.Points = make([]WindowPoint, len(series[i].Points))
				for j, v := range series[i].Points {
					s.Points[j] = WindowPoint{Start: v.Start, Count: v.Count, Null: v.Null, Bits: v.Bits, Text: v.Text, Kind: v.Kind}
				}
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}
