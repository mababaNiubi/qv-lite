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
	for _, tag := range tags {
		if !wire.Name(tag) {
			return nil, ErrInvalid
		}
	}
	data, e := json.Marshal(map[string]any{"db": t.DB, "table": t.Name, "tags": tags})
	if e != nil || len(data) > localapi.MaxBody {
		return nil, ErrInvalid
	}
	var out struct{ Items []LatestItem }
	e = c.post(ctx, "latest", "application/json", data, func(r *http.Response) error {
		const limit = 8 << 20
		body, e := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if e != nil {
			return e
		}
		if len(body) > limit || json.Unmarshal(body, &out) != nil || len(out.Items) != len(tags) {
			return ErrIncomplete
		}
		for i, v := range out.Items {
			if v.Tag != tags[i] {
				return ErrIncomplete
			}
			switch v.Status {
			case "found":
				if v.Time.IsZero() || len(v.Value) == 0 {
					return ErrIncomplete
				}
			case "not_found", "empty":
			default:
				return ErrIncomplete
			}
		}
		return nil
	})
	if e != nil {
		return nil, e
	}
	return out.Items, nil
}
