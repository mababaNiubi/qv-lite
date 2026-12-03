package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// A query for a tag with no data is a client-visible lookup miss, not a server
// fault: it must match /query/latest (404) instead of returning 500.
func TestQueryUnknownTagReturns404(t *testing.T) {
	srv := testServer(t, nil)
	h := srv.Handler()
	base := time.Now().UnixMilli() - 60_000
	if rec, out := postJSON(t, h, "/api/v1/tables", map[string]any{"name": "t"}); rec.Code != http.StatusCreated {
		t.Fatalf("create table: %d %v", rec.Code, out)
	}
	if rec, out := postJSON(t, h, "/api/v1/write", map[string]any{
		"table": "t", "tag": "known", "timestamp": base, "value": 1,
	}); rec.Code != http.StatusOK {
		t.Fatalf("write: %d %v", rec.Code, out)
	}
	for _, window := range []int{0, 1000} {
		rec, _ := postJSON(t, h, "/api/v1/query", map[string]any{
			"table": "t", "tag": "missing", "start": base - 1, "end": base + 1000, "window": window,
		})
		if rec.Code != http.StatusNotFound {
			t.Fatalf("window=%d: unknown tag query returned %d, want 404 (%s)", window, rec.Code, rec.Body.String())
		}
	}
}

// NaN cannot be encoded or serialized; accepting it used to poison the table's
// flush and truncate query results. It must be rejected at the write endpoint.
func TestNaNAndInfWritesRejected(t *testing.T) {
	srv := testServer(t, nil)
	h := srv.Handler()
	if rec, out := postJSON(t, h, "/api/v1/tables", map[string]any{"name": "nan"}); rec.Code != http.StatusCreated {
		t.Fatalf("create table: %d %v", rec.Code, out)
	}
	base := time.Now().UnixMilli() - 60_000
	for _, body := range []string{
		`{"table":"nan","tag":"c","timestamp":` + itoa(base) + `,"value":"NaN","valueType":"float"}`,
		`{"table":"nan","tag":"c","timestamp":` + itoa(base) + `,"value":"+Inf","valueType":"float"}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("write %s returned %d, want 400 (%s)", body, rec.Code, rec.Body.String())
		}
	}
	line := "nan,t=c v=NaN " + itoa(base) + "\n"
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write/line", bytes.NewBufferString(line))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("NaN line write returned %d, want 400 (%s)", rec.Code, rec.Body.String())
	}
	// The table stays usable.
	if rec, out := postJSON(t, h, "/api/v1/write", map[string]any{
		"table": "nan", "tag": "c", "timestamp": base, "value": 1.5,
	}); rec.Code != http.StatusOK {
		t.Fatalf("valid write after rejected NaN: %d %v", rec.Code, out)
	}
}

// A mid-stream iterator error cannot change the 200 status line, so the body
// must say the result is partial instead of looking complete.
func TestStreamingQueryReportsPartialResult(t *testing.T) {
	srv := testServer(t, nil)
	rec := httptest.NewRecorder()
	srv.writePointStream(rec, &failingIter{points: 3})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var out struct {
		Count int    `json:"count"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body is not valid JSON: %v (%s)", err, rec.Body.String())
	}
	if out.Count != 3 || out.Error != "iterator failed" {
		t.Fatalf("stream body = %+v, want count=3 and the iterator error", out)
	}
}

type failingIter struct {
	points int
	i      int
}

func (f *failingIter) Next() (tsdb.Point, bool, error) {
	if f.i >= f.points {
		return tsdb.Point{}, false, errors.New("iterator failed")
	}
	f.i++
	return tsdb.Point{Tms: int64(f.i), V: variant.NewInt64(int64(f.i))}, true, nil
}

func (f *failingIter) Close() error { return nil }

// A valid line longer than the 64 KiB read buffer must be parsed as one line,
// not rejected as an unterminated fragment.
func TestLineProtocolLongLineAccepted(t *testing.T) {
	srv := testServer(t, nil)
	h := srv.Handler()
	if rec, out := postJSON(t, h, "/api/v1/tables", map[string]any{"name": "long"}); rec.Code != http.StatusCreated {
		t.Fatalf("create table: %d %v", rec.Code, out)
	}
	base := time.Now().UnixMilli() - 60_000
	long := strings.Repeat("x", 70_000)
	line := `long,tag=c v="` + long + `" ` + itoa(base) + "\n"

	req := httptest.NewRequest(http.MethodPost, "/api/v1/write/line", bytes.NewBufferString(line))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("long line returned %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	rec, out := postJSON(t, h, "/api/v1/query", map[string]any{
		"table": "long", "tag": "c", "start": base - 1, "end": base + 1, "window": 0,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("query long line: %d %v", rec.Code, out)
	}
	points := out["points"].([]any)
	if len(points) != 1 {
		t.Fatalf("long line round-trip returned %d points, want 1", len(points))
	}
	if got := points[0].(map[string]any)["value"].(string); got != long {
		t.Fatalf("long value length = %d, want %d", len(got), len(long))
	}
}

// Body over MaxBodyBytes must be distinguishable from malformed data.
func TestBodyOverLimitReturns413(t *testing.T) {
	srv := testServer(t, &Config{MaxBodyBytes: 512})
	h := srv.Handler()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write",
		bytes.NewBufferString(`{"tag":"`+strings.Repeat("t", 2048)+`","timestamp":1,"value":1}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body returned %d, want 413 (%s)", rec.Code, rec.Body.String())
	}
}

// Table names are directory names; the engine rejects traversal attempts and
// the HTTP layer must surface that as a client error.
func TestTableNameTraversalRejected(t *testing.T) {
	srv := testServer(t, nil)
	h := srv.Handler()
	for _, name := range []string{"../escape", "a/b", ".."} {
		rec, _ := postJSON(t, h, "/api/v1/tables", map[string]any{"name": name})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("CreateTable(%q) returned %d, want 400 (%s)", name, rec.Code, rec.Body.String())
		}
	}
}

func itoa(v int64) string {
	return strconv.FormatInt(v, 10)
}
