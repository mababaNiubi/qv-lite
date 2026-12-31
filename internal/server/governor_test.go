package server

import (
	"encoding/binary"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQuotaAndColdReopen(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("reader")
	f.manage("POST grants", response{"username": "reader", "db": "main", "table": "a", "action": "both"}, 200)
	s := f.s
	if err := s.Configure(Limits{IdleSeconds: 2, User: Quota{Writes: 1}, Database: Quota{Writes: 1}, Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	payload := response{"db": "main", "table": "a", "points": []any{response{"tag": "x", "time": "1", "value": 2}}}
	f.req(false, token, "POST write", payload, 200)
	u := s.current.Load().Users["reader"]
	held := requestTrace{s: s, subject: u.ID}
	if !held.user(classWrite) || !held.database("main", "a") {
		t.Fatal("initial admission")
	}
	f.req(false, token, "POST write", payload, 429)
	f.req(false, token, "POST sql", response{"mode": "write", "db": "main", "sql": "INSERT INTO a(tag,time,value) VALUES ('x','1',5)"}, 429)
	if s.commits.requests.Load() != 1 {
		t.Fatal("rejected write entered engine")
	}
	if e := s.ReapIdle(time.Now().Add(time.Hour)); e != nil || s.store.Resources().OpenDatabases != 1 {
		t.Fatal(e)
	}
	held.release()
	if len(s.gov.counts) != 0 {
		t.Fatal("quota leak")
	}
	if e := s.ReapIdle(time.Now().Add(time.Hour)); e != nil || s.store.Resources().OpenDatabases != 0 {
		t.Fatal(e)
	}
	f.req(false, token, "GET metrics", nil, 403)
	f.req(true, token, "GET metrics", nil, 401)
	m := f.req(true, f.admin, "GET metrics", nil, 200)
	if m["quota_rejections"] != float64(2) || m["confirmed_points"] != float64(1) || s.store.Resources().OpenDatabases != 0 {
		t.Fatal(m)
	}
	f.req(true, f.admin, "GET disk", nil, 200)
	f.req(true, f.admin, "POST stats", response{"db": "main", "table": "a"}, 200)
	v := f.req(false, token, "POST latest", response{"db": "main", "table": "a", "tags": []string{"x"}}, 200)
	if v["items"].([]any)[0].(map[string]any)["value"] != float64(2) {
		t.Fatal(v)
	}
}
func TestTenantBounds(t *testing.T) {
	s := new(Server)
	if err := s.Configure(Limits{Database: Quota{Queries: 2}, Table: Quota{Queries: 1}}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		db, tbl string
		ok      bool
	}{{"a", "foo", true}, {"a", "foo", false}, {"a", "bar", true}, {"a", "baz", false}, {"b", "foo", true}} {
		tr := &requestTrace{s: s, kind: classQuery}
		if tr.database(tc.db, tc.tbl) != tc.ok {
			t.Fatal(tc)
		}
		if tc.ok {
			defer tr.release()
		} else {
			tr.release()
		}
	}
}

func TestWorkLimitsAndCancel(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("meter")
	f.manage("POST grants", response{"username": "meter", "db": "main", "table": "a", "action": "both"}, 200)
	s := f.s
	limits := Limits{IdleSeconds: 1, SpanSeconds: 1, AggregatePoints: 1, ScanRows: 1}
	if e := s.Configure(limits); e != nil {
		t.Fatal(e)
	}
	f.req(false, token, "POST write", response{"db": "main", "table": "a", "points": []any{response{"tag": "x", "time": "1", "value": 2}, response{"tag": "x", "time": "2", "value": 3}}}, 200)
	q := response{"db": "main", "table": "a", "tag": "x", "start": "0", "end": "1000000001"}
	f.req(false, token, "POST query", q, 413)
	f.req(false, token, "POST scan", q, 413)
	q["end"] = "1000000000"
	f.req(false, token, "POST query", q, 200)
	f.req(false, token, "POST scan", q, 413)
	limits.ScanRows = 0
	limits.ScanBytes = 1
	if e := s.Configure(limits); e != nil {
		t.Fatal(e)
	}
	f.req(false, token, "POST scan", q, 413)
	f.req(false, token, "POST sql", response{"db": "main", "sql": "SELECT count(*) FROM a WHERE tag='x' AND time>='0' AND time<'3'"}, 413)
	limits.ScanBytes = 0
	if e := s.Configure(limits); e != nil {
		t.Fatal(e)
	}
	w := &hookedRecorder{httptest.NewRecorder(), func() {
		m := f.req(true, f.admin, "GET metrics", nil, 200)
		j := m["jobs"].([]any)[0].(map[string]any)
		f.req(false, token, "POST cancel", response{"id": j["request_id"]}, 403)
		f.req(true, f.admin, "POST cancel", response{"id": j["request_id"]}, 200)
		if err := s.ReapIdle(time.Now().Add(time.Hour)); err != nil || s.store.Resources().OpenDatabases != 1 {
			t.Fatal("reaped live stream", err)
		}
	}}
	r := httptest.NewRequest("POST", "/api/v2/scan", strings.NewReader(`{"db":"main","table":"a","tag":"x","start":"0","end":"3"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+token)
	s.Handler(false).ServeHTTP(w, r)
	b := w.Body.Bytes()
	if len(b) < 12 || len(b) != 12+int(binary.LittleEndian.Uint32(b)) || len(s.obs.jobs) != 0 || s.obs.aborted.Load() != 3 {
		t.Fatal("cancel emitted terminal or leaked", len(b))
	}
}
