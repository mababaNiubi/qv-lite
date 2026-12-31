package server

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestDDLReconciliation(t *testing.T) {
	f := fixtureFor(t)
	for i, applied := range []bool{false, true} {
		n := f.s.clone()
		n.Pending = &ddlIntent{Action: "POST tables", Actor: "owner", DB: "main", Table: "extra"}
		if e := f.s.publish(n); e != nil {
			t.Fatal(e)
		}
		if applied {
			db, e := f.s.store.Database("main")
			if e != nil {
				t.Fatal(e)
			}
			if e = db.CreateIntTable("extra"); e != nil {
				t.Fatal(e)
			}
		}
		for range 2 {
			s, e := Open(f.s.store, f.dir, "main", false)
			if e != nil {
				t.Fatal(e)
			}
			f.s = s
			p := s.current.Load()
			if p.Pending != nil || p.Revision != n.Revision+1 || p.Audit[len(p.Audit)-1].Action != []string{"not applied POST tables", "recovered POST tables"}[i] {
				t.Fatal(p.Audit)
			}
		}
	}
}
func TestStorageGateAndReadiness(t *testing.T) {
	f := fixtureFor(t)
	status := func(path string, want int) {
		r := httptest.NewRequest("GET", path, nil)
		w := httptest.NewRecorder()
		f.s.Handler(true).ServeHTTP(w, r)
		if w.Code != want {
			t.Fatal(w.Code, want)
		}
	}
	status("/livez", 204)
	status("/readyz", 503)
	f.s.Serving(time.Now().Add(time.Hour))
	status("/readyz", 204)
	token := f.person("sender")
	f.manage("POST grants", response{"username": "sender", "db": "main", "table": "a", "action": "both"}, 200)
	b := response{"db": "main", "table": "a", "points": []any{response{"tag": "x", "time": "1", "value": 1}}}
	f.s.SetStorage(0, true)
	status("/readyz", 503)
	if f.req(false, token, "POST write", b, 507)["outcome"] != "rejected" || f.s.commits.requests.Load() != 0 {
		t.Fatal("accepted blocked write")
	}
	f.req(false, token, "POST latest", response{"db": "main", "table": "a", "tags": []string{"x"}}, 200)
	f.s.SetStorage(999, false)
	status("/readyz", 204)
	f.req(false, token, "POST write", b, 200)
	f.s.Drain()
	status("/readyz", 503)
	f.req(false, token, "POST write", b, 503)
}
