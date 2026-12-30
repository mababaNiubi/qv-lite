package server

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

type fixture struct {
	t          *testing.T
	s          *Server
	dir, admin string
}

const pass = "Alpine meadow under two moons"

func fixtureFor(t *testing.T) *fixture {
	t.Helper()
	dir := t.TempDir()
	st, e := tsdb.OpenStore(filepath.Join(dir, "data"), tsdb.Options{})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := st.Close(); e != nil {
			t.Error(e)
		}
	})
	db, e := st.CreateDatabase("main")
	if e != nil {
		t.Fatal(e)
	}
	if e = db.CreateFloatTable("a", 0); e != nil {
		t.Fatal(e)
	}
	s, e := Open(st, dir, "main", true)
	if e != nil {
		t.Fatal(e)
	}
	f := &fixture{t, s, dir, ""}
	code, e := os.ReadFile(filepath.Join(dir, "setup.code"))
	if e != nil {
		t.Fatal(e)
	}
	body := response{"username": "owner", "setup_code": string(code), "password": pass}
	f.req(true, "", "POST bootstrap", body, 204)
	f.req(true, "", "POST bootstrap", body, 404)
	f.admin = f.login(true, "owner", pass)
	return f
}
func (f *fixture) req(admin bool, token, op string, body response, status int) response {
	f.t.Helper()
	method, path, _ := strings.Cut(op, " ")
	prefix := "/api/v2/"
	if admin {
		prefix = "/admin/v2/"
	}
	if body == nil {
		body = response{}
	}
	raw, _ := json.Marshal(body)
	r := httptest.NewRequest(method, prefix+path, strings.NewReader(string(raw)))
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	f.s.Handler(admin).ServeHTTP(w, r)
	if w.Code != status {
		f.t.Fatalf("%v %s: got %d want %d %s", admin, op, w.Code, status, w.Body)
	}
	var out response
	if status != 204 && json.Unmarshal(w.Body.Bytes(), &out) != nil {
		f.t.Fatal("bad JSON")
	}
	return out
}
func (f *fixture) login(admin bool, name, pw string) string {
	return f.req(admin, "", "POST login", response{"username": name, "password": pw}, 200)["access_token"].(string)
}
func (f *fixture) manage(op string, b response, status int) response {
	f.t.Helper()
	if b != nil {
		b["revision"] = f.s.current.Load().Revision
	}
	return f.req(true, f.admin, op, b, status)
}
func (f *fixture) person(name string) string {
	a := f.req(true, f.admin, "POST users", response{"username": name, "kind": "person"}, 200)
	b := response{"username": name, "activation_code": a["activation_code"], "password": pass}
	f.req(false, "", "POST activate", b, 204)
	f.req(false, "", "POST activate", b, 401)
	return f.login(false, name, pass)
}
func TestAccounts(t *testing.T) {
	f := fixtureFor(t)
	u := f.person("reader")
	f.req(true, u, "GET users", nil, 401)
	f.req(false, f.admin, "GET databases", nil, 401)
	f.req(false, u, "POST users", nil, 403)
	f.manage("PATCH users", response{"username": "owner", "enabled": false}, 409)
	f.req(true, f.admin, "DELETE users", response{"username": "reader", "revision": 1}, 409)
	f.req(false, u, "POST password", response{"current_password": "wrong", "new_password": pass + "!"}, 401)
	f.req(false, u, "POST password", response{"current_password": pass, "new_password": pass + "!"}, 204)
	f.req(false, u, "GET me", nil, 401)
	u = f.login(false, "reader", pass+"!")
	f.manage("PATCH users", response{"username": "reader", "enabled": false}, 200)
	f.manage("PATCH users", response{"username": "reader", "enabled": true}, 200)
	f.req(false, u, "GET me", nil, 401)
	reset := f.manage("POST reset", response{"username": "reader"}, 200)
	f.req(false, "", "POST activate", response{"username": "reader", "activation_code": reset["activation_code"], "password": pass}, 204)
	u = f.login(false, "reader", pass)
	f.req(false, u, "POST logout", nil, 204)
	f.req(false, u, "GET me", nil, 401)
	if b, _ := os.ReadFile(filepath.Join(f.dir, "security.bin")); strings.Contains(string(b), pass) || strings.Contains(string(b), u) {
		t.Fatal("plaintext credential")
	}
}
func TestReusedNameCannotReviveSession(t *testing.T) {
	f := fixtureFor(t)
	old := f.person("same")
	f.manage("DELETE users", response{"username": "same"}, 200)
	fresh := f.person("same")
	f.req(false, old, "GET me", nil, 401)
	f.req(false, fresh, "GET me", nil, 200)
	f.s.mu.Lock()
	v := f.s.sessions[digest(fresh)]
	v.last -= 601
	f.s.sessions[digest(fresh)] = v
	f.s.mu.Unlock()
	f.req(false, fresh, "GET me", nil, 401)
}

func TestScopeAndRevocation(t *testing.T) {
	f := fixtureFor(t)
	f.req(true, f.admin, "POST databases", response{"db": "other"}, 200)
	f.req(true, f.admin, "POST tables", response{"db": "other", "table": "a", "kind": "bool"}, 200)
	token := f.person("op")
	latest := response{"db": "main", "table": "a", "tags": []string{"x"}}
	f.req(false, token, "POST latest", latest, 403)
	g := response{"username": "op", "db": "main", "table": "a", "action": "select"}
	f.manage("POST grants", g, 200)
	f.req(false, token, "POST latest", latest, 200)
	f.req(false, token, "POST write", response{"db": "main", "table": "a", "points": []any{response{"time": "1", "tag": "x", "value": 1}}}, 403)
	f.req(false, token, "POST describe", response{"db": "other", "table": "a"}, 403)
	f.req(false, token, "POST describe", response{"db": "missing", "table": "a"}, 403)
	if len(f.req(false, token, "GET databases", nil, 200)["databases"].([]any)) != 1 {
		t.Fatal("catalog leak")
	}
	f.manage("DELETE grants", g, 200)
	f.req(false, token, "POST latest", latest, 403)
	f.req(true, f.admin, "POST users", response{"username": "device", "kind": "service"}, 200)
	f.manage("POST grants", response{"username": "device", "db": "other", "scope": "database", "action": "both"}, 200)
	f.req(true, f.admin, "POST tables", response{"db": "other", "table": "b", "kind": "int"}, 200)
	k := response{"username": "device", "name": "one", "db": "other", "table": "b", "action": "insert", "days": 2}
	result := f.manage("POST keys", k, 200)
	key := result["access_token"].(string)
	w := response{"db": "other", "table": "b", "points": []any{response{"tag": "x", "time": "1", "value": "3"}}}
	f.req(false, key, "POST write", w, 200)
	f.req(false, key, "POST latest", response{"db": "other", "table": "b", "tags": []string{"x"}}, 403)
	w["table"] = "a"
	f.req(false, key, "POST write", w, 403)
	f.req(true, key, "GET keys", nil, 401)
	f.manage("DELETE keys", response{"id": result["id"]}, 200)
	f.req(false, key, "GET me", nil, 401)
	result = f.manage("POST keys", k, 200)
	f.manage("PATCH users", response{"username": "device", "enabled": false}, 200)
	f.manage("PATCH users", response{"username": "device", "enabled": true}, 200)
	f.req(false, result["access_token"].(string), "GET me", nil, 401)
}
func TestConcurrentPolicyAndDurability(t *testing.T) {
	f := fixtureFor(t)
	token := f.person("user")
	grant := response{"username": "user", "db": "main", "table": "a", "action": "both"}
	f.manage("POST grants", grant, 200)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h := f.s.Handler(false)
			for j := 0; j < 25; j++ {
				r := request(h, "write", token, fmt.Sprintf(`{"db":"main","table":"a","points":[{"tag":"s%d","time":"%d","value":1.5}]}`, id, j))
				if r.Code != 200 && r.Code != 403 {
					t.Errorf("write %d", r.Code)
					return
				}
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		f.manage("DELETE grants", grant, 200)
		f.manage("POST grants", grant, 200)
	}
	wg.Wait()
	// Failed persistence must not publish the edit.
	dir := f.s.dir
	f.s.dir = filepath.Join(dir, "absent")
	f.manage("DELETE grants", grant, 503)
	f.s.dir = dir
	f.req(false, token, "POST latest", response{"db": "main", "table": "a", "tags": []string{"s0"}}, 200)
	file := filepath.Join(dir, "security.bin")
	b, e := os.ReadFile(file)
	if e != nil {
		t.Fatal(e)
	}
	b[len(b)-1] ^= 1
	if e = os.WriteFile(file, b, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Open(f.s.store, dir, "main", false); e == nil {
		t.Fatal("damaged policy accepted")
	}
}

func TestLoginLimits(t *testing.T) {
	f := fixtureFor(t)
	for i := 0; i < 10; i++ {
		if !f.s.admitLogin("ghost", false) {
			t.Fatal("early limit")
		}
	}
	f.req(false, "", "POST login", response{"username": "ghost", "password": pass}, 429)
	if !f.s.admitLogin("owner", true) {
		t.Fatal("data attempt blocked admin")
	}
}
func BenchmarkAuthorize(b *testing.B) {
	a := newAccount("person")
	g := grant{Identity: "db", TableID: 3, Actions: 3}
	a.Grants["db"] = map[string]grant{"t": g}
	now := time.Now().Unix()
	s := &Server{sessions: map[string]session{digest("token"): {a.ID, "test", 1, now, now}}}
	s.current.Store(&policy{Users: map[string]*account{"test": a}})
	b.ReportAllocs()
	for b.Loop() {
		user, ok := s.identity(digest("token"), false)
		if !ok || user.allowed("db", "t", g) != 3 {
			b.Fatal("denied")
		}
	}
}

func TestOfflineRecovery(t *testing.T) {
	f := fixtureFor(t)
	file := filepath.Join(f.dir, "private-code")
	if f.s.OfflineRecovery("", file) == nil {
		t.Fatal("setup reopened")
	}
	if f.s.OfflineRecovery("missing", file) == nil {
		t.Fatal("created backdoor")
	}
	if err := f.s.OfflineRecovery("owner", file); err != nil {
		t.Fatal(err)
	}
	f.req(true, f.admin, "GET status", nil, 401)
	code, e := os.ReadFile(file)
	if e != nil {
		t.Fatal(e)
	}
	b := response{"username": "owner", "activation_code": string(code), "password": pass + "2"}
	f.req(false, "", "POST activate", b, 401)
	f.req(true, "", "POST activate", b, 204)
	f.req(true, "", "POST activate", b, 401)
	f.login(true, "owner", pass+"2")
}

func TestCatalogGrantsAndRevision(t *testing.T) {
	f := fixtureFor(t)
	fields := []response{{"name": "speed", "kind": "int"}}
	f.req(true, f.admin, "POST tables", response{"db": "main", "table": "row", "kind": "structure", "fields": fields}, 200)
	add := response{"db": "main", "table": "row", "fields": []response{{"name": "on", "kind": "bool"}}, "revision": 1}
	f.req(true, f.admin, "POST fields", add, 200)
	f.req(true, f.admin, "POST fields", add, 409)
	r := f.req(true, f.admin, "POST describe", response{"db": "main", "table": "row"}, 200)
	if r["tables"].([]any)[0].(map[string]any)["revision"] != float64(2) {
		t.Fatal(r)
	}
}
