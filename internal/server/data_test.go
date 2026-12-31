package server

import (
	"encoding/json"
	"fmt"
	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func request(h http.Handler, action, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/api/v2/"+action, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestLocalAccessAndValidation(t *testing.T) {
	store, err := tsdb.OpenStore(t.TempDir(), tsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h, err := testHandler(store, t.TempDir(), localapi.Profile{DB: "d", Table: "t", Kind: "float"}, "secret", true)
	if err != nil {
		t.Fatal(err)
	}
	ok := `{"db":"d","table":"t","points":[{"tag":"x","time":"1","value":1}]}`
	for _, tc := range []struct {
		key, body string
		status    int
	}{
		{"", ok, 401}, {"invalid", ok, 401}, {"secret", strings.Replace(ok, `"d"`, `"other"`, 1), 403},
		{"secret", strings.Replace(ok, `"t"`, `"other"`, 1), 403},
		{"secret", ok + ok, 400}, {"secret", strings.Repeat(" ", localapi.MaxBody+1), 413},
		{"secret", strings.Replace(ok, `"db":`, `"db":"d","db":`, 1), 400},
		{"secret", strings.Replace(ok, `"tag":`, `"extra":"x","tag":`, 1), 400},
		{"secret", strings.Replace(ok, `"x"`, `"\uD800"`, 1), 400},
		{"secret", strings.Replace(ok, `"1"`, `"9223372036854775808"`, 1), 400},
		{"secret", strings.Replace(ok, `]`, `,{"tag":"x","time":"2","value":null}]`, 1), 400},
	} {
		w := request(h, "write", tc.key, tc.body)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), `"outcome":"rejected"`) {
			t.Fatal(w.Code, w.Body)
		}
	}
	w := request(h, "latest", "secret", `{"db":"d","table":"t","tags":["x"]}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "not_found") {
		t.Fatal(w.Body)
	}
}

func TestLocalDurable(t *testing.T) {
	for _, tc := range []struct{ kind, value string }{
		{"int", `"-9223372036854775808"`}, {"int", `"9007199254740993"`},
		{"float", `{"float_bits":"0x8000000000000000"}`}, {"float", `{"float_bits":"0x7ff8000000000001"}`}, {"float", "1.25"},
	} {
		t.Run(tc.kind+tc.value, func(t *testing.T) {
			home := filepath.Join(t.TempDir(), "local")
			if err := localapi.Create(home, "d", "t", tc.kind, 8443, 8444); err != nil {
				t.Fatal(err)
			}
			if err := localapi.Create(home, "d", "t", tc.kind, 8443, 8444); err == nil {
				t.Fatal("overwrote credentials")
			}
			p, err := localapi.Load(filepath.Join(home, "client.json"))
			if err != nil {
				t.Fatal(err)
			}
			const token = "secret"
			for _, init := range []bool{true, false} {
				store, err := tsdb.OpenStore(filepath.Join(home, "data"), tsdb.Options{})
				if err != nil {
					t.Fatal(err)
				}
				h, err := testHandler(store, home, p, token, init)
				if err != nil {
					t.Fatal(err)
				}
				if init {
					w := request(h, "write", token, fmt.Sprintf(`{"db":"d","table":"t","points":[{"time":"2025-01-01T00:00:00.000000001Z","tag":"x","value":%s}]}`, tc.value))
					if w.Code != 200 || !strings.Contains(w.Body.String(), `"outcome":"durable"`) {
						t.Fatal(w.Body)
					}
				}
				w := request(h, "latest", token, `{"db":"d","table":"t","tags":["missing","x"]}`)
				var result struct {
					Items []struct {
						Status, Time string
						Value        json.RawMessage
					}
				}
				if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Items) != 2 || result.Items[0].Status != "not_found" || result.Items[1].Time != "2025-01-01T00:00:00.000000001Z" || string(result.Items[1].Value) != tc.value {
					t.Fatal(w.Body)
				}
				if err = store.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Keep the wire tests independent of password hashing and exercise production
// authorization (including durable service-key lookup) on every request.
func testHandler(store *tsdb.Store, dir string, p localapi.Profile, token string, init bool) (http.Handler, error) {
	if init {
		d, e := store.CreateDatabase(p.DB)
		if e != nil {
			return nil, e
		}
		if e = d.CreateTable(p.Table, tsdb.TableKind(p.Kind)); e != nil {
			return nil, e
		}
	}
	s, e := Open(store, dir, p.DB, init)
	if e != nil {
		return nil, e
	}
	if init {
		g, e := s.scope(p.DB, p.Table)
		if e != nil {
			return nil, e
		}
		n := s.clone()
		n.Setup = ""
		a := newAccount("service")
		n.Users["tester"] = a
		n.Keys[digest(token)] = &machineKey{User: "tester", DB: p.DB, Table: p.Table, Scope: g, Generation: a.Generation, Actions: 3, Expires: 1 << 40}
		g.Actions = 3
		a.Grants[p.DB] = map[string]grant{p.Table: g}
		if e = s.publish(n); e != nil {
			return nil, e
		}
	}
	return s.Handler(false), nil
}
