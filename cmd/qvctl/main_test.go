package main

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestLocalHTTPS(t *testing.T) {
	home := filepath.Join(t.TempDir(), "qv")
	if err := localapi.Create(home, "plant", "meter", "int", 8443, 8444); err != nil {
		t.Fatal(err)
	}
	profileData, err := localapi.Load(filepath.Join(home, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	p := connection{Profile: profileData}
	key, err := os.ReadFile(filepath.Join(home, p.KeyName()))
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(p.Certificate), key)
	if err != nil {
		t.Fatal(err)
	}
	store, err := tsdb.OpenStore(filepath.Join(home, "data"), tsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	db, err := store.CreateDatabase(p.DB)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.CreateIntTable(p.Table); err != nil {
		t.Fatal(err)
	}
	svc, err := server.Open(store, home, p.DB, true)
	if err != nil {
		t.Fatal(err)
	}
	code, err := os.ReadFile(filepath.Join(home, "setup.code"))
	if err != nil {
		t.Fatal(err)
	}
	admin := svc.Handler(true)
	var token string
	post := func(path, body string) string {
		req := httptest.NewRequest("POST", "/admin/v2/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		admin.ServeHTTP(w, req)
		if w.Code == 204 {
			return ""
		}
		var result struct {
			Token string `json:"access_token"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
			t.Fatal(w.Body)
		}
		return result.Token
	}
	post("bootstrap", fmt.Sprintf(`{"username":"owner","password":"testing local example","setup_code":"%s"}`, code))
	token = post("login", `{"username":"owner","password":"testing local example"}`)
	post("users", `{"username":"agent","kind":"service"}`)
	post("grants", `{"username":"agent","db":"plant","table":"meter","action":"both","revision":2}`)
	p.token = post("keys", `{"username":"agent","db":"plant","table":"meter","action":"both","revision":3,"name":"test","days":1}`)
	var h http.Handler = svc.Handler(false)
	s := httptest.NewUnstartedServer(h)
	s.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13}
	s.StartTLS()
	defer s.Close()
	addr := s.Listener.Addr().String()
	var out strings.Builder
	for _, tc := range []struct {
		args        []string
		input, want string
	}{
		{[]string{"write", "a", "1", "42"}, "", `"outcome":"durable"`},
		{[]string{"batch"}, `[{"tag":"a","time":"2","value":"9007199254740993"}]`, `"written":1`},
		{[]string{"latest", "a"}, "", `"value":"9007199254740993"`},
	} {
		out.Reset()
		if err = call(addr, p, tc.args, strings.NewReader(tc.input), &out); err != nil || !strings.Contains(out.String(), tc.want) {
			t.Fatalf("%v %s", err, out.String())
		}
	}
	p.token = "wrong"
	if err = call(addr, p, []string{"latest", "a"}, nil, &out); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatal(err)
	}
}

func TestSQLReceiptCount(t *testing.T) {
	for sql, want := range map[string]int{
		`INSERT INTO "a(" (tag,time,value) VALUES ('x''(','1',')'),($tag,$t,1)`: 2,
		`INSERT INTO a(tag,time,value) VALUES ('x','0',false)`:                  1,
		`INSERT INTO a(tag,time,value) VALUES ('x','0',1`:                       -1,
	} {
		if n := insertRows(sql); n != want {
			t.Fatal(sql, n)
		}
	}
}
