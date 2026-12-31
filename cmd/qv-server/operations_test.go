package main

import (
	"context"
	"encoding/json"
	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/server"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOfflineLifecycle(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "service")
	bak := filepath.Join(root, "snapshot")
	restored := filepath.Join(root, "restored")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	if initialize(home, "", "meter", "int", 8843, 8844) == nil {
		t.Fatal("invalid initialization")
	}
	must(initialize(home, "plant", "meter", "int", 8843, 8844))
	if initialize(home, "d", "x", "int", 8843, 8844) == nil {
		t.Fatal("overwritten")
	}
	p, e := localapi.Load(filepath.Join(home, "client.json"))
	must(e)
	if p.Address(true) != "127.0.0.1:8844" {
		t.Fatal(p)
	}
	st, e := openExisting(home, defaults)
	must(e)
	svc, e := server.Open(st, home, p.DB, false)
	must(e)
	code, e := os.ReadFile(filepath.Join(home, "setup.code"))
	must(e)
	pw := "Long password in fixture 123"
	post := func(s *server.Server, op string, b map[string]string, status int) {
		raw, _ := json.Marshal(b)
		req := httptest.NewRequest("POST", "/admin/v2/"+op, strings.NewReader(string(raw)))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.Handler(true).ServeHTTP(w, req)
		if w.Code != status {
			t.Fatal(op, w.Code, w.Body)
		}
	}
	post(svc, "bootstrap", map[string]string{"username": "owner", "password": pw, "setup_code": string(code)}, 204)
	d, e := st.Database("plant")
	must(e)
	must(d.WriteInt("meter", "x", 1, 123))
	must(d.Sync())
	offline := func(dst string, rotate bool) error {
		return run(context.Background(), home, "", "", dst, rotate)
	}
	if offline(bak, false) == nil {
		t.Fatal("backup while running")
	}
	must(st.Close())
	// Offline recovery and rotation must still work after the TLS identity expires.
	expired, key, e := localapi.Certificate(time.Now().AddDate(-2, 0, 0))
	must(e)
	p.Certificate = expired
	raw, e := json.Marshal(p)
	must(e)
	must(os.WriteFile(filepath.Join(home, "client.json"), raw, 0600))
	must(os.WriteFile(filepath.Join(home, p.KeyName()), key, 0600))
	if e = offline("", false); e == nil || !strings.Contains(e.Error(), "validity") {
		t.Fatal(e)
	}
	must(run(context.Background(), home, "owner", filepath.Join(root, "expired-reset"), "", false))
	must(offline("", true))
	current, e := localapi.Load(filepath.Join(home, "client.json"))
	must(e)
	if p.Certificate == current.Certificate {
		t.Fatal("unchanged certificate")
	}
	if offline(filepath.Join(home, "child"), false) == nil {
		t.Fatal("recursive backup")
	}
	must(offline(bak, false))
	must(verifyBackup(bak))
	must(restoreBackup(bak, restored))
	if restoreBackup(bak, restored) == nil {
		t.Fatal("restore overwrite")
	}
	activation := filepath.Join(root, "new-code")
	must(run(context.Background(), restored, "owner", activation, "", false))
	st, e = openExisting(restored, defaults)
	must(e)
	defer st.Close()
	svc, e = server.Open(st, restored, p.DB, false)
	must(e)
	post(svc, "login", map[string]string{"username": "owner", "password": pw}, 401)
	code, e = os.ReadFile(activation)
	must(e)
	post(svc, "activate", map[string]string{"username": "owner", "password": pw + "!", "activation_code": string(code)}, 204)
	d, e = st.Database("plant")
	must(e)
	v, ok, e := d.QueryLatestInt("meter", "x")
	must(e)
	if !ok || v.V != 123 {
		t.Fatal(v)
	}
	must(os.WriteFile(filepath.Join(bak, "instance", "server.json"), []byte("{}"), 0600))
	if verifyBackup(bak) == nil || restoreBackup(bak, filepath.Join(root, "bad")) == nil {
		t.Fatal("corrupt backup accepted")
	}
	if _, e = os.Stat(filepath.Join(root, "bad")); !os.IsNotExist(e) {
		t.Fatal("partial restore")
	}
}
func TestConfigAndDeadline(t *testing.T) {
	dir := t.TempDir()
	for _, raw := range []string{"null", `{"shutdown_seconds":0}`, `{"typo":5}`, `{"reserve_mib":-1}`, "{}{}"} {
		if e := os.WriteFile(filepath.Join(dir, "server.json"), []byte(raw), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := readConfig(dir); e == nil {
			t.Fatal(raw)
		}
	}
	if _, e := freeSpace(dir); e != nil {
		t.Fatal(e)
	}
	entered := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done() }))
	defer srv.Close()
	go func() {
		if r, e := srv.Client().Get(srv.URL); e == nil {
			r.Body.Close()
		}
	}()
	<-entered
	if shutdown([]*http.Server{srv.Config}, 20*time.Millisecond) == nil {
		t.Fatal("expected shutdown timeout")
	}
}
