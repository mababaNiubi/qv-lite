package client

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestSessionRenewalAndUnknown(t *testing.T) {
	var logins, writes, accepted atomic.Int32
	var unknown atomic.Bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "test")
		switch r.URL.Path {
		case "/api/v2/login":
			token := "first"
			if logins.Add(1) > 1 {
				token = "second"
			}
			json.NewEncoder(w).Encode(map[string]string{"access_token": token})
		case "/api/v2/logout":
			w.WriteHeader(204)
		case "/api/v2/batches":
			writes.Add(1)
			if unknown.Load() {
				w.WriteHeader(401)
				w.Write([]byte(`{"request_id":"test","outcome":"unknown","code":"UNAUTHORIZED"}`))
				return
			}
			if r.Header.Get("Authorization") != "Bearer second" {
				w.WriteHeader(401)
				w.Write([]byte(`{"request_id":"test","outcome":"rejected","code":"UNAUTHORIZED"}`))
				return
			}
			accepted.Add(1)
			w.Write([]byte(`{"request_id":"test","written":1,"outcome":"durable"}`))
		}
	}))
	defer srv.Close()
	p := localapi.Profile{DB: "d", Table: "t", Kind: "float", Port: uint16(srv.Listener.Addr().(*net.TCPAddr).Port), AdminPort: 1, KeyID: localapi.NewKeyID(), Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))}
	raw, _ := json.Marshal(p)
	path := filepath.Join(t.TempDir(), "client.json")
	if e := os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	opt := Options{Profile: path, Username: "test", Password: "login"}
	ctx := context.Background()
	c, e := Open(ctx, opt)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	write := func(c *Client) error { return c.Write(ctx, Table{"d", "t", "float"}, []Point{Float("x", 1, 1)}) }
	results := make(chan error, 12)
	for range 12 {
		go func() { results <- write(c) }()
	}
	for range 12 {
		if e = <-results; e != nil {
			t.Fatal(e)
		}
	}
	if accepted.Load() != 12 || logins.Load() != 2 {
		t.Fatal(accepted.Load(), logins.Load())
	}
	unknown.Store(true)
	before := writes.Load()
	if e = write(c); !errors.Is(e, ErrUnknown) || writes.Load() != before+1 || logins.Load() != 2 {
		t.Fatal("unknown replayed", e)
	}
	unknown.Store(false)
	opt.Username = ""
	opt.Password = ""
	opt.Token = "first"
	k, e := Open(ctx, opt)
	if e != nil {
		t.Fatal(e)
	}
	defer k.Close()
	if e = write(k); e == nil || logins.Load() != 2 {
		t.Fatal("static token login", e)
	}
	if e = k.SetToken("second"); e != nil {
		t.Fatal(e)
	}
	if e = write(k); e != nil {
		t.Fatal(e)
	}
}
