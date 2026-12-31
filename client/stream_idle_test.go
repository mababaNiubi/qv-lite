package client

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Verifies: (1) streams are not opened by idle Writers; (2) after data is
// written and the Writer is closed while Client stays open, an idle stream
// half-closes and releases server-side stream slots; (3) a later write on the
// SAME Client automatically opens a fresh stream and succeeds.
func TestStreamIdleReleaseAndReopen(t *testing.T) {
	var active atomic.Int32
	var streamOpens atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "idle-req")
		switch r.URL.Path {
		case "/api/v2/stream":
			streamOpens.Add(1)
			active.Add(1)
			defer active.Add(-1)
			w.Header().Set("Content-Type", wire.StreamMedia)
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			buf := make([]byte, wire.StreamHeaderLen)
			acked := uint64(0)
			for {
				if _, err := io.ReadFull(r.Body, buf); err != nil {
					return
				}
				typ, seq, n, err := wire.ReadStreamHeader(buf)
				if err != nil {
					return
				}
				if typ == wire.StreamPing {
					w.Write(wire.AppendStreamFrame(nil, wire.StreamPing, 0, nil))
					w.(http.Flusher).Flush()
					continue
				}
				if typ == wire.StreamData {
					body := make([]byte, n)
					if _, err := io.ReadFull(r.Body, body); err != nil {
						return
					}
					if seq > acked {
						acked = seq
						w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, acked, nil))
						w.(http.Flusher).Flush()
					}
				}
			}
		case "/api/v2/logout":
			w.WriteHeader(204)
		default:
			w.WriteHeader(404)
		}
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	p := localapi.Profile{DB: "d", Table: "t", Kind: "float", Port: uint16(srv.Listener.Addr().(*net.TCPAddr).Port), AdminPort: 1, KeyID: localapi.NewKeyID(), Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))}
	raw, _ := json.Marshal(p)
	prof := filepath.Join(t.TempDir(), "c.json")
	if err := os.WriteFile(prof, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Open(context.Background(), Options{Profile: prof, Token: "k"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.streamIdleAfter = 200 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tab := Table{DB: "d", Name: "t", Kind: "float"}
	// Idle Writer never opens a stream.
	w0, err := c.NewWriter(tab, WriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w0.Close(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if streamOpens.Load() != 0 || active.Load() != 0 {
		t.Fatalf("idle writer opened stream: opens=%d active=%d", streamOpens.Load(), active.Load())
	}

	// Real write opens a stream; after Writer.Close + idle grace it releases.
	w1, _ := c.NewWriter(tab, WriterOptions{BatchRows: 4, FlushInterval: time.Millisecond})
	if err := w1.Append(ctx, []Point{Float("x", 1, 1)}); err != nil {
		t.Fatal(err)
	}
	if err := w1.Close(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for active.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if active.Load() != 0 {
		t.Fatalf("idle stream did not release server slot after Writer.Close: active=%d", active.Load())
	}

	// Reuse same Client to write again: must reopen and succeed.
	w2, _ := c.NewWriter(tab, WriterOptions{BatchRows: 4, FlushInterval: time.Millisecond})
	if err := w2.Append(ctx, []Point{Float("x", 2, 2)}); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(ctx); err != nil || w2.Confirmed() != 1 {
		t.Fatalf("reopen write failed: err=%v confirmed=%d", err, w2.Confirmed())
	}
	if streamOpens.Load() < 2 {
		t.Fatalf("expected second stream open, got %d", streamOpens.Load())
	}
}
