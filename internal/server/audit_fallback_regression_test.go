package server

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

func TestAuditMultipleLanesFallback(t *testing.T) {
	ready := make(chan struct{}, 1)
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "req")
		if r.URL.Path == "/api/v2/stream" {
			ready <- struct{}{}
			w.WriteHeader(404)
			return
		}
		io.Copy(io.Discard, r.Body)
		w.Write([]byte(`{"outcome":"durable","written":1,"request_id":"req"}`))
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	a := reviewAppend(t, c, ctx, "a")
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("no attempt")
	}
	time.Sleep(100 * time.Millisecond)
	b := reviewAppend(t, c, ctx, "b")
	if e := a.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e := b.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

// The first upstream rejects both pending frames at the admission boundary.
// On reconnect the route no longer offers QVS. POST uses the real handler,
// including authentication, durable acknowledgements and the database.
func TestFallbackAfterStreamRefusal(t *testing.T) {
	f := fixtureFor(t)
	real := f.s.Handler(false)
	var streams, posts atomic.Int32
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/stream" {
			if r.URL.Path == "/api/v2/batches" {
				posts.Add(1)
			}
			real.ServeHTTP(w, r)
			return
		}
		w.Header().Set("X-Request-ID", "req")
		if streams.Add(1) > 1 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", wire.StreamMedia)
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		for n := uint64(1); n <= 2; n++ {
			if seq, table := reviewFrame(r); seq != n || table != "a" {
				t.Errorf("frame %d: seq=%d table=%s", n, seq, table)
				return
			}
		}
		w.Write(wire.AppendStreamFrame(nil, wire.StreamError, 1, problemJSON(429, "QUOTA", "batch_quota", "req")))
		w.(http.Flusher).Flush()
	}))
	o.Token = machineToken(f, "fallback", "main", "a", "both")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	c, err := client.Open(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w := reviewAppend(t, c, ctx, "a")
	if err = w.Append(ctx, []client.Point{client.Float("x", 1, 9)}); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	db, _ := f.s.store.Database("main")
	p, ok, err := db.QueryLatestFloat("a", "x")
	if err != nil || !ok || p.V != 9 || w.Confirmed() != 2 || posts.Load() != 2 || streams.Load() != 2 {
		t.Fatalf("latest=%v err=%v ok=%v confirmed=%d POST=%d streams=%d", p, err, ok, w.Confirmed(), posts.Load(), streams.Load())
	}
}
