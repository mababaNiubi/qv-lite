package server

import (
	"context"
	"github.com/mababaNiubi/qv-lite/client"
	"io"
	"net/http"
	"testing"
	"time"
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
