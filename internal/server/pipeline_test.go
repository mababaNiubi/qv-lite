package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
)

// Hold the first final response while later requests complete. A missing
// receipt must leave the prefix at zero even if later batches are durable.
func TestPipelinePrefix(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(map[bool]string{false: "durable", true: "lost"}[lost], func(t *testing.T) {
			release := make(chan struct{})
			full := make(chan struct{})
			var calls atomic.Int32
			opts := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v2/stream" {
					w.WriteHeader(404)
					return
				}
				if r.ProtoMajor != 2 || r.Header.Get("X-QV-Pipeline") != "1" {
					t.Error("missing negotiation")
				}
				i := calls.Add(1)
				w.Header().Set("X-Request-ID", "test")
				w.Header().Set("X-QV-Accepted", "1")
				w.WriteHeader(http.StatusProcessing)
				w.Header().Del("X-QV-Accepted")
				if i == 1 {
					<-release
					if lost {
						panic(http.ErrAbortHandler)
					}
				}
				_, _ = w.Write([]byte(`{"written":1,"outcome":"durable","request_id":"test"}`))
				if i == 4 {
					close(full)
				}
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, e := client.Open(ctx, opts)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			w, e := c.NewWriter(client.Table{DB: "main", Name: "a", Kind: "float"}, client.WriterOptions{BatchRows: 1})
			if e != nil {
				t.Fatal(e)
			}
			for i := range 5 {
				if e = w.Append(ctx, []client.Point{client.Float("x", 0, float64(i))}); e != nil {
					close(release)
					t.Fatal(e)
				}
			}
			select {
			case <-full:
			case <-ctx.Done():
				close(release)
				t.Fatal("no overlap")
			}
			if w.Confirmed() != 0 || calls.Load() != 4 {
				t.Error("unconfirmed prefix", w.Confirmed(), calls.Load())
			}
			close(release)
			e = w.Flush(ctx)
			if lost {
				if !errors.Is(e, client.ErrUnknown) || w.Confirmed() != 0 || calls.Load() != 4 {
					t.Fatal(e, w.Confirmed(), calls.Load())
				}
				if !errors.Is(w.Close(ctx), client.ErrUnknown) {
					t.Fatal("lost error")
				}
			} else if e != nil || w.Close(ctx) != nil || w.Confirmed() != 5 {
				t.Fatal(e, w.Confirmed())
			}
		})
	}
}

func TestPipelineCommitOrder(t *testing.T) {
	f := fixtureFor(t)
	base := f.s.Handler(false)
	opts := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/stream" {
			w.WriteHeader(404)
			return
		}
		base.ServeHTTP(w, r)
	}))
	opts.Token = f.person("source")
	f.manage("POST grants", response{"username": "source", "db": "main", "table": "a", "action": "both"}, 200)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, e := client.Open(ctx, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	table := client.Table{DB: "main", Name: "a", Kind: "float"}
	w, e := c.NewWriter(table, client.WriterOptions{BatchRows: 1})
	if e != nil {
		t.Fatal(e)
	}
	db, e := f.s.store.Database("main")
	if e != nil {
		t.Fatal(e)
	}
	g := &f.s.commits
	key := tableSync{db, "a", &g.publishNS}
	head := &syncRound{done: make(chan struct{})}
	g.mu.Lock()
	g.active = map[syncSource]*syncRound{key: head}
	g.mu.Unlock()
	for i := range 4 {
		if err := w.Append(ctx, []client.Point{client.Float("x", 7, float64(i))}); err != nil {
			t.Error(err)
			break
		}
	}
	until := time.Now().Add(3 * time.Second)
	for g.requests.Load() < 4 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if g.requests.Load() != 4 || w.Confirmed() != 0 {
		t.Error("unexpected progress", g.requests.Load(), w.Confirmed())
	}
	g.drain(key, head)
	if e = w.Close(ctx); e != nil || w.Confirmed() != 4 {
		t.Fatal(e, w.Confirmed())
	}
	got, e := c.Latest(ctx, table, []string{"x", "missing", "x"})
	if e != nil || len(got) != 3 || string(got[0].Value) != "3" || string(got[2].Value) != "3" || got[1].Status != "not_found" {
		t.Fatal(got, e)
	}
}

func TestPipelineFallsBack(t *testing.T) {
	for _, quota := range []bool{true, false} {
		f := fixtureFor(t)
		if quota {
			if err := f.s.Configure(Limits{User: Quota{Writes: 1}}); err != nil {
				t.Fatal(err)
			}
		} else {
			for range cap(f.s.pipelineCredits) {
				f.s.pipelineCredits <- struct{}{}
			}
		}
		token := f.person("writer")
		f.manage("POST grants", response{"username": "writer", "db": "main", "table": "a", "action": "both"}, 200)
		b, e := wire.Encode(nil, wire.Batch{DB: "main", Table: "a", Kind: "float", Rows: []wire.Row{{Tag: "x", Bits: 0x7ff8000000000007}}})
		if e != nil {
			t.Fatal(e)
		}
		h := f.s.Handler(false)
		r := httptest.NewRequest("POST", "/api/v2/batches", bytes.NewReader(b))
		r.ProtoMajor = 2
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", wire.Media)
		r.Header.Set("X-QV-Pipeline", "1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		// ResponseRecorder captures the first status, including interim ones.
		if w.Code != 200 || f.s.obs.confirmed.Load() != 1 {
			t.Fatal(w.Code, w.Body)
		}
		opts := sdkOptions(t, h)
		opts.Token = token
		ctx := context.Background()
		c, e := client.Open(ctx, opts)
		if e != nil {
			t.Fatal(e)
		}
		got, e := c.Latest(ctx, client.Table{DB: "main", Name: "a", Kind: "float"}, []string{"x"})
		c.Close()
		if e != nil || len(got) != 1 || string(got[0].Value) != `{"float_bits":"0x7ff8000000000007"}` {
			t.Fatal(e, got)
		}
	}
}
