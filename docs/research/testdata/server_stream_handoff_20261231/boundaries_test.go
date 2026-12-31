package server

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

// The credential was valid before waiting for a processing slot. Revoke it
// only after table resolution, independently of waitBatchQuota.
func TestReviewRevokeAtSlot(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "waiting", "main", "a", "insert")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	f.s.dataSlots = slots
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	c := openSDK(t, f, tok)
	w := reviewAppend(t, c, ctx, "a")
	for {
		f.s.metaMu.RLock()
		_, resolved := f.s.meta[metaKey{"main", "a"}]
		f.s.metaMu.RUnlock()
		if resolved && len(f.s.gov.usage()) != 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("did not reach post-resolution wait")
		}
		time.Sleep(time.Millisecond)
	}
	f.manage("DELETE grants", response{"username": "waiting", "db": "main", "table": "a", "action": "insert"}, 200)
	<-slots
	err := w.Close(ctx)
	db, e := f.s.store.Database("main")
	if e != nil {
		t.Fatal(e)
	}
	_, present, e := db.QueryLatestFloat("a", "x")
	var remote *client.Error
	if !errors.As(err, &remote) || (remote.Status != 401 && remote.Status != 403) || (e != nil && !errors.Is(e, tsdb.ErrTagNotFound)) || present || w.Confirmed() != 0 || len(f.s.gov.usage()) != 0 {
		t.Fatalf("err=%v present=%v confirmed=%d dbErr=%v quotas=%v", err, present, w.Confirmed(), e, f.s.gov.usage())
	}
}

func TestReviewBadRejectionID(t *testing.T) {
	var frames atomic.Int32
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		seq, table := reviewFrame(r)
		if seq == 0 || table != "a" {
			return
		}
		if frames.Add(1) == 1 {
			w.Write(wire.AppendStreamFrame(nil, wire.StreamError, seq, problemJSON(429, "QUOTA", "batch_quota", "different-request")))
		} else {
			w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, seq, nil))
		}
		w.(http.Flusher).Flush()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	err := w.Close(ctx)
	if !errors.Is(err, client.ErrUnknown) || w.Confirmed() != 0 || frames.Load() != 1 {
		t.Fatalf("mismatched error ID: frames=%d confirmed=%d err=%v", frames.Load(), w.Confirmed(), err)
	}
}

// The server withholds durable progress until both data frames arrive.
// A fix that serializes the common path cannot complete this test.
func TestReviewPipelineControl(t *testing.T) {
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		for i := uint64(1); i <= 2; i++ {
			seq, table := reviewFrame(r)
			if seq != i || table != "a" {
				return
			}
			if i == 1 {
				w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, 0, nil))
				w.(http.Flusher).Flush()
			}
		}
		w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, 2, nil))
		w.(http.Flusher).Flush()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	if e := w.Append(ctx, []client.Point{client.Float("x", 2, 8)}); e != nil {
		t.Fatal(e)
	}
	if e := w.Close(ctx); e != nil || w.Confirmed() != 2 {
		t.Fatalf("pipelining: err=%v confirmed=%d", e, w.Confirmed())
	}
}

func TestReviewEmptyWriters(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "empty", "main", "a", "insert")
	api := f.s.Handler(false)
	var streams, posts atomic.Int32
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/stream":
			streams.Add(1)
		case "/api/v2/batches":
			posts.Add(1)
		}
		api.ServeHTTP(w, r)
	}))
	o.Token = tok
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	open := func() *client.Client {
		c, e := client.Open(ctx, o)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(c.Close)
		return c
	}
	tab := client.Table{DB: "main", Name: "a", Kind: "float"}
	// All clients stay open. No rows are ever submitted by this group.
	for range cap(f.s.streamSlots) {
		w, e := open().NewWriter(tab, client.WriterOptions{})
		if e != nil {
			t.Fatal(e)
		}
		if e = w.Close(ctx); e != nil {
			t.Fatal(e)
		}
	}
	emptyOpens, held := streams.Load(), len(f.s.streamSlots)
	w := reviewAppend(t, open(), ctx, "a")
	if err := w.Close(ctx); err != nil || w.Confirmed() != 1 {
		t.Fatalf("real writer: %v confirmed=%d", err, w.Confirmed())
	}
	t.Logf("empty streams=%d held=%d/%d real writer streams=%d fallback POSTs=%d", emptyOpens, held, cap(f.s.streamSlots), streams.Load()-emptyOpens, posts.Load())
	if held != 0 || emptyOpens != 0 || streams.Load()-emptyOpens != 1 || posts.Load() != 0 {
		t.Fail()
	}
}
