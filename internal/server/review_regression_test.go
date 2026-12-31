package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func reviewAppend(t *testing.T, c *client.Client, ctx context.Context, name string) *client.Writer {
	t.Helper()
	w, e := c.NewWriter(client.Table{DB: "main", Name: name, Kind: "float"}, client.WriterOptions{BatchRows: 1, FlushInterval: time.Millisecond})
	if e != nil {
		t.Fatal(e)
	}
	if e = w.Append(ctx, []client.Point{client.Float("x", 1, 7)}); e != nil {
		t.Fatal(e)
	}
	return w
}
func TestReviewRevokeDuringQuota(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "review", "main", "a", "insert")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	guard, ok := f.s.gov.acquireBatch("guard", "main", "a")
	if !ok {
		t.Fatal("no guard")
	}
	defer guard.release()
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	buf := make([]byte, 1<<20)
	for !bytes.Contains(buf[:runtime.Stack(buf, true)], []byte("(*governor).waitBatchQuota(")) {
		if ctx.Err() != nil {
			t.Fatal("no waiter")
		}
		time.Sleep(time.Millisecond)
	}
	f.manage("DELETE grants", response{"username": "review", "db": "main", "table": "a", "action": "insert"}, 200)
	guard.release()
	e := w.Close(ctx)
	db, _ := f.s.store.Database("main")
	_, present, err := db.QueryLatestFloat("a", "x")
	var reject *client.Error
	if !errors.As(e, &reject) || (reject.Status != 401 && reject.Status != 403) || present || (err != nil && !errors.Is(err, tsdb.ErrTagNotFound)) || w.Confirmed() != 0 {
		t.Errorf("close=%v confirmed=%d present=%v dbErr=%v", e, w.Confirmed(), present, err)
	}
}
func reviewFrame(r *http.Request) (uint64, string) {
	h := make([]byte, wire.StreamHeaderLen)
	if _, e := io.ReadFull(r.Body, h); e != nil {
		return 0, ""
	}
	_, seq, n, e := wire.ReadStreamHeader(h)
	if e != nil {
		return 0, ""
	}
	b := make([]byte, n)
	if _, e := io.ReadFull(r.Body, b); e != nil {
		return 0, ""
	}
	v, e := wire.Parse(b)
	if e != nil {
		return 0, ""
	}
	return seq, v.Table
}
func reviewMock(t *testing.T, fn func(http.ResponseWriter, *http.Request)) *client.Client {
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", wire.StreamMedia)
		w.Header().Set("X-Request-ID", "req")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		fn(w, r)
	}))
	c, e := client.Open(context.Background(), o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	return c
}
func TestReviewImpossibleAck(t *testing.T) {
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		seq, name := reviewFrame(r)
		if seq != 1 || name != "a" {
			return
		}
		w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, seq+10, nil))
		w.(http.Flusher).Flush()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	err := w.Close(ctx)
	if !errors.Is(err, client.ErrUnknown) || w.Confirmed() != 0 {
		t.Errorf("sent 1 frame, ack=11; close=%v confirmed=%d", err, w.Confirmed())
	}
}
func TestReviewCrossTable(t *testing.T) {
	ready := make(chan struct{}, 2)
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		seq, name := reviewFrame(r)
		if seq == 0 {
			return
		}
		if name == "a" {
			ready <- struct{}{}
			next, table := reviewFrame(r)
			if next != seq+1 || table != "b" {
				return
			}
			w.Write(wire.AppendStreamFrame(nil, wire.StreamError, seq, problemJSON(403, "ACCESS_DENIED", "grant", "req")))
		} else if name == "b" {
			w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, seq, nil))
		}
		w.(http.Flusher).Flush()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := reviewAppend(t, c, ctx, "a")
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("no first batch")
	}
	b := reviewAppend(t, c, ctx, "b")
	ea, eb := a.Close(ctx), b.Close(ctx)
	var rejected *client.Error
	if !errors.As(ea, &rejected) || rejected.Status != 403 || eb != nil || b.Confirmed() != 1 {
		t.Errorf("rejected only a; a=%v b=%v b.Confirmed=%d", ea, eb, b.Confirmed())
	}
}

func TestReviewLiveStreamExpiration(t *testing.T) {
	f := fixtureFor(t)
	f.person("review")
	f.manage("POST grants", response{"username": "review", "db": "main", "table": "a", "action": "insert"}, 200)
	o := sdkOptions(t, f.s.Handler(false))
	o.Token = ""
	o.Username = "review"
	o.Password = pass
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	w := reviewAppend(t, c, ctx, "a")
	if e := w.Flush(ctx); e != nil {
		t.Fatal(e)
	}
	f.s.mu.Lock()
	for id, s := range f.s.sessions {
		if s.user == "review" {
			s.issued -= 901
			f.s.sessions[id] = s
		}
	}
	f.s.mu.Unlock()
	if e := w.Append(ctx, []client.Point{client.Float("x", 2, 8)}); e != nil {
		t.Fatal(e)
	}
	ew := w.Close(ctx)
	ep := c.Write(ctx, client.Table{DB: "main", Name: "a", Kind: "float"}, []client.Point{client.Float("x", 3, 9)})
	if ew != nil || w.Confirmed() != 2 || ep != nil {
		t.Errorf("password session expired, writer close=%v confirmed=%d, same client synchronous Write=%v", ew, w.Confirmed(), ep)
	}
}

func TestReviewProtocolSwitch(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "review", "main", "a", "both")
	var opens atomic.Int32
	started, allow := make(chan struct{}, 4), make(chan struct{})
	api := f.s.Handler(false)
	o := sdkOptions(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/stream" && opens.Add(1) == 1 {
			w.WriteHeader(429)
			return
		}
		if r.URL.Path == "/api/v2/batches" {
			started <- struct{}{}
			select {
			case <-allow:
			case <-r.Context().Done():
				return
			}
		}
		api.ServeHTTP(w, r)
	}))
	o.Token = tok
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	w := reviewAppend(t, c, ctx, "a")
	select {
	case <-started:
	case <-ctx.Done():
		close(allow)
		t.Fatal("no POST")
	}
	time.Sleep(1150 * time.Millisecond)
	if e := w.Append(ctx, []client.Point{client.Float("x", 1, 9)}); e != nil {
		close(allow)
		t.Fatal(e)
	}
	db, _ := f.s.store.Database("main")
	var overtook bool
	end := time.Now().Add(600 * time.Millisecond)
	for time.Now().Before(end) {
		if r, ok, _ := db.QueryLatestFloat("a", "x"); ok && r.V == 9 {
			overtook = true
			break
		}
		time.Sleep(3 * time.Millisecond)
	}
	close(allow)
	e = w.Close(ctx)
	r, present, err := db.QueryLatestFloat("a", "x")
	if e != nil || !present || err != nil || r.V != 9 || overtook {
		t.Errorf("later write overtook=%v; err=%v confirmed=%d latest=%v (want 9), dbErr=%v", overtook, e, w.Confirmed(), r.V, err)
	}
}
func TestReviewCount(t *testing.T) {
	for _, kind := range []string{"bool", "string", "int"} {
		t.Run(kind, func(t *testing.T) {
			f := fixtureFor(t)
			f.req(true, f.admin, "POST tables", response{"db": "main", "table": "agg", "kind": kind}, 200)
			c := openSDK(t, f, machineToken(f, "review", "main", "agg", "both"))
			tab := client.Table{DB: "main", Name: "agg", Kind: kind}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			pts := []client.Point{client.Bool("x", 1, false), client.Bool("x", 2, true)}
			if kind == "string" {
				pts = []client.Point{client.String("x", 1, "abc"), client.String("x", 2, "yz")}
			}
			if kind == "int" {
				pts = []client.Point{client.Int("x", 1, 2), client.Int("x", 2, 3)}
			}
			if e := c.Write(ctx, tab, pts); e != nil {
				t.Fatal(e)
			}
			r, e := c.Windows(ctx, tab, []string{"x"}, 0, 5, time.Second, "count", 10)
			t.Logf("count=%+v err=%v", r, e)
			if e != nil || len(r) != 1 || len(r[0].Points) != 1 || r[0].Points[0].Count != 2 || r[0].Points[0].Bits != 2 {
				t.Fail()
			}
		})
	}
}

func TestReviewSyncFault(t *testing.T) {
	for _, mode := range []string{"post", "stream"} {
		t.Run(mode, func(t *testing.T) {
			f := fixtureFor(t)
			token := machineToken(f, "review", "main", "a", "insert")
			db, e := f.s.store.Database("main")
			if e != nil {
				t.Fatal(e)
			}
			// Same controlled confirmation queue as testReceiptFailure in transport_test.go.
			g := &f.s.commits
			key := tableSync{db, "a", &g.publishNS}
			head := &syncRound{done: make(chan struct{})}
			g.mu.Lock()
			g.active = map[syncSource]*syncRound{key: head}
			g.mu.Unlock()
			c := openSDK(t, f, token)
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			tab := client.Table{DB: "main", Name: "a", Kind: "float"}
			pts := []client.Point{client.Float("x", 1, 7)}
			res := make(chan error, 1)
			go func() {
				if mode == "post" {
					res <- c.Write(ctx, tab, pts)
					return
				}
				w, e := c.NewWriter(tab, client.WriterOptions{BatchRows: 1})
				if e == nil {
					e = w.Append(ctx, pts)
				}
				if e == nil {
					e = w.Close(ctx)
				}
				res <- e
			}()
			for {
				g.mu.Lock()
				next := head.next
				if next != nil {
					delete(g.active, key)
					next.err = syscall.EIO
					hooks := next.hooks
					close(next.done)
					g.mu.Unlock()
					for _, cb := range hooks {
						cb(next.err)
					}
					break
				}
				g.mu.Unlock()
				select {
				case <-ctx.Done():
					t.Fatal("no sync pending")
				case err := <-res:
					t.Fatalf("completed before durable confirmation: %v", err)
				case <-time.After(time.Millisecond):
				}
			}
			err := <-res
			t.Logf("err=%v unknown=%v recoveryRequired=%v", err, errors.Is(err, client.ErrUnknown), f.s.recoveryRequired("main"))
			if !errors.Is(err, client.ErrUnknown) || !f.s.recoveryRequired("main") {
				t.Fail()
			}
		})
	}
}
