package server

import (
	"context"
	"errors"
	"github.com/mababaNiubi/qv-lite/client"
	"github.com/mababaNiubi/qv-lite/internal/wire"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuditQuotaOrder(t *testing.T) {
	f := fixtureFor(t)
	tok := machineToken(f, "audit", "main", "a", "both")
	if err := f.s.Configure(Limits{Table: Quota{Writes: 1}}); err != nil {
		t.Fatal(err)
	}
	hold, ok := f.s.gov.acquireBatch("guard", "main", "a")
	if !ok {
		t.Fatal("guard")
	}
	defer hold.release()
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	if e := w.Append(ctx, []client.Point{client.Float("x", 1, 9)}); e != nil {
		t.Fatal(e)
	}
	for f.s.obs.streamRejected.Load() == 0 {
		if ctx.Err() != nil {
			t.Fatal("no quota timeout")
		}
		time.Sleep(time.Millisecond)
	}
	hold.release()
	e := w.Close(ctx)
	db, err := f.s.store.Database("main")
	if err != nil {
		t.Fatal(err)
	}
	p, present, err := db.QueryLatestFloat("a", "x")
	t.Logf("quota rejections=%d err=%v confirmed=%d present=%v latest=%v dbErr=%v", f.s.obs.streamRejected.Load(), e, w.Confirmed(), present, p.V, err)
	if err != nil || !present || e != nil || w.Confirmed() != 2 || p.V != 9 {
		t.Fail()
	}
}

func TestAuditRejectIdle(t *testing.T) {
	t.Parallel()
	f := fixtureFor(t)
	tok := machineToken(f, "audit", "main", "a", "both")
	c := openSDK(t, f, tok)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	start := time.Now()
	w := reviewAppend(t, c, ctx, "b")
	err := w.Close(ctx)
	var remote *client.Error
	if !errors.As(err, &remote) || remote.Status != 403 {
		t.Fatal(err)
	}
	t.Logf("reject latency=%v held=%d", time.Since(start), len(f.s.streamSlots))
	for time.Since(start) < 36*time.Second && len(f.s.streamSlots) != 0 {
		time.Sleep(100 * time.Millisecond)
	}
	if len(f.s.streamSlots) != 0 {
		t.Errorf("idle after refusal: slots=%d elapsed=%v", len(f.s.streamSlots), time.Since(start))
	}
}

func TestAuditRegressingError(t *testing.T) {
	var frames atomic.Int32
	c := reviewMock(t, func(w http.ResponseWriter, r *http.Request) {
		seq, tab := reviewFrame(r)
		if tab != "a" {
			return
		}
		if frames.Add(1) == 1 {
			next, name := reviewFrame(r)
			if name != "a" || next != seq+1 {
				return
			}
			frames.Add(1)
			w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, seq, nil))
			w.Write(wire.AppendStreamFrame(nil, wire.StreamError, seq, problemJSON(429, "QUOTA", "batch_quota", "req")))
		} else {
			w.Write(wire.AppendStreamFrame(nil, wire.StreamAck, seq, nil))
		}
		w.(http.Flusher).Flush()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	w := reviewAppend(t, c, ctx, "a")
	if e := w.Append(ctx, []client.Point{client.Float("x", 2, 8)}); e != nil {
		t.Fatal(e)
	}
	e := w.Close(ctx)
	t.Logf("after ACK 1 then contradictory Error 1: frames=%d confirmed=%d err=%v", frames.Load(), w.Confirmed(), e)
	if !errors.Is(e, client.ErrUnknown) || w.Confirmed() != 1 || frames.Load() != 2 {
		t.Fail()
	}
}
