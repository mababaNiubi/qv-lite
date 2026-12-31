package server

import (
	"context"
	"errors"
	"github.com/mababaNiubi/qv-lite/client"
	"testing"
	"time"
)

// A settled rejection at seq 1 must not prevent sending a terminal
// authentication error at seq 2. Use the same genuine login and service.
func TestAuditRejectThenExpire(t *testing.T) {
	f := fixtureFor(t)
	f.person("audit")
	f.manage("POST grants", response{"username": "audit", "db": "main", "table": "a", "action": "both"}, 200)
	o := sdkOptions(t, f.s.Handler(false))
	o.Token = ""
	o.Username = "audit"
	o.Password = pass
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Second)
	defer cancel()
	c, e := client.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(c.Close)
	first := reviewAppend(t, c, ctx, "b")
	err := first.Close(ctx)
	var r *client.Error
	if !errors.As(err, &r) || r.Status != 403 {
		t.Fatal(err)
	}
	f.s.mu.Lock()
	for id, s := range f.s.sessions {
		if s.user == "audit" {
			s.issued -= 901
			f.s.sessions[id] = s
		}
	}
	f.s.mu.Unlock()
	next, stop := context.WithTimeout(ctx, 6*time.Second)
	defer stop()
	second := reviewAppend(t, c, next, "a")
	err = second.Close(next)
	t.Logf("allowed writer after previous rejection + password expiry: close=%v confirmed=%d", err, second.Confirmed())
	if err != nil || second.Confirmed() != 1 {
		t.Fail()
	}
}
