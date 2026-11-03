package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestLineWriteUsesRegisteredClock(t *testing.T) {
	t.Cleanup(func() { tsdb.RegisterClock(nil) })
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	tsdb.RegisterClock(tsdb.ClockFunc(func() time.Time { return fixed }))
	s := testServer(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write/line", strings.NewReader("default,tag=cpu value=42i\n"))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("line write: %d %s", rec.Code, rec.Body.String())
	}
	point, err := s.DB().QueryLatest("", "cpu")
	if err != nil || point == nil {
		t.Fatalf("query latest: %v, %v", point, err)
	}
	if point.Tms != fixed.UnixNano() {
		t.Fatalf("timestamp = %d, want registered time %d", point.Tms, fixed.UnixNano())
	}
}
