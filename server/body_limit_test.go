package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// T-SRV-02：所有端点都必须受 MaxBodyBytes 约束（不只是流式的 line/batch）。
func TestAllEndpointsEnforceBodyLimit(t *testing.T) {
	srv := testServer(t, &Config{MaxBodyBytes: 256})
	h := srv.Handler()

	oversized := bytes.Repeat([]byte("a"), 4096)
	for _, path := range []string{"/api/v1/write", "/api/v1/query", "/api/v1/tables"} {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(oversized))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK {
			t.Fatalf("%s accepted a 4KiB body with MaxBodyBytes=256", path)
		}
		if rec.Code != http.StatusBadRequest && rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s returned %d, want 400/413", path, rec.Code)
		}
	}
}

// 未超限的正常请求不受影响。
func TestBodyLimitAllowsNormalRequest(t *testing.T) {
	srv := testServer(t, &Config{MaxBodyBytes: 4096})
	h := srv.Handler()

	body, err := json.Marshal(writeRequest{Table: "default", Tag: "t1", Timestamp: 1, Value: json.RawMessage("1.5")})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("normal write returned %d: %s", rec.Code, rec.Body.String())
	}
}
