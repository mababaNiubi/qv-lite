package client

// Overlay-only transport that invokes the server Handler directly in memory.

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
)

type archLocalTransport struct{ h http.Handler }

func (l archLocalTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	req := r.Clone(r.Context())
	req.Body = io.NopCloser(bytes.NewReader(b))
	w := httptest.NewRecorder()
	l.h.ServeHTTP(w, req)
	resp := w.Result()
	resp.Header = resp.Header.Clone()
	return resp, nil
}

func (c *Client) UseLocalHandler(h http.Handler) {
	c.http.Transport = archLocalTransport{h: h}
}
