// Only linked by the diagnostic overlay. The same SDK still encodes and validates responses.
package client

import (
	"net/http"
	"net/http/httptest"
)

type localTransport struct{ h http.Handler }

func (l localTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	w := httptest.NewRecorder()
	l.h.ServeHTTP(w, r)
	return w.Result(), nil
}
func (c *Client) UseDiagnosticHandler(h http.Handler) { c.http.Transport = localTransport{h} }
