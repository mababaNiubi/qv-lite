package server

import (
	"sync"
	"time"
)

// Separate volatile access history from the durable management log. Neither
// request bodies nor credentials are retained, even on failed authentication.
type accessEvent struct {
	Time    int64  `json:"time"`
	Request string `json:"request_id"`
	Actor   string `json:"actor,omitempty"`
	Action  string `json:"action"`
	Status  int    `json:"status"`
}
type accessHistory struct {
	mu      sync.Mutex
	entries [512]accessEvent
	next, n int
}

func (h *accessHistory) add(id, actor, action string, status int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.entries[h.next] = accessEvent{time.Now().Unix(), id, actor, action, status}
	h.next = (h.next + 1) % len(h.entries)
	h.n = min(h.n+1, len(h.entries))
}
func (h *accessHistory) snapshot() []accessEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]accessEvent, h.n)
	for i := range out {
		out[i] = h.entries[(len(h.entries)+h.next-h.n+i)%len(h.entries)]
	}
	return out
}
