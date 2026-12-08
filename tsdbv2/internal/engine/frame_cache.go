package engine

import (
	"container/list"
	"slices"
	"sync"
)

type frameKey struct {
	part  partRef
	frame int
}
type cacheEntry struct {
	key     frameKey
	payload []byte
}

// The query cache owns immutable, CRC-checked raw frames. Merge readers
// bypass it. Both payload and entry count are bounded for very small frames.
type frameCache struct {
	mu          sync.Mutex
	limit, used int
	byKey       map[frameKey]*list.Element
	order       list.List
}

func newFrameCache(limit int) *frameCache {
	if limit <= 0 {
		return nil
	}
	return &frameCache{limit: limit, byKey: make(map[frameKey]*list.Element)}
}

func (c *frameCache) get(ref partRef, frame int) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem := c.byKey[frameKey{ref, frame}]
	if elem == nil {
		return nil, false
	}
	c.order.MoveToFront(elem)
	return elem.Value.(cacheEntry).payload, true
}

func (c *frameCache) add(ref partRef, frame int, raw []byte) {
	if len(raw) > c.limit {
		return
	}
	key := frameKey{ref, frame}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byKey[key] != nil {
		return
	}
	for c.used+len(raw) > c.limit || c.order.Len() >= 4096 {
		oldest := c.order.Back()
		entry := oldest.Value.(cacheEntry)
		delete(c.byKey, entry.key)
		c.used -= len(entry.payload)
		c.order.Remove(oldest)
	}
	entry := cacheEntry{key, slices.Clone(raw)}
	c.byKey[key] = c.order.PushFront(entry)
	c.used += len(raw)
}
