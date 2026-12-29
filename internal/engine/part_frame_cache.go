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

// 同一 Store 启用总预算时只用 pool.mu 保护两级 LRU。
// 帧索引仍属于各自的表，跨库同号 Part 不共享键。
type framePool struct {
	mu          sync.Mutex
	limit, used int
	order       list.List
}
type cacheEntry struct {
	owner   *frameCache
	global  *list.Element
	key     frameKey
	payload []byte
}

// frameCache 缓存已完成解压且通过 CRC32C 校验的不可变原始帧（LRU）。
// 同时限制总字节数（默认 4 MiB）和条目数上限（4096，防止海量极小帧撑爆链表元数据）；合并游标绕过此缓存。
type frameCache struct {
	pool        *framePool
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
	mu := c.lockForCache()
	mu.Lock()
	defer mu.Unlock()
	elem := c.byKey[frameKey{ref, frame}]
	if elem == nil {
		return nil, false
	}
	c.order.MoveToFront(elem)
	entry := elem.Value.(*cacheEntry)
	if c.pool != nil {
		c.pool.order.MoveToFront(entry.global)
	}
	return entry.payload, true
}

func (c *frameCache) add(ref partRef, frame int, raw []byte) {
	if len(raw) > c.limit || (c.pool != nil && len(raw) > c.pool.limit) {
		return
	}
	key := frameKey{ref, frame}
	mu := c.lockForCache()
	mu.Lock()
	defer mu.Unlock()
	if c.byKey[key] != nil {
		return
	}
	for len(raw) > c.limit-c.used || c.order.Len() >= 4096 {
		c.order.Back().Value.(*cacheEntry).remove()
	}
	entry := &cacheEntry{owner: c, key: key}
	if p := c.pool; p != nil {
		for len(raw) > p.limit-p.used {
			p.order.Back().Value.(*cacheEntry).remove()
		}
		entry.global = p.order.PushFront(entry)
		p.used += len(raw)
	}
	entry.payload = slices.Clone(raw)
	c.byKey[key] = c.order.PushFront(entry)
	c.used += len(raw)
}

func (c *frameCache) lockForCache() *sync.Mutex {
	if c.pool != nil {
		return &c.pool.mu
	}
	return &c.mu
}
func (e *cacheEntry) remove() {
	c := e.owner
	c.order.Remove(c.byKey[e.key])
	delete(c.byKey, e.key)
	c.used -= len(e.payload)
	if p := c.pool; p != nil {
		p.order.Remove(e.global)
		p.used -= len(e.payload)
	}
}
func (c *frameCache) clear() {
	mu := c.lockForCache()
	mu.Lock()
	defer mu.Unlock()
	for c.order.Len() > 0 {
		c.order.Back().Value.(*cacheEntry).remove()
	}
}
func (c *frameCache) size() int {
	mu := c.lockForCache()
	mu.Lock()
	defer mu.Unlock()
	return c.used
}
