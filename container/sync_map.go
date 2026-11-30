package container

import (
	"sync"
)

type SyncMap[K any, T any] struct {
	sync.Map
}

func (c *SyncMap[K, T]) Load(key K) (T, bool) {
	value, b := c.Map.Load(key)
	var into T
	if !b {
		return into, b
	}
	return value.(T), b
}

func (c *SyncMap[K, T]) Store(key K, value T) {
	c.Map.Store(key, value)
}

func (c *SyncMap[K, T]) Range(f func(k K, v T) bool) {
	c.Map.Range(func(key, value any) bool {
		return f(key.(K), value.(T))
	})
}
