package engine

import (
	"bytes"
	"testing"
)

func TestFrameCacheLimitsAndOwnership(t *testing.T) {
	if newFrameCache(-1) != nil {
		t.Fatal("negative budget should disable cache")
	}
	ref := partRef{Partition: 1, ID: 2}
	cache := newFrameCache(8)
	src := []byte{1, 2, 3, 4}
	cache.add(ref, 1, src)
	src[0] = 9
	cache.add(ref, 2, src)
	got, ok := cache.get(ref, 1)
	if !ok || !bytes.Equal(got, []byte{1, 2, 3, 4}) {
		t.Fatal("cache retained query scratch", got)
	}
	cache.add(ref, 3, src)
	if _, ok := cache.get(ref, 2); ok {
		t.Fatal("least recently read frame survived eviction")
	}
	cache.add(ref, 4, make([]byte, 9))
	if _, ok := cache.get(ref, 4); ok || cache.used > 8 {
		t.Fatal("cache exceeded its byte limit")
	}
	cache = newFrameCache(1 << 20)
	for i := range 4100 {
		cache.add(ref, i, []byte{1})
	}
	if len(cache.byKey) != 4096 {
		t.Fatalf("unbounded cache metadata: %d entries", len(cache.byKey))
	}
}

func TestQueryCacheIsLocalToDatabase(t *testing.T) {
	for i, budget := range []int{0, 0, -1} {
		db, err := openTestTable(t.TempDir(), Options{FrameCacheBytes: budget})
		if err != nil {
			t.Fatal(err)
		}
		value := float64(i + 1)
		if err := db.Write("sensor", 1, value); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		result, err := db.Query("sensor", 1, 1)
		if err != nil || len(result) != 1 || result[0].V != value {
			t.Fatalf("query returned %v: %v", result, err)
		}
		cache := db.parts.cache
		if budget < 0 && cache != nil || budget == 0 && (cache == nil || cache.used == 0) {
			t.Fatal("query ignored cache configuration")
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
