package server

import (
	"fmt"
	"strings"
	"testing"
)

// T-SRV-07：请求内驻留表必须有硬上限，且饱和后仍返回独立副本。
func TestStreamIngestorInternBudgetEntries(t *testing.T) {
	g := &StreamIngestor{}
	for i := 0; i < internMaxEntries+500; i++ {
		key := fmt.Sprintf("tag-%06d", i)
		if got := g.intern(key); got != key {
			t.Fatalf("intern(%q) = %q", key, got)
		}
	}
	if !g.internFull {
		t.Fatal("interning table did not saturate")
	}
	if len(g.internMap) > internMaxEntries {
		t.Fatalf("intern entries = %d, want <= %d", len(g.internMap), internMaxEntries)
	}
	if g.internBytesUsed > internMaxBytes {
		t.Fatalf("intern bytes = %d, want <= %d", g.internBytesUsed, internMaxBytes)
	}

	// 饱和之后：internBytes 仍必须返回独立副本，绝不能别名调用方读缓冲。
	src := []byte("unique-after-saturation")
	got := g.internBytes(src)
	if got != string(src) {
		t.Fatalf("internBytes returned %q", got)
	}
	for i := range src {
		src[i] = 'X'
	}
	if got != "unique-after-saturation" {
		t.Fatal("interned string aliased the caller's buffer")
	}
}

func TestStreamIngestorInternBudgetBytes(t *testing.T) {
	g := &StreamIngestor{}
	prefix := strings.Repeat("k", 1024)
	for i := 0; i < internMaxBytes/1024+50; i++ {
		key := fmt.Sprintf("%s-%06d", prefix, i)
		if got := g.intern(key); got != key {
			t.Fatalf("intern changed content at %d", i)
		}
	}
	if !g.internFull {
		t.Fatal("byte budget did not saturate")
	}
	if g.internBytesUsed > internMaxBytes {
		t.Fatalf("intern bytes = %d, want <= %d", g.internBytesUsed, internMaxBytes)
	}
}

// 去重语义在预算内保持不变：相同内容只保留一份。
func TestStreamIngestorInternDedup(t *testing.T) {
	g := &StreamIngestor{}
	a := g.intern("device-1")
	b := g.intern(strings.Clone("device-1"))
	if a != b {
		t.Fatalf("duplicate keys were not deduplicated: %q vs %q", a, b)
	}
	// 同一内容经 internBytes 复用既有副本。
	c := g.internBytes([]byte("device-1"))
	if c != a {
		t.Fatalf("internBytes did not reuse the interned copy: %q vs %q", c, a)
	}
}
