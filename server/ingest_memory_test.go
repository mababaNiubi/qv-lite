package server

import (
	"fmt"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

// newBufferTestIngestor 构造一个只记录入库调用的 StreamIngestor，size 调到
// 不会中途触发 flush，便于观察 pending 结构。
func newBufferTestIngestor(t *testing.T, size int) (*StreamIngestor, *[]string, *[]int) {
	t.Helper()
	tables := make([]string, 0, 8)
	counts := make([]int, 0, 8)
	g := &StreamIngestor{
		ingest: func(table string, points []tsdb.TagPoint) (int, error) {
			tables = append(tables, table)
			counts = append(counts, len(points))
			return len(points), nil
		},
		size:    size,
		pending: make(map[string][]tsdb.TagPoint, 4),
	}
	return g, &tables, &counts
}

// T-SRV-01：单请求里出现大量表时，不得为每张表保留大块缓冲。
// 历史实现 flush 时对每个出现过的表都 pointBatchPool.Get()（50k 容量 ≈ 2.8MB），
// 且条目永不删除，万表请求直接 OOM。
func TestStreamIngestorMultiTableBuffer(t *testing.T) {
	const tables = 1000
	g, seen, counts := newBufferTestIngestor(t, 1<<30)
	for i := 0; i < tables; i++ {
		if err := g.Add(fmt.Sprintf("t%04d", i), tsdb.TagPoint{Tag: "x", Timestamp: int64(i)}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	maxCap := 0
	for _, pts := range g.pending {
		if cap(pts) > maxCap {
			maxCap = cap(pts)
		}
	}
	if maxCap > initialTableCapHint {
		t.Fatalf("pending buffer cap = %d, want <= %d", maxCap, initialTableCapHint)
	}
	if _, err := g.Finish(); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if len(g.pending) != 0 {
		t.Fatalf("flush retained %d table buffers", len(g.pending))
	}
	if len(*seen) != tables {
		t.Fatalf("ingest calls = %d, want %d", len(*seen), tables)
	}
	total := 0
	for _, n := range *counts {
		total += n
	}
	if total != tables || g.written != tables {
		t.Fatalf("ingested %d points (written=%d), want %d", total, g.written, tables)
	}
}

// 首表使用 firstHint 预分配（单表流的常见形态），后续表必须从很小容量起步。
func TestStreamIngestorFirstTableHintOnly(t *testing.T) {
	g, _, _ := newBufferTestIngestor(t, 1<<30)
	g.firstHint = streamBatchSize

	if err := g.Add("a", tsdb.TagPoint{}); err != nil {
		t.Fatal(err)
	}
	if cap(g.pending["a"]) != streamBatchSize {
		t.Fatalf("first table cap = %d, want %d", cap(g.pending["a"]), streamBatchSize)
	}
	if _, err := g.Finish(); err != nil {
		t.Fatal(err)
	}
	// 下一批的首表仍然享受 hint（pending 已清空）。
	if err := g.Add("b", tsdb.TagPoint{}); err != nil {
		t.Fatal(err)
	}
	if cap(g.pending["b"]) != streamBatchSize {
		t.Fatalf("next batch first table cap = %d, want %d", cap(g.pending["b"]), streamBatchSize)
	}
	// 同一批里的第二张表必须小容量起步。
	if err := g.Add("c", tsdb.TagPoint{}); err != nil {
		t.Fatal(err)
	}
	if cap(g.pending["c"]) > initialTableCapHint {
		t.Fatalf("second table cap = %d, want <= %d", cap(g.pending["c"]), initialTableCapHint)
	}
}
