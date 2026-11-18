package tsdb

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/variant"
)

// T-QUERY-09：查询可见性屏障只把点推到 WAL，不触发段编码。
//
// 历史行为：每次 Query/QueryLatest 都 batcher.Flush()，而 worker 在提交后只要
// WAL 需要轮转就顺手 maybeFlush() —— 轮询型客户端会把写管线拖成"每次查询刷一段"。
func TestQueryVisibilityBarrierSkipsSegmentFlush(t *testing.T) {
	dir := tempDir(t)
	cfg := contractConfig(dir, 64) // 极小 WAL：几个点就会触发轮转
	cfg.AsyncFlush = false
	cfg.IngestConfig.FlushIntervalMs = 60_000 // 测试期间不靠定时器
	cfg.IngestConfig.MaxBatchSize = 1 << 20   // 不靠点数阈值

	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	base := contractBaseTime()
	for i := 0; i < 30; i++ {
		if ok, err := db.Write("", contractTagName, base+int64(i)*contractStepNS, variant.New(float64(i))); err != nil || !ok {
			t.Fatalf("write %d: ok=%v err=%v", i, ok, err)
		}
		if _, err := db.QueryLatest("", contractTagName); err != nil {
			t.Fatalf("query latest %d: %v", i, err)
		}
	}

	table, ok := db.ssTables.Load(DefaultTableName)
	if !ok {
		t.Fatal("default table missing")
	}
	segments, err := filepath.Glob(filepath.Join(dir, DefaultTableName, "data", "*.tsb"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 0 {
		t.Fatalf("visibility-only queries produced %d segment(s), want 0", len(segments))
	}
	if !table.walFile.NeedFlush() {
		t.Fatal("expected WAL to need a flush; test setup did not rotate")
	}

	// 反证：非可见性屏障（普通 Flush）应当触发段编码。
	if ok, err := db.Write("", contractTagName, base+int64(100)*contractStepNS, variant.New(1.0)); err != nil || !ok {
		t.Fatalf("write: ok=%v err=%v", ok, err)
	}
	if err := table.batcher.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	segments, err = filepath.Glob(filepath.Join(dir, DefaultTableName, "data", "*.tsb"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) == 0 {
		t.Fatal("explicit Flush did not produce a segment")
	}
}
