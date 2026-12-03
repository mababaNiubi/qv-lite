package tsdb

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/container"
	"github.com/mababaNiubi/variant"
)

func TestIngestSeriesAllocatesSecondaryBuffersLazily(t *testing.T) {
	series := &ingestSeries{primaryBufferID: -1}
	primary := series.bufferFor(3)
	if primary != &series.primaryBuffer || primary.series != series {
		t.Fatal("first ingest buffer was not kept inline")
	}
	if series.otherBuffers != nil {
		t.Fatal("one-shot series allocated buffers for unused queue slots")
	}
	if series.bufferFor(3) != primary {
		t.Fatal("primary buffer lookup was not stable")
	}

	seen := make(map[*rawTagBuffer]int, 11)
	for id := 0; id < 11; id++ {
		buffer := series.bufferFor(id)
		if previous, ok := seen[buffer]; ok {
			t.Fatalf("buffer ids %d and %d share storage", previous, id)
		}
		if buffer.series != series {
			t.Fatalf("buffer %d lost its series reference", id)
		}
		seen[buffer] = id
	}
	if len(series.otherBuffers) != 10 {
		t.Fatalf("secondary buffer count = %d, want 10", len(series.otherBuffers))
	}
	// A slot's address must survive the slot slice growing; frozen batches keep
	// these pointers while the series writes into newer buffer ids.
	first := series.bufferFor(0)
	for id := 4; id < 11; id++ {
		series.bufferFor(id)
	}
	if series.bufferFor(0) != first {
		t.Fatal("secondary buffer moved after the slot slice grew")
	}
}

func newBatcherTestDB(t *testing.T, ingest IngestConfig) (*DB, *ssTable) {
	t.Helper()
	db, err := Open(Config{
		Path:         tempDir(t),
		IngestConfig: ingest,
	}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTable(TableInfo{
		ColumnAttribute: ColumnAttribute{Name: "batcher", Type: ColumnTypeInt},
	}); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	table, ok := db.ssTables.Load("batcher")
	if !ok {
		_ = db.Close()
		t.Fatal("batcher table not found")
	}
	return db, table
}

func waitForTag(t *testing.T, table *ssTable, tag string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := table.tags.Meta.Load(tag); ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("tag %q was not resolved by background batcher", tag)
}

func TestTableBatcherDefersTagResolutionUntilVisibilityBarrier(t *testing.T) {
	db, table := newBatcherTestDB(t, IngestConfig{
		Shards:          8,
		MaxBatchSize:    1 << 20,
		FlushIntervalMs: 60_000,
		QueueSize:       2,
	})
	defer db.Close()

	base := time.Now().UnixNano()
	if ok, err := db.Write("batcher", "raw-tag", base, variant.NewInt(7)); err != nil || !ok {
		t.Fatalf("write: ok=%v err=%v", ok, err)
	}
	if _, ok := table.tags.Meta.Load("raw-tag"); ok {
		t.Fatal("tag was resolved on the caller write path")
	}

	points, err := db.QueryAll("batcher", "raw-tag", base-1, base+1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 1 {
		t.Fatalf("visibility barrier returned %d points, want 1", len(points))
	}
	if _, ok := table.tags.Meta.Load("raw-tag"); !ok {
		t.Fatal("tag was not resolved during background commit")
	}
}

func TestTableBatcherThresholdAndTimerTriggers(t *testing.T) {
	db, table := newBatcherTestDB(t, IngestConfig{
		Shards:          4,
		MaxBatchSize:    4,
		FlushIntervalMs: 20,
		QueueSize:       2,
	})
	defer db.Close()

	base := time.Now().UnixNano()
	points := make([]TagPoint, 4)
	for i := range points {
		points[i] = TagPoint{Tag: "threshold", Timestamp: base + int64(i), Value: variant.NewInt(i)}
	}
	if n, err := db.WriteBatch("batcher", points); err != nil || n != len(points) {
		t.Fatalf("threshold batch: n=%d err=%v", n, err)
	}
	waitForTag(t, table, "threshold")

	if ok, err := db.Write("batcher", "timer", base, variant.NewInt(1)); err != nil || !ok {
		t.Fatalf("timer write: ok=%v err=%v", ok, err)
	}
	waitForTag(t, table, "timer")
}

func TestTableBatcherClosePersistsActiveBatch(t *testing.T) {
	dir := tempDir(t)
	cfg := Config{
		Path: dir,
		IngestConfig: IngestConfig{
			Shards:          4,
			MaxBatchSize:    1 << 20,
			FlushIntervalMs: 60_000,
			QueueSize:       2,
		},
	}
	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTable(TableInfo{
		ColumnAttribute: ColumnAttribute{Name: "close", Type: ColumnTypeInt},
	}); err != nil {
		t.Fatal(err)
	}
	base := time.Now().UnixNano()
	for _, offset := range []int64{30, 10, 20} {
		if _, err := db.Write("close", "late", base+offset, variant.NewInt64(offset)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	points, err := reopened.QueryAll("close", "late", base, base+40, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 3 {
		t.Fatalf("after reopen got %d points, want 3", len(points))
	}
	for i, want := range []int64{10, 20, 30} {
		if points[i].Tms != base+want {
			t.Fatalf("point %d timestamp=%d want=%d", i, points[i].Tms, base+want)
		}
	}
}

func TestTableBatcherBackpressureWakesAllEligibleWriters(t *testing.T) {
	b := &tableBatcher{maxActive: 2}
	b.spaceCond = sync.NewCond(&b.waitMu)
	b.activePoints.Store(5)
	defer func() {
		b.closing.Store(true)
		b.closed.Store(true)
		b.notifyWaiters()
	}()

	const writers = 3
	results := make(chan error, writers)
	for range writers {
		go func() { results <- b.waitIfOverloaded(5) }()
	}

	deadline := time.Now().Add(2 * time.Second)
	for b.waiters.Load() != writers && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := b.waiters.Load(); got != writers {
		t.Fatalf("blocked writers=%d, want %d", got, writers)
	}

	b.activePoints.Add(-5)
	b.notifyWaiters()
	for remaining := writers; remaining > 0; remaining-- {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("backpressure wake timed out with %d writers remaining", remaining)
		}
	}
}

func TestTableBatcherTagCacheCollisionFallsBackToExactTag(t *testing.T) {
	db, table := newBatcherTestDB(t, IngestConfig{
		Shards:          1,
		MaxBatchSize:    4,
		FlushIntervalMs: 60_000,
		QueueSize:       2,
	})
	defer db.Close()

	seen := make(map[uint64]string)
	var first, second string
	for i := 0; i < 100_000 && second == ""; i++ {
		tag := fmt.Sprintf("collision-%d", i)
		hash := container.HashString(tag)
		slot := (hash >> table.batcher.shardShift) & table.batcher.tagCacheMask
		if prior, ok := seen[slot]; ok && prior != tag {
			first, second = prior, tag
			break
		}
		seen[slot] = tag
	}
	if second == "" {
		t.Fatal("failed to find ingest tag-cache collision")
	}

	base := time.Now().UnixNano()
	const pointsPerTag = 20
	for i := 0; i < pointsPerTag; i++ {
		for _, tag := range []string{first, second} {
			if _, err := db.Write("batcher", tag, base+int64(i), variant.NewInt(i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tag := range []string{first, second} {
		points, err := db.QueryAll("batcher", tag, base-1, base+pointsPerTag, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(points) != pointsPerTag {
			t.Fatalf("tag %q points=%d, want %d", tag, len(points), pointsPerTag)
		}
	}
}
