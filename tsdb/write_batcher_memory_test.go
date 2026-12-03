package tsdb

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/mababaNiubi/variant"
)

// An unavailable storage worker must not let caller-controlled batch lengths
// determine the size of the active MemTable. This intentionally has no trigger
// or worker: the producers must stop themselves while storage makes no progress.
func TestTableBatcherLargeBatchStopsWhenStorageStalls(t *testing.T) {
	for _, writers := range []int{1, 4} {
		t.Run(fmt.Sprintf("writers%d", writers), func(t *testing.T) {
			const batchSize = 16
			b := &tableBatcher{
				shards:          make([]ingestShard, 1),
				tagCacheMask:    63,
				buffersPerShard: 4,
				maxBatchSize:    batchSize,
				maxActive:       overloadPointLimit(batchSize),
				signal:          make(chan struct{}, 1),
			}
			b.initializeShards(64)
			b.spaceCond = sync.NewCond(&b.waitMu)
			points := make([]TagPoint, 100_000)
			for i := range points {
				points[i] = TagPoint{Tag: "sensor", Timestamp: int64(i + 1), Value: variant.NewInt(i)}
			}
			type writeResult struct {
				accepted int
				err      error
			}
			results := make(chan writeResult, writers)
			defer func() {
				b.closing.Store(true)
				b.closed.Store(true)
				b.notifyWaiters()
				accepted := 0
				for range writers {
					select {
					case result := <-results:
						accepted += result.accepted
						if result.err != ErrorWALClose {
							t.Errorf("blocked write returned %v, want %v", result.err, ErrorWALClose)
						}
					case <-time.After(2 * time.Second):
						t.Error("blocked writer failed to exit on close")
					}
				}
				if got := b.activePoints.Load(); int64(accepted) != got {
					t.Errorf("reported accepted prefixes total %d, actual points %d", accepted, got)
				}
			}()
			table := &ssTable{walFile: &walFile{}, batcher: b}
			for range writers {
				go func() {
					accepted, err := table.WriteBatch(points)
					results <- writeResult{accepted: accepted, err: err}
				}()
			}
			deadline := time.Now().Add(2 * time.Second)
			for b.waiters.Load() != int32(writers) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if got := b.waiters.Load(); got != int32(writers) {
				t.Fatalf("blocked writers = %d, want %d", got, writers)
			}
			// Concurrent callers may each finish their current bounded sub-batch
			// after another caller crosses the shared emergency watermark.
			limit := b.maxActive + int64(writers*batchSize)
			if got := b.activePoints.Load(); got > limit {
				t.Fatalf("storage stalled with %d active points, bound %d (input %d)", got, limit, len(points)*writers)
			}
			t.Logf("input=%d active=%d bound=%d", len(points)*writers, b.activePoints.Load(), limit)
		})
	}
}

func TestTableBatcherLargeBatchReportsPrefixOnWorkerError(t *testing.T) {
	b := &tableBatcher{
		shards: make([]ingestShard, 1), tagCacheMask: 63, buffersPerShard: 4,
		maxBatchSize: 8, maxActive: 16, signal: make(chan struct{}, 1),
	}
	b.initializeShards(64)
	b.spaceCond = sync.NewCond(&b.waitMu)
	table := &ssTable{walFile: &walFile{}, batcher: b}
	points := make([]TagPoint, 1000)
	for i := range points {
		points[i] = TagPoint{Tag: "sensor", Timestamp: int64(i + 1), Value: variant.NewInt(i)}
	}
	type writeResult struct {
		accepted int
		err      error
	}
	results := make(chan writeResult, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		accepted, err := table.WriteBatch(points)
		results <- writeResult{accepted: accepted, err: err}
	}()
	defer func() {
		b.closing.Store(true)
		b.closed.Store(true)
		b.notifyWaiters()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("blocked writer failed to exit")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for b.waiters.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if b.waiters.Load() != 1 {
		t.Fatal("writer did not reach storage backpressure")
	}
	storageErr := errors.New("test storage failure")
	b.setError(storageErr)
	var result writeResult
	select {
	case result = <-results:
	case <-time.After(2 * time.Second):
		t.Fatal("storage error did not interrupt the blocked batch")
	}
	if result.err != storageErr {
		t.Fatalf("WriteBatch error = %v, want %v", result.err, storageErr)
	}
	if result.accepted <= 0 || result.accepted >= len(points) {
		t.Fatalf("accepted prefix = %d, want a nonempty proper prefix", result.accepted)
	}
	stored := b.shards[0].series["sensor"].primaryBuffer.points
	if result.accepted != len(stored) || int64(result.accepted) != b.activePoints.Load() {
		t.Fatalf("accepted prefix = %d, stored = %d, active = %d", result.accepted, len(stored), b.activePoints.Load())
	}
	for i, point := range stored {
		if point.timestamp != points[i].Timestamp || !point.value.IsEqual(points[i].Value) {
			t.Fatalf("stored point %d is not the corresponding input prefix point", i)
		}
	}
	if accepted, err := table.WriteBatch(points[result.accepted:]); accepted != 0 || err != storageErr {
		t.Fatalf("subsequent write after terminal failure = (%d, %v), want (0, %v)", accepted, err, storageErr)
	}
}

func TestTableBatcherLargeBatchPreservesPoints(t *testing.T) {
	db, table := newBatcherTestDB(t, IngestConfig{
		Shards: 4, MaxBatchSize: 32, QueueSize: 1, FlushIntervalMs: 60_000,
	})
	defer db.Close()
	const tags = 7
	const count = 4096
	base := time.Now().UnixNano()
	points := make([]TagPoint, count)
	for i := range points {
		points[i] = TagPoint{
			Tag: fmt.Sprintf("sensor-%d", i%tags), Timestamp: base + int64(i), Value: variant.NewInt(i),
		}
	}
	if accepted, err := db.WriteBatch("batcher", points); err != nil || accepted != count {
		t.Fatalf("WriteBatch = (%d, %v), want (%d, nil)", accepted, err, count)
	}
	if err := table.batcher.Flush(); err != nil {
		t.Fatal(err)
	}
	for tag := range tags {
		got, err := db.QueryAll("batcher", fmt.Sprintf("sensor-%d", tag), base-1, base+count, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantCount := (count - tag + tags - 1) / tags
		if len(got) != wantCount {
			t.Fatalf("tag %d has %d points, want %d", tag, len(got), wantCount)
		}
		for j, point := range got {
			i := tag + j*tags
			if point.Tms != base+int64(i) || !point.V.IsEqual(points[i].Value) {
				t.Fatalf("tag %d point %d = %+v, want timestamp %d, value %v", tag, j, point, points[i].Timestamp, points[i].Value)
			}
		}
	}
}

func TestTableBatcherGenerationOwnershipAfterSparseReuse(t *testing.T) {
	b := &tableBatcher{
		shards: make([]ingestShard, 1), tagCacheMask: 63, buffersPerShard: 5,
		maxBatchSize: 16, maxActive: 32, queue: make(chan *frozenWriteBatch, 1),
	}
	b.initializeShards(64)
	b.spaceCond = sync.NewCond(&b.waitMu)
	freeze := func() *frozenWriteBatch {
		batch := b.freezeAndEnqueue(false)
		<-b.queue
		return batch
	}
	assertPoint := func(batch *frozenWriteBatch, timestamp int64) {
		t.Helper()
		if len(batch.shards[0].used) != 1 {
			t.Fatal("expected one live series")
		}
		points := batch.shards[0].used[0].points
		if len(points) != 1 || points[0].timestamp != timestamp {
			t.Fatalf("frozen generation lost timestamp %d: %+v", timestamp, points)
		}
	}
	// Finish the first generation, allowing the candidate to rebind the inline
	// buffer. Then keep two generations live so subsequent writes must use
	// different storage, including after the oldest generation is recycled.
	b.appendPoint("sensor", 1, variant.NewInt(1))
	b.recycleBatch(freeze())
	b.appendPoint("sensor", 2, variant.NewInt(2))
	second := freeze()
	b.appendPoint("sensor", 3, variant.NewInt(3))
	third := freeze()
	assertPoint(second, 2)
	assertPoint(third, 3)
	b.recycleBatch(second)
	b.appendPoint("sensor", 4, variant.NewInt(4))
	fourth := freeze()
	assertPoint(third, 3)
	assertPoint(fourth, 4)
	b.recycleBatch(third)
	assertPoint(fourth, 4)
	b.recycleBatch(fourth)
}

// Opt-in A/B diagnostic for per-tag ingest storage alone. No WAL, metadata,
// compression or caller tag strings are included in its heap delta. Each round
// has completed before the next begins, so there is no need for concurrent
// generations of one series. Set QV_INGEST_REUSE=require for the candidate's
// stronger allocation assertion, or measure to inspect the unchanged baseline.
func TestTableBatcherSparseGenerationMemory(t *testing.T) {
	mode := os.Getenv("QV_INGEST_REUSE")
	if mode == "" {
		t.Skip("set QV_INGEST_REUSE=measure (or require for the reuse candidate)")
	}
	const cardinality = 100_000
	const rounds = 8
	tags := make([]string, cardinality)
	for i := range tags {
		tags[i] = fmt.Sprintf("sensor-%d", i)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b := &tableBatcher{
		shards:          make([]ingestShard, 1),
		tagCacheMask:    63,
		buffersPerShard: 11,
		maxBatchSize:    cardinality,
		maxActive:       cardinality * 2,
		signal:          make(chan struct{}, 1),
		queue:           make(chan *frozenWriteBatch, 1),
	}
	b.initializeShards(64)
	b.spaceCond = sync.NewCond(&b.waitMu)
	for round := range rounds {
		for _, tag := range tags {
			b.appendPoint(tag, int64(round+1), variant.NewInt(round))
		}
		batch := b.freezeAndEnqueue(false)
		if queued := <-b.queue; queued != batch {
			t.Fatal("unexpected queued generation")
		}
		for _, shard := range batch.shards {
			for _, buffer := range shard.used {
				if len(buffer.points) != 1 || buffer.points[0].timestamp != int64(round+1) {
					t.Fatal("sparse generation lost or reused a live point")
				}
			}
		}
		b.recycleBatch(batch)
		close(batch.done)
	}
	var secondaryBytes uintptr
	for _, series := range b.shards[0].series {
		secondaryBytes += uintptr(len(series.otherBuffers)) * unsafe.Sizeof(rawTagBuffer{})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	t.Logf("tags=%d rounds=%d secondary_descriptor_bytes=%d live_heap_delta=%d alloc_delta=%d", cardinality, rounds, secondaryBytes, int64(after.HeapAlloc)-int64(before.HeapAlloc), after.TotalAlloc-before.TotalAlloc)
	if mode == "require" && secondaryBytes != 0 {
		t.Errorf("nonoverlapping series retained %d bytes of secondary generation descriptors", secondaryBytes)
	}
	runtime.KeepAlive(b)
	runtime.KeepAlive(tags)
}
