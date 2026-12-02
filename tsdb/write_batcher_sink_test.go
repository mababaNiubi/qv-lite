package tsdb

import (
	"errors"
	"sync"
	"testing"

	"github.com/mababaNiubi/variant"
)

// fakeSink records what the batcher hands to its commitSink, so the write
// buffer can be tested without a table, a WAL or a segment file.
//
// It follows the real sink's contract (ssTable.commit): a commit first asks
// the batcher to turn the frozen buffers into runs, which resolves every new
// tag through resolveTag, and only then "persists" them. commit must not
// retain batch or anything reachable from it: the worker recycles the batch
// as soon as commit returns.
type fakeSink struct {
	prepare func(*frozenWriteBatch) ([]walDataRun, error)

	mu      sync.Mutex
	codes   map[string]tagCode
	next    tagCode
	batches int
	points  int
	shapes  []runShape // one per run handed to commit, in commit order
	warmed  []tagCode
	err     error // returned by every commit while set
}

// runShape is the part of a walDataRun a test may keep: the resolved tag code
// and how many points the run carried.
type runShape struct {
	key    tagCode
	points int
}

func newFakeSink() *fakeSink {
	return &fakeSink{codes: make(map[string]tagCode)}
}

func (f *fakeSink) commit(batch *frozenWriteBatch) (int, error) {
	// prepare resolves new tags through this same sink, so it must run without
	// the lock held, exactly as ssTable.commit holds no lock over it.
	runs, err := f.prepare(batch)
	if err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches++
	f.points += batch.count
	for _, run := range runs {
		f.shapes = append(f.shapes, runShape{key: run.Key, points: len(run.Points)})
	}
	return batch.count, f.err
}

func (f *fakeSink) resolveTag(tag string, _ uint64) (tagCode, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if code, ok := f.codes[tag]; ok {
		return code, nil
	}
	f.next++
	f.codes[tag] = f.next
	return f.next, nil
}

func (f *fakeSink) warmEncoder(code tagCode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.warmed = append(f.warmed, code)
}

// snapshot returns the recorded state.
func (f *fakeSink) snapshot() (batches, points int, codes map[string]tagCode, shapes []runShape, warmed []tagCode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.batches, f.points, f.codes, f.shapes, f.warmed
}

// newSinkBatcher returns a batcher over a fake sink. The sink's prepare is the
// batcher's own prepareRawWriteBatch, as ssTable.commit wires it.
func newSinkBatcher() (*tableBatcher, *fakeSink) {
	sink := newFakeSink()
	// The size threshold is out of reach and the interval timer never fires,
	// so a batch is frozen only by an explicit Flush or FlushVisible.
	b := newTableBatcher(sink, 128, IngestConfig{MaxBatchSize: 1 << 20, FlushIntervalMs: 3600 * 1000})
	sink.prepare = b.prepareRawWriteBatch
	return b, sink
}

func TestBatcherCommitsThroughSinkOnlyOnFlush(t *testing.T) {
	b, sink := newSinkBatcher()

	for i := 0; i < 5; i++ {
		if err := b.add("a", int64(i), variant.NewInt64(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	// Accepted points stay in the buffer until something asks for them.
	if batches, points, _, _, _ := sink.snapshot(); batches != 0 || points != 0 {
		t.Fatalf("before flush: %d batches, %d points committed, want none", batches, points)
	}

	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	if batches, points, _, shapes, _ := sink.snapshot(); batches != 1 || points != 5 || len(shapes) != 1 {
		t.Fatalf("after flush: %d batches, %d points, %d runs; want 1, 5, 1", batches, points, len(shapes))
	}

	// The visibility barrier publishes points the same way.
	for i := 0; i < 3; i++ {
		if err := b.add("a", int64(100+i), variant.NewInt64(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.FlushVisible(); err != nil {
		t.Fatal(err)
	}
	if batches, points, _, _, _ := sink.snapshot(); batches != 2 || points != 8 {
		t.Fatalf("after FlushVisible: %d batches, %d points, want 2 and 8", batches, points)
	}

	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, points, _, _, _ := sink.snapshot(); points != 8 {
		t.Fatalf("Close committed points that were already flushed: %d, want 8", points)
	}
}

func TestBatcherResolvesTagsAndWarmsDenseSeries(t *testing.T) {
	b, sink := newSinkBatcher()
	defer b.Close()

	// "dense" crosses the warm-up threshold; "sparse" stays below it.
	for i := 0; i < denseSeriesEncoderWarmupPoints; i++ {
		if err := b.add("dense", int64(i), variant.NewInt64(int64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.add("sparse", 0, variant.NewInt64(1)); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}

	_, points, codes, shapes, warmed := sink.snapshot()
	dense, ok := codes["dense"]
	if !ok {
		t.Fatal("dense was not resolved through the sink")
	}
	sparse, ok := codes["sparse"]
	if !ok {
		t.Fatal("sparse was not resolved through the sink")
	}
	if points != denseSeriesEncoderWarmupPoints+1 {
		t.Fatalf("committed %d points, want %d", points, denseSeriesEncoderWarmupPoints+1)
	}
	// One run per tag, carrying that tag's points. Run order follows the
	// shard layout, so compare without relying on it.
	byKey := map[tagCode]int{}
	for _, s := range shapes {
		byKey[s.key] += s.points
	}
	if byKey[dense] != denseSeriesEncoderWarmupPoints || byKey[sparse] != 1 {
		t.Fatalf("points per run = %v, want dense(code %d)=%d and sparse(code %d)=1",
			byKey, dense, denseSeriesEncoderWarmupPoints, sparse)
	}
	if len(warmed) != 1 || warmed[0] != dense {
		t.Fatalf("warmed = %v, want only the dense series (code %d)", warmed, dense)
	}
}

func TestBatcherReportsCommitErrorToFlushAndClose(t *testing.T) {
	b, sink := newSinkBatcher()

	boom := errors.New("boom")
	sink.mu.Lock()
	sink.err = boom
	sink.mu.Unlock()

	if err := b.add("a", 0, variant.NewInt64(1)); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); !errors.Is(err, boom) {
		t.Fatalf("Flush() error = %v, want the commit error", err)
	}
	if err := b.Close(); !errors.Is(err, boom) {
		t.Fatalf("Close() error = %v, want the commit error", err)
	}
}
