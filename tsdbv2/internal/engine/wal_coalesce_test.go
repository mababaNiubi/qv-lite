package engine

import (
	"os"
	"slices"
	"sync"
	"testing"
)

func TestWALFrameBoundariesKeepClientBatchesWhole(t *testing.T) {
	batches := []int{1, 255, 257, 128, 128, 8192, 1}
	var block ingestBlock
	for _, n := range batches {
		block.pts = append(block.pts, make([]ingestPoint, n)...)
		block.endBatch()
	}
	want := []int{256, 513, 769, 8961, 8962}
	if block.batches != len(batches) || !slices.Equal(block.frameEnds, want) {
		t.Fatalf("%d calls produced frame ends %v, want %v", block.batches, block.frameEnds, want)
	}
}

func TestWALCoalescedBlockRecovery(t *testing.T) {
	for _, tail := range []string{"complete", "torn"} {
		t.Run(tail, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1, IngestBlock: 16, FloatPrecision: 2}
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			write := func(points ...Point) {
				t.Helper()
				if err := db.WriteBatch(points); err != nil {
					t.Fatal(err)
				}
			}

			write(Point{"a", 1, 1})
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			watermark := db.man.currentWatermark()
			db.shared.owner.journal.wal.SetSegmentBytes(1)
			held, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			db.ingest.mu.Lock()
			db.ingest.hook = sync.OnceFunc(func() { close(held); <-release })
			db.ingest.mu.Unlock()
			write(Point{"a", 2, 2})
			<-held
			write(Point{"a", 3, 3}, Point{"b", 3, 3})
			write(Point{"a", 3, 30})
			write(Point{"b", 4, 4}, Point{"a", 4, 4})
			unblock()
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			if got := db.write.active.maxSeq; got != watermark+2 {
				t.Errorf("two worker blocks after checkpoint %d produced %d frames", watermark, got-watermark)
			}
			if seq, done, pending := ingestProgress(db); seq != 5 || done != seq || pending != 0 {
				t.Fatalf("admission %d, visible %d, pending %d", seq, done, pending)
			}
			last := activeWALPath(db)
			db.abandon()
			if tail == "torn" {
				st, err := os.Stat(last)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Truncate(last, st.Size()-1); err != nil {
					t.Fatal(err)
				}
			}
			reopened, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			a, b := []Sample{{1, 1}, {2, 2}}, []Sample(nil)
			wantSeq := watermark + 1
			if tail == "complete" {
				a = append(a, Sample{3, 30}, Sample{4, 4})
				b = []Sample{{3, 3}, {4, 4}}
				wantSeq++
			}
			for tag, want := range map[string][]Sample{"a": a, "b": b} {
				got, err := reopened.Query(tag, 0, 5)
				if tail == "torn" && tag == "b" {
					// 名称和首批点在同一条记录内，尾部不完整时二者都不能出现。
					if err != ErrTagNotFound || len(got) != 0 {
						t.Fatalf("torn declaration: %v %v", got, err)
					}
					continue
				}
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("%s: got %v, %v; want %v", tag, got, err, want)
				}
			}
			if err := reopened.Write("a", 5, 5); err != nil {
				t.Fatal(err)
			}
			if err := reopened.Flush(); err != nil {
				t.Fatal(err)
			}
			if got := reopened.man.currentWatermark(); got != wantSeq+1 {
				t.Fatalf("checkpoint after replay and append: got %d, want %d", got, wantSeq+1)
			}
		})
	}
}
