package engine

import (
	"fmt"
	"sync"
	"testing"
)

// Each writer replaces an entire timestamp window with its own generation.
// A range may see any completed generation, always in its entirety.
func TestConcurrentReplacementBatches(t *testing.T) {
	const width, writers, readers = 32, 3, 2
	dir := t.TempDir()
	opts := Options{PartitionInterval: 8, ingestBlockRows: 8, maxParts: 2, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	write := func(generation int) error {
		points := make([]Point, width)
		for i := range points {
			points[i] = Point{"hot", int64(i), float64(generation)}
		}
		return db.WriteBatch(points)
	}
	read := func(db *Table) (int, error) {
		rows, err := db.Query("hot", 0, width-1)
		if err != nil || len(rows) != width {
			return 0, fmt.Errorf("range has %d rows, error %v", len(rows), err)
		}
		for i, r := range rows {
			if r != (Sample{int64(i), rows[0].V}) {
				return 0, fmt.Errorf("range starts in generation %v, row %d is %+v", rows[0].V, i, r)
			}
		}
		return int(rows[0].V), nil
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	var last int
	for round := range 16 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(writers + readers)
		for w := range writers {
			go func() {
				defer wg.Done()
				<-start
				if err := write(1 + round*writers + w); err != nil {
					t.Errorf("writer %d: %v", w, err)
				}
				if w == 0 {
					if err := db.Flush(); err != nil {
						t.Errorf("concurrent flush: %v", err)
					}
				}
			}()
		}
		for range readers {
			go func() {
				defer wg.Done()
				<-start
				for range 8 {
					if _, err := read(db); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		close(start)
		wg.Wait()
		last, err = read(db)
		if err != nil || last < 1+round*writers || last > (round+1)*writers {
			t.Fatalf("round %d ended on generation %d: %v", round, last, err)
		}
		v, ok, err := db.QueryLatest("hot")
		if err != nil || !ok || v != (Sample{width - 1, float64(last)}) {
			t.Fatalf("quiescent latest: %v, %t, %v (generation %d)", v, ok, err, last)
		}
	}
	if db.Stats().Merges == 0 {
		t.Fatal("test did not compact any partitions")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if generation, err := read(reopened); err != nil || generation != last {
		t.Fatalf("reopen returned generation %d, %v, want %d", generation, err, last)
	}
}
