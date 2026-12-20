package engine

import (
	"io"
	"math"
	"testing"
)

type latestFrameCounter struct {
	io.ReaderAt
	reads int
}

func (c *latestFrameCounter) ReadAt(p []byte, off int64) (int, error) {
	c.reads++
	return c.ReaderAt.ReadAt(p, off)
}

// Count frame reads instead of asserting a wall-clock deadline. Equal
// timestamps belong to the more recently written source, including at
// both endpoints of the supported timestamp range.
func TestQueryLatestSkipsOlderFrames(t *testing.T) {
	for _, tc := range []struct {
		name      string
		disk, mem int64
		wantReads bool
	}{
		{"newer in memory", 4, 5, false},
		{"equal at epoch", 0, 0, false},
		{"equal at last timestamp", math.MaxInt64, math.MaxInt64, false},
		{"late in memory", 6, 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FrameCacheBytes: -1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if err := db.Write("meter", tc.disk, 1); err != nil {
				t.Fatal(err)
			}
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			p := db.view.current.Load().parts[0]
			counter := &latestFrameCounter{ReaderAt: p.f}
			p.f = counter
			if err := db.Write("meter", tc.mem, 2); err != nil {
				t.Fatal(err)
			}
			want := Sample{tc.mem, 2}
			if tc.wantReads {
				want = Sample{tc.disk, 1}
			}
			got, ok, err := db.QueryLatest("meter")
			if err != nil || !ok || got != want || (counter.reads > 0) != tc.wantReads {
				t.Fatalf("latest %v, found %t, err %v, frame reads %d; want %v, reads %t", got, ok, err, counter.reads, want, tc.wantReads)
			}
		})
	}
}

func TestQueryLatestPrunesExtentsWithinPartition(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FrameCacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, batch := range [][]Point{
		{{"meter", 9, 1}},
		{{"other", 100, 1}, {"meter", 8, 8}},
	} {
		if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// This newer extent can contain an answer later than the memory row.
	// The old extent cannot, even when the series last-value cache is cold.
	newer, older := db.view.current.Load().parts[0], db.view.current.Load().parts[1]
	newReads := &latestFrameCounter{ReaderAt: newer.f}
	oldReads := &latestFrameCounter{ReaderAt: older.f}
	newer.f, older.f = newReads, oldReads
	if err := db.Write("meter", 9, 9); err != nil {
		t.Fatal(err)
	}
	got, ok, err := db.QueryLatest("meter")
	if err != nil || !ok || got != (Sample{9, 9}) || newReads.reads == 0 || oldReads.reads != 0 {
		t.Fatalf("latest %v, found %t, err %v, frame reads new/old %d/%d", got, ok, err, newReads.reads, oldReads.reads)
	}
	checked := newReads.reads
	got, ok, err = db.QueryLatest("meter")
	if err != nil || !ok || got != (Sample{9, 9}) || newReads.reads != checked || oldReads.reads != 0 {
		t.Fatalf("repeat query: latest %v, found %t, err %v, frame reads new/old %d/%d, want %d/0", got, ok, err, newReads.reads, oldReads.reads, checked)
	}
	// A concurrent reader of this generation can have an earlier memory
	// candidate. It still needs the actual archived value at timestamp 9.
	word, ok, err := db.committedAfter(db.view.current.Load(), db.series.resolve("meter"), 8)
	got = word.floatSample()
	if err != nil || !ok || got != (Sample{9, 1}) || oldReads.reads == 0 {
		t.Fatalf("looser bound: archived row %v, found %t, err %v, older reads %d", got, ok, err, oldReads.reads)
	}
}
