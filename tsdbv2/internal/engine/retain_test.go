package engine

import (
	"runtime"
	"testing"
)

func heapNow() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// TestFlushReleasesMemtable checks that a committed memtable is no longer
// reachable: the live heap must fall back to about what it was before the
// rows were written. The model is read back at the end, so it stays live
// for the whole test and drops out of every difference below.
func TestFlushReleasesMemtable(t *testing.T) {
	// 4096 rows per series fill the buffers' growth steps exactly.
	const series, rows = 100, 4096 // 409,600 rows, 6.6 MB of columns
	tags, model := buildModel(series, rows)
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	base := heapNow()
	writePolled(t, db, tags, model, 256)
	loaded := heapNow()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	after := heapNow()
	checkReadBack(t, db, tags, model, "after the commit")
	t.Logf("heap: %.1f MB after open, %.1f MB with the rows in the memtable, %.1f MB after the commit",
		float64(base)/1e6, float64(loaded)/1e6, float64(after)/1e6)
	if held := loaded - base; held < 4<<20 {
		t.Fatalf("the memtable holds only %d bytes; the test needs a larger workload", held)
	}
	if kept := after - base; kept > (loaded-base)/2 {
		t.Errorf("after the commit %.1f MB of the %.1f MB the memtable held are still live",
			float64(kept)/1e6, float64(loaded-base)/1e6)
	}
}
