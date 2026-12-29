package engine

import (
	"sync"
	"testing"
	"time"
)

func TestGrowthSealHeldPrefix(t *testing.T) {
	dir := t.TempDir()
	opts := Options{WriteBufferBytes: 1 << 20, MemtableBytes: 17500, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	pts := benchShape{"waves", 13, 65, false, true, 1}.points()
	// 13 slots and small arrays allocated in blocks of 15, plus 13 x 64 rows.
	view := db.acquire()
	defer func() {
		if view != nil {
			db.release(view)
		}
	}()
	var held [][]row
	for i, j := 0, 8; i < 64; i, j = j, j*2 {
		contractOK(t, db.WriteBatch(pts[i*13:j*13]))
		contractOK(t, db.waitIngest())
		rows, _, _, _, ok := view.active.Lookup(0, true)
		if !ok || len(rows) != j {
			t.Fatal(j, len(rows))
		}
		held = append(held, rows)
	}
	before := view.active.Reserved()
	contractOK(t, db.WriteBatch(pts[64*13:]))
	contractOK(t, db.waitIngest())
	st := db.Stats().Seals
	if st.Rows != 64*13 || st.Size != 1 || st.ReachedSize != 0 {
		t.Fatalf("expected seal before doubling: %+v", st)
	}
	// All previous backing arrays may still be in use.
	want := int64(13 * ((64-3)*64 - (8+16+32+64)*16))
	if delta := before - view.active.Reserved(); delta != want {
		t.Fatalf("refund=%d want=%d", delta, want)
	}
	contractOK(t, db.Flush())
	for _, prefix := range held {
		for i, r := range prefix {
			if r.TS != pts[i*13].Timestamp || r.Float64() != pts[i*13].Value {
				t.Fatal(i)
			}
		}
	}
	used := db.WriteBufferStats().Used
	remaining := view.active.Reserved()
	db.release(view)
	view = nil
	if used-db.WriteBufferStats().Used != remaining {
		t.Fatal("last snapshot refund")
	}
	contractOK(t, db.Close())
	db, err = openTestTable(dir, opts)
	contractOK(t, err)
	defer db.Close()
	for i := 0; i < 13; i++ {
		r, e := db.Query(pts[i].Tag, 0, 1<<62)
		contractOK(t, e)
		if len(r) != 65 {
			t.Fatal(i, len(r))
		}
		for k, p := range r {
			if p.Tms != pts[i+k*13].Timestamp || p.V != pts[i+k*13].Value {
				t.Fatal(i, k)
			}
		}
	}
}

// A batch may mention a full line repeatedly while most full lines remain cold.
// Count only the first doubling. Restart from the synced, not yet flushed tail.
func TestGrowthSealDistinctAndReplay(t *testing.T) {
	dir := t.TempDir()
	opts := Options{WriteBufferBytes: 1 << 20, MemtableBytes: 17500, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	pts := benchShape{"skew", 13, 66, false, true, 1}.points()
	contractOK(t, db.WriteBatch(pts[:64*13]))
	contractOK(t, db.waitIngest())
	contractOK(t, db.WriteBatch([]Point{pts[64*13], pts[65*13]}))
	contractOK(t, db.Sync())
	if db.Stats().Seals.Rows != 0 {
		t.Fatal("counted repeated line twice")
	}
	db.abandon()
	db, err = openTestTable(dir, opts)
	contractOK(t, err)
	defer db.abandon()
	contractOK(t, db.WriteBatch(pts[64*13+1:65*13]))
	contractOK(t, db.Sync())
	if st := db.Stats().Seals; st.Rows != 64*13+2 || st.ReachedSize != 0 {
		t.Fatalf("after replay: %+v", st)
	}
	db.abandon()
	db, err = openTestTable(dir, opts)
	contractOK(t, err)
	defer db.Close()
	for i := 0; i < 13; i++ {
		r, e := db.Query(pts[i].Tag, 0, 1<<62)
		contractOK(t, e)
		want := 65
		if i == 0 {
			want++
		}
		if len(r) != want {
			t.Fatal(i, len(r))
		}
		for k, p := range r {
			if p.Tms != pts[i+k*13].Timestamp || p.V != pts[i+k*13].Value {
				t.Fatal(i, k)
			}
		}
	}
}

// With a blocked commit and an old reader, the next batch fits only if
// unused growth credit is returned before the last reference disappears.
func TestGrowthSealAllowsProgressDuringCommit(t *testing.T) {
	db := budgetTestDB(t, Options{WriteBufferBytes: 128 << 10, MemtableBytes: 17500, ingestBlockRows: 32, FlushInterval: -1})
	started, allow := make(chan struct{}), make(chan struct{})
	var once sync.Once
	db.CommitHook = func(step CommitStep) error {
		if step == StepSealed {
			once.Do(func() { close(started); <-allow })
		}
		return nil
	}
	defer close(allow)
	view := db.acquire()
	defer db.release(view)
	pts := benchShape{"budget", 13, 65, false, true, 1}.points()
	for i := 0; i < 63*13; i += 13 {
		contractOK(t, db.WriteBatch(pts[i:i+13]))
	}
	contractOK(t, db.waitIngest())
	contractOK(t, db.WriteBatch(pts[63*13:]))
	contractOK(t, db.waitIngest())
	if st := db.Stats().Seals; st.Rows != 63*13 {
		t.Fatal(st)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("commit not started")
	}
	batch := make([]Point, 140)
	for i := range batch {
		batch[i] = Point{pts[0].Tag, pts[64*13].Timestamp + 1 + int64(i), float64(i)}
	}
	done := make(chan error, 1)
	go func() { done <- db.WriteBatch(batch) }()
	select {
	case err := <-done:
		contractOK(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("admission stalled until commit", db.WriteBufferStats())
	}
	rows, err := db.Query(pts[0].Tag, 0, 1<<62)
	contractOK(t, err)
	if len(rows) != 205 || rows[204].V != 139 {
		t.Fatal(len(rows))
	}
	budgetTestUsage(t, db)
}
