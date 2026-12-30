package engine

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSyncPointIsolated(t *testing.T) {
	a, e := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	d := a.owner
	b, e := d.createTable("other", FloatKind, 0, nil)
	if e != nil {
		t.Fatal(e)
	}
	hold := make(chan struct{})
	entered := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	b.ingest.mu.Lock()
	b.ingest.hook = sync.OnceFunc(func() { close(entered); <-hold })
	b.ingest.mu.Unlock()
	if e = b.Write("b", 1, 1); e != nil {
		t.Fatal(e)
	}
	<-entered
	if e = a.Write("a", 1, 1); e != nil {
		t.Fatal(e)
	}
	result := make(chan error, 1)
	go func() {
		p, e := d.SyncPoint("points")
		if e == nil {
			e = p.Sync()
		}
		result <- e
	}()
	select {
	case e := <-result:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked by unrelated unpublished writes")
	}
	release()
	if e = d.Sync(); e != nil {
		t.Fatal(e)
	}
}

func TestSyncPointPublicationAndRotation(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	a, e := openTestTable(dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	d := a.owner
	w := d.journal.wal
	w.SetSegmentBytes(1)
	waiting := observeQueryWait(a)
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	a.ingest.mu.Lock()
	a.ingest.hook = sync.OnceFunc(func() { <-hold })
	a.ingest.mu.Unlock()
	if e = a.Write("a", 1, 1); e != nil {
		t.Fatal(e)
	}
	result := make(chan SyncPoint, 1)
	go func() {
		p, e := d.SyncPoint("points")
		if e != nil {
			t.Error(e)
		}
		result <- p
	}()
	select {
	case <-waiting:
	case <-result:
		t.Fatal("returned before publication")
	case <-time.After(3 * time.Second):
		t.Fatal("not waiting")
	}
	release()
	p := <-result
	if p.LSN() == 0 || p.Database() != d {
		t.Fatal("missing target")
	}
	if e = p.Sync(); e != nil {
		t.Fatal(e)
	}
	if e = a.Write("a", 2, 2); e != nil {
		t.Fatal(e)
	}
	next, e := d.SyncPoint("points")
	if e != nil || next.LSN() <= p.LSN() {
		t.Fatal(next, e)
	}
	if e = p.Sync(); e != nil || w.DurableThrough() != p.LSN() {
		t.Fatal("old target forced newer segment", e)
	}
	if e = next.Sync(); e != nil || w.DurableThrough() < next.LSN() {
		t.Fatal("new target not durable", e)
	}
	a.abandon()
	if !errors.Is(p.Sync(), ErrClosed) {
		t.Fatal("stale target succeeded")
	}
	r, e := openTestTable(dir, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	rows, e := r.Query("a", 1, 2)
	if e != nil || len(rows) != 2 || rows[0].V != 1 || rows[1].V != 2 {
		t.Fatal(e, rows)
	}
}

func TestSyncPointFailure(t *testing.T) {
	a, e := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	if e = a.Write("x", 1, 3); e != nil {
		t.Fatal(e)
	}
	p, e := a.owner.SyncPoint("points")
	if e != nil {
		t.Fatal(e)
	}
	fault := errors.New("failed journal")
	a.owner.journal.fail(fault)
	if !errors.Is(p.Sync(), fault) {
		t.Fatal("acknowledged failed WAL")
	}
	if !errors.Is((SyncPoint{}).Sync(), ErrClosed) {
		t.Fatal("zero point succeeded")
	}
}

func TestSyncPointAcrossResidencyAndReopen(t *testing.T) {
	s, err := OpenStore(t.TempDir(), Options{TableIdleTimeout: 30 * time.Millisecond})
	checkResource(t, err)
	defer s.Close()
	d, err := s.CreateDatabase("d")
	checkResource(t, err)
	checkResource(t, d.CreateFloatTable("f", 0))
	checkResource(t, d.WriteFloat("f", "x", 1, 7))
	p, err := d.SyncPoint("f")
	checkResource(t, err)
	// A captured point cannot keep its table resident. Retirement must flush
	// the generation before a second lookup can observe an empty publisher.
	awaitResources(t, s, func(r StoreResources) bool { return r.ResidentTables == 0 })
	checkResource(t, p.Sync())
	after, err := d.SyncPoint("f")
	checkResource(t, err)
	checkResource(t, after.Sync())
	checkResource(t, s.CloseDatabase("d"))
	reopened, err := s.Database("d")
	checkResource(t, err)
	if !errors.Is(p.Sync(), ErrClosed) {
		t.Fatal("old point crossed database lifetimes")
	}
	row, found, err := reopened.QueryLatestFloat("f", "x")
	if err != nil || !found || row.V != 7 {
		t.Fatal(row, found, err)
	}
}

func TestSyncPointAcrossTables(t *testing.T) {
	s, err := OpenStore(t.TempDir(), Options{FlushInterval: -1})
	checkResource(t, err)
	defer s.Close()
	d, err := s.CreateDatabase("d")
	checkResource(t, err)
	checkResource(t, d.CreateFloatTable("a", 0))
	checkResource(t, d.CreateFloatTable("b", 0))
	checkResource(t, d.WriteFloat("a", "x", 1, 1))
	first, err := d.SyncPoint("a")
	checkResource(t, err)
	checkResource(t, d.WriteFloat("b", "x", 2, 2))
	second, err := d.SyncPoint("b")
	checkResource(t, err)
	if first.LSN() == 0 || first.LSN() >= second.LSN() {
		t.Fatalf("not shared %d %d", first.LSN(), second.LSN())
	}
	checkResource(t, second.Sync())
	if d.journal.wal.DurableThrough() < second.LSN() {
		t.Fatal("missing highest LSN")
	}
	checkResource(t, first.Sync())
}

func TestSyncPointSealedBlock(t *testing.T) {
	a, err := openTestTable(t.TempDir(), Options{MemtableBytes: 1, FlushInterval: -1})
	checkResource(t, err)
	defer a.Close()
	for i := 1; i <= 4; i++ {
		checkResource(t, a.Write("x", int64(i), float64(i)))
		p, e := a.owner.SyncPoint("points")
		checkResource(t, e)
		if p.LSN() != uint64(i) {
			t.Fatalf("block %d LSN %d", i, p.LSN())
		}
		checkResource(t, p.Sync())
	}
}
