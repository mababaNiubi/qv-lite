package engine

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wal"
)

func TestQueryPublicationIsolation(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Write("old", testBase, 1); err != nil {
		t.Fatal(err)
	}
	if err = db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	// Hold admission as if another writer is resolving its next batch.
	db.ingest.mu.Lock()
	defer db.ingest.mu.Unlock()
	got := make(chan bool, 1)
	go func() {
		r, e := db.Query("old", 0, 1<<62)
		if e != nil || len(r) != 1 || r[0].V != 1 {
			got <- false
			return
		}
		latest, ok, e := db.QueryLatest("old")
		if e != nil || !ok || latest != r[0] {
			got <- false
			return
		}
		count := 0
		e = db.scanWords("old", 0, 1<<62, nil, func(ts int64, word uint64) (bool, error) { count++; return true, nil })
		got <- e == nil && count == 1
	}()
	select {
	case ok := <-got:
		if !ok {
			t.Fatal("wrong published prefix")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked on subsequent admission")
	}
}

func TestQueryPublicationForeignError(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Write("old", testBase, 1); err != nil {
		t.Fatal(err)
	}
	if err = db.waitIngest(); err != nil {
		t.Fatal(err)
	}
	db.owner.journal.wal.SetSegmentBytes(1)
	if err = os.WriteFile(filepath.Join(db.owner.dir, "wal", wal.SegmentName(db.write.active.maxSeq+1)), nil, 0600); err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	waiting := observeQueryWait(db)
	db.ingest.mu.Lock()
	db.ingest.hook = func() { <-hold }
	db.ingest.mu.Unlock()
	if err = db.Write("other", testBase+1, 2); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, e := db.Query("old", 0, 1<<62); result <- e }()
	select {
	case <-result:
		t.Fatal("returned before foreign WAL")
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("no waiter")
	}
	release()
	select {
	case e := <-result:
		if e == nil {
			t.Fatal("lost foreign WAL failure")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("failed to wake")
	}
	if p := db.Stats().Write; p.AcceptedRows != 2 || p.PublishedRows != 1 || p.UnpublishedRows != 1 || p.PublishedBatches != 1 {
		t.Fatal(p)
	}
}

// Signal exactly when Cond.Wait releases the publication lock. This avoids
// assuming a query has reached its target after a scheduling delay.
type publicationObserver struct {
	sync.Locker
	waiting chan struct{}
}

func (o publicationObserver) Unlock() {
	o.Locker.Unlock()
	select {
	case o.waiting <- struct{}{}:
	default:
	}
}

func observeQueryWait(db *Table) <-chan struct{} {
	p := &db.ingest.publication
	p.mu.Lock()
	defer p.mu.Unlock()
	waiting := make(chan struct{}, 1)
	p.changed = sync.NewCond(publicationObserver{&p.mu, waiting})
	return waiting
}

func TestQueryPublicationCapturedPrefix(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, ingestBlockRows: 8, WriteBufferBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	entered := make(chan struct{}, 2)
	step := make(chan struct{})
	defer close(step)
	waiting := observeQueryWait(db)
	db.ingest.mu.Lock()
	db.ingest.hook = func() { entered <- struct{}{}; <-step }
	db.ingest.mu.Unlock()
	if err = db.Write("first", testBase, 7); err != nil {
		t.Fatal(err)
	}
	result := make(chan bool, 1)
	go func() {
		row, ok, err := db.QueryLatest("first")
		result <- err == nil && ok && row.Tms == testBase && row.V == 7
	}()
	select {
	case <-waiting:
	case <-result:
		t.Fatal("unpublished first write visible")
	case <-time.After(5 * time.Second):
		t.Fatal("no waiter")
	}
	// Ensure the first block has been taken before accepting a later batch.
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first block never taken")
	}
	if err = db.Write("later", testBase, 8); err != nil {
		t.Fatal(err)
	}
	select {
	case step <- struct{}{}:
	case <-time.After(5 * time.Second):
		t.Fatal("stalled worker")
	}
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("missing first point")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("query stalled")
	}
}

func TestQueryPublicationShutdown(t *testing.T) {
	for _, mode := range []string{"close", "abort"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1, ingestBlockRows: 1}
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.abandon()
			if err = db.Write("durable", testBase, 1); err != nil {
				t.Fatal(err)
			}
			if err = db.Sync(); err != nil {
				t.Fatal(err)
			}
			hold := make(chan struct{})
			release := sync.OnceFunc(func() { close(hold) })
			defer release()
			waiting := observeQueryWait(db)
			in := &db.ingest
			in.mu.Lock()
			in.hook = func() { <-hold }
			in.mu.Unlock()
			for j := 1; j <= 2; j++ {
				if err = db.Write("new", testBase+int64(j), float64(j)); err != nil {
					t.Fatal(err)
				}
			}
			result := make(chan error, 1)
			go func() { _, e := db.Query("new", 0, 1<<62); result <- e }()
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("no waiter")
			}
			stopped := make(chan error, 1)
			go func() {
				if mode == "abort" {
					db.abandon()
					stopped <- nil
				} else {
					stopped <- db.Close()
				}
			}()
			in.mu.Lock()
			for !in.closing {
				in.cond.Wait()
			}
			in.mu.Unlock()
			release()
			select {
			case e := <-result:
				if !errors.Is(e, ErrClosed) {
					t.Fatalf("query during shutdown: %v", e)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("reader stuck")
			}
			if err = <-stopped; err != nil {
				t.Fatal(err)
			}
			reopened, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			row, ok, err := reopened.QueryLatest("durable")
			if err != nil || !ok || row.V != 1 {
				t.Fatalf("synced row: %v %v %v", row, ok, err)
			}
			if mode == "close" {
				rows, e := reopened.Query("new", 0, 1<<62)
				if e != nil || len(rows) != 2 || rows[0].V != 1 || rows[1].V != 2 {
					t.Fatalf("drained rows: %v %v", rows, e)
				}
			}
		})
	}
}

func TestQueryPublicationBeforeAdmissionAccounting(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	entered, step := make(chan struct{}), make(chan struct{})
	db.ingest.mu.Lock()
	db.ingest.hook = func() { close(entered); <-step }
	db.ingest.mu.Unlock()
	if err := db.Write("s", 1, 7); err != nil {
		close(step)
		t.Fatal(err)
	}
	<-entered
	db.ingest.mu.Lock()
	defer db.ingest.mu.Unlock()
	close(step)
	result := make(chan bool, 1)
	go func() { got, e := db.Query("s", 0, 2); result <- e == nil && len(got) == 1 && got[0].V == 7 }()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("missing published row")
		}
	case <-time.After(time.Second):
		t.Fatal("published reader blocked on admission")
	}
}
