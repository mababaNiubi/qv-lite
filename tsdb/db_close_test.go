package tsdb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// A closed database must not accept writes. Previously the default table was
// recreated on demand, so the point was accepted, made durable, and leaked a
// batcher goroutine plus file handles.
func TestWriteAfterCloseRejected(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Config{Path: dir}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_000_000_000_000)
	if ok, werr := db.Write("", "t", base, variant.NewInt64(1)); werr != nil || !ok {
		t.Fatalf("pre-close write: ok=%v err=%v", ok, werr)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if ok, werr := db.Write("", "t", base+1, variant.NewInt64(2)); ok || !errors.Is(werr, ErrorWALClose) {
		t.Fatalf("Write after Close = (%v, %v), want (false, %v)", ok, werr, ErrorWALClose)
	}
	if n, werr := db.WriteBatch("", []TagPoint{{Tag: "t", Timestamp: base + 2, Value: variant.NewInt64(3)}}); n != 0 || !errors.Is(werr, ErrorWALClose) {
		t.Fatalf("WriteBatch after Close = (%d, %v), want (0, %v)", n, werr, ErrorWALClose)
	}

	db2, err := Open(Config{Path: dir}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	pts, err := db2.QueryAll("", "t", base-1, base+3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != 1 {
		t.Fatalf("after reopen: %d points, want only the pre-close point", len(pts))
	}
}

// Close racing with writers must not lose accepted points and a later query on
// the closed handle must not panic. The old check-then-append let a writer slip
// into a buffer swapped by Close's final freeze; the stranded point made the
// visibility barrier send on the closed queue channel.
func TestCloseWithConcurrentWriters(t *testing.T) {
	const rounds = 3
	for round := 0; round < rounds; round++ {
		dir := t.TempDir()
		db, err := Open(Config{Path: dir}, context.Background())
		if err != nil {
			t.Fatal(err)
		}
		base := int64(1_700_000_000_000_000_000)
		var accepted atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				ts := base + int64(w)<<40
				for {
					ok, werr := db.Write("", "t", ts, variant.NewInt64(ts))
					if werr != nil {
						return
					}
					if ok {
						accepted.Add(1)
					}
					ts++
				}
			}(w)
		}
		time.Sleep(30 * time.Millisecond)
		closeErr := db.Close()
		wg.Wait()
		if closeErr != nil {
			t.Fatalf("round %d: Close: %v", round, closeErr)
		}
		if ok, werr := db.Write("", "t", base+1, variant.NewInt64(1)); ok || !errors.Is(werr, ErrorWALClose) {
			t.Fatalf("round %d: Write after Close = (%v, %v), want ErrorWALClose", round, ok, werr)
		}

		// A query on the closed handle must return, not panic.
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("round %d: query after Close panicked: %v", round, r)
				}
			}()
			_, _ = db.QueryAll("", "t", base-1, base+int64(1)<<50, nil)
		}()

		db2, err := Open(Config{Path: dir}, context.Background())
		if err != nil {
			t.Fatalf("round %d: reopen: %v", round, err)
		}
		pts, err := db2.QueryAll("", "t", base-1, base+int64(1)<<50, nil)
		if err != nil {
			_ = db2.Close()
			t.Fatalf("round %d: QueryAll after reopen: %v", round, err)
		}
		seen := make(map[int64]struct{}, len(pts))
		for _, p := range pts {
			if _, dup := seen[p.Tms]; dup {
				_ = db2.Close()
				t.Fatalf("round %d: timestamp %d persisted twice", round, p.Tms)
			}
			seen[p.Tms] = struct{}{}
		}
		if got, want := int64(len(pts)), accepted.Load(); got != want {
			_ = db2.Close()
			t.Fatalf("round %d: %d writes returned (true,nil) but %d points survived Close", round, want, got)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("round %d: close reopened: %v", round, err)
		}
	}
}
