package engine

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// A merge either fails before the write or loses the acknowledgement of a
// successful sync. All original flushes pass through to the real MANIFEST.
type mergeFaultFile struct {
	manifestFile
	complete bool
	merging  bool
	failure  error
}

func (f *mergeFaultFile) Write(frame []byte) (int, error) {
	var rec manRecord
	if err := rec.decode(frame[8:]); err != nil {
		return 0, err
	}
	f.merging = len(rec.removes) > 0 && len(rec.adds) > 0
	if f.merging && !f.complete {
		return 0, f.failure
	}
	return f.manifestFile.Write(frame)
}

func (f *mergeFaultFile) Sync() error {
	if err := f.manifestFile.Sync(); err != nil {
		return err
	}
	if f.merging {
		return f.failure
	}
	return nil
}

func TestMergeManifestFailureRecovery(t *testing.T) {
	for _, complete := range []bool{false, true} {
		t.Run(fmt.Sprintf("complete_%t", complete), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1, Sync: Synced, MaxParts: 32}
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.abandon()
			path := db.man.path
			injected := errors.New("injected merge manifest error")
			db.man.mu.Lock()
			db.man.f = &mergeFaultFile{manifestFile: db.man.f, complete: complete, failure: injected}
			db.man.mu.Unlock()
			for i := 1; i <= 8; i++ {
				if err := db.Write("s", int64(i), float64(i)); err != nil {
					t.Fatal(err)
				}
				if err := db.Flush(); err != nil && !errors.Is(err, injected) {
					t.Fatal(err)
				}
			}
			deadline := time.Now().Add(5 * time.Second)
			for db.mergeErr() == nil && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if !errors.Is(db.mergeErr(), injected) {
				t.Fatalf("merge error %v", db.mergeErr())
			}
			if !errors.Is(db.err(), injected) {
				t.Fatalf("table failure: %v", db.err())
			}
			db.abandon()
			m, err := readManifest(path)
			if err != nil {
				t.Fatal(err)
			}
			want := 8
			if complete {
				want = 1
			}

			if len(m.live) != want || m.watermark != 8 {
				t.Fatalf("live=%v watermark=%d", m.live, m.watermark)
			}
			for attempt := 1; attempt <= 2; attempt++ {
				r, err := openTestTable(dir, opts)
				if err != nil {
					t.Errorf("open %d: %v", attempt, err)
					continue
				}
				if files := archiveFiles(t, dir); len(files) != 1 {
					t.Errorf("after recovery: %v", files)
				}
				rows, err := r.Query("s", 0, 8)
				if err != nil || len(rows) != 8 {
					t.Errorf("open %d rows=%v err=%v", attempt, rows, err)
				} else {
					for i, v := range rows {
						if v.Tms != int64(i+1) || v.V != float64(i+1) {
							t.Errorf("bad row %+v", v)
						}
					}
				}
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
