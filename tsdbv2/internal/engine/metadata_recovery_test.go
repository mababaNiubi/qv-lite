package engine

import (
	"crypto/sha256"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func tableFileHashes(t *testing.T, dir string) map[string][sha256.Size]byte {
	t.Helper()
	files := make(map[string][sha256.Size]byte)
	err := filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err == nil {
			files[path] = sha256.Sum256(data)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestIncompleteTableCopyPreservesFiles(t *testing.T) {
	for _, missing := range [][]string{
		{"MANIFEST"}, {"SERIES"}, {"MANIFEST", "SERIES"},
		{"MANIFEST", "SERIES", "wal"}, {"MANIFEST", "SERIES", "data"},
	} {
		t.Run(strings.Join(missing, "+"), func(t *testing.T) {
			dir, backup := t.TempDir(), t.TempDir()
			opts := Options{Sync: Synced, FlushInterval: -1}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if err := db.Write("sensor", 1, 13); err != nil {
				t.Fatal(err)
			}
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := db.Write("sensor", 2, 17); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			db.abandon()
			for _, name := range missing {
				if err := os.Rename(filepath.Join(dir, name), filepath.Join(backup, name)); err != nil {
					t.Fatal(err)
				}
			}
			before := tableFileHashes(t, dir)
			if opened, err := Open(dir, opts); err == nil {
				opened.abandon()
				t.Error("opened table with missing metadata")
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected missing table file: %v", err)
			}
			if after := tableFileHashes(t, dir); !maps.Equal(before, after) {
				t.Fatalf("failed open changed the incomplete copy: files before %v, after %v", slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)))
			}
			for _, name := range missing {
				if err := os.Rename(filepath.Join(backup, name), filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			restored, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restored.Close() })
			rows, err := restored.Query("sensor", 1, 2)
			if err != nil || !slices.Equal(rows, []Sample{{1, 13}, {2, 17}}) {
				t.Fatalf("copied table lost archived or WAL rows: %v, %v", rows, err)
			}
		})
	}
}

func TestConcurrentFirstOpenAfterInterruptedInitialization(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		dir := t.TempDir()
		if interrupted {
			// SERIES and the empty data directory can exist before the first
			// manifest has been created. Retrying initialization must work.
			if err := os.WriteFile(filepath.Join(dir, "SERIES"), nil, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(dir, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		const contenders = 4
		type attempt struct {
			db  *DB
			err error
		}
		start := make(chan struct{})
		results := make(chan attempt, contenders)
		for range contenders {
			go func() {
				<-start
				db, err := Open(dir, Options{})
				results <- attempt{db, err}
			}()
		}
		close(start)
		owners := 0
		for range contenders {
			result := <-results
			if result.err == nil {
				owners++
				t.Cleanup(func() { _ = result.db.Close() })
			} else if !errors.Is(result.err, ErrTableInUse) {
				t.Errorf("interrupted=%t: unexpected contender error %v", interrupted, result.err)
			}
		}
		if owners != 1 {
			t.Fatalf("interrupted=%t: got %d owners", interrupted, owners)
		}
	}
}
