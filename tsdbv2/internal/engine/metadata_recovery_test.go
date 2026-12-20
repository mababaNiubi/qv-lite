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
		{"MANIFEST", "SERIES", "data"},
	} {
		t.Run(strings.Join(missing, "+"), func(t *testing.T) {
			dir, backup := t.TempDir(), t.TempDir()
			opts := Options{Sync: Synced, FlushInterval: -1}
			db, err := openTestTable(dir, opts)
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
				if err := os.Rename(filepath.Join(db.dir, name), filepath.Join(backup, name)); err != nil {
					t.Fatal(err)
				}
			}
			before := tableFileHashes(t, dir)
			if opened, err := openTestTable(dir, opts); err == nil {
				opened.abandon()
				t.Error("opened table with missing metadata")
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected missing table file: %v", err)
			}
			if after := tableFileHashes(t, dir); !maps.Equal(before, after) {
				t.Fatalf("failed open changed the incomplete copy: files before %v, after %v", slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)))
			}
			for _, name := range missing {
				if err := os.Rename(filepath.Join(backup, name), filepath.Join(db.dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			restored, err := openTestTable(dir, opts)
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
			// 首次创建实例时，中断可能只写入了部分目录头。
			if err := os.WriteFile(filepath.Join(dir, "CATALOG"), []byte("QVDB0"), 0644); err != nil {
				t.Fatal(err)
			}
		}
		const contenders = 4
		type attempt struct {
			db  *Table
			err error
		}
		start := make(chan struct{})
		results := make(chan attempt, contenders)
		for range contenders {
			go func() {
				<-start
				db, err := openTestTable(dir, Options{})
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

func TestRejectPreviousCatalogWithoutModification(t *testing.T) {
	for _, name := range []string{"CATALOG", "SERIES"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, name), []byte("QVDB0001"), 0644); err != nil {
				t.Fatal(err)
			}
			before := tableFileHashes(t, root)
			if s, err := OpenStore(root, Options{}); err == nil {
				s.Close()
				t.Fatal("opened previous storage layout")
			}
			if !maps.Equal(before, tableFileHashes(t, root)) {
				t.Fatal("failed open changed files")
			}
		})
	}
}
