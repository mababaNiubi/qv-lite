package engine

import (
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestStoreRecoveryInterleavedDatabases(t *testing.T) {
	const childDir = "QV2_SHARED_DB_CRASH_DIR"
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1}
	if dir := os.Getenv(childDir); dir != "" {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		west, err := s.CreateDatabase("west")
		if err != nil {
			t.Fatal(err)
		}
		east, err := s.CreateDatabase("east")
		if err != nil {
			t.Fatal(err)
		}
		a, err := west.CreateFloatTable("meters", 0)
		if err != nil {
			t.Fatal(err)
		}
		b, err := west.CreateFloatTable("state", 2)
		if err != nil {
			t.Fatal(err)
		}
		c, err := east.CreateFloatTable("meters", 0)
		if err != nil {
			t.Fatal(err)
		}
		write := func(tab FloatTable, ts int64, v float64) {
			t.Helper()
			if err := tab.Write("pump", ts, v); err != nil {
				t.Fatal(err)
			}
			if err := tab.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		write(a, 1, 10)
		write(b, 0, 999)
		write(b, 1, 12.345)
		if _, err := b.Expire(1); err != nil {
			t.Fatal(err)
		}
		write(a, 2, 20)
		write(c, 1, 100)
		if err := a.Flush(); err != nil {
			t.Fatal(err)
		}
		os.Exit(29) // B and C still depend on their respective shared journals.
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreRecoveryInterleavedDatabases$", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	output, err := cmd.CombinedOutput()
	var child *exec.ExitError
	if !errors.As(err, &child) || child.ExitCode() != 29 {
		t.Fatalf("child: %v\n%s", err, output)
	}
	// CATALOG and TABLES are the source of truth, including table precision.
	opts.FloatPrecision = 7
	for attempt := 0; attempt < 2; attempt++ {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			db, table string
			want      []Sample
		}{
			{"east", "meters", []Sample{{1, 100}}},
			{"west", "meters", []Sample{{1, 10}, {2, 20}}},
			{"west", "state", []Sample{{1, 12.35}}},
		} {
			db, err := s.Database(tc.db)
			if err != nil {
				t.Fatal(err)
			}
			tab, err := db.FloatTable(tc.table)
			if err != nil {
				t.Fatal(err)
			}
			got, err := tab.Query("pump", 0, 100)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("%s/%s reopen %d = %v, %v; want %v", tc.db, tc.table, attempt, got, err, tc.want)
			}
			last, ok, err := tab.QueryLatest("pump")
			if err != nil || !ok || last != tc.want[len(tc.want)-1] {
				t.Fatalf("%s/%s latest = %+v, %v, %v", tc.db, tc.table, last, ok, err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"db-1/t-1/wal", "db-1/t-2/wal", "db-2/t-1/wal"} {
		if _, err := os.Stat(filepath.Join(dir, path)); !os.IsNotExist(err) {
			t.Fatalf("unexpected table WAL %s: %v", path, err)
		}
	}
}

func TestStoreCatalogOwnershipAndIncompleteCopy(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if second, err := OpenStore(dir, Options{}); err == nil {
		second.Close()
		t.Fatal("opened store twice")
	}
	for _, name := range []string{"east", "west"} {
		d, err := s.CreateDatabase(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.CreateFloatTable("temperature", 0); err != nil {
			t.Fatal(err)
		}
		if _, err := d.CreateFloatTable("temperature", 0); !errors.Is(err, ErrCatalogExists) {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "db-1", "t-1", "MANIFEST")
	if err := os.Rename(missing, missing+".backup"); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Database("east"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incomplete database: %v", err)
	}
	d, err := s.Database("west")
	if err != nil {
		t.Fatal(err)
	}
	if len(d.open) != 0 {
		t.Fatal("clean cold table opened eagerly")
	}
	tab, err := d.FloatTable("temperature")
	if err != nil {
		t.Fatal(err)
	}
	if err = tab.Write("tag", 1, 1); err != nil {
		t.Fatal(err)
	}
}

func TestStoreCatalogPartialAndCorruptTail(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		dir := t.TempDir()
		s, err := OpenStore(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.CreateDatabase("durable"); err != nil {
			t.Fatal(err)
		}
		if _, err = s.CreateDatabase("later"); err != nil {
			t.Fatal(err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "CATALOG")
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if corrupt {
			// Corrupt a complete length header, leaving its checksum intact.
			old := slices.Clone(before)
			before[8] ^= 0x80
			if err = os.WriteFile(path, before, 0644); err != nil {
				t.Fatal(err)
			}
			if bad, err := OpenStore(dir, Options{}); err == nil {
				bad.Close()
				t.Fatal("accepted corrupt catalog")
			}
			after, err := os.ReadFile(path)
			if err != nil || !slices.Equal(before, after) {
				t.Fatal("failed open altered catalog", err)
			}
			if err = os.WriteFile(path, old, 0644); err != nil {
				t.Fatal(err)
			}
		} else {
			if err = os.WriteFile(path, append(slices.Clone(before), 1, 2, 3), 0644); err != nil {
				t.Fatal(err)
			}
		}
		s, err = OpenStore(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Database("durable"); err != nil {
			t.Fatal(err)
		}
		if _, err = s.Database("later"); err != nil {
			t.Fatal(err)
		}
		if _, err = s.CreateDatabase("next"); err != nil {
			t.Fatal(err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreRejectsForeignDatabaseDirectory(t *testing.T) {
	roots := []string{t.TempDir(), t.TempDir()}
	for _, root := range roots {
		s, err := OpenStore(root, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.CreateDatabase("plant"); err != nil {
			t.Fatal(err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Both stores allocated db-1, and both database names are identical.
	// Directory identity has to be checked before recovering or creating WAL.
	local := filepath.Join(roots[0], "db-1")
	if err := os.Rename(local, local+".saved"); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(roots[1], "db-1")
	if err := os.Rename(foreign, local); err != nil {
		t.Fatal(err)
	}
	before := tableFileHashes(t, local)
	s, err := OpenStore(roots[0], Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Database("plant"); !errors.Is(err, errCorrupt) {
		t.Fatalf("foreign directory opened: %v", err)
	}
	after := tableFileHashes(t, local)
	if !maps.Equal(before, after) {
		t.Fatal("failed open modified the foreign database")
	}
}

func TestStoreRejectsColdTableWithIncompleteSeries(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err := d.CreateFloatTable("meter", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = table.Write("pressure", 42, 1); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "db-1", "t-1", "SERIES")
	if err = os.Truncate(path, seriesFileHeaderSize); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Database("plant"); !errors.Is(err, errCorrupt) {
		t.Fatalf("trusted incomplete series checkpoint: %v", err)
	}
}
