package tsdbv2

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestParallelPartCompression(t *testing.T) {
	for _, tc := range []struct {
		name       string
		partitions int
	}{
		{"frames", 1},
		{"partitions", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{CompressWorkers: 2, FlushInterval: -1}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			const rows = 20_000 // several frames of non-repeating values per part
			rng := rand.New(rand.NewPCG(7, 11))
			var want []Sample
			batch := make([]Point, rows)
			for pid := 0; pid < tc.partitions; pid++ {
				for i := range batch {
					ts := int64(pid)*int64(time.Hour) + int64(i)
					value := rng.Float64()
					batch[i] = Point{"sensor", ts, value}
					want = append(want, Sample{ts, value})
				}
				if err := db.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { reopened.Close() })
			if reopened.PartCount() != tc.partitions {
				t.Fatalf("got %d parts, want %d", reopened.PartCount(), tc.partitions)
			}
			got, err := reopened.Query("sensor", 0, want[len(want)-1].Tms)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("parallel flush read back %d rows, want %d in order, error %v", len(got), len(want), err)
			}
		})
	}
}

// A committed one-point part lets the tests change precisely one layer of
// its format without involving the WAL or the in-memory latest cache.
func writeTestPart(t *testing.T) (dir, path string, data []byte) {
	t.Helper()
	dir = t.TempDir()
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write("sensor", 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	path = db.snap.Load().parts[0].path
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return dir, path, data
}

func TestPartFrameErrorReachesLatest(t *testing.T) {
	dir, path, data := writeTestPart(t)
	data[partHeaderSize+8] ^= 1 // frame checksum, directory remains readable
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Query("sensor", 1, 1); err == nil {
		t.Fatal("range query accepted a frame with a bad checksum")
	}
	if _, _, err := db.QueryLatest("sensor"); err == nil {
		t.Fatal("latest query hid the frame read error")
	}
}

func TestLegacyParallelPartReadback(t *testing.T) {
	// Captured from the original two-worker writer. The first row group in a
	// queued frame was indexed with the number of frames already written.
	dir, path, _ := writeTestPart(t)
	fixture, err := os.ReadFile(filepath.Join("testdata", "qvp2-v1-parallel.part"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, fixture, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	const n = 20_000
	got, err := db.Query("sensor", 0, n-1)
	if err != nil || len(got) != n {
		t.Fatalf("old parallel part: %d rows, error %v", len(got), err)
	}
	values := []float64{math.Pi, -math.E, 3.0 / 7}
	for i, row := range got {
		if row.Tms != int64(i) || row.V != values[i%len(values)] {
			t.Fatalf("old parallel part row %d: %v", i, row)
		}
	}
}

func TestUnknownPartVersionPreservesFiles(t *testing.T) {
	dir, path, data := writeTestPart(t)
	data[4] = partVersion + 1
	binary.LittleEndian.PutUint32(data[76:], crc32c(data[:76]))
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(dir, "MANIFEST")
	before, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if db, err := Open(dir, Options{}); err == nil {
		db.Close()
		t.Fatal("opened a database with an unsupported part version")
	} else if !errors.Is(err, ErrUnsupportedPartVersion) {
		t.Fatalf("unexpected open error: %v", err)
	}
	for file, want := range map[string][]byte{path: data, manifest: before} {
		got, err := os.ReadFile(file)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("unsupported version changed %s: %v", file, err)
		}
	}
}

func TestDamagedPartVersionByteIsQuarantined(t *testing.T) {
	dir, path, data := writeTestPart(t)
	data[4] ^= 1 // a damaged v1 header still carries its original checksum
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if db.DamagedParts() != 1 || db.PartCount() != 0 {
		t.Fatalf("damaged header: %d damaged, %d live", db.DamagedParts(), db.PartCount())
	}
}
