package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb/qvp"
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
			db, err := openTestTable(dir, opts)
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
			reopened, err := openTestTable(dir, opts)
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
	db, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write("sensor", 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	path = db.view.current.Load().parts[0].path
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
	data[archiveHeaderSize+qvp.HeaderSize+8] ^= 1 // frame checksum, directory remains readable
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := openTestTable(dir, Options{})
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

func TestUnknownPartVersionPreservesFiles(t *testing.T) {
	for _, version := range []byte{2, 3, 4, 5, 6, 7, 8, 9, qvp.Version + 1} {
		dir, path, data := writeTestPart(t)
		data[archiveHeaderSize+4] = version
		binary.LittleEndian.PutUint32(data[archiveHeaderSize+76:], crc32c(data[archiveHeaderSize:archiveHeaderSize+76]))
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		manifest := filepath.Join(testTableDir(dir), "MANIFEST")
		// A successful Open would both compact this log and trim the torn tail.
		log, err := os.OpenFile(manifest, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		records := bytes.Repeat(manifestFrame(&manRecord{}), manifestRewriteAt+1)
		if _, err := log.Write(append(records, 0xff, 0xfe)); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if db, err := openTestTable(dir, Options{}); err == nil {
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

}
func TestDamagedPartVersionByteIsQuarantined(t *testing.T) {
	dir, path, data := writeTestPart(t)
	data[archiveHeaderSize+4] ^= 1 // the modified header still carries its original checksum
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if db.DamagedParts() != 1 || db.PartCount() != 0 {
		t.Fatalf("damaged header: %d damaged, %d live", db.DamagedParts(), db.PartCount())
	}
}

func TestUnavailablePartCanBeRestored(t *testing.T) {
	dir, path, _ := writeTestPart(t)
	if err := os.Rename(path, path+".offline"); err != nil {
		t.Fatal(err)
	}
	if db, err := openTestTable(dir, Options{}); err == nil {
		db.Close()
		t.Fatal("opened a table with a missing committed part")
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("open error: %v", err)
	}
	if err := os.Rename(path+".offline", path); err != nil {
		t.Fatal(err)
	}
	db, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	got, ok, err := db.QueryLatest("sensor")
	if err != nil || !ok || got != (Sample{1, 2}) {
		t.Fatalf("restored committed part: %v, %t, %v", got, ok, err)
	}
}
func TestPriorTickLayoutReopen(t *testing.T) {
	dir, path, data := writeTestPart(t)
	// A one-point short group has identical bytes in both versions.
	if data[archiveHeaderSize+4] != 11 {
		t.Fatal("new parts must signal the new layout")
	}
	data[archiveHeaderSize+4] = 10
	binary.LittleEndian.PutUint32(data[archiveHeaderSize+76:], crc32c(data[archiveHeaderSize:archiveHeaderSize+76]))
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	db, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	points, err := db.Query("sensor", 1, 1)
	if err != nil || len(points) != 1 || points[0].V != 2 {
		t.Fatalf("%v %v", points, err)
	}
}
