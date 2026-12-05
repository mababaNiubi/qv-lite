package tsdbv2

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestArchiveRollResumesNewestFile(t *testing.T) {
	dir := t.TempDir()
	open := func() *DB {
		t.Helper()
		db, err := Open(dir, Options{FlushInterval: -1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	appendPoint := func(ts int64) {
		t.Helper()
		if err := db.Write("a", ts, float64(ts)); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	db.parts.archives.roll = 1 // force an oversized extent into each new file
	appendPoint(1)
	appendPoint(2)
	paths := archiveFiles(t, dir)
	if len(paths) != 2 {
		t.Fatalf("after forced roll: %v", paths)
	}
	before, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	appendPoint(3)
	after, err := os.ReadFile(paths[0])
	if err != nil || !bytes.Equal(before, after) || len(archiveFiles(t, dir)) != 2 {
		t.Fatalf("resumed wrong archive: %v", err)
	}
	rows, err := db.Query("a", 1, 3)
	if err != nil || !slices.Equal(rows, []Sample{{1, 1}, {2, 2}, {3, 3}}) {
		t.Fatalf("rolled rows: %v %v", rows, err)
	}
}

func TestArchiveBrokenEnvelopePreservesLiveSiblings(t *testing.T) {
	dir, path, original := writeTestPart(t)
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write("sensor", 2, 3); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	both, err := os.ReadFile(path)
	if err != nil || len(both) <= len(original) {
		t.Fatal("second extent missing", err)
	}
	manifest := filepath.Join(dir, "MANIFEST")
	live, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int{0, len(original) + 28} {
		corrupt := bytes.Clone(both)
		corrupt[offset] ^= 1
		if err := os.WriteFile(path, corrupt, 0o644); err != nil {
			t.Fatal(err)
		}
		if opened, err := Open(dir, Options{}); err == nil {
			opened.Close()
			t.Fatal("opened with a missing committed extent")
		}
		for name, want := range map[string][]byte{manifest: live, path: corrupt} {
			got, err := os.ReadFile(name)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("failed recovery changed %s: %v", name, err)
			}
		}
	}
	if err := os.WriteFile(path, both, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	got, err := db.Query("sensor", 1, 2)
	if err != nil || !slices.Equal(got, []Sample{{1, 2}, {2, 3}}) {
		t.Fatalf("restored rows: %v %v", got, err)
	}
}

func TestStandaloneQVP2CompactsIntoArchive(t *testing.T) {
	dir, path, packed := writeTestPart(t)
	body := packed[archiveHeaderSize:]
	pid := binary.LittleEndian.Uint64(body[8:])
	id := binary.LittleEndian.Uint64(body[16:])
	old := filepath.Join(partitionDir(dir, pid), partName(id))
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, Options{MaxParts: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Write("sensor", 2, 4); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("sensor", 1, 2)
	if err != nil || !slices.Equal(rows, []Sample{{1, 2}, {2, 4}}) {
		t.Fatalf("merged rows: %v, %v", rows, err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) || len(archiveFiles(t, dir)) != 1 {
		t.Fatal("standalone extent not reclaimed", err)
	}
}

func TestArchiveSpillCopiesAndReleasesStagingFile(t *testing.T) {
	dir := t.TempDir()
	img := newPartImage(dir)
	t.Cleanup(func() { _ = img.close() })
	payload := bytes.Repeat([]byte{0x85}, imageMemoryLimit)
	if _, err := img.Write(payload); err != nil {
		t.Fatal(err)
	}
	if img.spill == nil || img.buf != nil {
		t.Fatal("large extent kept its payload in memory")
	}
	tmp := img.spill.Name()
	ref := partRef{id: 3, pid: 7}
	store := newArchiveStore(dir)
	defer store.handles.close()
	span, err := store.append(ref, img, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := img.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("staging file still present", err)
	}
	onDisk, err := os.ReadFile(span.file.path)
	if err != nil || !bytes.Equal(onDisk[:archiveHeaderSize], encodeArchiveHeader(ref, int64(len(payload)))) || !bytes.Equal(onDisk[archiveHeaderSize:], payload) {
		t.Fatal("spilled extent changed", err)
	}
}

func TestArchiveLargeExtentRoundTrip(t *testing.T) {
	const count = 600_000
	dir := t.TempDir()
	opts := Options{MemtableBytes: 128 << 20, FlushInterval: -1}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(29, 13))
	batch := make([]Point, 0, 2048)
	var last Sample
	for i := range count {
		v := rng.Float64()
		last = Sample{int64(i), v}
		batch = append(batch, Point{"noisy", int64(i), v})
		if len(batch) == cap(batch) || i == count-1 {
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	tmp, files, _, _ := layout(dir)
	if len(files) != 1 || len(tmp) != 0 {
		t.Fatalf("spilled flush left %v %v", files, tmp)
	}
	st, err := os.Stat(filepath.Join(dir, files[0]))
	if err != nil || st.Size() <= imageMemoryLimit {
		t.Fatalf("fixture did not spill: %v %v", st, err)
	}
	db, err = Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := db.QueryLatest("noisy")
	if err != nil || !ok || got != last {
		t.Fatalf("reopened spilled extent: %v %t %v, want %v", got, ok, err, last)
	}
	rng = rand.New(rand.NewPCG(29, 13))
	for from := 0; from < count; from += 8192 {
		rows, err := db.Query("noisy", int64(from), int64(min(from+8192, count))-1)
		if err != nil || len(rows) != min(8192, count-from) {
			t.Fatalf("range at %d: %d rows, %v", from, len(rows), err)
		}
		for i, r := range rows {
			if r != (Sample{int64(from + i), rng.Float64()}) {
				t.Fatalf("bad spilled row at %d", from+i)
			}
		}
	}
}
