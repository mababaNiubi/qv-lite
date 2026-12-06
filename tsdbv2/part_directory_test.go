package tsdbv2

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"testing"
	"time"
)

func TestCompressedDirectoryPreservesSmallGroups(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const groups = 256
	points := make([]Point, groups*512)
	for i := range points {
		points[i] = Point{"cpu", int64(i) * int64(time.Millisecond), float64(i) / 100}
	}
	if err := db.WriteBatch(points); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	p := db.snap.Load().parts[0]
	if p.dir.n != groups {
		t.Fatalf("got %d groups, want %d", p.dir.n, groups)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(p.path)
	if err != nil {
		t.Fatal(err)
	}
	body := archive[archiveHeaderSize:]
	field := binary.LittleEndian
	stored, raw := field.Uint32(body[64:]), field.Uint32(body[72:])
	if body[4] != 3 || stored == 0 || stored*2 >= raw {
		t.Fatalf("directory version %d, stored %d bytes, raw %d", body[4], stored, raw)
	}
	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Query("cpu", 0, points[len(points)-1].Timestamp)
	if err != nil || len(got) != len(points) {
		t.Fatalf("reopened: %d rows, %v", len(got), err)
	}
	for i, r := range got {
		if r != (Sample{points[i].Timestamp, points[i].Value}) {
			t.Fatalf("row %d: %+v", i, r)
		}
	}
	// Recompute the header checksum so the reader must validate the
	// declared expansion itself, both before and after decompression.
	for _, bad := range []uint32{0, raw - 1, 1 << 30} {
		img := bytes.Clone(body)
		field.PutUint32(img[72:], bad)
		field.PutUint32(img[76:], crc32c(img[:76]))
		damaged := &part{id: p.id, pid: p.pid, size: int64(len(img)), f: bytes.NewReader(img), dec: reopened.parts.decoder}
		if err := damaged.loadIndex(); !errors.Is(err, errCorrupt) {
			t.Fatalf("invalid expanded size %d: %v", bad, err)
		}
	}
}
