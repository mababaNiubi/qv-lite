package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestDirectoryTimeOrderForSingleSeries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		secondSID uint32
		start     int64
		corrupt   bool
	}{
		{"next window", 7, 21, false},
		{"touching groups", 7, 20, true},
		{"time moves back", 7, 3, true},
		{"next series starts earlier", 8, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var d qvp.Directory
			d.Add(7, 7, 10, 20, 2, 0, 0, 12)
			d.Add(tc.secondSID, tc.secondSID, tc.start, tc.start+10, 2, 0, 12, 12)
			if err := d.ValidateFrames(1); (err != nil) != tc.corrupt {
				t.Fatalf("validateFrames returned %v, corrupt=%t", err, tc.corrupt)
			}
		})
	}
}

func TestCompressedDirectoryPreservesSmallGroups(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	db, err := openTestTable(dir, opts)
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
	p := db.view.current.Load().parts[0]
	if p.dir.N != groups {
		t.Fatalf("got %d groups, want %d", p.dir.N, groups)
	}
	tail := Point{"cpu", points[len(points)-1].Timestamp + 1, 42}
	if err := db.Write(tail.Tag, tail.Timestamp, tail.Value); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(p.path)
	if err != nil {
		t.Fatal(err)
	}
	body := archive[archiveHeaderSize : archiveHeaderSize+p.size]
	second := archive[archiveHeaderSize+p.size:]
	if len(second) < archiveHeaderSize+qvp.HeaderSize || second[archiveHeaderSize+4] != qvp.Version ||
		binary.LittleEndian.Uint32(second[archiveHeaderSize+72:]) != 0 {
		t.Fatal("expected a plain directory after the compressed extent in the same archive")
	}
	field := binary.LittleEndian
	stored, raw := field.Uint32(body[64:]), field.Uint32(body[72:])
	if body[4] != qvp.LegacyVersion || stored == 0 || stored*2 >= raw {
		t.Fatalf("directory version %d, stored %d bytes, raw %d", body[4], stored, raw)
	}
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	points = append(points, tail)
	got, err := reopened.Query("cpu", 0, tail.Timestamp)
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
