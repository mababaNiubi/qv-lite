package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func TestSharedCheckpointProtectsCatalogPrefix(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := store.CreateDatabase("factory")
	if err != nil {
		t.Fatal(err)
	}
	table, err := d.CreateFloatTable("pressure", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := table.WriteBatch([]Point{{"a", 1, 1}, {"b", 1, 2}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	td := filepath.Join(dir, "db-1", "t-1")
	path := filepath.Join(td, "SERIES")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := readManifest(filepath.Join(td, "MANIFEST"))
	if err != nil {
		t.Fatal(err)
	}
	if m.seriesBytes != uint64(len(original)) {
		t.Fatalf("checkpoint records %d bytes, have %d", m.seriesBytes, len(original))
	}
	if err := m.compact(); err != nil {
		t.Fatal(err)
	}
	m, err = readManifest(filepath.Join(td, "MANIFEST"))
	if err != nil || m.seriesBytes != uint64(len(original)) {
		t.Fatalf("compacted checkpoint %+v, %v", m, err)
	}

	record := original[sharedSeriesHeader:]
	last := sharedSeriesHeader + 8 + int(binary.LittleEndian.Uint32(record))
	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"missing-last-record", func(b []byte) []byte { return b[:last] }},
		{"incomplete-committed-record", func(b []byte) []byte { return b[:len(b)-1] }},
		{"complete-bad-crc", func(b []byte) []byte { b[last+4] ^= 1; return b }},
		{"duplicate-id", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[last+8:], 0)
			binary.LittleEndian.PutUint32(b[last+4:], crc32c(b[last+8:]))
			return b
		}},
		{"duplicate-name", func(b []byte) []byte {
			b[len(b)-1] = 'a'
			binary.LittleEndian.PutUint32(b[last+4:], crc32c(b[last+8:]))
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := tc.edit(bytes.Clone(original))
			if err := os.WriteFile(path, src, 0600); err != nil {
				t.Fatal(err)
			}
			got, err := openCatalog(path, 1, m.seriesBytes)
			if got != nil {
				got.close()
			}
			if !errors.Is(err, errCorrupt) {
				t.Fatalf("open returned %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(src, after) {
				t.Fatalf("damaged file changed: %v", err)
			}
		})
	}
}

func TestSharedTableReplayResolvesNamesBeforeRows(t *testing.T) {
	dir := t.TempDir()
	table, err := openSharedTable(dir, Options{}, 7, columncodec.Float64, &Database{})
	if err != nil {
		t.Fatal(err)
	}
	defer table.closeFiles()
	table.shared.cutoff = 10
	var f frameBuilder
	f.reset(10, 3)
	f.add(0, 11, false, 0, math.Copysign(0, -1))
	f.add(0, 9, false, 0, 1)
	f.add(0, 10, false, 0, 2)
	cols := f.finishShared(nil, 0)
	withName := func(name string) []byte {
		payload := append([]byte(nil), cols...)
		payload = binary.LittleEndian.AppendUint32(payload, 0)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(name)))
		payload = append(payload, name...)
		return binary.LittleEndian.AppendUint32(payload, uint32(8+len(name)))
	}
	if err := table.applySharedRecord(4, withName("temperature")); err != nil {
		t.Fatal(err)
	}
	if table.cat.resolve("temperature") == nil || table.write.active.Rows != 2 || table.write.active.maxSeq != 4 {
		t.Fatal("failed to recover new tag, live rows or shared checkpoint")
	}
	rows, _, _, _, _ := table.write.active.Lookup(0, true)
	if rows[0].TS != 11 || !math.Signbit(rows[0].Float64()) || rows[1] != floatRow(10, 2) {
		t.Fatalf("unexpected recovered values %v", rows)
	}
	if err := table.applySharedRecord(6, withName("humidity")); !errors.Is(err, errCorrupt) {
		t.Fatalf("expected a conflicting name to fail, got %v", err)
	}
}

func TestManagedTableOpenedAlone(t *testing.T) {
	dir := t.TempDir()
	table, err := openSharedTable(dir, Options{}, 17, columncodec.Float64, &Database{})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.closeFiles(); err != nil {
		t.Fatal(err)
	}
	if table, err := Open(dir, Options{}); !errors.Is(err, ErrManagedTable) {
		if table != nil {
			table.Close()
		}
		t.Fatalf("standalone open returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal")); !os.IsNotExist(err) {
		t.Fatalf("standalone open created a private WAL: %v", err)
	}
	if _, err := openSharedTable(dir, Options{}, 18, columncodec.Float64, &Database{}); !errors.Is(err, errCorrupt) {
		t.Fatalf("opening with a different table ID returned %v", err)
	}
}

func TestManagedManifestCompleteCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "MANIFEST")
	good := manifestFrame(&manRecord{watermark: 2, seriesBytes: sharedSeriesHeader})
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	if err := os.WriteFile(path, append(bytes.Clone(good), bad...), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readManagedManifest(path); !errors.Is(err, errCorrupt) {
		t.Fatalf("invalid complete checkpoint returned %v", err)
	}
	if err := os.WriteFile(path, append(bytes.Clone(good), bad[:len(bad)-1]...), 0600); err != nil {
		t.Fatal(err)
	}
	m, err := readManagedManifest(path)
	if err != nil || m.tornAt != int64(len(good)) || m.watermark != 2 {
		t.Fatalf("interrupted checkpoint = %+v, %v", m, err)
	}
}
