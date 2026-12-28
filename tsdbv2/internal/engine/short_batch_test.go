package engine

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestShortBatchMixedRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MaxParts: 2, FlushInterval: -1}
	open := func() *Table {
		db, err := openTestTable(dir, opts)
		contractOK(t, err)
		t.Cleanup(func() { db.abandon() })
		return db
	}
	db := open()
	contractOK(t, db.WriteBatch([]Point{{"a", 1, 1}, {"a", 2, 2}, {"a", 3, 3}}))
	contractOK(t, db.Flush())
	contractOK(t, db.WriteBatch([]Point{{"a", 2, 22}, {"b", 7, math.Float64frombits(0x7ff8000000001234)}}))
	contractOK(t, db.Flush())
	contractOK(t, db.WriteBatch([]Point{{"a", 4, 4}, {"b", 8, math.Copysign(0, -1)}}))
	contractOK(t, db.Sync())
	db.abandon()
	db = open()
	parts := db.view.current.Load().parts
	if len(parts) != 2 || !parts[0].shortGroups || parts[1].shortGroups {
		t.Fatal("expected both formats")
	}
	for i := 0; i < 3; i++ {
		a, err := db.Query("a", 0, 9)
		contractOK(t, err)
		b, err := db.Query("b", 7, 8)
		contractOK(t, err)
		if len(a) != 4 || a[1].V != 22 || a[3].V != 4 || len(b) != 2 || math.Float64bits(b[0].V) != 0x7ff8000000001234 || math.Float64bits(b[1].V) != 1<<63 {
			t.Fatal(a, b)
		}
		switch i {
		case 0:
			contractOK(t, db.Flush())
			waitAsyncMerges(t, db, 10*time.Second)
			if db.PartCount() != 1 {
				t.Fatal("no mixed merge")
			}
		case 1:
			contractOK(t, db.Close())
			db = open()
		}
	}
	contractOK(t, db.Close())
}

func TestShortBatchRejectLegacyHeader(t *testing.T) {
	dir, path, data := writeTestPart(t)
	h := data[archiveHeaderSize:][:qvp.HeaderSize]
	if h[4] != qvp.Version {
		t.Fatal("short version")
	}
	h[4] = qvp.LegacyVersion
	binary.LittleEndian.PutUint32(h[76:], crc32c(h[:76]))
	contractOK(t, os.WriteFile(path, data, 0644))
	db, err := openTestTable(dir, Options{})
	contractOK(t, err)
	defer db.Close()
	if _, err = db.Query("sensor", 0, 9); !errors.Is(err, errCorrupt) {
		t.Fatal(err)
	}
}
