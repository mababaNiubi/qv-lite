package tsdb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// A tag longer than the meta file's uint16 length field used to wrap, corrupt
// the tag dictionary on the next open, drop every tag registered after it and
// permanently trip ErrorWALDataCorruption on flush.
func TestLongTagRejected(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Config{Path: dir}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_000_000_000_000)
	long := strings.Repeat("L", maxTagLen+1)
	if ok, werr := db.Write("", long, base, variant.NewInt64(1)); ok || !errors.Is(werr, ErrorTagTooLong) {
		t.Fatalf("Write with %d-byte tag = (%v, %v), want (false, %v)", len(long), ok, werr, ErrorTagTooLong)
	}
	if n, werr := db.WriteBatch("", []TagPoint{{Tag: long, Timestamp: base, Value: variant.NewInt64(1)}}); n != 0 || !errors.Is(werr, ErrorTagTooLong) {
		t.Fatalf("WriteBatch with long tag = (%d, %v), want (0, %v)", n, werr, ErrorTagTooLong)
	}
	if ok, werr := db.Write("", "normal", base, variant.NewInt64(2)); werr != nil || !ok {
		t.Fatalf("normal write after rejection: ok=%v err=%v", ok, werr)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after rejected tag: %v", err)
	}

	db2, err := Open(Config{Path: dir}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	pts, err := db2.QueryAll("", "normal", base-1, base+1, nil)
	if err != nil {
		t.Fatalf("QueryAll after reopen: %v", err)
	}
	if len(pts) != 1 {
		t.Fatalf("normal tag has %d points after reopen, want 1", len(pts))
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// MaxFileNumber = 1 leaves the WAL unable to rotate (NeedFlush is len > 1), so
// the single file fills and every later write latches ErrorWALCacheFull. The
// setting is normalized to 2.
func TestMaxFileNumberOneStillDrains(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		Path:         dir,
		WalConfig:    WalConfig{MaxFileSize: 2048, MaxBufferBatchSize: 64, MaxFileNumber: 1},
		IngestConfig: IngestConfig{MaxBatchSize: 64, FlushIntervalMs: 1},
	}
	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	const n = 2000
	base := int64(1_700_000_000_000_000_000)
	for i := 0; i < n; i++ {
		ok, werr := db.Write("", "t", base+int64(i), variant.NewInt64(int64(i)))
		if werr != nil || !ok {
			t.Fatalf("write %d: ok=%v err=%v", i, ok, werr)
		}
	}
	time.Sleep(50 * time.Millisecond)
	pts, err := db.QueryAll("", "t", base-1, base+n, nil)
	if err != nil {
		t.Fatalf("QueryAll: %v", err)
	}
	if len(pts) != n {
		t.Fatalf("visible %d points, want %d", len(pts), n)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db2, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	pts, err = db2.QueryAll("", "t", base-1, base+n, nil)
	if err != nil {
		t.Fatalf("QueryAll after reopen: %v", err)
	}
	if len(pts) != n {
		t.Fatalf("after reopen: %d points, want %d", len(pts), n)
	}
}

// Table names are directory names: separators and parent references would
// place a table's files outside the database directory.
func TestInvalidTableNamesRejected(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, name := range []string{"", ".", "..", "../escape", "a/b", `a\b`, "a\x00b"} {
		err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: name, Type: ColumnTypeInt}})
		if !errors.Is(err, ErrorInvalidTableName) {
			t.Fatalf("CreateTable(%q) = %v, want %v", name, err, ErrorInvalidTableName)
		}
	}
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "ok_name", Type: ColumnTypeInt}}); err != nil {
		t.Fatalf("valid table name rejected: %v", err)
	}
}
