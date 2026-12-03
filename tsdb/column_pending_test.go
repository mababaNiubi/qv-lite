package tsdb

import (
	"context"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// typeChangeCfg forces a segment encode shortly after each committed batch.
func typeChangeCfg(dir string) Config {
	return Config{
		Path:      dir,
		WalConfig: WalConfig{MaxFileSize: 256, MaxBufferBatchSize: 128},
	}
}

// churn writes one point per timer tick so pending batches commit and the
// completed WAL files are encoded without relying on a query barrier.
func churn(t *testing.T, db *DB, tag string, startTms int64, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		ok, err := db.Write("", tag, startTms+int64(i)*1000, variant.NewInt64(int64(1000+i)))
		if err != nil || !ok {
			t.Fatalf("churn write %d: ok=%v err=%v", i, ok, err)
		}
		time.Sleep(8 * time.Millisecond)
	}
}

// A type-changed point that is the last entry of its tag in a flushed WAL file
// is rejected by the encoder and parked in memory. The flush must encode that
// pending pair before truncating the WAL, otherwise an accepted point is lost.
func TestTypeChangeLastPendingPointSurvivesFlush(t *testing.T) {
	dir := t.TempDir()
	cfg := typeChangeCfg(dir)
	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UnixNano() - int64(time.Hour)
	strTms := base + 500_000_000

	for i := 0; i < 300; i++ {
		if ok, werr := db.Write("", "a", base+int64(i), variant.NewInt64(int64(i))); werr != nil || !ok {
			t.Fatalf("int write %d: ok=%v err=%v", i, ok, werr)
		}
	}
	if ok, werr := db.Write("", "a", strTms, variant.NewString("changed")); werr != nil || !ok {
		t.Fatalf("string write: ok=%v err=%v", ok, werr)
	}
	churn(t, db, "b", base+600_000_000, 40)

	check := func(label string, db *DB) {
		t.Helper()
		pts, qerr := db.QueryAll("", "a", strTms-1, strTms+1, nil)
		if qerr != nil {
			t.Fatalf("%s: QueryAll: %v", label, qerr)
		}
		if len(pts) != 1 || pts[0].V.AsString() != "changed" {
			t.Fatalf("%s: tag a at %d = %v, want one \"changed\" point", label, strTms, pts)
		}
	}
	check("in-process", db)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	db2, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	check("after reopen", db2)
}

// Timestamp 0 is a valid point; the pending-pair slot must not use it as the
// "empty" sentinel, or a type change at ts=0 is dropped at flush time.
func TestTypeChangeAtTimestampZeroSurvivesFlush(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(typeChangeCfg(dir), context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if ok, werr := db.Write("", "z", 0, variant.NewInt64(1)); werr != nil || !ok {
		t.Fatalf("int@0: ok=%v err=%v", ok, werr)
	}
	if ok, werr := db.Write("", "z", 0, variant.NewString("s")); werr != nil || !ok {
		t.Fatalf("string@0: ok=%v err=%v", ok, werr)
	}
	churn(t, db, "b", 1_000_000, 40)

	pts, err := db.QueryAll("", "z", 0, 0, nil)
	if err != nil {
		t.Fatalf("QueryAll: %v", err)
	}
	if len(pts) != 2 {
		t.Fatalf("tag z at ts=0 = %v, want 2 points (int 1 and string s)", pts)
	}
	var gotInt, gotString bool
	for _, p := range pts {
		if v, err := p.V.AsInt64(); err == nil && v == 1 {
			gotInt = true
		}
		if p.V.AsString() == "s" {
			gotString = true
		}
	}
	if !gotInt || !gotString {
		t.Fatalf("tag z at ts=0 = %v, want both the int and the string", pts)
	}
}
