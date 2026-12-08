package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestExpireDoesNotRepublishRows(t *testing.T) {
	t.Run("active", func(t *testing.T) { testExpireMixedBatch(t, false) })
	t.Run("WAL replay", func(t *testing.T) { testExpireMixedBatch(t, true) })
}

func testExpireMixedBatch(t *testing.T, replay bool) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, PartitionInterval: time.Hour, Retention: time.Hour}
	// Open persists its initial retention cutoff. Begin the simulated
	// observation after it, then advance time past the first partition.
	base := time.Now().Add(time.Hour).Truncate(time.Hour).UnixNano()
	cut := base + 2*int64(time.Hour) + 10
	now := base + int64(time.Hour)/2
	open := func() *DB {
		t.Helper()
		db, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	db.now = func() int64 { return now }
	// One fully expired partition, plus a part straddling the cutoff.
	if err := db.WriteBatch([]Point{{"gone", base + 1, 1}, {"mixed", cut - 2, 2}, {"mixed", cut + 1, 3}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := db.QueryLatest("gone"); !ok || err != nil {
		t.Fatalf("prime latest cache: %v, %v", ok, err)
	}
	if err := db.WriteBatch([]Point{{"gone", base + 2, 4}, {"mixed", cut, 5}, {"mixed", cut - 1, 6}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	old := db.acquire()
	now = cut + int64(opts.Retention)
	if n, err := db.Expire(now - int64(opts.Retention)); err != nil || n != 1 {
		db.release(old)
		t.Fatalf("Expire: %d parts, %v; want 1", n, err)
	}
	got, err := db.query(old, db.cat.resolve("gone").ID, 0, cut)
	db.release(old)
	if err != nil || !slices.Equal(got, []Sample{{base + 1, 1}, {base + 2, 4}}) {
		t.Fatalf("reader holding the original snapshot: %v, %v", got, err)
	}
	check := func(stage string) {
		t.Helper()
		if got, err := db.Query("gone", 0, cut); err != nil || len(got) != 0 {
			t.Errorf("%s: expired range: %v, %v", stage, got, err)
		}
		if got, ok, err := db.QueryLatest("gone"); err != nil || ok {
			t.Errorf("%s: expired latest: %v, %v, %v", stage, got, ok, err)
		}
		want := []Sample{{cut, 5}, {cut + 1, 3}}
		if got, err := db.Query("mixed", 0, cut+1); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: mixed partition: %v, %v; want %v", stage, got, err, want)
		}
	}
	check("after Expire")
	if n, err := db.Expire(cut - 20); err != nil || n != 0 {
		t.Fatalf("older cutoff: %d parts, %v", n, err)
	}
	if replay {
		db.abandon()       // the mixed batch is still in the WAL
		opts.Retention = 0 // disable the clock check to verify the persisted cutoff
		db = open()
		check("after WAL replay")
	}
	if err := db.Write("gone", cut-1, 7); !errors.Is(err, ErrExpired) {
		t.Errorf("write below cutoff: got %v, want ErrExpired", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := db.PartCount(); n != 2 {
		t.Errorf("after Flush: %d parts, want only the two in the surviving partition", n)
	}
	check("after Flush")
}

func TestExpireDuringFlush(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, PartitionInterval: time.Hour}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const cut = int64(time.Hour)
	if err := db.WriteBatch([]Point{{"gauge", cut - 1, 1}, {"gauge", cut, 2}}); err != nil {
		t.Fatal(err)
	}
	// Files already exist, but the sealed memtable is their only published
	// source. No previously committed part exists for Expire to remove.
	db.CommitHook = func(step CommitStep) error {
		if step == StepPartsRenamed {
			_, err := db.Expire(cut)
			return err
		}
		return nil
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := db.PartCount(); n != 1 {
		t.Errorf("parts published after expiry: %d, want 1", n)
	}
	if _, files, _, _ := layout(dir); len(files) != 1 {
		t.Errorf("files left by overlapping expiry and flush: %v", files)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if got, err := reopened.Query("gauge", 0, cut); err != nil || !slices.Equal(got, []Sample{{cut, 2}}) {
		t.Errorf("reopened after overlapping expiry and flush: %v, %v", got, err)
	}
}

func TestExpireCheckpointsFullyExpiredWAL(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	initial, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	// Fill a real empty table's manifest with legacy records (watermark,
	// add count, remove count). The next commit triggers compaction on reopen.
	body := []byte{0, 0, 0}
	frame := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
	frame = binary.LittleEndian.AppendUint32(frame, crc32c(body))
	frame = append(frame, body...)
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), bytes.Repeat(frame, manifestRewriteAt), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Write("keep", 11, 2); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Write("expired", 10, 1); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if n, err := db.Expire(11); n != 0 || err != nil {
		t.Fatalf("expire with only WAL: retired %d parts, %v", n, err)
	}
	db.abandon()
	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if reopened.man.records != 1 || reopened.view.current.Load().expireBefore != 11 || reopened.write.active.Rows != 0 {
		t.Fatalf("after compacted manifest and WAL replay: records %d, cutoff %d, rows %d",
			reopened.man.records, reopened.view.current.Load().expireBefore, reopened.write.active.Rows)
	}
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	if seq := reopened.man.currentWatermark(); seq != 2 || reopened.PartCount() != 1 {
		t.Fatalf("checkpoint of expired frame: watermark %d, parts %d", seq, reopened.PartCount())
	}
	if got, err := reopened.Query("keep", 0, 11); err != nil || !slices.Equal(got, []Sample{{11, 2}}) {
		t.Fatalf("live row after manifest compaction: %v, %v", got, err)
	}
}

func TestExpireFiltersMergedPart(t *testing.T) {
	db, err := Open(t.TempDir(), Options{FlushInterval: -1, MaxParts: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	writePart := func(pts ...Point) {
		t.Helper()
		if err := db.WriteBatch(pts); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	writePart(Point{"gauge", 8, 1})
	writePart(Point{"gauge", 9, 2}, Point{"gauge", 10, 3})
	if n, err := db.Expire(10); n != 0 || err != nil {
		t.Fatalf("cut inside one partition: retired %d parts, %v", n, err)
	}
	writePart(Point{"gauge", 11, 4})
	parts := db.view.current.Load().parts
	if len(parts) != 1 || parts[0].minTs != 10 {
		t.Fatal("merged part did not start at the cutoff")
	}
	if got, err := db.Query("gauge", 0, 11); err != nil || !slices.Equal(got, []Sample{{10, 3}, {11, 4}}) {
		t.Fatalf("merged rows: %v, %v", got, err)
	}
	// Advance the cutoff within the same partition after the third part
	// is published and before its merge runs. No live row is left.
	writePart(Point{"gauge", 12, 5})
	db.CommitHook = func(step CommitStep) error {
		if step == StepWALTruncated {
			_, err := db.Expire(14)
			return err
		}
		return nil
	}
	writePart(Point{"gauge", 13, 6})
	if n := db.PartCount(); n != 0 {
		t.Errorf("merge of fully expired inputs: %d parts, want 0", n)
	}
}
