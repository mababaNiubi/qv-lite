package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

func TestSharedWALInterleavedCheckpoints(t *testing.T) {
	dir := t.TempDir()
	points := []Record{{TableID: 1, Schema: 1, Payload: []byte("a")}, {TableID: 2, Schema: 1, Payload: []byte("b")}, {TableID: 1, Schema: 1, Payload: []byte("c")}}
	w, err := OpenShared(dir, 64, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(points); err != nil {
		t.Fatal(err)
	}
	if err = w.Sync(); err != nil {
		t.Fatal(err)
	}
	if points[2].LSN != 3 {
		t.Fatal(points)
	}
	if err = w.Checkpoint(1, 3); err != nil {
		t.Fatal(err)
	}
	if _, blocker := w.Pressure(); blocker != 2 {
		t.Fatalf("blocking table = %d", blocker)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	seen := 0
	w, err = OpenShared(dir, 64, map[uint32]uint64{1: 3, 2: 0}, func(r Record) error {
		seen++
		if r.TableID != 2 || r.LSN != 2 || string(r.Payload) != "b" {
			t.Fatalf("replay %+v", r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen != 1 {
		t.Fatal(seen)
	}
	if err = w.Checkpoint(2, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, SegmentName(1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("covered prefix still present: %v", err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = OpenShared(dir, 64, map[uint32]uint64{1: 3, 2: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err = w.Append(points[:1]); err != nil || points[0].LSN != 4 {
		t.Fatalf("%v %+v", err, points[0])
	}
}

func writeSharedTestLog(t *testing.T, dir string, segmentBytes int64, tables ...uint32) {
	t.Helper()
	w, err := OpenShared(dir, segmentBytes, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, table := range tables {
		if err := w.Append([]Record{{TableID: table, Schema: 1, Payload: []byte("value")}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestSharedWALTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, SegmentName(1))
	writeSharedTestLog(t, dir, 4096, 1, 2)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[uint32]uint64{1: 0, 2: 0}
	// Damage inside an otherwise complete record must never hide later data.
	original[HeaderSize+sharedFrameHeader] ^= 1
	if err := os.WriteFile(path, original, 0644); err != nil {
		t.Fatal(err)
	}
	_, err = OpenShared(dir, 4096, tables, func(Record) error { return nil })
	if !errors.Is(err, disk.ErrCorrupt) {
		t.Fatalf("checksum error = %v", err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Size() != int64(len(original)) {
		t.Fatalf("failed open modified segment: %v", err)
	}
	original[HeaderSize+sharedFrameHeader] ^= 1
	if err := os.WriteFile(path, original[:len(original)-1], 0644); err != nil {
		t.Fatal(err)
	}
	var replayed []uint64
	w, err := OpenShared(dir, 4096, tables, func(r Record) error { replayed = append(replayed, r.LSN); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(replayed) != 1 || replayed[0] != 1 {
		t.Fatal(replayed)
	}
	next := []Record{{TableID: 2, Schema: 1, Payload: []byte("replacement")}}
	if err := w.Append(next); err != nil || next[0].LSN != 2 {
		t.Fatalf("append after torn tail = %v %+v", err, next)
	}
}

func TestSharedWALMissingSegmentAndUnknownTable(t *testing.T) {
	dir := t.TempDir()
	writeSharedTestLog(t, dir, 32, 1, 2, 1)
	replay := func(Record) error { return nil }
	if _, err := OpenShared(dir, 32, map[uint32]uint64{1: 3}, replay); err == nil {
		t.Fatal("missing table silently skipped")
	}
	if err := os.Remove(filepath.Join(dir, SegmentName(2))); err != nil {
		t.Fatal(err)
	}
	_, err := OpenShared(dir, 32, map[uint32]uint64{1: 3, 2: 0}, replay)
	if !errors.Is(err, ErrWALSequence) {
		t.Fatalf("interior gap = %v", err)
	}
}

func TestSharedWALRecoverDurableHeadBeforeUnlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, SegmentName(1))
	writeSharedTestLog(t, dir, 32, 1, 2)
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[uint32]uint64{1: 1, 2: 0}
	w, err := OpenShared(dir, 32, tables, func(Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Checkpoint(1, 1); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Crash between HEAD sync and unlink leaves a stale file below HEAD.
	if err := os.WriteFile(path, old, 0644); err != nil {
		t.Fatal(err)
	}
	var seen int
	w, err = OpenShared(dir, 32, tables, func(r Record) error {
		seen++
		if r.TableID != 2 || r.LSN != 2 {
			t.Fatalf("stale replay: %+v", r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if seen != 1 {
		t.Fatal(seen)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale segment remains", err)
	}
}

func TestSharedWALAppendFramedMatchesAppend(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	wA, err := OpenShared(dirA, 1024, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wB, err := OpenShared(dirB, 1024, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("framed-wal-payload")
	rec := []Record{{TableID: 3, Schema: 2, Payload: payload}}
	if err := wA.Append(rec); err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, SharedFrameHeaderSize+len(payload))
	copy(frame[SharedFrameHeaderSize:], payload)
	lsn, err := wB.AppendFramed(3, 2, frame)
	if err != nil {
		t.Fatal(err)
	}
	if lsn != rec[0].LSN {
		t.Fatalf("LSN = %d, want %d", lsn, rec[0].LSN)
	}
	if _, err := wB.AppendFramed(0, 2, frame); err == nil {
		t.Fatal("expected error for zero tableID")
	}
	if _, err := wB.AppendFramed(3, 0, frame); err == nil {
		t.Fatal("expected error for zero schema")
	}
	if _, err := wB.AppendFramed(3, 2, make([]byte, SharedFrameHeaderSize-1)); err == nil {
		t.Fatal("expected error for short frame")
	}
	if err := errors.Join(wA.Close(), wB.Close()); err != nil {
		t.Fatal(err)
	}
	rawA, err := os.ReadFile(filepath.Join(dirA, SegmentName(1)))
	if err != nil {
		t.Fatal(err)
	}
	rawB, err := os.ReadFile(filepath.Join(dirB, SegmentName(1)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rawA, rawB) {
		t.Fatal("AppendFramed segment bytes differ from Append")
	}
}
