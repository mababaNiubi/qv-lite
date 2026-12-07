package tsdbv2

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSharedWALInterleavedCheckpoints(t *testing.T) {
	dir := t.TempDir()
	points := []sharedRecord{{TableID: 1, Schema: 1, Payload: []byte("a")}, {TableID: 2, Schema: 1, Payload: []byte("b")}, {TableID: 1, Schema: 1, Payload: []byte("c")}}
	w, err := openSharedWAL(dir, 64, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.append(points); err != nil {
		t.Fatal(err)
	}
	if err = w.sync(); err != nil {
		t.Fatal(err)
	}
	if points[2].LSN != 3 {
		t.Fatal(points)
	}
	if err = w.checkpoint(1, 3); err != nil {
		t.Fatal(err)
	}
	if _, blocker := w.pressure(); blocker != 2 {
		t.Fatalf("blocking table = %d", blocker)
	}
	if err = w.close(); err != nil {
		t.Fatal(err)
	}
	seen := 0
	w, err = openSharedWAL(dir, 64, map[uint32]uint64{1: 3, 2: 0}, func(r sharedRecord) error {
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
	if err = w.checkpoint(2, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, walName(1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("covered prefix still present: %v", err)
	}
	if err = w.close(); err != nil {
		t.Fatal(err)
	}
	w, err = openSharedWAL(dir, 64, map[uint32]uint64{1: 3, 2: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if err = w.append(points[:1]); err != nil || points[0].LSN != 4 {
		t.Fatalf("%v %+v", err, points[0])
	}
}

func writeSharedTestLog(t *testing.T, dir string, segmentBytes int64, tables ...uint32) {
	t.Helper()
	w, err := openSharedWAL(dir, segmentBytes, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	for _, table := range tables {
		if err := w.append([]sharedRecord{{TableID: table, Schema: 1, Payload: []byte("value")}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.sync(); err != nil {
		t.Fatal(err)
	}
}

func TestSharedWALTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, walName(1))
	writeSharedTestLog(t, dir, 4096, 1, 2)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[uint32]uint64{1: 0, 2: 0}
	// Damage inside an otherwise complete record must never hide later data.
	original[walHeaderSize+sharedFrameHeader] ^= 1
	if err := os.WriteFile(path, original, 0644); err != nil {
		t.Fatal(err)
	}
	_, err = openSharedWAL(dir, 4096, tables, func(sharedRecord) error { return nil })
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("checksum error = %v", err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Size() != int64(len(original)) {
		t.Fatalf("failed open modified segment: %v", err)
	}
	original[walHeaderSize+sharedFrameHeader] ^= 1
	if err := os.WriteFile(path, original[:len(original)-1], 0644); err != nil {
		t.Fatal(err)
	}
	var replayed []uint64
	w, err := openSharedWAL(dir, 4096, tables, func(r sharedRecord) error { replayed = append(replayed, r.LSN); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if len(replayed) != 1 || replayed[0] != 1 {
		t.Fatal(replayed)
	}
	next := []sharedRecord{{TableID: 2, Schema: 1, Payload: []byte("replacement")}}
	if err := w.append(next); err != nil || next[0].LSN != 2 {
		t.Fatalf("append after torn tail = %v %+v", err, next)
	}
}

func TestSharedWALMissingSegmentAndUnknownTable(t *testing.T) {
	dir := t.TempDir()
	writeSharedTestLog(t, dir, 32, 1, 2, 1)
	replay := func(sharedRecord) error { return nil }
	if _, err := openSharedWAL(dir, 32, map[uint32]uint64{1: 3}, replay); err == nil {
		t.Fatal("missing table silently skipped")
	}
	if err := os.Remove(filepath.Join(dir, walName(2))); err != nil {
		t.Fatal(err)
	}
	_, err := openSharedWAL(dir, 32, map[uint32]uint64{1: 3, 2: 0}, replay)
	if !errors.Is(err, ErrWALSequence) {
		t.Fatalf("interior gap = %v", err)
	}
}

func TestSharedWALRecoverDurableHeadBeforeUnlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, walName(1))
	writeSharedTestLog(t, dir, 32, 1, 2)
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[uint32]uint64{1: 1, 2: 0}
	w, err := openSharedWAL(dir, 32, tables, func(sharedRecord) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := w.checkpoint(1, 1); err != nil {
		t.Fatal(err)
	}
	if err := w.close(); err != nil {
		t.Fatal(err)
	}
	// Crash between HEAD sync and unlink leaves a stale file below HEAD.
	if err := os.WriteFile(path, old, 0644); err != nil {
		t.Fatal(err)
	}
	var seen int
	w, err = openSharedWAL(dir, 32, tables, func(r sharedRecord) error {
		seen++
		if r.TableID != 2 || r.LSN != 2 {
			t.Fatalf("stale replay: %+v", r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if seen != 1 {
		t.Fatal(seen)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale segment remains", err)
	}
}
