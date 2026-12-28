package wal

import (
	"bytes"
	"errors"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestLimitedReplayChecksLargeRecordBeforeVisit(t *testing.T) {
	dir := t.TempDir()
	marks := map[uint32]uint64{1: 0, 2: 0}
	limits := map[uint32]int64{1: 64}
	payload := bytes.Repeat([]byte("sensor"), 4099)
	records := []Record{{TableID: 1, Schema: 1, Payload: payload}, {TableID: 2, Schema: 1, Payload: payload}}
	w, err := OpenShared(dir, 0, marks, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(records); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	seen := 0
	visit := func(r Record) error {
		seen++
		if r.TableID == 1 {
			if r.Large == nil || len(r.Payload) != 0 {
				t.Fatal("large record copied")
			}
			got, err := io.ReadAll(r.Large)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatal("section mismatch", err)
			}
		} else if r.Large != nil || !bytes.Equal(r.Payload, payload) {
			t.Fatal("unexpected limit for second table")
		}
		return nil
	}
	w, err = OpenSharedLimited(dir, 0, marks, limits, visit)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Replay(visit); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil || seen != 4 {
		t.Fatal(err, seen)
	}
	path := filepath.Join(dir, SegmentName(1))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[HeaderSize+SharedFrameHeaderSize+len(payload)-1] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = OpenSharedLimited(dir, 0, marks, limits, visit); !errors.Is(err, disk.ErrCorrupt) || seen != 4 {
		t.Fatal(err, seen)
	}
}
