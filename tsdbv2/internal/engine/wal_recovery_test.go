package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

func TestWALRecoveryPreservesIncompleteHistory(t *testing.T) {
	for _, tc := range []struct {
		problem    string
		segment    uint64
		checkpoint bool
		want       error
	}{
		{"missing middle", 2, false, ErrWALSequence},
		{"missing after checkpoint", 2, true, ErrWALSequence},
		{"torn middle", 2, false, errCorrupt},
		{"duplicate frame", 3, false, ErrWALSequence},
		{"unknown version", 2, false, ErrUnsupportedWALFormat},
		{"unknown version", 3, false, ErrUnsupportedWALFormat},
		{"unknown frame", 2, false, ErrUnsupportedWALFormat},
		{"unknown frame", 3, false, ErrUnsupportedWALFormat},
	} {
		t.Run(tc.problem+"/"+wal.SegmentName(tc.segment), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1}
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			for i := 1; i <= 3; i++ {
				if err := db.Write("gauge", int64(i), float64(i)); err != nil {
					t.Fatal(err)
				}
				if err := db.Sync(); err != nil {
					t.Fatal(err)
				}
				if i == 1 && tc.checkpoint {
					if err := db.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				db.shared.owner.journal.wal.SetSegmentBytes(1)
			}
			db.abandon()
			directory := testWALDir(dir)
			target := filepath.Join(directory, wal.SegmentName(tc.segment))
			original, err := os.ReadFile(target)
			if err != nil {
				t.Fatal(err)
			}
			replacement := bytes.Clone(original)
			switch tc.problem {
			case "missing middle", "missing after checkpoint":
				err = os.Rename(target, target+".offline")
			case "torn middle":
				err = os.Truncate(target, int64(len(original)-1))
			case "unknown version":
				replacement[4]++
				binary.LittleEndian.PutUint32(replacement[16:], crc32c(replacement[:16]))
				err = os.WriteFile(target, replacement, 0o600)
			case "unknown frame", "duplicate frame":
				frame := replacement[wal.HeaderSize:]
				if tc.problem == "unknown frame" {
					frame[8] = 99
				} else {
					binary.LittleEndian.PutUint64(frame[9:], tc.segment-1)
				}
				binary.LittleEndian.PutUint32(frame[4:], crc32c(frame[8:]))
				err = os.WriteFile(target, replacement, 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			files, err := os.ReadDir(directory)
			if err != nil {
				t.Fatal(err)
			}
			before := make(map[string][]byte)
			for _, f := range files {
				path := filepath.Join(directory, f.Name())
				before[path], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if opened, err := openTestTable(dir, opts); err == nil {
				opened.abandon()
				t.Error("opened an incomplete or unsupported log as healthy")
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("open: got %v, want %v", err, tc.want)
			}
			for path, want := range before {
				got, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("recovery changed %s: %v", filepath.Base(path), err)
				}
			}
			if err := os.WriteFile(target, original, 0o600); err != nil {
				t.Fatal(err)
			}
			notes := filepath.Join(directory, "restore-notes.wal")
			if err := os.WriteFile(notes, []byte("not a numbered segment"), 0o600); err != nil {
				t.Fatal(err)
			}
			restored, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restored.Close() })
			if got, err := restored.Query("gauge", 1, 3); err != nil || !slices.Equal(got, []Sample{{1, 1}, {2, 2}, {3, 3}}) {
				t.Fatalf("restored history: %v, %v", got, err)
			}
			if got, err := os.ReadFile(notes); err != nil || string(got) != "not a numbered segment" {
				t.Fatalf("recovery changed an unrelated file: %q, %v", got, err)
			}
		})
	}
}
