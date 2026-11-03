package tsdb

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func TestRegisteredClockFileRotation(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	RegisterClock(fixedClock{fixed})
	t.Run("wal", func(t *testing.T) {
		cfg := WalConfig{MaxFileSize: 1}
		wal, err := NewWalFile(t.TempDir(), 0, 0, cfg)
		if err != nil {
			t.Fatal(err)
		}
		w := wal.(*walFile)
		for i := 0; i < 3; i++ {
			if i == 2 {
				RegisterClock(fixedClock{fixed.Add(-time.Hour)})
			}
			if _, _, err := w.Write(1, fixed.UnixNano()+int64(i), variant.NewInt(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewWalFile(filepath.Dir(w.filePath), 0, 0, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		points, err := reopened.ReadByTime(1, fixed.UnixNano(), fixed.UnixNano()+3)
		if err != nil || len(points) != 3 {
			t.Fatalf("reopened WAL: %d points, error %v; want 3", len(points), err)
		}
		for i, p := range points {
			if p.Tms != fixed.UnixNano()+int64(i) {
				t.Fatalf("WAL order changed on reopen: point %d = %d", i, p.Tms)
			}
		}
	})
	t.Run("segments", func(t *testing.T) {
		RegisterClock(fixedClock{fixed})
		var segments fileSegmentList
		if err := segments.BuildFragmentation(t.TempDir(), NoCompressor{}); err != nil {
			t.Fatal(err)
		}
		defer func() {
			for _, s := range segments.segments {
				s.Cleanup()
			}
		}()
		if err := segments.OpenTransaction(); err != nil {
			t.Fatal(err)
		}
		first := segments.GetLastFragmentation().(*fileSegment)
		if first.timestamp != fixed.UnixNano() {
			t.Fatalf("first segment timestamp = %d, want registered time", first.timestamp)
		}
		if _, err := first.Write([]byte("preserve first segment")); err != nil {
			t.Fatal(err)
		}
		if err := segments.CommitTransactionFileSegment(); err != nil {
			t.Fatal(err)
		}
		if err := first.Cleanup(); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(first.filePath)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if i == 1 {
				RegisterClock(fixedClock{fixed.Add(-time.Hour)})
			}
			if err := segments.AddTransactionSegment(); err != nil {
				t.Fatal(err)
			}
			if got := segments.GetLastFragmentation().GetMinTms(); got != fixed.UnixNano()+int64(i)+1 {
				t.Fatalf("rotated segment timestamp = %d, want increasing file names", got)
			}
		}
		after, err := os.ReadFile(first.filePath)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("file rotation changed the first segment: %v", err)
		}
	})
}
