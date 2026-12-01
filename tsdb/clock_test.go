package tsdb

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

type fixedClock struct{ time.Time }

func (c fixedClock) Now() time.Time { return c.Time }

func TestRegisterClock(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	assertSystemClock := func() {
		t.Helper()
		before := time.Now()
		got := Now()
		if got.Before(before) || got.After(time.Now()) {
			t.Fatalf("Now() = %v, expected system time", got)
		}
	}
	assertSystemClock()
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	RegisterClock(fixedClock{fixed})
	if got := Now(); !got.Equal(fixed) {
		t.Fatalf("Now() = %v, want %v", got, fixed)
	}
	RegisterClock(ClockFunc(func() time.Time { return fixed.Add(time.Hour) }))
	if got := Now(); !got.Equal(fixed.Add(time.Hour)) {
		t.Fatalf("Now() = %v after replacing clock", got)
	}
	RegisterClock(ClockFunc(nil))
	assertSystemClock()
	RegisterClock(nil)
	assertSystemClock()
}

func TestRegisterClockConcurrent(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				RegisterClock(fixedClock{time.Unix(100, 0)})
				if Now().IsZero() {
					t.Error("clock returned zero time")
				}
				RegisterClock(ClockFunc(time.Now))
				RegisterClock(nil)
			}
		}()
	}
	wg.Wait()
}

func TestRegisteredClockWriteValidation(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	db, err := Open(Config{Path: t.TempDir(), MaxStorageTime: 60}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The clock is replaced after Open; existing DBs must see the new source.
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	RegisterClock(fixedClock{fixed})
	for _, batch := range []bool{false, true} {
		for _, offset := range []time.Duration{time.Minute, time.Minute + 1} {
			timestamp := fixed.Add(offset).UnixNano()
			var writeErr error
			if batch {
				_, writeErr = db.WriteBatch("", []TagPoint{{Tag: "tag", Timestamp: timestamp, Value: variant.NewInt(1)}})
			} else {
				_, writeErr = db.Write("", "tag", timestamp, variant.NewInt(1))
			}
			if offset == time.Minute && writeErr != nil {
				t.Fatalf("batch=%v: boundary timestamp rejected: %v", batch, writeErr)
			}
			if offset > time.Minute && writeErr != ErrorTimeOut {
				t.Fatalf("batch=%v: future timestamp error = %v, want %v", batch, writeErr, ErrorTimeOut)
			}
		}
	}
	RegisterClock(nil)
	if _, err := db.Write("", "tag", fixed.UnixNano(), variant.NewInt(1)); err != ErrorTimeOut {
		t.Fatalf("restoring system time: got %v, want %v", err, ErrorTimeOut)
	}
}

func TestRegisteredClockQueryExpiration(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	RegisterClock(fixedClock{fixed})
	db, err := Open(Config{Path: t.TempDir(), ExpirationMinuteTime: 1}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Include both sides of the expiration window, with inclusive boundaries.
	for _, offset := range []time.Duration{-time.Minute - 1, -time.Minute, 0, time.Minute, time.Minute + 1} {
		if _, err := db.Write("", "tag", fixed.Add(offset).UnixNano(), variant.NewInt(1)); err != nil {
			t.Fatal(err)
		}
	}
	for _, mode := range []string{"all", "raw", "window", "iterator"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int64
			RegisterClock(ClockFunc(func() time.Time { calls.Add(1); return fixed }))
			defer RegisterClock(fixedClock{fixed})
			start, end := fixed.Add(-time.Hour).UnixNano(), fixed.Add(time.Hour).UnixNano()
			var points []Point
			var err error
			switch mode {
			case "all":
				points, err = db.QueryAll("", "tag", start, end, nil)
			case "raw":
				points, err = db.Query("", "tag", start, end, 0, AvgFusion, nil)
			case "window":
				points, err = db.Query("", "tag", start, end, int64(time.Second), AvgFusion, nil)
			case "iterator":
				var iter PointIter
				iter, err = db.QueryIter(context.Background(), "", "tag", start, end, nil, nil)
				if err == nil && iter != nil {
					defer iter.Close()
					for {
						p, ok, nextErr := iter.Next()
						if nextErr != nil || !ok {
							err = nextErr
							break
						}
						points = append(points, p)
					}
				}
			}
			if err != nil || len(points) != 3 {
				t.Fatalf("query returned %d points, error %v; want 3", len(points), err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("clock read %d times, want one consistent query snapshot", got)
			}
		})
	}
}

func TestRegisteredClockCleanup(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(strconv.FormatBool(async), func(t *testing.T) {
			t.Cleanup(func() { RegisterClock(nil) })
			fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
			RegisterClock(fixedClock{fixed})
			dir := t.TempDir()
			dataDir := filepath.Join(dir, "test", dataPath)
			if err := os.MkdirAll(dataDir, 0755); err != nil {
				t.Fatal(err)
			}
			for _, offset := range []time.Duration{-3 * time.Minute, -2 * time.Minute, 0} {
				name := strconv.FormatInt(fixed.Add(offset).UnixNano(), 10) + dataSuffix
				if err := os.WriteFile(filepath.Join(dataDir, name), nil, 0644); err != nil {
					t.Fatal(err)
				}
			}
			db, err := Open(Config{Path: dir, ExpirationMinuteTime: 1, AsyncCleanup: async}, context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "test", Type: ColumnTypeInt}}); err != nil {
				t.Fatal(err)
			}
			table, _ := db.ssTables.Load("test")
			if !async {
				if err := table.flusher.flushAndCleanup(); err != nil {
					t.Fatal(err)
				}
			}
			deadline := time.Now().Add(2 * time.Second)
			for countDataFiles(t, dir, "test") != 2 {
				if time.Now().After(deadline) {
					t.Fatal("cleanup did not use registered time")
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}
