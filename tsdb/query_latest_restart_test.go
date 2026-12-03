package tsdb

import (
	"context"
	"testing"

	"github.com/mababaNiubi/variant"
)

// Two writes with the same timestamp: the last one wins at runtime, and a
// restart must not flip the answer back to the first. WAL recovery used a
// strict > while every runtime update uses >=.
func TestQueryLatestSameTimestampLastWriteWinsAfterRestart(t *testing.T) {
	for _, closeBuffer := range []bool{false, true} {
		dir := t.TempDir()
		cfg := Config{Path: dir, WalConfig: WalConfig{CloseBuffer: closeBuffer}}
		db, err := Open(cfg, context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ts := int64(1_700_000_000_000_000_000)
		for _, value := range []int64{111, 222} {
			if ok, werr := db.Write("", "dup", ts, variant.NewInt64(value)); werr != nil || !ok {
				t.Fatalf("closeBuffer=%v write %d: ok=%v err=%v", closeBuffer, value, ok, werr)
			}
		}
		point, err := db.QueryLatest("", "dup")
		if err != nil {
			t.Fatalf("closeBuffer=%v: QueryLatest before restart: %v", closeBuffer, err)
		}
		if v, _ := point.V.AsInt64(); v != 222 {
			t.Fatalf("closeBuffer=%v: value %d before restart, want 222", closeBuffer, v)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("closeBuffer=%v: close: %v", closeBuffer, err)
		}

		db2, err := Open(cfg, context.Background())
		if err != nil {
			t.Fatal(err)
		}
		point, err = db2.QueryLatest("", "dup")
		if err != nil {
			_ = db2.Close()
			t.Fatalf("closeBuffer=%v: QueryLatest after restart: %v", closeBuffer, err)
		}
		if v, _ := point.V.AsInt64(); v != 222 {
			_ = db2.Close()
			t.Fatalf("closeBuffer=%v: value %d after restart, want 222", closeBuffer, v)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("closeBuffer=%v: close reopened: %v", closeBuffer, err)
		}
	}
}
