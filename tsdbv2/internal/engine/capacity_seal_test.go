package engine

import (
	"github.com/mababaNiubi/variant"
	"strings"
	"testing"
)

func TestCapacitySealAccounting(t *testing.T) {
	// Below the old logical charge, above one compact slot. Then promotion
	// crosses a threshold even though two logical rows still fit.
	for _, limit := range []int64{112, 160} {
		db := budgetTestDB(t, Options{MemtableBytes: limit, FlushInterval: -1})
		contractOK(t, db.Write("s", 1, 1))
		contractOK(t, db.waitIngest())
		st := db.Stats()
		if st.Seals.Size != 0 || st.Memtables.ActiveBytes >= limit {
			t.Fatalf("premature seal %+v", st)
		}
		contractOK(t, db.Write("s", 2, 2))
		contractOK(t, db.waitIngest())
		s := db.Stats().Seals
		if s.Size != 1 || s.ReachedSize != 1 || s.Rows != 2 || s.LastLogicalBytes != 128 || s.LastCapacityBytes < limit {
			t.Fatalf("promotion %+v", s)
		}
	}
}

func TestCapacitySealOnRestart(t *testing.T) {
	for _, budget := range []int64{0, 1 << 20} {
		dir := t.TempDir()
		db, err := openTestTable(dir, Options{FlushInterval: -1})
		contractOK(t, err)
		for i := int64(1); i <= 4; i++ {
			contractOK(t, db.Write("s", i, float64(i)))
			contractOK(t, db.Sync())
		}
		db.abandon()
		opts := Options{MemtableBytes: 160, WriteBufferBytes: budget, FlushInterval: -1}
		db, err = openTestTable(dir, opts)
		contractOK(t, err)
		st := db.Stats()
		if st.Seals.Replay == 0 || st.Seals.ReachedSize == 0 || st.Memtables.ActiveBytes >= opts.MemtableBytes {
			db.Close()
			t.Fatalf("budget=%d %+v", budget, st)
		}
		for i := 0; i < 2; i++ {
			if i > 0 {
				db, err = openTestTable(dir, opts)
				contractOK(t, err)
			}
			rows, err := db.Query("s", 0, 5)
			contractOK(t, err)
			if len(rows) != 4 {
				t.Fatal(rows)
			}
			for j, r := range rows {
				if r.Tms != int64(j+1) || r.V != float64(j+1) {
					t.Fatal(rows)
				}
			}
			contractOK(t, db.Close())
		}
	}
}

func TestCapacitySealPayload(t *testing.T) {
	s, err := OpenStore(t.TempDir(), Options{MemtableBytes: 2048, FlushInterval: -1})
	contractOK(t, err)
	defer s.Close()
	db, err := s.CreateDatabase("test")
	contractOK(t, err)
	contractOK(t, db.CreateTable("text", StringKind))
	contractOK(t, db.Write("text", "x", 1, variant.NewString(strings.Repeat("x", 2048))))
	contractOK(t, db.Flush("text"))
	st, err := db.Stats("text")
	contractOK(t, err)
	if st.Seals.Size != 1 || st.Seals.ReachedSize != 1 || st.Seals.LastCapacityBytes >= 2048 || st.Seals.LastChargedBytes != st.Seals.LastCapacityBytes+2048 {
		t.Fatal(st)
	}
}

func TestCapacitySealHeldViewBudget(t *testing.T) {
	opts := pressureTestOptions()
	opts.MemtableBytes = 1
	db := budgetTestDB(t, opts)
	view := db.acquire()
	defer func() {
		if view != nil {
			db.release(view)
		}
	}()
	contractOK(t, db.WriteBatch(budgetTestBatch(0, budgetTestRows)))
	contractOK(t, db.Flush())
	st := db.Stats()
	if st.Seals.Size != 1 || st.Memtables.Retained != 1 || st.Memtables.RetainedBytes != st.Seals.LastChargedBytes {
		t.Fatal(st)
	}
	result := make(chan error, 1)
	go func() { result <- db.WriteBatch(budgetTestBatch(budgetTestRows, budgetTestRows)) }()
	budgetTestWait(t, db)
	budgetTestUsage(t, db)
	rows, err := db.query(view, 0, 1, 1)
	contractOK(t, err)
	if len(rows) != 1 || rows[0].V != 0 {
		t.Fatal(rows)
	}
	db.release(view)
	view = nil
	budgetTestResult(t, result, nil)
	contractOK(t, db.Flush())
	st = db.Stats()
	if st.Memtables.Retained != 0 || st.Seals.Size != 2 || st.Seals.MemoryPressure != 0 {
		t.Fatal(st)
	}
	budgetTestUsage(t, db)
}
