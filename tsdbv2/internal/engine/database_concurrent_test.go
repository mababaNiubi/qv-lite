package engine

import (
	"fmt"
	"sync"
	"testing"
)

// Exercise real table workers contending for the database appender and
// rotating under pressure. Range and latest reads must retain table identity.
func TestSharedWALConcurrentTableWorkers(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, WALBudgetBytes: 4096}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if s != nil {
			_ = s.Close()
		}
	})
	db, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	const tables, batches, rows = 4, 32, 8
	start := make(chan struct{})
	var workers sync.WaitGroup
	for id := range tables {
		table, err := db.CreateFloatTable(fmt.Sprint("meter", id), 0)
		if err != nil {
			t.Fatal(err)
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for batch := range batches {
				var pts [rows]Point
				for k := range pts {
					ts := int64(batch*rows + k)
					pts[k] = Point{"pump", ts, float64(id*10000) + float64(ts)}
				}
				if err := table.WriteBatch(pts[:]); err != nil {
					t.Error(err)
					return
				}
				if batch%8 == 0 {
					if err := table.Sync(); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}
	close(start)
	workers.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	db, err = s.Database("plant")
	if err != nil {
		t.Fatal(err)
	}
	for id := range tables {
		tab, err := db.FloatTable(fmt.Sprint("meter", id))
		if err != nil {
			t.Fatal(err)
		}
		got, err := tab.Query("pump", 0, batches*rows)
		if err != nil || len(got) != batches*rows {
			t.Fatalf("table %d: rows=%d err=%v", id, len(got), err)
		}
		for i, value := range got {
			if value.Tms != int64(i) || value.V != float64(id*10000+i) {
				t.Fatalf("table %d row %d = %+v", id, i, value)
			}
		}
		if v, ok, err := tab.QueryLatest("pump"); err != nil || !ok || v != got[len(got)-1] {
			t.Fatalf("table %d latest = %+v, %v, %v", id, v, ok, err)
		}
	}
}
