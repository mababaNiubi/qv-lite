package tsdbv2_test

import (
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2"
	"github.com/mababaNiubi/variant"
)

func TestPublicFacadeSmoke(t *testing.T) {
	st, err := tsdbv2.OpenStore(t.TempDir(), tsdbv2.Options{
		FlushInterval: -1,
		Sync:          tsdbv2.Synced,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	db, err := st.CreateDatabase("main")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write("", "tag1", 1000, variant.NewFloat64(12.5)); err != nil {
		t.Fatal(err)
	}
	if err := db.Write("", "tag1", 2000, variant.NewFloat64(27.5)); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryWithOptions("", "tag1", 0, 5000, tsdbv2.QueryOptions{
		Filter: tsdbv2.Cond("", tsdbv2.OpGreaterThan, variant.NewFloat64(20)),
	})
	if err != nil || len(rows) != 1 || rows[0].Tms != 2000 {
		t.Fatalf("generic filtered query: %+v %v", rows, err)
	}
	wins, err := db.QueryWindow("", "tag1", 0, 5000, 10*time.Microsecond, tsdbv2.AggAvg, tsdbv2.QueryOptions{})
	if err != nil || len(wins) != 1 {
		t.Fatalf("generic window query: %+v %v", wins, err)
	}
	if avg, _ := wins[0].Value.AsFloat64(); avg != 20 {
		t.Fatalf("unexpected window avg: %v", avg)
	}
	it, err := db.CreateIntTable("counters")
	if err != nil {
		t.Fatal(err)
	}
	ref, err := it.PrepareTag("c1")
	if err != nil {
		t.Fatal(err)
	}
	if err := it.WriteRef(ref, 10, 42); err != nil {
		t.Fatal(err)
	}
	got, err := it.Query("c1", 0, 100)
	if err != nil || len(got) != 1 || got[0].V != 42 {
		t.Fatalf("int table query: %+v %v", got, err)
	}
}
