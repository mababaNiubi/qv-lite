package engine

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func TestAPIDatabaseGenericAndDefaultTable(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, Sync: Synced}
	st, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db, err := st.CreateDatabase("app")
	if err != nil {
		t.Fatal(err)
	}

	// 空表名默认表未创建前查询返回空，显式不存在表返回 ErrCatalogNotFound。
	if rows, err := db.Query("", "t1", 0, 100); err != nil || len(rows) != 0 {
		t.Fatalf("empty default query: rows=%v err=%v", rows, err)
	}
	if _, ok, err := db.QueryLatest("", "t1"); err != nil || ok {
		t.Fatalf("empty default latest: ok=%v err=%v", ok, err)
	}
	if _, err := db.Query("missing", "t1", 0, 100); !errors.Is(err, ErrCatalogNotFound) {
		t.Fatalf("missing table query: err=%v, want ErrCatalogNotFound", err)
	}

	// 并发写入空表名触发自动创建 default 动态表。
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if err := db.Write("", "m", int64(id+1), variant.NewInt64(int64(id*10))); err != nil {
				t.Errorf("concurrent default write %d: %v", id, err)
			}
		}(g)
	}
	wg.Wait()
	if err := db.Write("", "m", 100, variant.NewString("ok")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(""); err != nil {
		t.Fatal(err)
	}
	if names := db.TableNames(); !slices.Equal(names, []string{DefaultTableName}) {
		t.Fatalf("TableNames=%v, want [%s]", names, DefaultTableName)
	}
	rows, err := db.Query("", "m", 0, 200)
	if err != nil || len(rows) != 9 {
		t.Fatalf("default rows=%d err=%v, want 9", len(rows), err)
	}
	last, ok, err := db.QueryLatest("", "m")
	if err != nil || !ok || last.Tms != 100 || last.Value.AsString() != "ok" {
		t.Fatalf("default latest=%+v ok=%v err=%v", last, ok, err)
	}

	// 通用入口配合 Window / Aggregate / QueryWithOptions。
	filtered, err := db.QueryWithOptions("", "m", 0, 200, QueryOptions{
		Filter: Cond("", OpGreaterThanOrEqual, variant.NewInt64(50)),
	})
	if err != nil || len(filtered) != 3 {
		t.Fatalf("default filtered=%+v err=%v, want 3 (50,60,70)", filtered, err)
	}
	agg, ok, err := db.Aggregate("", "m", 0, 200, QueryOptions{})
	if err != nil || !ok || agg.Count != 9 || agg.Sum != 280 {
		t.Fatalf("default agg=%+v ok=%v err=%v", agg, ok, err)
	}
	wins, err := db.QueryWindow("", "m", 0, 200, 50, AggCount, QueryOptions{})
	if err != nil || len(wins) != 2 || wins[0].Tms != 0 || wins[0].Count != 8 || wins[1].Tms != 100 || wins[1].Count != 1 {
		t.Fatalf("default wins=%+v err=%v", wins, err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	// 关闭后通用入口必须返回 ErrClosed。
	if err := db.Write("", "m", 200, variant.NewInt64(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
}

func TestAPITypedHandlesAndPreparedRefs(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, Sync: Synced}
	st, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db, err := st.CreateDatabase("typed")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Float
	if err := db.CreateFloatTable("f", 2); err != nil {
		t.Fatal(err)
	}
	fRef, err := db.PrepareTag("f", "temp")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteFloatBatch("f", []Point{{"temp", 10, 1.25}, {"temp", 20, 2.50}}); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteFloatRef(fRef, 30, 3.75); err != nil {
		t.Fatal(err)
	}

	// 2. Int
	if err := db.CreateIntTable("i"); err != nil {
		t.Fatal(err)
	}
	iRef, err := db.PrepareTag("i", "cnt")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteInt("i", "cnt", 1, -10); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteIntRef(iRef, 2, 20); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteIntBatchRefs([]IntRefPoint{{iRef, 3, 30}}); err != nil {
		t.Fatal(err)
	}
	// 跨表 SeriesRef 必须拒绝。
	if err := db.WriteIntRef(fRef, 4, 40); !errors.Is(err, ErrTableKind) {
		t.Fatalf("cross-table int ref: %v", err)
	}

	// 3. Bool
	if err := db.CreateBoolTable("b"); err != nil {
		t.Fatal(err)
	}
	bRef, err := db.PrepareTag("b", "on")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBool("b", "on", 1, true); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBoolBatchRefs([]BoolRefPoint{{bRef, 2, false}, {bRef, 3, true}}); err != nil {
		t.Fatal(err)
	}

	// 4. String
	if err := db.CreateStringTable("s"); err != nil {
		t.Fatal(err)
	}
	sRefs, err := db.PrepareTags("s", []string{"msg"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteString("s", "msg", 1, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteStringBatchRefs([]StringRefPoint{{sRefs[0], 2, "world"}}); err != nil {
		t.Fatal(err)
	}

	// 5. Structure + PrepareTag / WriteRef
	if err := db.CreateStructureTable("st", []Field{
		{Name: "temp", Kind: FloatKind, Precision: 1},
		{Name: "mode", Kind: StringKind},
	}); err != nil {
		t.Fatal(err)
	}
	vRef, err := db.PrepareTag("st", "dev1")
	if err != nil {
		t.Fatal(err)
	}
	m := variant.NewValueMap(map[string]variant.Variant{
		"temp": variant.NewFloat64(25.5),
		"mode": variant.NewString("auto"),
	})
	if err := db.WriteRef(vRef, 100, m); err != nil {
		t.Fatal(err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开后按库级类型化查询逐项核对。
	st2, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	db2, err := st2.Database("typed")
	if err != nil {
		t.Fatal(err)
	}
	if names := db2.TableNames(); !slices.Equal(names, []string{"b", "f", "i", "s", "st"}) {
		t.Fatalf("reopened TableNames=%v", names)
	}
	if got, err := db2.QueryFloat("f", "temp", 0, 100); err != nil || !slices.Equal(got, []Sample{{10, 1.25}, {20, 2.5}, {30, 3.75}}) {
		t.Fatalf("float query: %v %v", got, err)
	}
	if got, err := db2.QueryInt("i", "cnt", 0, 100); err != nil || !slices.Equal(got, []IntSample{{1, -10}, {2, 20}, {3, 30}}) {
		t.Fatalf("int query: %v %v", got, err)
	}
	if got, err := db2.QueryBool("b", "on", 0, 100); err != nil || !slices.Equal(got, []BoolSample{{1, true}, {2, false}, {3, true}}) {
		t.Fatalf("bool query: %v %v", got, err)
	}
	if got, err := db2.QueryString("s", "msg", 0, 100); err != nil || !slices.Equal(got, []StringSample{{1, "hello"}, {2, "world"}}) {
		t.Fatalf("string query: %v %v", got, err)
	}
	if got, err := db2.QueryWithOptions("st", "dev1", 0, 200, QueryOptions{
		Filter: Cond("temp", OpGreaterThan, variant.NewFloat64(20)),
	}); err != nil || len(got) != 1 {
		t.Fatalf("struct reopened query: %+v %v", got, err)
	}
	_ = time.Second
}
