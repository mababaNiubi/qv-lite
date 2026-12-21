package tsdbv2_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2"
	"github.com/mababaNiubi/variant"
)

func TestPublicFacadeSmoke(t *testing.T) {
	dir := t.TempDir()
	opts := tsdbv2.Options{
		FlushInterval: -1,
		Sync:          tsdbv2.Synced,
	}
	db, err := tsdbv2.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	// 默认动态表通用读写 + 过滤 + 窗口聚合 + 全区间聚合 + 末值查询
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
	agg, ok, err := db.Aggregate("", "tag1", 0, 5000, tsdbv2.QueryOptions{})
	if err != nil || !ok || agg.Count != 2 || agg.Avg != 20 {
		t.Fatalf("generic aggregate: %+v ok=%v err=%v", agg, ok, err)
	}
	last, ok, err := db.QueryLatest("", "tag1")
	if err != nil || !ok || last.Tms != 2000 {
		t.Fatalf("generic latest: %+v ok=%v err=%v", last, ok, err)
	}

	// 强类型建表（只返回 error）+ 原生零装箱读写 + 预解析句柄
	if err := db.CreateFloatTable("temp", 2); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIntTable("counters"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateBoolTable("flags"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateStringTable("logs"); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateStructureTable("dev", []tsdbv2.Field{{Name: "ok", Kind: tsdbv2.BoolKind}}); err != nil {
		t.Fatal(err)
	}

	if err := db.WriteFloat("temp", "s1", 10, 23.45); err != nil {
		t.Fatal(err)
	}
	fRef, err := db.PrepareTag("temp", "s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteFloatRef(fRef, 20, 24.55); err != nil {
		t.Fatal(err)
	}
	cRef, err := db.PrepareTag("counters", "c1")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteIntRef(cRef, 10, 42); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteIntBatchRefs([]tsdbv2.IntRefPoint{{Ref: cRef, Timestamp: 20, Value: 99}}); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBool("flags", "b1", 10, true); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteString("logs", "l1", 10, "ready"); err != nil {
		t.Fatal(err)
	}
	if err := db.Write("dev", "d1", 10, variant.NewValueMap(map[string]variant.Variant{"ok": variant.NewBool(true)})); err != nil {
		t.Fatal(err)
	}

	// 护栏校验：跨表类型错配、混批跨表句柄、零值句柄
	if err := db.WriteInt("temp", "s1", 30, 1); !errors.Is(err, tsdbv2.ErrTableKind) {
		t.Fatalf("WriteInt on float table: %v", err)
	}
	if err := db.WriteIntRef(fRef, 30, 1); !errors.Is(err, tsdbv2.ErrTableKind) {
		t.Fatalf("WriteIntRef with float ref: %v", err)
	}
	if err := db.WriteFloatRef(cRef, 30, 1.5); !errors.Is(err, tsdbv2.ErrPreparedNotFloat) {
		t.Fatalf("WriteFloatRef with int ref: %v", err)
	}
	if err := db.WriteIntBatchRefs([]tsdbv2.IntRefPoint{{Ref: cRef, Timestamp: 30, Value: 1}, {Ref: fRef, Timestamp: 31, Value: 2}}); !errors.Is(err, tsdbv2.ErrInvalidSeriesRef) {
		t.Fatalf("mixed table WriteIntBatchRefs: %v", err)
	}
	if err := db.WriteFloatRef(tsdbv2.SeriesRef{}, 30, 1.5); !errors.Is(err, tsdbv2.ErrInvalidSeriesRef) {
		t.Fatalf("zero SeriesRef: %v", err)
	}

	if err := db.Flush("temp"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if st, err := db.Stats("temp"); err != nil || st.Commits == 0 {
		t.Fatalf("Stats(temp): %+v %v", st, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// 关库后拒写拒查
	if err := db.WriteFloat("temp", "s1", 40, 1.0); !errors.Is(err, tsdbv2.ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
	if _, err := db.QueryInt("counters", "c1", 0, 100); !errors.Is(err, tsdbv2.ErrClosed) {
		t.Fatalf("query after close: %v", err)
	}

	// 重开后旧句柄失效，数据完整可读
	db2, err := tsdbv2.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if err := db2.WriteFloatRef(fRef, 30, 25.0); !errors.Is(err, tsdbv2.ErrInvalidSeriesRef) {
		t.Fatalf("stale ref after reopen: %v", err)
	}
	fGot, err := db2.QueryFloat("temp", "s1", 0, 100)
	if err != nil || !slices.Equal(fGot, []tsdbv2.Sample{{Tms: 10, V: 23.45}, {Tms: 20, V: 24.55}}) {
		t.Fatalf("QueryFloat: %+v %v", fGot, err)
	}
	iGot, err := db2.QueryInt("counters", "c1", 0, 100)
	if err != nil || !slices.Equal(iGot, []tsdbv2.IntSample{{Tms: 10, V: 42}, {Tms: 20, V: 99}}) {
		t.Fatalf("QueryInt: %+v %v", iGot, err)
	}
	bGot, err := db2.QueryBool("flags", "b1", 0, 100)
	if err != nil || !slices.Equal(bGot, []tsdbv2.BoolSample{{Tms: 10, V: true}}) {
		t.Fatalf("QueryBool: %+v %v", bGot, err)
	}
	sGot, err := db2.QueryString("logs", "l1", 0, 100)
	if err != nil || !slices.Equal(sGot, []tsdbv2.StringSample{{Tms: 10, V: "ready"}}) {
		t.Fatalf("QueryString: %+v %v", sGot, err)
	}
}

func TestPublicFacadeCrossDatabaseRefRejected(t *testing.T) {
	st, err := tsdbv2.OpenStore(t.TempDir(), tsdbv2.Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	dbA, err := st.CreateDatabase("a")
	if err != nil {
		t.Fatal(err)
	}
	dbB, err := st.CreateDatabase("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := dbA.CreateFloatTable("m", 0); err != nil {
		t.Fatal(err)
	}
	if err := dbB.CreateFloatTable("m", 0); err != nil {
		t.Fatal(err)
	}
	refA, err := dbA.PrepareTag("m", "s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := dbB.WriteFloatRef(refA, 1, 1.0); !errors.Is(err, tsdbv2.ErrInvalidSeriesRef) {
		t.Fatalf("cross-DB WriteFloatRef: %v", err)
	}
	if err := dbB.WriteFloatBatchRefs([]tsdbv2.RefPoint{{Ref: refA, Timestamp: 1, Value: 1.0}}); !errors.Is(err, tsdbv2.ErrInvalidSeriesRef) {
		t.Fatalf("cross-DB WriteFloatBatchRefs: %v", err)
	}
}
