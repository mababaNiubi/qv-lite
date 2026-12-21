package engine

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func TestAPIQueryFiltersAndAggregates(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, PartitionInterval: 100, Sync: Synced}
	st, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db, err := st.CreateDatabase("q")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Float64：跨磁盘区 + 内存表覆盖去重 + NaN / -0.0 + 全部操作符 + 自然桶聚合
	if err := db.CreateFloatTable("f", 0); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteFloatBatch("f", []Point{
		{"s", 10, 10},
		{"s", 20, 20},
		{"s", 110, 30},
		{"s", 120, math.NaN()},
		{"s", 130, math.Copysign(0, -1)}, // -0.0
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush("f"); err != nil {
		t.Fatal(err)
	}
	// 内存表中覆盖 ts=20 并新增 ts=210
	if err := db.WriteFloatBatch("f", []Point{
		{"s", 20, 25},
		{"s", 210, 50},
	}); err != nil {
		t.Fatal(err)
	}

	// 比较符与逻辑组合
	got, err := db.QueryFloatWithOptions("f", "s", 0, math.MaxInt64, QueryOptions{
		Filter: And(
			Cond("", OpGreaterThanOrEqual, variant.NewFloat64(10)),
			Not(Cond("", OpEqual, variant.NewFloat64(30))),
		),
	})
	if err != nil || !slices.Equal(got, []Sample{{10, 10}, {20, 25}, {210, 50}}) {
		t.Fatalf("float filtered: %v %v", got, err)
	}
	// NaN 遵循 IEEE-754：!= 为 true，其余为 false。
	nanNotEq, err := db.QueryFloatWithOptions("f", "s", 115, 125, QueryOptions{
		Filter: Cond("", OpNotEqual, variant.NewFloat64(0)),
	})
	if err != nil || len(nanNotEq) != 1 || !math.IsNaN(nanNotEq[0].V) {
		t.Fatalf("NaN != 0: %v %v", nanNotEq, err)
	}
	// 全区间聚合（跳过 NaN）
	agg, ok, err := db.Aggregate("f", "s", 0, math.MaxInt64, QueryOptions{})
	if err != nil || !ok {
		t.Fatalf("float agg: ok=%v err=%v", ok, err)
	}
	if minV, _ := agg.Min.AsFloat64(); agg.Count != 6 || !agg.HasValue || minV != 0 || agg.Max.AsString() != "50" || agg.Sum != 115 || agg.Avg != 23 {
		t.Fatalf("unexpected float agg: %+v", agg)
	}
	if agg.FirstTms != 10 || agg.LastTms != 210 {
		t.Fatalf("first/last tms mismatch: %+v", agg)
	}

	// 全部 7 种自然桶窗口聚合（window=100：[0,99], [100,199], [200,299]）
	avgWins, err := db.QueryWindow("f", "s", 0, math.MaxInt64, 100, AggAvg, QueryOptions{})
	if err != nil || len(avgWins) != 3 {
		t.Fatalf("avgWins=%+v err=%v", avgWins, err)
	}
	if f0, _ := avgWins[0].Value.AsFloat64(); f0 != 17.5 || avgWins[0].Tms != 0 || avgWins[0].Count != 2 {
		t.Fatalf("bucket 0 avg=%+v", avgWins[0])
	}
	if f1, _ := avgWins[1].Value.AsFloat64(); f1 != 15 || avgWins[1].Tms != 100 || avgWins[1].Count != 3 {
		t.Fatalf("bucket 100 avg=%+v", avgWins[1])
	}
	if f2, _ := avgWins[2].Value.AsFloat64(); f2 != 50 || avgWins[2].Tms != 200 || avgWins[2].Count != 1 {
		t.Fatalf("bucket 200 avg=%+v", avgWins[2])
	}

	// Limit / Offset / MaxPoints / Ctx 取消 / 非法 window
	paged, err := db.QueryFloatWithOptions("f", "s", 0, math.MaxInt64, QueryOptions{Offset: 1, Limit: 2})
	if err != nil || !slices.Equal(paged, []Sample{{20, 25}, {110, 30}}) {
		t.Fatalf("paged=%v err=%v", paged, err)
	}
	if _, err := db.QueryFloatWithOptions("f", "s", 0, math.MaxInt64, QueryOptions{MaxPoints: 2}); !errors.Is(err, ErrQueryLimitExceeded) {
		t.Fatalf("expected ErrQueryLimitExceeded, got %v", err)
	}
	if _, err := db.QueryWindow("f", "s", 0, 100, 0, AggAvg, QueryOptions{}); !errors.Is(err, ErrInvalidWindowSize) {
		t.Fatalf("expected ErrInvalidWindowSize, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryFloatWithOptions("f", "s", 0, math.MaxInt64, QueryOptions{Ctx: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// 2. Int64 混合浮点/整数条件与精确 int64 Min/Max
	if err := db.CreateIntTable("i"); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteIntBatch("i", []IntPoint{{"c", 1, -5}, {"c", 2, 10}, {"c", 3, 15}}); err != nil {
		t.Fatal(err)
	}
	ig, err := db.QueryIntWithOptions("i", "c", 0, 10, QueryOptions{Filter: Cond("", OpGreaterThan, variant.NewFloat64(9.5))})
	if err != nil || !slices.Equal(ig, []IntSample{{2, 10}, {3, 15}}) {
		t.Fatalf("int vs float filter: %v %v", ig, err)
	}
	iAgg, ok, err := db.Aggregate("i", "c", 0, 10, QueryOptions{})
	if err != nil || !ok || iAgg.Min.Type() != variant.TypeInt64 || iAgg.Max.Type() != variant.TypeInt64 {
		t.Fatalf("int agg lost int64 type: %+v ok=%v err=%v", iAgg, ok, err)
	}

	// 3. String 与 Bool：仅允许 = / !=，算术聚合返回 ErrValueType
	if err := db.CreateStringTable("s"); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteStringBatch("s", []StringPoint{{"k", 1, "a"}, {"k", 2, "b"}, {"k", 3, "a"}}); err != nil {
		t.Fatal(err)
	}
	sg, err := db.QueryStringWithOptions("s", "k", 0, 10, QueryOptions{
		Filter: Or(Cond("", OpEqual, variant.NewString("b"))),
	})
	if err != nil || !slices.Equal(sg, []StringSample{{2, "b"}}) {
		t.Fatalf("string filter: %v %v", sg, err)
	}
	if _, err := db.QueryStringWithOptions("s", "k", 0, 10, QueryOptions{Filter: Cond("", OpGreaterThan, variant.NewString("a"))}); !errors.Is(err, ErrInvalidCondition) {
		t.Fatalf("expected ErrInvalidCondition for string >, got %v", err)
	}
	if _, err := db.QueryWindow("s", "k", 0, 10, 5, AggAvg, QueryOptions{}); !errors.Is(err, ErrValueType) {
		t.Fatalf("expected ErrValueType for string Avg, got %v", err)
	}
	// 非算术聚合 AggFirst / AggLast / AggCount 正常支持。
	sFirst, err := db.QueryWindow("s", "k", 0, 10, 10, AggFirst, QueryOptions{})
	if err != nil || len(sFirst) != 1 || sFirst[0].Value.AsString() != "a" || sFirst[0].Count != 3 {
		t.Fatalf("string first window: %+v %v", sFirst, err)
	}
	sLast, err := db.QueryWindow("s", "k", 0, 10, 10, AggLast, QueryOptions{})
	if err != nil || len(sLast) != 1 || sLast[0].Value.AsString() != "a" {
		t.Fatalf("string last window: %+v %v", sLast, err)
	}

	// 4. Structure 嵌套路径过滤 + 缺字段跳过不中断查询
	if err := db.CreateStructureTable("dev", []Field{
		{Name: "sensor", Kind: StructureKind, Fields: []Field{
			{Name: "temp", Kind: FloatKind, Precision: 1},
		}},
		{Name: "status", Kind: StringKind},
	}); err != nil {
		t.Fatal(err)
	}
	m1 := variant.NewValueMap(map[string]variant.Variant{
		"sensor": variant.NewValueMap(map[string]variant.Variant{
			"temp": variant.NewFloat64(30.5),
		}),
		"status": variant.NewString("ok"),
	})
	m2 := variant.NewValueMap(map[string]variant.Variant{
		"status": variant.NewString("warn"), // 缺少 sensor.temp 字段
	})

	if err := db.WriteBatch("dev", []ValuePoint{{"d1", 10, m1}, {"d1", 20, m2}}); err != nil {
		t.Fatal(err)
	}
	stGot, err := db.QueryWithOptions("dev", "d1", 0, 100, QueryOptions{
		Filter: Cond("sensor.temp", OpGreaterThan, variant.NewFloat64(25)),
	})
	if err != nil || len(stGot) != 1 || stGot[0].Tms != 10 {
		t.Fatalf("struct nested filter (missing field should skip): %+v %v", stGot, err)
	}
	// 非法条件测试
	if _, err := db.QueryFloatWithOptions("f", "s", 0, 100, QueryOptions{Filter: And()}); !errors.Is(err, ErrInvalidCondition) {
		t.Fatalf("expected ErrInvalidCondition for empty And, got %v", err)
	}
	if _, err := db.QueryFloatWithOptions("f", "s", 0, 100, QueryOptions{Filter: LogicalCondition{Op: LogicalNot}}); !errors.Is(err, ErrInvalidCondition) {
		t.Fatalf("expected ErrInvalidCondition for invalid Not, got %v", err)
	}
	_ = time.Nanosecond
}
