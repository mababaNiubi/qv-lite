package tsdb

import (
	"context"
	"errors"
	"testing"

	"github.com/mababaNiubi/variant"
)

// DB.QueryWindow plugs into the same materialized walk as Query but applies
// Limit/Offset to the produced windows, so the engine stops early instead of
// aggregating the whole range. The output must match slicing the full result.
func TestQueryWindowLimitOffsetMatchesFullResult(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	base := int64(1_700_000_000_000_000_000)
	const points = 100
	const window = int64(10_000)
	for i := 0; i < points; i++ {
		if ok, werr := db.Write("", "t", base+int64(i)*1000, variant.NewFloat64(float64(i))); werr != nil || !ok {
			t.Fatalf("write %d: ok=%v err=%v", i, ok, werr)
		}
	}
	full, err := db.QueryWindow("", "t", base-1, base+int64(points)*1000, window, AvgFusion, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) < 8 {
		t.Fatalf("full result has %d windows, want at least 8", len(full))
	}
	for _, tc := range []struct {
		name   string
		limit  int
		offset int64
	}{
		{"first3", 3, 0},
		{"offset2limit3", 3, 2},
		{"offsetOnly", 0, 4},
		{"limitOnly", 5, 0},
		{"beyondEnd", 5, int64(len(full)) + 10},
	} {
		got, err := db.QueryWindow("", "t", base-1, base+int64(points)*1000, window, AvgFusion, nil,
			&QueryOptions{Limit: tc.limit, Offset: tc.offset})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		want := full
		if tc.offset > 0 {
			if int64(len(want)) <= tc.offset {
				want = nil
			} else {
				want = want[tc.offset:]
			}
		}
		if tc.limit > 0 && len(want) > tc.limit {
			want = want[:tc.limit]
		}
		if len(got) != len(want) {
			t.Fatalf("%s: %d windows, want %d", tc.name, len(got), len(want))
		}
		for i := range got {
			gv, _ := got[i].V.AsFloat64()
			wv, _ := want[i].V.AsFloat64()
			if got[i].Tms != want[i].Tms || gv != wv {
				t.Fatalf("%s: window %d = {%d %v}, want {%d %v}", tc.name, i, got[i].Tms, gv, want[i].Tms, wv)
			}
		}
	}

	if _, err := db.QueryWindow("", "t", base, base+1, 0, AvgFusion, nil, nil); !errors.Is(err, ErrorInvalidWindowSize) {
		t.Fatalf("windowSize=0 returned %v, want %v", err, ErrorInvalidWindowSize)
	}
}
