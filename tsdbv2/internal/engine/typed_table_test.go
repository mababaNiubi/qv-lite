package engine

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func TestFixedIntegerText(t *testing.T) {
	for _, tc := range []struct {
		text string
		want int64
	}{
		{"9007199254740993", 9007199254740993}, {"-9.007199254740993e15", -9007199254740993},
		{"9223372036854775807.0", math.MaxInt64}, {"-9223372036854775808", math.MinInt64},
		{"0x7fff_ffff_ffff_ffffp0", math.MaxInt64}, {"0x1.8p+1", 3}, {"-.9", 0},
		{"-27.89", -27}, {"0.0012e4", 12}, {"+1.2e-900000000", 0}, {"0x1.fp-3", 0},
	} {
		n, err := parseIntegerText(tc.text)
		if err != nil || n != tc.want {
			t.Errorf("%q = %d, %v; want %d", tc.text, n, err, tc.want)
		}
	}
	for _, bad := range []string{"9223372036854775808", "-9223372036854775809", "-9223372036854775808.1", "1e900000000", "0x8000000000000000p0", "NaN", "Inf", "", "0b10", "2x-1"} {
		if n, err := parseIntegerText(bad); err == nil {
			t.Errorf("%q accepted as %d", bad, n)
		}
	}
}

func TestStoreTypedLifecycle(t *testing.T) {
	const childDir = "QV2_FIXED_TYPE_CRASH_DIR"
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1, MaxParts: 1}
	check := func(tab ValueTable, counts bool, second bool) {
		t.Helper()
		got, err := tab.Query("pump", 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		n := 2
		if second {
			n = 3
		}
		if len(got) != n {
			t.Fatalf("rows %d, want %d", len(got), n)
		}
		for i, p := range got {
			if p.Tms != int64(i+1) {
				t.Fatalf("out-of-order or duplicate: %v", got)
			}
			if counts {
				want := []int64{math.MinInt64, math.MaxInt64}
				if second {
					want = []int64{math.MinInt64, 9007199254740993, math.MaxInt64}
				}
				v, err := p.Value.AsInt64()
				if p.Value.Type() != variant.TypeInt64 || err != nil || v != want[i] {
					t.Fatalf("int row %d = %v (%v)", i, v, p.Value.Type())
				}
			} else {
				want := []bool{false, true}
				if second {
					want = []bool{false, false, true}
				}
				v, err := p.Value.AsBool()
				if p.Value.Type() != variant.TypeBool || err != nil || v != want[i] {
					t.Fatalf("bool row %d = %v (%v)", i, v, p.Value.Type())
				}
			}
		}
		last, ok, err := tab.QueryLatest("pump")
		if err != nil || !ok || last.Tms != got[n-1].Tms || last.Value.Type() != got[n-1].Value.Type() || last.Value.AsString() != got[n-1].Value.AsString() {
			t.Fatalf("latest mismatch: %+v, %t, %v", last, ok, err)
		}
	}
	if dir := os.Getenv(childDir); dir != "" {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.CreateDatabase("plant")
		if err != nil {
			t.Fatal(err)
		}
		a, err := d.CreateTable("count", IntKind)
		if err != nil {
			t.Fatal(err)
		}
		b, err := d.CreateTable("switch", BoolKind)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = d.FloatTable("count"); !errors.Is(err, ErrTableKind) {
			t.Fatal("float handle to integer table", err)
		}
		if err = a.WriteBatch([]ValuePoint{{"pump", 2, variant.NewInt64(math.MaxInt64)}, {"pump", 1, variant.NewInt64(math.MinInt64)}}); err != nil {
			t.Fatal(err)
		}
		if err = b.WriteBatch([]ValuePoint{{"pump", 2, variant.NewBool(true)}, {"pump", 1, variant.NewBool(false)}}); err != nil {
			t.Fatal(err)
		}
		check(a, true, false)
		check(b, false, false)
		for _, tab := range []ValueTable{a, b} {
			if err = tab.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		check(a, true, false)
		check(b, false, false)
		if err = a.WriteBatch([]ValuePoint{{"pump", 3, variant.NewUInt64(math.MaxInt64)}, {"pump", 2, variant.NewString("9007199254740993")}}); err != nil {
			t.Fatal(err)
		}
		if err = b.WriteBatch([]ValuePoint{{"pump", 3, variant.NewUInt64(math.MaxUint64)}, {"pump", 2, variant.NewString("false")}}); err != nil {
			t.Fatal(err)
		}
		err = a.WriteBatch([]ValuePoint{{"pump", 4, variant.NewInt64(7)}, {"pump", 5, variant.NewUInt64(math.MaxUint64)}})
		if !errors.Is(err, ErrIntegerRange) {
			t.Fatalf("overflow response: %v", err)
		}
		err = b.WriteBatch([]ValuePoint{{"pump", 4, variant.NewBool(true)}, {"pump", 5, variant.NewString("maybe")}})
		if !errors.Is(err, ErrValueType) {
			t.Fatalf("invalid boolean response: %v", err)
		}
		check(a, true, true)
		check(b, false, true)
		for _, tab := range []ValueTable{a, b} {
			if err = tab.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		os.Exit(31)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreTypedLifecycle$", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	output, err := cmd.CombinedOutput()
	var child *exec.ExitError
	if !errors.As(err, &child) || child.ExitCode() != 31 {
		t.Fatalf("child: %v\n%s", err, output)
	}
	// 交错的 Int、Bool 记录首次重开按表限额恢复，随后再走普通打开。
	for round := 0; round < 2; round++ {
		opts.WriteBufferBytes = 0
		if round == 0 {
			opts.WriteBufferBytes = 64 << 10
		}
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.Database("plant")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"count", "switch"} {
			tab, err := d.Table(name)
			if err != nil {
				t.Fatal(err)
			}
			check(tab, name == "count", true)
			if round == 0 {
				if err = tab.Flush(); err != nil {
					t.Fatal(err)
				}
				if st := d.open[d.registry.entries[name].ID].Stats(); st.Merges != 1 {
					t.Fatalf("expected merged %s extent: %+v", name, st)
				}
				check(tab, name == "count", true)
			}
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
