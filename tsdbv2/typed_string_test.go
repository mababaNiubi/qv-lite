package tsdbv2

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func TestFixedStringScalarConversions(t *testing.T) {
	for _, tc := range []struct {
		v    variant.Variant
		want string
	}{
		{variant.NewString(""), ""}, {variant.NewBool(true), "1"}, {variant.NewBool(false), "0"},
		{variant.NewInt64(-25), "-25"}, {variant.NewUInt64(math.MaxUint64), "18446744073709551615"},
		{variant.NewFloat64(12.5), "12.5"}, {variant.NewString("a\x00b"), "a\x00b"},
	} {
		got, err := valueText(tc.v)
		if err != nil || got != tc.want {
			t.Fatalf("%v -> %q (%v), want %q", tc.v.Type(), got, err, tc.want)
		}
	}
	for _, v := range []variant.Variant{variant.NewEmpty(), variant.NewValueList([]variant.Variant{variant.NewInt64(1)}), variant.NewValueMap(map[string]variant.Variant{}), variant.NewFloat64(math.Inf(1))} {
		if _, err := valueText(v); !errors.Is(err, ErrValueType) {
			t.Fatalf("unsupported type %v: %v", v.Type(), err)
		}
	}
}

func TestStoreStringLifecycle(t *testing.T) {
	const envDir = "QV2_TEXT_CRASH_DIR"
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1, MaxParts: 1}
	limit := strings.Repeat("测", MaxTextBytes/len("测")) + strings.Repeat("x", MaxTextBytes%len("测"))
	replayedLimit := limit[:len(limit)-1] + "!"
	check := func(tab ValueTable, updated bool) {
		t.Helper()
		want := []string{"", limit, "first"}
		if updated {
			want = []string{"", replayedLimit, "18446744073709551615", "1"}
		}
		rows, err := tab.Query("pump", 0, 10)
		if err != nil || len(rows) != len(want) {
			t.Fatalf("range rows %d want %d: %v", len(rows), len(want), err)
		}
		for i, row := range rows {
			if row.Tms != int64(i+1) || row.Value.Type() != variant.TypeString || row.Value.AsString() != want[i] {
				t.Fatalf("row %d has ts %d type %v bytes %d, want %d bytes", i, row.Tms, row.Value.Type(), len(row.Value.AsString()), len(want[i]))
			}
		}
		last, ok, err := tab.QueryLatest("pump")
		if err != nil || !ok || last.Tms != int64(len(want)) || last.Value.Type() != variant.TypeString || last.Value.AsString() != want[len(want)-1] {
			t.Fatalf("latest %+v %v %v", last, ok, err)
		}
	}
	if dir := os.Getenv(envDir); dir != "" {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.CreateDatabase("plant")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = d.CreateTable("events", TableKind("json")); !errors.Is(err, ErrTableKind) {
			t.Fatalf("unsupported JSON table: %v", err)
		}
		if _, err = d.Table("events"); !errors.Is(err, ErrCatalogNotFound) {
			t.Fatalf("rejected kind reached catalog: %v", err)
		}
		a, err := d.CreateTable("text", StringKind)
		if err != nil {
			t.Fatal(err)
		}
		b, err := d.CreateTable("counter", IntKind)
		if err != nil {
			t.Fatal(err)
		}
		if err = a.WriteBatch([]ValuePoint{{"pump", 3, variant.NewString("first")}, {"pump", 1, variant.NewString("")}, {"pump", 2, variant.NewString(limit)}}); err != nil {
			t.Fatal(err)
		}
		check(a, false)
		if err = a.Flush(); err != nil {
			t.Fatal(err)
		}
		check(a, false)
		if err = a.WriteBatch([]ValuePoint{{"pump", 4, variant.NewBool(true)}, {"pump", 3, variant.NewUInt64(math.MaxUint64)}, {"pump", 2, variant.NewString(replayedLimit)}}); err != nil {
			t.Fatal(err)
		}
		err = a.WriteBatch([]ValuePoint{{"pump", 5, variant.NewString("must not appear")}, {"pump", 6, variant.NewString(limit + "x")}})
		if !errors.Is(err, ErrTextTooLong) {
			t.Fatalf("over limit: %v", err)
		}
		for _, v := range []variant.Variant{variant.NewValueMap(map[string]variant.Variant{"reading": variant.NewInt64(1)}), variant.NewValueList([]variant.Variant{variant.NewString("x")})} {
			if err = a.Write("pump", 5, v); !errors.Is(err, ErrValueType) {
				t.Fatalf("container accepted as string: %v", err)
			}
		}
		check(a, true)
		if err = b.Write("pump", 4, variant.NewInt64(799)); err != nil {
			t.Fatal(err)
		}
		if err = b.Sync(); err != nil {
			t.Fatal(err)
		}
		if err = a.Sync(); err != nil {
			t.Fatal(err)
		}
		os.Exit(33)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreStringLifecycle$", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), envDir+"="+dir)
	out, err := cmd.CombinedOutput()
	var child *exec.ExitError
	if !errors.As(err, &child) || child.ExitCode() != 33 {
		t.Fatalf("child: %v\n%s", err, out)
	}
	for round := 0; round < 2; round++ {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		d, err := s.Database("plant")
		if err != nil {
			t.Fatal(err)
		}
		a, err := d.Table("text")
		if err != nil {
			t.Fatal(err)
		}
		b, err := d.Table("counter")
		if err != nil {
			t.Fatal(err)
		}
		counter, ok, err := b.QueryLatest("pump")
		if err != nil || !ok || counter.Value.Type() != variant.TypeInt64 || counter.Value.AsString() != "799" {
			t.Fatalf("counter routing: %+v %v %v", counter, ok, err)
		}
		check(a, true)
		if round == 0 {
			if err = a.Flush(); err != nil {
				t.Fatal(err)
			}
			if st := d.open[d.registry.entries["text"].ID].Stats(); st.Merges != 1 {
				t.Fatalf("expected merged string extent: %+v", st)
			}
			check(a, true)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
