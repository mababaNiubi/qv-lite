package engine

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

func structureObject(kv map[string]variant.Variant) variant.Variant { return variant.NewValueMap(kv) }
func structureFields(v variant.Variant) map[string]variant.Variant {
	fields := make(map[string]variant.Variant)
	v.Range(func(k string, val variant.Variant) bool { fields[k] = val; return true })
	return fields
}

func TestStoreStructureEvolutionAndDynamicRecovery(t *testing.T) {
	const envDir = "QV2_SCHEMA_EVOLUTION_DIR"
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1, MaxParts: 1}
	check := func(fixed, dynamic ValueTable) {
		t.Helper()
		rows, err := fixed.Query("pump", 0, 10)
		if err != nil || len(rows) != 3 {
			t.Fatalf("structure rows %d: %v", len(rows), err)
		}
		first := structureFields(rows[0].Value)
		code, _ := first["code"].AsInt64()
		if len(first) != 3 || first["code"].Type() != variant.TypeInt64 || code != 0 || first["label"].Type() != variant.TypeString || first["label"].AsString() != "" {
			t.Fatalf("old schema row: %v", first)
		}
		state := structureFields(first["state"])
		on, _ := state["on"].AsBool()
		if len(state) != 1 || state["on"].Type() != variant.TypeBool || on {
			t.Fatalf("old nested row: %v", state)
		}
		oldWAL := structureFields(rows[1].Value)
		val, has := oldWAL["state"]
		if len(oldWAL) != 1 || !has || val.Type() != variant.TypeEmpty {
			t.Fatalf("old WAL row reconstructed missing fields: %v", oldWAL)
		}
		last, ok, err := fixed.QueryLatest("pump")
		if err != nil || !ok || last.Tms != 3 {
			t.Fatalf("fixed latest: %v %v %v", last, ok, err)
		}
		for _, p := range []ValueSample{rows[2], last} {
			newFields := structureFields(p.Value)
			null, has := newFields["alarm"]
			state := structureFields(newFields["state"])
			n, err := state["temp"].AsFloat64()
			u, uerr := newFields["raw"].AsUInt64()
			if len(newFields) != 3 || !has || null.Type() != variant.TypeEmpty || len(state) != 1 || state["temp"].Type() != variant.TypeFloat64 || err != nil || n != 21.25 || uerr != nil || u != math.MaxUint64 || newFields["raw"].Type() != variant.TypeUInt64 {
				t.Fatalf("new row: %v", newFields)
			}
		}
		r, err := dynamic.Query("pump", 0, 10)
		if err != nil || len(r) != 4 {
			t.Fatalf("dynamic rows %d: %v", len(r), err)
		}
		if r[0].Value.Type() != variant.TypeFloat64 || r[1].Value.Type() != variant.TypeBool || r[2].Value.Type() != variant.TypeUInt64 || r[3].Value.Type() != variant.TypeString {
			t.Fatalf("dynamic type changes: %+v", r)
		}
		f, _ := r[0].Value.AsFloat64()
		b, _ := r[1].Value.AsBool()
		u, _ := r[2].Value.AsUInt64()
		if f != 1.5 || !b || u != math.MaxUint64 || r[3].Value.AsString() != "" {
			t.Fatalf("dynamic values: %+v", r)
		}
		last, ok, err = dynamic.QueryLatest("pump")
		if err != nil || !ok || last.Tms != 4 || last.Value.Type() != variant.TypeString || last.Value.AsString() != "" {
			t.Fatalf("dynamic latest: %+v %t %v", last, ok, err)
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
		initial := []Field{{Name: "code", Kind: IntKind}, {Name: "label", Kind: StringKind}, {Name: "state", Kind: StructureKind, Fields: []Field{{Name: "on", Kind: BoolKind}}}}
		fixed, err := d.CreateStructureTable("status", initial)
		if err != nil {
			t.Fatal(err)
		}
		initial[0].Name = "changed by caller"
		dynamic, err := d.CreateTable("change", UnknownKind)
		if err != nil {
			t.Fatal(err)
		}
		if err = fixed.Write("pump", 1, structureObject(map[string]variant.Variant{"code": variant.NewInt64(0), "label": variant.NewString(""), "state": structureObject(map[string]variant.Variant{"on": variant.NewBool(false)})})); err != nil {
			t.Fatal(err)
		}
		if err = dynamic.Write("pump", 1, variant.NewFloat64(1.5)); err != nil {
			t.Fatal(err)
		}
		if err = fixed.Flush(); err != nil {
			t.Fatal(err)
		}
		if err = dynamic.Flush(); err != nil {
			t.Fatal(err)
		}
		if err = fixed.Write("pump", 2, structureObject(map[string]variant.Variant{"state": variant.NewEmpty()})); err != nil {
			t.Fatal(err)
		}
		add := []Field{{Name: "alarm", Kind: BoolKind}, {Name: "state", Kind: StructureKind, Fields: []Field{{Name: "temp", Kind: FloatKind, Precision: 2}}}, {Name: "raw", Kind: UnknownKind}, {Name: "message", Kind: StringKind}}
		if err = d.AddFields("status", add); err != nil {
			t.Fatal(err)
		}
		add[1].Fields[0].Name = "modified"
		desc, err := d.DescribeTable("status")
		if err != nil {
			t.Fatal(err)
		}
		desc.Fields[2].Fields[0].Name = "mutated description"
		next, err := d.DescribeTable("status")
		if err != nil || next.Revision != 2 || next.Kind != StructureKind || next.Fields[2].Fields[0].Name != "on" || next.Fields[2].Fields[1].Name != "temp" {
			t.Fatalf("schema alias or unstable IDs: %+v %v", next, err)
		}
		if err = d.AddFields("status", []Field{{Name: "leaked", Kind: StringKind}, {Name: "code", Kind: StringKind}}); !errors.Is(err, ErrFieldDefinition) {
			t.Fatalf("redefined field: %v", err)
		}
		newRow := structureObject(map[string]variant.Variant{
			"alarm": variant.NewEmpty(), "raw": variant.NewUInt64(math.MaxUint64), "state": structureObject(map[string]variant.Variant{"temp": variant.NewFloat64(21.249)}),
		})
		if err = fixed.Write("pump", 3, newRow); err != nil {
			t.Fatal(err)
		}
		for _, bad := range []variant.Variant{
			structureObject(map[string]variant.Variant{"state": structureObject(map[string]variant.Variant{"unexpected": variant.NewInt64(1)})}),
			structureObject(map[string]variant.Variant{"leaked": variant.NewString("x")}),
		} {
			if err = fixed.WriteBatch([]ValuePoint{{"ghost", 4, newRow}, {"ghost", 5, bad}}); !errors.Is(err, ErrUnknownField) {
				t.Fatalf("unknown field: %v", err)
			}
		}
		large := variant.NewString(strings.Repeat("a", MaxTextBytes))
		if err = fixed.Write("ghost", 6, structureObject(map[string]variant.Variant{"label": large, "message": large})); !errors.Is(err, ErrStructureTooLong) {
			t.Fatalf("oversize aggregate: %v", err)
		}
		if d.open[d.registry.entries["status"].ID].series.resolve("ghost") != nil {
			t.Fatal("rejected structure allocated tag")
		}
		if err = dynamic.WriteBatch([]ValuePoint{{"pump", 2, variant.NewBool(true)}, {"pump", 3, variant.NewUInt64(math.MaxUint64)}, {"pump", 4, variant.NewString("")}}); err != nil {
			t.Fatal(err)
		}
		for _, v := range []variant.Variant{newRow, variant.NewValueList([]variant.Variant{variant.NewInt64(1)})} {
			if err = dynamic.Write("pump", 5, v); err == nil {
				t.Fatal("dynamic accepted map/list")
			}
		}
		check(fixed, dynamic)
		if err = fixed.Sync(); err != nil {
			t.Fatal(err)
		}
		if err = dynamic.Sync(); err != nil {
			t.Fatal(err)
		}
		os.Exit(35)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreStructureEvolutionAndDynamicRecovery$", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), envDir+"="+dir)
	out, err := cmd.CombinedOutput()
	var child *exec.ExitError
	if !errors.As(err, &child) || child.ExitCode() != 35 {
		t.Fatalf("child: %v\n%s", err, out)
	}
	for round := 0; round < 2; round++ {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		d, err := s.Database("plant")
		if err != nil {
			t.Fatal(err)
		}
		fixed, err := d.Table("status")
		if err != nil {
			t.Fatal(err)
		}
		dynamic, err := d.Table("change")
		if err != nil {
			t.Fatal(err)
		}
		check(fixed, dynamic)
		if round == 0 {
			for _, name := range []string{"status", "change"} {
				tab, err := d.Table(name)
				if err != nil {
					t.Fatal(err)
				}
				if err = tab.Flush(); err != nil {
					t.Fatal(err)
				}
				if st := d.open[d.registry.entries[name].ID].Stats(); st.Merges != 1 {
					t.Fatalf("%s did not merge: %+v", name, st)
				}
			}
			check(fixed, dynamic)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreConcurrentFieldAdditions(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	d, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	tab, err := d.CreateStructureTable("status", []Field{{Name: "initial", Kind: IntKind}})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, 3)
	for _, key := range []string{"x", "y"} {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; errs <- d.AddFields("status", []Field{{Name: key, Kind: BoolKind}}) }()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		row := structureObject(map[string]variant.Variant{"initial": variant.NewInt64(1)})
		for i := 0; i < 32; i++ {
			if err := tab.Write("pump", int64(i), row); err != nil {
				errs <- err
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	desc, err := d.DescribeTable("status")
	if err != nil || desc.Revision != 3 || len(desc.Fields) != 3 {
		t.Fatalf("concurrent catalog state %+v, %v", desc, err)
	}
	if err = tab.Write("pump", 32, structureObject(map[string]variant.Variant{"x": variant.NewBool(true), "y": variant.NewBool(false)})); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d, err = s.Database("plant")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := d.DescribeTable("status")
	if err != nil || !reflect.DeepEqual(desc, reopened) || len(d.open) != 0 {
		t.Fatalf("cold description changed or opened the table: %+v %v", reopened, err)
	}
	tab, err = d.Table("status")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tab.Query("pump", 0, 32)
	if err != nil || len(rows) != 33 {
		t.Fatalf("concurrent schema revisions lost a write: %d, %v", len(rows), err)
	}
	last := structureFields(rows[32].Value)
	if len(last) != 2 || last["x"].Type() != variant.TypeBool || last["y"].Type() != variant.TypeBool {
		t.Fatal("lost field", last)
	}
}
