package wire

import (
	"reflect"
	"strings"
	"testing"
)

func TestBatch(t *testing.T) {
	for _, k := range []string{"int", "float", "bool", "string"} {
		b := Batch{"db", "t", k, []Row{{Tag: "a", Time: 1}, {Tag: "二", Time: 3}, {Tag: "a", Time: 4}}}
		for i := range b.Rows {
			b.Rows[i].Kind = k
		}
		switch k {
		case "int", "float":
			b.Rows[0].Bits = ^uint64(0)
		case "bool":
			b.Rows[0].Bits = 1
		case "string":
			b.Rows[0].Text = "状态"
		}
		data, e := Encode(nil, b)
		if e != nil {
			t.Fatal(e)
		}
		r, e := Decode(data)
		if e != nil || !reflect.DeepEqual(r, b) {
			t.Fatal(e, r)
		}
		for i := range data {
			if _, e = Decode(data[:i]); e == nil {
				t.Fatal(i)
			}
		}
		if _, e = Decode(append(data, 1)); e == nil {
			t.Fatal("trailing byte")
		}
	}
	a := make([]Row, 18)
	for i := range a {
		a[i] = Row{Tag: "a", Text: strings.Repeat("a", MaxText)}
	}
	if _, e := Encode(nil, Batch{"d", "t", "string", a}); e == nil {
		t.Fatal("oversize")
	}
}
func FuzzBatch(f *testing.F) {
	b, _ := Encode(nil, Batch{"db", "t", "bool", []Row{{Tag: "a"}}})
	f.Add(b)
	f.Fuzz(func(t *testing.T, src []byte) {
		if b, e := Decode(src); e == nil {
			if _, e = Encode(nil, b); e != nil {
				t.Fatal(e)
			}
		}
	})
}
