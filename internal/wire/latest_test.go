package wire

import (
	"reflect"
	"testing"
)

func TestLatestWire(t *testing.T) {
	tags := []string{"a", "二", "a"}
	req, e := LatestRequest("d", "t", tags)
	if e != nil {
		t.Fatal(e)
	}
	db, table, got, e := ParseLatest(req)
	if e != nil || db != "d" || table != "t" || !reflect.DeepEqual(got, tags) {
		t.Fatal(db, table, got, e)
	}
	for i := range req {
		if _, _, _, e := ParseLatest(req[:i]); e == nil {
			t.Fatal("truncated request", i)
		}
	}
	if _, _, _, e := ParseLatest(append(req, 0)); e == nil {
		t.Fatal("trailing request")
	}
	for _, k := range []string{"bool", "string", "int", "float"} {
		values := []LatestValue{{Status: "not_found"}, {Status: "empty"}, {Status: "found", Time: 1}}
		switch k {
		case "bool":
			values[2].Bits = 1
		case "string":
			values[2].Text = "中文\x00"
		default:
			values[2].Bits = 0xfff8000000000002
		}
		b := LatestReply(k, len(tags))
		for i, v := range values {
			b, e = v.Append(b, tags[i], k)
			if e != nil {
				t.Fatal(e)
			}
		}
		vs, e := ReadLatest(b, k, tags)
		if e != nil || !reflect.DeepEqual(vs, values) {
			t.Fatal(k, vs, e)
		}
		for i := range b {
			if _, e := ReadLatest(b[:i], k, tags); e == nil {
				t.Fatal("truncated reply", i)
			}
		}
		if _, e := ReadLatest(append(b, 0), k, tags); e == nil {
			t.Fatal("trailing reply")
		}
		if _, e := ReadLatest(b, k, []string{"二", "a", "a"}); e == nil {
			t.Fatal("incorrect order")
		}
		if k == "bool" {
			b[len(b)-8] = 2
			if _, e := ReadLatest(b, k, tags); e == nil {
				t.Fatal("bad bool")
			}
		}
	}
}
