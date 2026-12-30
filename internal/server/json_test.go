package server

import (
	"encoding/json"
	"testing"
)

func TestStrictBatch(t *testing.T) {
	q, err := decode([]byte(`{"points":[{"value":-1.5e+2, "time":"2026-01-01T00:00:00.000000001Z","tag":"a\\b\uD83D\uDE80"},{"tag":"s","value":"x\"y","time":"2"}],"table":"x","d\u0062":"main"}`), true)
	if err != nil || len(q.points) != 2 || q.db != "main" || q.points[0].tag != "a\\b🚀" || q.points[1].str != "x\"y" {
		t.Fatalf("%v %#v", err, q)
	}
	for _, bad := range []string{
		`{"db":"d","table":"t","points":[{"tag":"a","t\u0061g":"b","time":"1","value":1}]}`,
		`{"db":"d","table":"t","points":[{"tag":"a","time":"1","value":1e400}]}`,
		`{"db":"d","table":"t","points":[{"tag":"a","time":"1","value":{"float_bits":"0x0000000000000001","extra":true}}]}`,
		`{"db":"d","table":"t","points":[{"tag":"a","time":"1","value":[]}]} `,
		`{"db":"d","table":"t","points":[]}`,
	} {
		if _, err := decode([]byte(bad), true); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}
func FuzzDataEnvelope(f *testing.F) {
	f.Add([]byte(`{"db":"D","table":"T","points":[{"tag":"a","time":"1","value":true}]}`), true)
	f.Add([]byte(`{"db":"D","table":"T","tags":["a","\\"]}`), false)
	f.Fuzz(func(t *testing.T, b []byte, write bool) {
		q, e := decode(b, write)
		if e != nil {
			return
		}
		var ref struct {
			DB, Table string
			Points    []struct{ Tag string }
			Tags      []string
		}
		if json.Unmarshal(b, &ref) != nil || q.db != ref.DB || q.table != ref.Table || len(q.points) == 0 {
			t.Fatal("invalid envelope")
		}
		if write {
			for _, v := range ref.Points {
				ref.Tags = append(ref.Tags, v.Tag)
			}
		}
		if len(ref.Tags) != len(q.points) {
			t.Fatal("row count")
		}
		for i, v := range q.points {
			if v.tag != ref.Tags[i] {
				t.Fatal("tag")
			}
		}
	})
}
