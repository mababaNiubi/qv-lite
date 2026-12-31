package wire

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"
)

func leAppend(dst []byte, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(dst, v)
}

func lePut32Wrap(dst []byte, at int, v uint32) []byte {
	binary.LittleEndian.PutUint32(dst[at+1:at+5], v)
	return dst
}

func TestQueryCodec(t *testing.T) {
	for _, op := range []string{QueryRange, QueryWindow} {
		req := QueryRequest{DB: "d", Table: "t", Op: op, Fn: "avg", Width: 1000, Start: 5, End: 99, Limit: 50, Tags: []string{"x", "y"}}
		if op == QueryRange {
			req.Fn = ""
			req.Width = 0
		}
		b, err := EncodeQuery(req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ParseQuery(b)
		if err != nil || got.DB != req.DB || got.Table != req.Table || got.Op != req.Op || got.Start != 5 || got.End != 99 || got.Limit != 50 || !reflect.DeepEqual(got.Tags, req.Tags) {
			t.Fatal(got, err)
		}
		for i := range b {
			if _, err := ParseQuery(b[:i]); err == nil {
				t.Fatal("truncated request accepted", i)
			}
		}
		if _, err := ParseQuery(append(b, 0)); err == nil {
			t.Fatal("trailing byte accepted")
		}
		// Replies: ok and missing groups, special float bits.
		out := NewQueryReply("float", 2)
		start := len(out)
		out = AppendSeriesHeader(out, QueryStatusOK)
		out = leAppend(out, 10)
		if op == QueryWindow {
			out = leAppend(out, 2)
			out = append(out, ValTypeFloat<<4)
		}
		out = leAppend(out, 0x7ff8000000000001)
		out = lePut32Wrap(out, start, 1)
		out = AppendSeriesHeader(out, QueryStatusMissing)
		if op == QueryRange {
			rs, err := ParseRangeReply(out, "float", 2)
			if err != nil || rs[0].Status != 0 || len(rs[0].Points) != 1 || rs[0].Points[0].Bits != 0x7ff8000000000001 || rs[1].Status != QueryStatusMissing {
				t.Fatal(rs, err)
			}
			if _, err := ParseRangeReply(out, "float", 1); err == nil {
				t.Fatal("wrong count accepted")
			}
			for i := range out {
				if _, err := ParseRangeReply(out[:i], "float", 2); err == nil {
					t.Fatal("truncated reply accepted", i)
				}
			}
		} else {
			ws, err := ParseWindowReply(out, "float", 2)
			if err != nil || len(ws[0].Points) != 1 || ws[0].Points[0].Bits != 0x7ff8000000000001 {
				t.Fatal(ws, err)
			}
		}
	}
	// Out-of-order timestamps in reply must be rejected.
	out := NewQueryReply("float", 1)
	start := len(out)
	out = AppendSeriesHeader(out, QueryStatusOK)
	for _, ts := range []uint64{20, 10} {
		out = leAppend(out, ts)
		out = leAppend(out, 1)
	}
	out = lePut32Wrap(out, start, 2)
	if _, err := ParseRangeReply(out, "float", 1); err == nil {
		t.Fatal("non-monotonic range timestamps accepted")
	}
	// Invalid requests rejected.
	for _, bad := range []QueryRequest{
		{DB: "d", Table: "t", Op: "bogus", Start: 0, End: 1, Limit: 1, Tags: []string{"a"}},
		{DB: "d", Table: "t", Op: QueryRange, Start: 5, End: 5, Limit: 1, Tags: []string{"a"}},
		{DB: "d", Table: "t", Op: QueryWindow, Fn: "avg", Width: 0, Start: 0, End: 5, Limit: 1, Tags: []string{"a"}},
		{DB: "d", Table: "t", Op: QueryWindow, Fn: "avg", Width: 5, Start: 0, End: 5, Limit: 0, Tags: []string{"a"}},
	} {
		if _, err := EncodeQuery(bad); err == nil {
			t.Fatal("bad query accepted", bad)
		}
	}
}

func TestStreamFrameAndViewAccessors(t *testing.T) {
	f := AppendStreamFrame(nil, StreamData, 7, []byte{1, 2, 3})
	typ, seq, n, err := ReadStreamHeader(f[:StreamHeaderLen])
	if err != nil || typ != StreamData || seq != 7 || n != 3 {
		t.Fatal(typ, seq, n, err)
	}
	if _, _, _, err := ReadStreamHeader(f[:5]); err == nil {
		t.Fatal("short header accepted")
	}
	badVer := append([]byte(nil), f[:StreamHeaderLen]...)
	badVer[1] = 9
	if _, _, _, err := ReadStreamHeader(badVer); err == nil {
		t.Fatal("bad version accepted")
	}
	badAck := make([]byte, StreamHeaderLen)
	badAck[0], badAck[1] = StreamAck, StreamVersion
	badAck[12] = 1
	if _, _, _, err := ReadStreamHeader(badAck); err == nil {
		t.Fatal("ack with payload accepted")
	}
	// View column accessors without wire.Row materialization.
	rows := []Row{
		{Tag: "a", Time: 11, Bits: 0x8000000000000000},
		{Tag: "b", Time: 22, Bits: 42},
		{Tag: "a", Time: 33, Bits: 99},
	}
	enc, err := Encode(nil, Batch{DB: "d", Table: "t", Kind: "float", Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	v, err := Parse(enc)
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Tags()) != 2 || v.TagIndex(0) != 0 || v.TagIndex(1) != 1 || v.TagIndex(2) != 0 || v.Time(1) != 22 || v.Bits(0) != 0x8000000000000000 {
		t.Fatal("View accessors mismatch")
	}
	buf := make([]Row, 1)
	got, err := v.DecodeInto(buf)
	if err != nil || len(got) != 3 || got[0].Tag != "a" || got[2].Bits != 99 {
		t.Fatal(got, err)
	}
	// String kind View.
	srows := []Row{{Tag: "s", Time: 1, Text: "中\x00"}, {Tag: "s", Time: 2, Text: ""}}
	senc, _ := Encode(nil, Batch{DB: "d", Table: "t", Kind: "string", Rows: srows})
	sv, err := Parse(senc)
	if err != nil || sv.Text(0) != "中\x00" || sv.Text(1) != "" || sv.Bits(0) != 0 {
		t.Fatal(sv.Text(0), err)
	}
	if !bytes.Contains(senc, []byte("QVB1")) {
		t.Fatal("magic")
	}
}

func FuzzQueryAndStream(f *testing.F) {
	q, _ := EncodeQuery(QueryRequest{DB: "d", Table: "t", Op: QueryWindow, Fn: "avg", Width: 100, Start: 0, End: 1000, Limit: 10, Tags: []string{"a"}})
	f.Add(q)
	f.Fuzz(func(t *testing.T, b []byte) {
		r, err := ParseQuery(b)
		if err == nil {
			if _, e := EncodeQuery(r); e != nil {
				t.Fatal("parsed query failed re-encode", e)
			}
		}
		if len(b) >= StreamHeaderLen {
			_, _, n, _ := ReadStreamHeader(b[:StreamHeaderLen])
			_ = n
		}
	})
}
