package wire

import (
	"math"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
)

// Binary multi-series range/window query protocol for the Go SDK.
// QWQ1 request: magic, db, table, op ("range"|"window"), fn, window width
// (int64 ns), start, end, per-series limit (uint32), series count (uint16),
// series tags. Bounds are inclusive start, exclusive end.
// QWR1 reply: magic, table kind, series count, then for each series in request
// order: status byte (0 ok, 1 tag not found), row count (uint32), rows.
// Range row: int64 timestamp, value (uint64 raw bits, or length-prefixed text
// for string tables). Window row: int64 bucket start, int64 point count, flags
// byte (bit 0 = no value / null), value (same encoding).
// Window row flags: bit 0 = null; bits 4..6 = encoded value type:
// 1=int64(Bits), 2=float64(Bits), 3=bool(Bits 0/1), 4=utf8 text. Aggregate value
// type depends on fn, not only on source table kind (e.g. count is always int64
// even on a string or bool table; avg/sum on int values is float64).
const (
	QueryMedia                = "application/vnd.qv.query"
	MaxQueryReplyBytes        = 4 << 20
	MaxQueryRows              = 16384
	QueryRange         string = "range"
	QueryWindow        string = "window"
	QueryStatusOK             = 0
	QueryStatusMissing        = 1
	QueryNullFlag             = 1
)

const (
	ValTypeInt    byte = 1
	ValTypeFloat  byte = 2
	ValTypeBool   byte = 3
	ValTypeString byte = 4
)

func ValueTypeCode(kind string) byte {
	switch kind {
	case "int":
		return ValTypeInt
	case "float":
		return ValTypeFloat
	case "bool":
		return ValTypeBool
	case "string":
		return ValTypeString
	}
	return 0
}

func ValueTypeKind(code byte) string {
	switch code {
	case ValTypeInt:
		return "int"
	case ValTypeFloat:
		return "float"
	case ValTypeBool:
		return "bool"
	case ValTypeString:
		return "string"
	}
	return ""
}

type QueryRequest struct {
	DB, Table, Op, Fn string
	Width             int64
	Start, End        int64
	Limit             uint32
	Tags              []string
}

type QuerySample struct {
	Time int64
	Bits uint64
	Text string
}

type QueryWindowSample struct {
	Start int64
	Count int64
	Null  bool
	Bits  uint64
	Text  string
	Kind  string // actual aggregate result kind: int, float, bool, string
}

func EncodeQuery(r QueryRequest) ([]byte, error) {
	if !Name(r.DB) || !Name(r.Table) || (r.Op != QueryRange && r.Op != QueryWindow) ||
		r.Start < 0 || r.End <= r.Start || len(r.Tags) == 0 || len(r.Tags) > localapi.MaxTags ||
		r.Limit == 0 || r.Limit > MaxQueryRows || r.Op == QueryWindow && (r.Width <= 0 || !ValidAggregate(r.Fn)) ||
		r.Op == QueryRange && r.Fn != "" {
		return nil, ErrFormat
	}
	b := put(put([]byte("QWQ1"), r.DB), r.Table)
	b = put(put(b, r.Op), r.Fn)
	b = le.AppendUint64(b, uint64(r.Width))
	b = le.AppendUint64(b, uint64(r.Start))
	b = le.AppendUint64(b, uint64(r.End))
	b = le.AppendUint32(b, r.Limit)
	b = le.AppendUint16(b, uint16(len(r.Tags)))
	for _, tag := range r.Tags {
		if !Name(tag) || len(b)+4+len(tag) > MaxBytes {
			return nil, ErrFormat
		}
		b = put(b, tag)
	}
	return b, nil
}

func ValidAggregate(fn string) bool {
	switch fn {
	case "count", "first", "last", "avg", "sum", "min", "max":
		return true
	}
	return false
}

func ParseQuery(b []byte) (QueryRequest, error) {
	var r QueryRequest
	if len(b) < 4 || len(b) > MaxBytes || string(b[:4]) != "QWQ1" {
		return r, ErrFormat
	}
	rd := reader(b[4:])
	var ok bool
	if r.DB, ok = rd.text(4096); !ok || r.DB == "" {
		return r, ErrFormat
	}
	if r.Table, ok = rd.text(4096); !ok || r.Table == "" {
		return r, ErrFormat
	}
	if r.Op, ok = rd.text(16); !ok || (r.Op != QueryRange && r.Op != QueryWindow) {
		return r, ErrFormat
	}
	if r.Fn, ok = rd.text(16); !ok {
		return r, ErrFormat
	}
	if len(rd) < 8+8+8+4+2 {
		return r, ErrFormat
	}
	r.Width = int64(le.Uint64(rd))
	r.Start = int64(le.Uint64(rd[8:]))
	r.End = int64(le.Uint64(rd[16:]))
	r.Limit = le.Uint32(rd[24:])
	n := int(le.Uint16(rd[28:]))
	rd = rd[30:]
	if r.Start < 0 || r.End <= r.Start || r.Limit == 0 || r.Limit > MaxQueryRows || n == 0 || n > localapi.MaxTags ||
		r.Op == QueryWindow && (r.Width <= 0 || !ValidAggregate(r.Fn)) || r.Op == QueryRange && r.Fn != "" {
		return r, ErrFormat
	}
	r.Tags = make([]string, n)
	for i := range r.Tags {
		tag, ok := rd.text(4096)
		if !ok || tag == "" {
			return r, ErrFormat
		}
		r.Tags[i] = tag
	}
	if len(rd) != 0 {
		return r, ErrFormat
	}
	return r, nil
}

type QuerySeries struct {
	Status byte
	Points []QuerySample
}

type QueryWindowSeries struct {
	Status byte
	Points []QueryWindowSample
}

// NewQueryReply starts a QWR1 response with the given kind and group count.
func NewQueryReply(kind string, tags int) []byte {
	b := put([]byte("QWR1"), kind)
	return le.AppendUint16(b, uint16(tags))
}

// AppendSeriesHeader writes a group status byte and row count placeholder; the
// caller returns the updated slice after patching le.PutUint32(dst[at+1:], n).
func AppendSeriesHeader(dst []byte, status byte) []byte {
	return le.AppendUint32(append(dst, status), 0)
}

func AppendQueryValue(dst []byte, kind string, bits uint64, text string) ([]byte, error) {
	if kind == "string" {
		if len(text) > MaxText || !utf8.ValidString(text) {
			return nil, ErrFormat
		}
		return put(dst, text), nil
	}
	return le.AppendUint64(dst, bits), nil
}

func ParseRangeReply(b []byte, kind string, want int) ([]QuerySeries, error) {
	if len(b) < 4 || len(b) > MaxQueryReplyBytes || string(b[:4]) != "QWR1" || !ValidKind(kind) || want < 1 || want > localapi.MaxTags {
		return nil, ErrFormat
	}
	rd := reader(b[4:])
	k, ok := rd.text(8)
	if !ok || k != kind || len(rd) < 2 || int(le.Uint16(rd)) != want {
		return nil, ErrFormat
	}
	rd = rd[2:]
	out := make([]QuerySeries, want)
	for g := range want {
		if len(rd) < 5 {
			return nil, ErrFormat
		}
		st := rd[0]
		if st != QueryStatusOK && st != QueryStatusMissing {
			return nil, ErrFormat
		}
		rows := int(le.Uint32(rd[1:]))
		rd = rd[5:]
		if rows < 0 || rows > MaxQueryRows || st == QueryStatusMissing && rows != 0 {
			return nil, ErrFormat
		}
		out[g].Status = st
		out[g].Points = make([]QuerySample, rows)
		for i := range rows {
			if len(rd) < 8 {
				return nil, ErrFormat
			}
			ts := int64(le.Uint64(rd))
			rd = rd[8:]
			if ts < 0 {
				return nil, ErrFormat
			}
			if i > 0 && ts <= out[g].Points[i-1].Time {
				return nil, ErrFormat
			}
			v := &out[g].Points[i]
			v.Time = ts
			if kind == "string" {
				s, ok := rd.text(MaxText)
				if !ok {
					return nil, ErrFormat
				}
				v.Text = s
			} else {
				if len(rd) < 8 {
					return nil, ErrFormat
				}
				v.Bits = le.Uint64(rd)
				rd = rd[8:]
				if kind == "bool" && v.Bits > 1 {
					return nil, ErrFormat
				}
			}
		}
	}
	if len(rd) != 0 {
		return nil, ErrFormat
	}
	return out, nil
}

func ParseWindowReply(b []byte, kind string, want int) ([]QueryWindowSeries, error) {
	if len(b) < 4 || len(b) > MaxQueryReplyBytes || string(b[:4]) != "QWR1" || !ValidKind(kind) || want < 1 || want > localapi.MaxTags {
		return nil, ErrFormat
	}
	rd := reader(b[4:])
	k, ok := rd.text(8)
	if !ok || k != kind || len(rd) < 2 || int(le.Uint16(rd)) != want {
		return nil, ErrFormat
	}
	rd = rd[2:]
	out := make([]QueryWindowSeries, want)
	for g := range want {
		if len(rd) < 5 {
			return nil, ErrFormat
		}
		st := rd[0]
		if st != QueryStatusOK && st != QueryStatusMissing {
			return nil, ErrFormat
		}
		rows := int(le.Uint32(rd[1:]))
		rd = rd[5:]
		if rows < 0 || rows > MaxQueryRows || st == QueryStatusMissing && rows != 0 {
			return nil, ErrFormat
		}
		out[g].Status = st
		out[g].Points = make([]QueryWindowSample, rows)
		for i := range rows {
			if len(rd) < 8+8+1 {
				return nil, ErrFormat
			}
			start := int64(le.Uint64(rd))
			count := int64(le.Uint64(rd[8:]))
			flags := rd[16]
			rd = rd[17:]
			vt := ValueTypeKind(flags >> 4)
			if start < 0 || count < 0 || flags&0x0e != 0 || vt == "" {
				return nil, ErrFormat
			}
			if i > 0 && start <= out[g].Points[i-1].Start {
				return nil, ErrFormat
			}
			v := &out[g].Points[i]
			v.Start, v.Count, v.Null, v.Kind = start, count, flags&QueryNullFlag != 0, vt
			switch vt {
			case "string":
				s, ok := rd.text(MaxText)
				if !ok {
					return nil, ErrFormat
				}
				v.Text = s
			default:
				if len(rd) < 8 {
					return nil, ErrFormat
				}
				v.Bits = le.Uint64(rd)
				rd = rd[8:]
				if vt == "bool" && v.Bits > 1 && !v.Null {
					return nil, ErrFormat
				}
			}
		}
	}
	if len(rd) != 0 {
		return nil, ErrFormat
	}
	return out, nil
}

// AppendWindowRow encodes a window aggregate value and null flag. kind is the
// actual aggregate value kind ("int", "float", "bool" or "string").
func AppendWindowRow(dst []byte, kind string, start, count int64, null bool, bits uint64, text string) ([]byte, error) {
	code := ValueTypeCode(kind)
	if code == 0 {
		return nil, ErrFormat
	}
	dst = le.AppendUint64(dst, uint64(start))
	dst = le.AppendUint64(dst, uint64(count))
	flags := code << 4
	if kind == "string" {
		if null {
			// Null string aggregate still encodes empty string payload for fixed parser.
			flags |= QueryNullFlag
		}
		dst = append(dst, flags)
		return AppendQueryValue(dst, kind, 0, text)
	}
	if null {
		flags |= QueryNullFlag
	}
	dst = append(dst, flags)
	if null {
		if kind == "float" {
			bits = math.Float64bits(math.NaN())
		} else {
			bits = 0
		}
	}
	return le.AppendUint64(dst, bits), nil
}
