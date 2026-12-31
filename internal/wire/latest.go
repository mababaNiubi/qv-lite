package wire

import (
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/internal/localapi"
)

const LatestMedia = "application/vnd.qv.latest"
const MaxLatestBytes = MaxBytes + 32*localapi.MaxTags + 32

func LatestRequest(db, table string, tags []string) ([]byte, error) {
	if !Name(db) || !Name(table) || len(tags) == 0 || len(tags) > localapi.MaxTags {
		return nil, ErrFormat
	}
	b := put(put([]byte("QVL1"), db), table)
	b = le.AppendUint16(b, uint16(len(tags)))
	for _, tag := range tags {
		if !Name(tag) || len(b)+4+len(tag) > MaxBytes {
			return nil, ErrFormat
		}
		b = put(b, tag)
	}
	return b, nil
}

func ParseLatest(b []byte) (db, table string, tags []string, err error) {
	if len(b) < 4 || len(b) > MaxBytes || string(b[:4]) != "QVL1" {
		return "", "", nil, ErrFormat
	}
	r := reader(b[4:])
	db, _ = r.text(4096)
	table, _ = r.text(4096)
	if db == "" || table == "" || len(r) < 2 {
		return "", "", nil, ErrFormat
	}
	n := int(le.Uint16(r))
	r = r[2:]
	if n < 1 || n > localapi.MaxTags {
		return "", "", nil, ErrFormat
	}
	tags = make([]string, n)
	for i := range tags {
		tag, ok := r.text(4096)
		if !ok || tag == "" {
			return "", "", nil, ErrFormat
		}
		tags[i] = tag
	}
	if len(r) != 0 {
		return "", "", nil, ErrFormat
	}
	return
}

type LatestValue struct {
	Status string
	Time   int64
	Bits   uint64
	Text   string
}

func LatestReply(kind string, n int) []byte {
	return le.AppendUint16(put([]byte("QVR1"), kind), uint16(n))
}
func (v LatestValue) Append(b []byte, tag, kind string) ([]byte, error) {
	b = put(b, tag)
	switch v.Status {
	case "not_found":
		return append(b, 0), nil
	case "empty":
		return append(b, 1), nil
	case "found":
		b = le.AppendUint64(append(b, 2), uint64(v.Time))
		if kind == "string" {
			if len(v.Text) > MaxText || !utf8.ValidString(v.Text) {
				return nil, ErrFormat
			}
			return put(b, v.Text), nil
		}
		return le.AppendUint64(b, v.Bits), nil
	}
	return nil, ErrFormat
}

func ReadLatest(b []byte, kind string, tags []string) ([]LatestValue, error) {
	if len(b) < 4 || len(b) > MaxLatestBytes || string(b[:4]) != "QVR1" || !ValidKind(kind) || len(tags) == 0 || len(tags) > localapi.MaxTags {
		return nil, ErrFormat
	}
	r := reader(b[4:])
	k, ok := r.text(8)
	if !ok || k != kind || len(r) < 2 || int(le.Uint16(r)) != len(tags) {
		return nil, ErrFormat
	}
	r = r[2:]
	out := make([]LatestValue, len(tags))
	for i, tag := range tags {
		name, ok := r.text(4096)
		if !ok || name != tag || len(r) == 0 {
			return nil, ErrFormat
		}
		code := r[0]
		r = r[1:]
		v := &out[i]
		switch code {
		case 0:
			v.Status = "not_found"
		case 1:
			v.Status = "empty"
		case 2:
			if len(r) < 8 {
				return nil, ErrFormat
			}
			v.Status = "found"
			v.Time = int64(le.Uint64(r))
			r = r[8:]
			if v.Time < 0 {
				return nil, ErrFormat
			}
			if kind == "string" {
				v.Text, ok = r.text(MaxText)
				if !ok {
					return nil, ErrFormat
				}
			} else {
				if len(r) < 8 {
					return nil, ErrFormat
				}
				v.Bits = le.Uint64(r)
				r = r[8:]
				if kind == "bool" && v.Bits > 1 {
					return nil, ErrFormat
				}
			}
		default:
			return nil, ErrFormat
		}
	}
	if len(r) != 0 {
		return nil, ErrFormat
	}
	return out, nil
}

// JSONValue keeps the public JSON and SDK scalar representations identical.
func (v LatestValue) JSONValue(kind string) any {
	switch kind {
	case "bool":
		return v.Bits != 0
	case "string":
		return v.Text
	case "int":
		return strconv.FormatInt(int64(v.Bits), 10)
	default:
		f := math.Float64frombits(v.Bits)
		if math.IsNaN(f) || math.IsInf(f, 0) || f == 0 && math.Signbit(f) {
			return map[string]string{"float_bits": fmt.Sprintf("0x%016x", v.Bits)}
		}
		return f
	}
}
