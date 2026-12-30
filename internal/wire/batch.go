// Package wire defines the bounded column batch shared by the SDK and server.
package wire

import (
	"encoding/binary"
	"errors"
	"slices"
	"unicode/utf8"
)

const (
	Media    = "application/vnd.qv.batch"
	MaxRows  = 4096
	MaxBytes = 1 << 20
	MaxText  = 64 << 10
)

var ErrFormat = errors.New("invalid QVB1 batch")
var le = binary.LittleEndian

type Row struct {
	Kind string // Optional on raw input. If specified, must match the batch.
	Tag  string
	Time int64
	Bits uint64
	Text string
}
type Batch struct {
	DB, Table, Kind string
	Rows            []Row
}

func ValidKind(k string) bool { return k == "float" || k == "int" || k == "bool" || k == "string" }
func Name(s string) bool      { return len(s) > 0 && len(s) <= 4096 && utf8.ValidString(s) }
func ValidRow(k string, r Row) bool {
	if r.Kind != "" && r.Kind != k || !Name(r.Tag) || r.Time < 0 {
		return false
	}
	switch k {
	case "float", "int":
		return r.Text == ""
	case "bool":
		return r.Bits <= 1 && r.Text == ""
	case "string":
		return r.Bits == 0 && len(r.Text) <= MaxText && utf8.ValidString(r.Text)
	}
	return false
}
func put(dst []byte, s string) []byte { return append(le.AppendUint32(dst, uint32(len(s))), s...) }

// QVB1, db, table, kind, row count, dictionary size, dictionary, tag IDs,
// nanosecond column and values. All numbers are little endian.
func Encode(dst []byte, b Batch) ([]byte, error) {
	n := len(b.Rows)
	if !Name(b.DB) || !Name(b.Table) || !ValidKind(b.Kind) || n == 0 || n > MaxRows {
		return nil, ErrFormat
	}
	dst = append(dst[:0], "QVB1"...)
	dst = put(put(put(dst, b.DB), b.Table), b.Kind)
	dst = le.AppendUint16(dst, uint16(n))
	at := len(dst)
	dst = le.AppendUint16(dst, 0)
	ids := make(map[string]uint16)
	var values int
	for _, r := range b.Rows {
		if !ValidRow(b.Kind, r) {
			return nil, ErrFormat
		}
		if _, ok := ids[r.Tag]; !ok {
			ids[r.Tag] = uint16(len(ids))
			dst = put(dst, r.Tag)
		}
		if b.Kind == "string" {
			values += 4 + len(r.Text)
		} else {
			values += 8
		}
		if len(dst)+10*n+values > MaxBytes {
			return nil, ErrFormat
		}
	}
	le.PutUint16(dst[at:], uint16(len(ids)))
	dst = slices.Grow(dst, 10*n+values)
	for _, r := range b.Rows {
		dst = le.AppendUint16(dst, ids[r.Tag])
	}
	for _, r := range b.Rows {
		dst = le.AppendUint64(dst, uint64(r.Time))
	}
	for _, r := range b.Rows {
		if b.Kind == "string" {
			dst = put(dst, r.Text)
		} else {
			dst = le.AppendUint64(dst, r.Bits)
		}
	}
	return dst, nil
}

type reader []byte

func (r *reader) text(max int) (string, bool) {
	b := *r
	if len(b) < 4 {
		return "", false
	}
	n := int(le.Uint32(b))
	if n < 0 || n > max || n > len(b)-4 || !utf8.Valid(b[4:4+n]) {
		return "", false
	}
	*r = b[4+n:]
	return string(b[4 : 4+n]), true
}
func Decode(src []byte) (Batch, error) {
	var b Batch
	if len(src) < 4 || len(src) > MaxBytes || string(src[:4]) != "QVB1" {
		return b, ErrFormat
	}
	r := reader(src[4:])
	b.DB, _ = r.text(4096)
	b.Table, _ = r.text(4096)
	b.Kind, _ = r.text(8)
	if b.DB == "" || b.Table == "" || !ValidKind(b.Kind) || len(r) < 4 {
		return b, ErrFormat
	}
	n, d := int(le.Uint16(r)), int(le.Uint16(r[2:]))
	r = r[4:]
	if n == 0 || n > MaxRows || d == 0 || d > n {
		return b, ErrFormat
	}
	tags := make([]string, d)
	for i := range tags {
		t, ok := r.text(4096)
		if !ok || t == "" {
			return b, ErrFormat
		}
		tags[i] = t
	}
	if len(r) < 10*n {
		return b, ErrFormat
	}
	cols := r[:10*n]
	r = r[10*n:]
	if b.Kind != "string" && len(r) != 8*n {
		return b, ErrFormat
	}
	b.Rows = make([]Row, n)
	for i := range b.Rows {
		id := int(le.Uint16(cols[2*i:]))
		if id >= d {
			return Batch{}, ErrFormat
		}
		v := Row{Kind: b.Kind, Time: int64(le.Uint64(cols[2*n+8*i:])), Tag: tags[id]}
		if b.Kind == "string" {
			s, ok := r.text(MaxText)
			if !ok {
				return Batch{}, ErrFormat
			}
			v.Text = s
		} else {
			v.Bits = le.Uint64(r)
			r = r[8:]
		}
		if v.Time < 0 || b.Kind == "bool" && v.Bits > 1 {
			return Batch{}, ErrFormat
		}
		b.Rows[i] = v
	}
	if len(r) != 0 {
		return Batch{}, ErrFormat
	}
	return b, nil
}
