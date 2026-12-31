// Package wire defines the bounded column batch shared by the SDK and server.
package wire

import (
	"encoding/binary"
	"errors"
	"slices"
	"sync"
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

type encodeScratch struct {
	ids   map[string]uint16
	order []string
}

var scratchPool = sync.Pool{New: func() any {
	return &encodeScratch{ids: make(map[string]uint16, 64), order: make([]string, 0, 64)}
}}

// QVB1, db, table, kind, row count, dictionary size, dictionary, tag IDs,
// nanosecond column and values. All numbers are little endian.
func Encode(dst []byte, b Batch) ([]byte, error) {
	n := len(b.Rows)
	if !Name(b.DB) || !Name(b.Table) || !ValidKind(b.Kind) || n == 0 || n > MaxRows {
		return nil, ErrFormat
	}
	sc := scratchPool.Get().(*encodeScratch)
	ids := sc.ids
	clear(ids)
	order := sc.order[:0]
	defer func() {
		clear(order)
		sc.order = order[:0]
		scratchPool.Put(sc)
	}()
	dictBytes := 0
	var values int
	for _, r := range b.Rows {
		if !ValidRow(b.Kind, r) {
			return nil, ErrFormat
		}
		if _, ok := ids[r.Tag]; !ok {
			ids[r.Tag] = uint16(len(ids))
			order = append(order, r.Tag)
			dictBytes += 4 + len(r.Tag)
		}
		if b.Kind == "string" {
			values += 4 + len(r.Text)
		} else {
			values += 8
		}
	}
	total := 4 + (4 + len(b.DB)) + (4 + len(b.Table)) + (4 + len(b.Kind)) + 4 + dictBytes + 10*n + values
	if total > MaxBytes {
		return nil, ErrFormat
	}
	dst = slices.Grow(dst[:0], total)
	dst = append(dst, "QVB1"...)
	dst = put(put(put(dst, b.DB), b.Table), b.Kind)
	dst = le.AppendUint16(dst, uint16(n))
	dst = le.AppendUint16(dst, uint16(len(ids)))
	for _, tag := range order {
		dst = put(dst, tag)
	}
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

// View borrows numeric columns from the request body. Do not mutate the
// body during its lifetime. Variable-length strings are decoded once.
type View struct {
	DB, Table, Kind string
	tags            []string
	columns, values []byte
	texts           []string
	n               int
}

func (b *View) Len() int       { return b.n }
func (b *View) Tags() []string { return b.tags }
func (b *View) TagIndex(i int) int {
	return int(le.Uint16(b.columns[2*i:]))
}
func (b *View) Time(i int) int64 { return int64(le.Uint64(b.columns[2*b.n+8*i:])) }
func (b *View) Bits(i int) uint64 {
	if b.texts != nil {
		return 0
	}
	return le.Uint64(b.values[8*i:])
}
func (b *View) Text(i int) string {
	if b.texts == nil {
		return ""
	}
	return b.texts[i]
}
func (b *View) At(i int) Row {
	id := le.Uint16(b.columns[2*i:])
	v := Row{Tag: b.tags[id], Kind: b.Kind, Time: int64(le.Uint64(b.columns[2*b.n+8*i:]))}
	if b.texts != nil {
		v.Text = b.texts[i]
	} else {
		v.Bits = le.Uint64(b.values[8*i:])
	}
	return v
}

func Parse(src []byte) (View, error) {
	var b View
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

	b.n, b.tags, b.columns, b.values = n, tags, cols, r
	if b.Kind == "string" {
		b.texts = make([]string, n)
	}
	for i := range n {
		if int(le.Uint16(cols[2*i:])) >= d || int64(le.Uint64(cols[2*n+8*i:])) < 0 {
			return View{}, ErrFormat
		}
		switch b.Kind {
		case "string":
			s, ok := r.text(MaxText)
			if !ok {
				return View{}, ErrFormat
			}
			b.texts[i] = s
		case "bool":
			if le.Uint64(r[8*i:]) > 1 {
				return View{}, ErrFormat
			}
		}
	}
	if b.Kind == "string" && len(r) != 0 {
		return View{}, ErrFormat
	}
	return b, nil
}
func Decode(src []byte) (Batch, error) {
	v, e := Parse(src)
	if e != nil {
		return Batch{}, e
	}
	b := Batch{DB: v.DB, Table: v.Table, Kind: v.Kind}
	b.Rows, e = v.DecodeInto(nil)
	if e != nil {
		return Batch{}, e
	}
	return b, nil
}

// DecodeInto decodes src into dst, reusing its backing array when possible.
func DecodeInto(dst []Row, src []byte) ([]Row, error) {
	v, err := Parse(src)
	if err != nil {
		return nil, err
	}
	return v.DecodeInto(dst)
}

// DecodeInto decodes rows into dst, reusing its backing array when possible.
func (v *View) DecodeInto(dst []Row) ([]Row, error) {
	if cap(dst) < v.Len() {
		dst = make([]Row, v.Len())
	} else {
		dst = dst[:v.Len()]
	}
	for i := range dst {
		dst[i] = v.At(i)
	}
	return dst, nil
}
