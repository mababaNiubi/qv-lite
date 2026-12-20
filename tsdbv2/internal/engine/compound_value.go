package engine

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

// 本文件把外部 Variant 编码成 Unknown / Structure 表的紧凑字节载荷（解码与校验见 compound_read.go）。
// 关键不变量：字段按父结构内声明顺序编成 1-based 永久 ID，并在写入载荷时按 ID 升序排列；
// 嵌套子对象先预留 1B 长度前缀，仅在正文 >= 128B 时后移字节填入更宽的 varint 长度。

var ErrStructureTooLong = errors.New("tsdbv2: packed structure exceeds maximum stored byte length")
var ErrUnknownField = errors.New("tsdbv2: undeclared structure field")

type structureLayout struct {
	ids      map[string]uint32
	children []*structureLayout
}

func compileStructureLayout(fields []Field) *structureLayout {
	l := &structureLayout{ids: make(map[string]uint32, len(fields)), children: make([]*structureLayout, len(fields))}
	for i, f := range fields {
		l.ids[f.Name] = uint32(i + 1)
		if f.Kind == StructureKind {
			l.children[i] = compileStructureLayout(f.Fields)
		}
	}
	return l
}

type presentField struct {
	id uint32
	v  variant.Variant
}
type compoundEncoder struct {
	levels [][]presentField
	maxEnd int
}

func (enc *compoundEncoder) pack(schema *tableSchema, v variant.Variant, dst []byte) ([]byte, error) {
	if schema == nil {
		return nil, ErrFieldDefinition
	}
	if v.Type() == variant.TypeEmpty {
		return nil, ErrValueType
	}
	if schema.Kind == UnknownKind {
		c, err := dynamicCell(v)
		if err != nil {
			return nil, err
		}
		return qvp.AppendCell(dst, c), nil
	}
	if schema.Kind != StructureKind {
		return nil, ErrTableKind
	}
	enc.maxEnd = len(dst) + MaxStructureBytes
	return enc.object(dst, v, schema.Fields, schema.layout, 0)
}

func dynamicCell(v variant.Variant) (qvp.Cell, error) {
	switch v.Type() {
	case variant.TypeInt64:
		i, err := v.AsInt64()
		return qvp.Cell{Kind: qvp.CellInt, Word: uint64(i)}, err
	case variant.TypeUInt64:
		u, err := v.AsUInt64()
		return qvp.Cell{Kind: qvp.CellUInt, Word: u}, err
	case variant.TypeFloat64:
		w, err := valueWord(columncodec.Float64, v)
		return qvp.Cell{Kind: qvp.CellFloat, Word: w}, err
	case variant.TypeBool:
		w, err := valueWord(columncodec.Bool, v)
		return qvp.Cell{Kind: qvp.CellBool, Word: w}, err
	case variant.TypeString:
		s, err := valueText(v)
		return qvp.Cell{Kind: qvp.CellString, Text: s}, err
	default:
		return qvp.Cell{}, ErrValueType
	}
}

func fieldCell(f Field, v variant.Variant) (qvp.Cell, error) {
	if v.Type() == variant.TypeEmpty {
		return qvp.Cell{Kind: qvp.CellNull}, nil
	}
	if f.Kind == UnknownKind {
		return dynamicCell(v)
	}
	if v.IsContainer() {
		return qvp.Cell{}, ErrValueType
	}
	if f.Kind == StringKind {
		s, err := valueText(v)
		return qvp.Cell{Kind: qvp.CellString, Text: s}, err
	}
	k, err := f.Kind.codecKind()
	if err != nil {
		return qvp.Cell{}, err
	}
	w, err := valueWord(k, v)
	if err != nil {
		return qvp.Cell{}, err
	}
	switch f.Kind {
	case IntKind:
		return qvp.Cell{Kind: qvp.CellInt, Word: w}, nil
	case BoolKind:
		return qvp.Cell{Kind: qvp.CellBool, Word: w}, nil
	case FloatKind:
		if f.Precision != 0 {
			r, _, _ := roundValue(math.Float64frombits(w), math.Pow10(f.Precision))
			w = math.Float64bits(r)
		}
		return qvp.Cell{Kind: qvp.CellFloat, Word: w}, nil
	}
	return qvp.Cell{}, ErrTableKind
}

func (enc *compoundEncoder) object(dst []byte, v variant.Variant, fields []Field, l *structureLayout, depth int) ([]byte, error) {
	if v.Type() != variant.TypeMap {
		return nil, ErrValueType
	}
	// 即便 null 字段也要占“序号 + 长度 + Cell 标签”共 3 字节；
	// 在扩张切片或排序之前先拒绝不可能装进 MaxStructureBytes 的过宽对象。
	if v.Len() > (enc.maxEnd-len(dst)-1)/3 {
		return nil, ErrStructureTooLong
	}
	if l == nil {
		l = compileStructureLayout(fields)
	}
	if depth == len(enc.levels) {
		enc.levels = append(enc.levels, nil)
	}
	present := enc.levels[depth][:0]
	var badName string
	var unknown bool
	ordered := true
	v.Range(func(name string, val variant.Variant) bool {
		id, ok := l.ids[name]
		if !ok {
			badName, unknown = name, true
			return false
		}
		if len(present) > 0 && present[len(present)-1].id >= id {
			ordered = false
		}
		present = append(present, presentField{id, val})
		return true
	})
	enc.levels[depth] = present
	if unknown {
		return nil, fmt.Errorf("%w: %q", ErrUnknownField, badName)
	}
	if !ordered {
		slices.SortFunc(present, func(a, b presentField) int { return cmp.Compare(a.id, b.id) })
	}
	dst = append(dst, qvp.CellStruct)
	for i, p := range present {
		if i > 0 && present[i-1].id == p.id {
			return nil, fmt.Errorf("%w: duplicate field %d", ErrValueType, p.id)
		}
		f := fields[p.id-1]
		if f.Kind != StructureKind || p.v.Type() == variant.TypeEmpty {
			c, err := fieldCell(f, p.v)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", f.Name, err)
			}
			if qvp.PackedCellSize(c) > enc.maxEnd-len(dst) {
				return nil, ErrStructureTooLong
			}
			dst = qvp.AppendFieldCell(dst, p.id, c)
		} else {
			// 常见子对象 < 128B，先预留 1B 长度前缀；仅 >= 128B 时把正文后移以填入更宽 varint。
			dst = binary.AppendUvarint(dst, uint64(p.id))
			pos := len(dst)
			dst = append(dst, 0)
			var err error
			dst, err = enc.object(dst, p.v, f.Fields, l.children[p.id-1], depth+1)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", f.Name, err)
			}
			var prefix [binary.MaxVarintLen64]byte
			n := binary.PutUvarint(prefix[:], uint64(len(dst)-pos-1))
			if n > 1 {
				dst = append(dst, make([]byte, n-1)...)
				copy(dst[pos+n:], dst[pos+1:])
			}
			copy(dst[pos:pos+n], prefix[:n])
		}
		if len(dst) > enc.maxEnd {
			return nil, ErrStructureTooLong
		}
	}
	return dst, nil
}
