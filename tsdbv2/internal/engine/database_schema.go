package engine

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// Field is an optional declared field. Its position within its parent is its
// permanent 1-based ID. A nested Structure uses Fields to declare its children.
type Field struct {
	Name       string    `json:"name"`
	Kind       TableKind `json:"kind"`
	Precision  int       `json:"precision,omitempty"`
	Fields     []Field   `json:"fields,omitempty"`
	introduced uint32
}

// TableDefinition describes the current durable schema. The order of Fields
// and each nested Fields slice gives the stable 1-based field IDs.
type TableDefinition struct {
	Name              string
	Kind              TableKind
	Revision          uint32
	FloatPrecision    int
	PartitionInterval time.Duration
	Fields            []Field
}

// DescribeTable returns an independent copy of the catalog entry without
// opening the table or waiting for writes, checkpoints or compaction.
func (d *Database) DescribeTable(name string) (TableDefinition, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return TableDefinition{}, ErrClosed
	}
	def, ok := d.registry.entries[name]
	d.mu.Unlock()
	if !ok {
		return TableDefinition{}, ErrCatalogNotFound
	}
	return TableDefinition{Name: def.Name, Kind: TableKind(def.Kind), Revision: def.Schema, FloatPrecision: def.Precision, PartitionInterval: def.Partition, Fields: publicFields(def.Fields)}, nil
}

func publicFields(fields []Field) []Field {
	out := slices.Clone(fields)
	for i := range out {
		out[i].introduced = 0
		out[i].Fields = publicFields(out[i].Fields)
	}
	return out
}

var ErrFieldDefinition = errors.New("tsdbv2: invalid field definition")

const maxStructureDepth = qvp.MaxStructureDepth

type tableSchema struct {
	Kind     TableKind
	Revision uint32
	Fields   []Field
	layout   *structureLayout
}

func schemaFor(kind TableKind, revision uint32, fields []Field) *tableSchema {
	s := &tableSchema{Kind: kind, Revision: revision, Fields: fields}
	if kind == StructureKind {
		s.layout = compileStructureLayout(fields)
	}
	return s
}

// introduced comes from the catalog's append-only history. Only live WAL
// revisions need a historical lookup, and the replay dispatcher caches them.
func (s *tableSchema) atRevision(rev uint32) *tableSchema {
	if rev == 0 || rev > s.Revision {
		return nil
	}
	if rev == s.Revision {
		return s
	}
	return schemaFor(s.Kind, rev, fieldsAt(s.Fields, rev))
}
func fieldsAt(fields []Field, rev uint32) []Field {
	var out []Field
	for _, f := range fields {
		if f.introduced > rev {
			break
		}
		f.Fields = fieldsAt(f.Fields, rev)
		out = append(out, f)
	}
	return out
}

func extendFields(old, added []Field, rev uint32) ([]Field, error) {
	return appendFieldsAt(old, added, rev, 0, make(map[*Field]bool))
}

func appendFieldsAt(old, added []Field, rev uint32, depth int, active map[*Field]bool) ([]Field, error) {
	// encoding/json's decoder supports at most 10,000 nesting levels. The
	// registry object costs one; each field adds an array and an object.
	if len(added) > 0 && depth >= maxStructureDepth {
		return nil, fmt.Errorf("%w: schema exceeds catalog nesting limit", ErrFieldDefinition)
	}
	out := slices.Clone(old)
	index := make(map[string]int, len(old))
	for i, f := range old {
		index[f.Name] = i
	}
	seen := make(map[string]bool, len(added))
	for i := range added {
		f := added[i]
		src := &added[i]
		if f.Name == "" || !utf8.ValidString(f.Name) || seen[f.Name] || active[src] {
			return nil, fmt.Errorf("%w: empty, duplicate, or cyclic field %q", ErrFieldDefinition, f.Name)
		}
		seen[f.Name] = true
		if _, err := f.Kind.codecKind(); err != nil {
			return nil, fmt.Errorf("%w: %s: %w", ErrFieldDefinition, f.Name, err)
		}
		if f.Precision < 0 || f.Precision > maxManagedPrecision || (f.Precision != 0 && f.Kind != FloatKind) || (len(f.Fields) > 0 && f.Kind != StructureKind) {
			return nil, fmt.Errorf("%w: options for %s", ErrFieldDefinition, f.Name)
		}
		var children []Field
		pos, exists := index[f.Name]
		if exists {
			if old[pos].Kind != StructureKind || f.Kind != StructureKind || len(f.Fields) == 0 {
				return nil, fmt.Errorf("%w: existing field %q", ErrFieldDefinition, f.Name)
			}
			children = out[pos].Fields
			f.introduced = out[pos].introduced
		} else {
			f.introduced = rev
		}
		if f.Kind == StructureKind {
			active[src] = true
			next, err := appendFieldsAt(children, f.Fields, rev, depth+1, active)
			delete(active, src)
			if err != nil {
				return nil, err
			}
			f.Fields = next
		} else {
			f.Fields = nil
		}
		if exists {
			out[pos] = f
		} else {
			out = append(out, f)
		}
	}
	return out, nil
}

// CreateStructureTable persists a fixed schema before returning a write handle.
// An empty schema accepts empty objects and may be extended with AddFields.
func (d *Database) CreateStructureTable(name string, fields []Field) (ValueTable, error) {
	initial, err := extendFields(nil, fields, 1)
	if err != nil {
		return nil, err
	}
	t, err := d.createTable(name, StructureKind, 0, initial)
	if err != nil {
		return nil, err
	}
	return valueTableView{t, qvp.Structure}, nil
}

// AddFields 在线给结构表追加可选字段（嵌套结构传原有父字段名并只填新增子字段）。
//
// 关键顺序（保证旧 WAL 记录和已存在数据区不会串用新字段编号）：
//  1. 拿 schemaGate.Lock() 阻止新的结构写批进来（已有写批拿的是 RLock）
//  2. 调 waitIngest() 等所有使用旧模式版本的批次写完 WAL 并发布
//  3. 把增量字段同步追加进 TABLES 并递增 Revision
//  4. 最后原子更新 partStore.schemaRevision 和 Table.schema，释放写锁
func (d *Database) AddFields(name string, fields []Field) error {
	if len(fields) == 0 {
		return fmt.Errorf("%w: empty addition", ErrFieldDefinition)
	}
	t, err := d.table(name, StructureKind)
	if err != nil {
		return err
	}
	t.schemaGate.Lock()
	defer t.schemaGate.Unlock()
	old := t.schema.Load()
	if old.Revision == math.MaxUint32 {
		return fmt.Errorf("%w: exhausted schema revisions", ErrFieldDefinition)
	}
	rev := old.Revision + 1
	merged, err := extendFields(old.Fields, fields, rev)
	if err != nil {
		return err
	}
	next := schemaFor(StructureKind, rev, merged)
	// Stop admission of this table while its old blocks finish WAL append.
	// Database-level pressure and other tables must remain able to progress.
	if err = t.waitIngest(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	if err = d.registry.extend(name, rev, fields, merged); err != nil {
		return err
	}
	t.parts.schemaRevision.Store(rev)
	t.schema.Store(next)
	return nil
}
