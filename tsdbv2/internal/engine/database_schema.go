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

// 本文件管理结构表的模式定义、历史修订号重建（atRevision）与在线追加字段（AddFields）。
//
// 核心不变量：
//   - 字段在父结构内的下标决定它永久的 1-based 编号（只增不删不重排），保证旧数据无需重写。
//   - 每个 Field 内部记录引入修订号 introduced（来源为 TABLES 追加历史），仅在 WAL 恢复遇到旧修订号时按需重建快照。
//   - AddFields 通过单表 schemaGate 写锁排干旧版本在途批次，再同步写 TABLES 并切换原子指针；
//     只挡这一张表，不影响同库其他表或压力刷盘。

// Field 描述结构表的一个可选字段（下标 + 1 为永久字段 ID；嵌套 Structure 用 Fields 声明子字段）。
type Field struct {
	Name       string    `json:"name"`
	Kind       TableKind `json:"kind"`
	Precision  int       `json:"precision,omitempty"`
	Fields     []Field   `json:"fields,omitempty"`
	introduced uint32
}

// TableDefinition 是对外返回的持久化模式副本（不含内部 introduced 字段）。
type TableDefinition struct {
	Name              string
	Kind              TableKind
	Revision          uint32
	FloatPrecision    int
	PartitionInterval time.Duration
	Fields            []Field
}

// DescribeTable 返回表定义的独立副本，无需打开表，也不等待写入、刷盘或合并。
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
	return TableDefinition{
		Name: def.Name, Kind: TableKind(def.Kind), Revision: def.Schema,
		FloatPrecision: def.Precision, PartitionInterval: def.Partition,
		Fields: publicFields(def.Fields),
	}, nil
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

// atRevision 按引入版本号重建某个历史修订号的不可变模式（仅 WAL 回放遇到旧修订号时调用）。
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
		// 字段按追加顺序存放，遇到 introduced > rev 即可提前停止。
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
	// 标准库 encoding/json 解码上限为 10000 层嵌套；登记表顶层占 1 层，每层结构占数组+对象共 2 层。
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

// CreateStructureTable 在返回写句柄前持久化初始结构模式（允许空模式，后续再 AddFields 扩展）。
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
// 关键顺序（确保旧 WAL 记录与旧数据区绝不串用新字段编号）：
//  1. 拿单表 schemaGate.Lock() 阻止新的结构写批进入（不影响同库其他表与压力刷盘）；
//  2. 调 waitIngest() 等所有旧版本批次写完 WAL 并发布；
//  3. 同步追加增量记录到 TABLES 并递增 Revision；
//  4. 原子更新 partStore.schemaRevision 与 Table.schema，释放写锁。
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
