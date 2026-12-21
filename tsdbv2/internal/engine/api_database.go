package engine

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/variant"
)

// 本文件是库级 Database 的统一对外门面（对应外部包 tsdbv2/tsdbv2.go）：
//  1. 建表 / 取表 / 元数据（含全部强类型与通用表句柄）
//  2. 库级通用按表名操作（V1 风格，空表名 "" 映射到 DefaultTableName = "default" 动态表）

// DefaultTableName 是通用入口传空表名 "" 时使用的默认动态表名（首次写入时自动创建）。
const DefaultTableName = "default"

// -----------------------------------------------------------------------------
// 建表、取表与元数据
// -----------------------------------------------------------------------------

// CreateFloatTable 创建浮点表；precision 为 0 表示无损，1–19 表示十进制小数位。
// 精度与分区时长会持久化到 TABLES 并在重开时恢复。
func (d *Database) CreateFloatTable(name string, precision int) (FloatTable, error) {
	t, err := d.createTable(name, FloatKind, precision, nil)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// CreateIntTable 创建 64 位整数表。
func (d *Database) CreateIntTable(name string) (IntTable, error) {
	t, err := d.createTable(name, IntKind, 0, nil)
	if err != nil {
		return nil, err
	}
	return intTableView{t}, nil
}

// CreateBoolTable 创建布尔表。
func (d *Database) CreateBoolTable(name string) (BoolTable, error) {
	t, err := d.createTable(name, BoolKind, 0, nil)
	if err != nil {
		return nil, err
	}
	return boolTableView{t}, nil
}

// CreateStringTable 创建字符串表。
func (d *Database) CreateStringTable(name string) (StringTable, error) {
	t, err := d.createTable(name, StringKind, 0, nil)
	if err != nil {
		return nil, err
	}
	return stringTableView{t}, nil
}

// CreateTable 创建任意标量/动态表；浮点表会沿用 Store 的 Options.FloatPrecision（需显式指定请用 CreateFloatTable）。
func (d *Database) CreateTable(name string, logical TableKind) (ValueTable, error) {
	kind, err := logical.codecKind()
	if err != nil {
		return nil, err
	}
	precision := 0
	if logical == FloatKind {
		precision = d.opts.FloatPrecision
	}
	t, err := d.createTable(name, logical, precision, nil)
	if err != nil {
		return nil, err
	}
	return valueTableView{t, kind}, nil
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

// FloatTable 打开已存在的浮点表句柄。
func (d *Database) FloatTable(name string) (FloatTable, error) {
	t, err := d.table(name, FloatKind)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// IntTable 打开已存在的整数表句柄。
func (d *Database) IntTable(name string) (IntTable, error) {
	t, err := d.table(name, IntKind)
	if err != nil {
		return nil, err
	}
	return intTableView{t}, nil
}

// BoolTable 打开已存在的布尔表句柄。
func (d *Database) BoolTable(name string) (BoolTable, error) {
	t, err := d.table(name, BoolKind)
	if err != nil {
		return nil, err
	}
	return boolTableView{t}, nil
}

// StringTable 打开已存在的字符串表句柄。
func (d *Database) StringTable(name string) (StringTable, error) {
	t, err := d.table(name, StringKind)
	if err != nil {
		return nil, err
	}
	return stringTableView{t}, nil
}

// Table 打开已存在的表句柄（返回值类型跟随建表时的声明类型）。
func (d *Database) Table(name string) (ValueTable, error) {
	t, err := d.table(name, "")
	if err != nil {
		return nil, err
	}
	return valueTableView{t, t.kind}, nil
}

// TableNames 返回当前库内全部表名（按字典序）。
func (d *Database) TableNames() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	names := make([]string, 0, len(d.registry.entries))
	for name := range d.registry.entries {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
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

// -----------------------------------------------------------------------------
// 库级通用按表名操作（V1 风格：空表名 "" 映射到 DefaultTableName）
// -----------------------------------------------------------------------------

func (d *Database) resolveTableForWrite(name string) (*Table, error) {
	if d.closedFlag.Load() {
		return nil, ErrClosed
	}
	if name == "" {
		name = DefaultTableName
	}
	if v, ok := d.byName.Load(name); ok {
		if d.closedFlag.Load() {
			return nil, ErrClosed
		}
		return v.(*Table), nil
	}
	t, err := d.table(name, "")
	if err != nil {
		if name == DefaultTableName && errors.Is(err, ErrCatalogNotFound) {
			t, err = d.createTable(DefaultTableName, UnknownKind, 0, nil)
			if errors.Is(err, ErrCatalogExists) {
				t, err = d.table(DefaultTableName, "")
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if !d.closedFlag.Load() {
		d.byName.Store(name, t)
	}
	return t, nil
}

func (d *Database) resolveTableForQuery(name string) (*Table, error) {
	if d.closedFlag.Load() {
		return nil, ErrClosed
	}
	if name == "" {
		name = DefaultTableName
	}
	if v, ok := d.byName.Load(name); ok {
		if d.closedFlag.Load() {
			return nil, ErrClosed
		}
		return v.(*Table), nil
	}
	t, err := d.table(name, "")
	if err != nil {
		if name == DefaultTableName && errors.Is(err, ErrCatalogNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if !d.closedFlag.Load() {
		d.byName.Store(name, t)
	}
	return t, nil
}

// Write 向指定表写入单个点；tableName 为 "" 时自动使用/创建 "default" 动态表。
func (d *Database) Write(tableName, tag string, ts int64, value variant.Variant) error {
	return d.WriteBatch(tableName, []ValuePoint{{Tag: tag, Timestamp: ts, Value: value}})
}

// WriteBatch 向指定表批量写入点；tableName 为 "" 时自动使用/创建 "default" 动态表。
func (d *Database) WriteBatch(tableName string, pts []ValuePoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveTableForWrite(tableName)
	if err != nil {
		return err
	}
	return t.writeValueBatch(pts)
}

// Query 查询指定表的原始点。空表名且默认表尚未创建时返回 nil, nil。
func (d *Database) Query(tableName, tag string, start, end int64) ([]ValueSample, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return nil, err
	}
	return valueTableView{t, t.kind}.Query(tag, start, end)
}

// QueryWithOptions 带条件过滤、分页、结果上限与超时取消查询指定表。
func (d *Database) QueryWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]ValueSample, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return nil, err
	}
	return valueTableView{t, t.kind}.QueryWithOptions(tag, start, end, opts)
}

// QueryWindow 对指定表做自然时间桶对齐的窗口聚合查询。
func (d *Database) QueryWindow(tableName, tag string, start, end int64, window time.Duration, fn AggregateFunc, opts QueryOptions) ([]WindowSample, error) {
	if window <= 0 {
		return nil, ErrInvalidWindowSize
	}
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return nil, err
	}
	return t.queryWindowTable(tag, start, end, int64(window), fn, opts)
}

// Aggregate 对指定表在 [start, end] 内做单次流式全区间聚合。
func (d *Database) Aggregate(tableName, tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return AggregateResult{}, false, err
	}
	return t.aggregateTable(tag, start, end, opts)
}

// QueryLatest 查询指定表某个 tag 的最新可见点。
func (d *Database) QueryLatest(tableName, tag string) (ValueSample, bool, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return ValueSample{}, false, err
	}
	return valueTableView{t, t.kind}.QueryLatest(tag)
}

// Expire 推进指定表的过期下界并淘汰整分区。
func (d *Database) Expire(tableName string, ts int64) (int, error) {
	if tableName == "" {
		tableName = DefaultTableName
	}
	t, err := d.table(tableName, "")
	if err != nil {
		return 0, err
	}
	return t.Expire(ts)
}

// Flush 刷出指定表的数据（tableName 为 "" 时刷默认表）。
func (d *Database) Flush(tableName string) error {
	if tableName == "" {
		tableName = DefaultTableName
	}
	t, err := d.table(tableName, "")
	if err != nil {
		return err
	}
	return t.Flush()
}

// Sync 同步指定表（实际同步库级共享 WAL）。
func (d *Database) Sync(tableName string) error {
	if tableName == "" {
		tableName = DefaultTableName
	}
	t, err := d.table(tableName, "")
	if err != nil {
		return err
	}
	return t.Sync()
}

// 编译期接口对齐检查。
var (
	_ FloatTable  = (*Table)(nil)
	_ FloatTable  = floatTableView{}
	_ IntTable    = intTableView{}
	_ BoolTable   = boolTableView{}
	_ StringTable = stringTableView{}
	_ ValueTable  = valueTableView{}
	_             = columncodec.Float64
)
