package engine

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/variant"
)

// 本文件是库级 Database（及单库封装 DB）的唯一对外操作门面（对应外部包 tsdbv2.go）。
//
// 设计原则：
//   - 外部只持有 DB / Database，绝不对外返回任何 *Table 句柄。
//   - 建表方法只返回 error；所有写入、预解析句柄写入、查询、聚合与运维操作全部收口在 Database 上，
//     统一受库关闭状态、表类型校验与 SeriesRef 归属校验管控。
//   - 空表名 "" 统一映射到 DefaultTableName = "default"（通用入口 Write/WriteBatch/PrepareTag(s)
//     在首次使用时自动创建该动态表；强类型入口要求目标表已存在且类型匹配）。

// DefaultTableName 是通用入口传空表名 "" 时使用的默认动态表名（首次写入时自动创建）。
const DefaultTableName = "default"

// -----------------------------------------------------------------------------
// 1. 建表与元数据（DDL 只返回 error，不外泄表句柄）
// -----------------------------------------------------------------------------

// CreateFloatTable 创建浮点表；precision 为 0 表示无损，1–19 表示十进制小数位。
// 精度与分区时长会持久化到 TABLES 并在重开时恢复。
func (d *Database) CreateFloatTable(name string, precision int) error {
	_, err := d.createTable(name, FloatKind, precision, nil)
	return err
}

// CreateIntTable 创建 64 位整数表。
func (d *Database) CreateIntTable(name string) error {
	_, err := d.createTable(name, IntKind, 0, nil)
	return err
}

// CreateBoolTable 创建布尔表。
func (d *Database) CreateBoolTable(name string) error {
	_, err := d.createTable(name, BoolKind, 0, nil)
	return err
}

// CreateStringTable 创建字符串表。
func (d *Database) CreateStringTable(name string) error {
	_, err := d.createTable(name, StringKind, 0, nil)
	return err
}

// CreateTable 创建任意标量/动态表；浮点表会沿用 Options.FloatPrecision（需显式指定请用 CreateFloatTable）。
func (d *Database) CreateTable(name string, logical TableKind) error {
	if _, err := logical.codecKind(); err != nil {
		return err
	}
	precision := 0
	if logical == FloatKind {
		precision = d.opts.FloatPrecision
	}
	_, err := d.createTable(name, logical, precision, nil)
	return err
}

// CreateStructureTable 持久化初始结构模式（允许空模式，后续再 AddFields 扩展）。
func (d *Database) CreateStructureTable(name string, fields []Field) error {
	initial, err := extendFields(nil, fields, 1)
	if err != nil {
		return err
	}
	_, err = d.createTable(name, StructureKind, 0, initial)
	return err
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
	t, err := d.lookup(name, StructureKind, true)
	if err != nil {
		return err
	}
	defer t.unpin()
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
// 内部表解析与句柄校验
// -----------------------------------------------------------------------------

// 返回的表在本次 API 调用期间保活，只有启用回收时才更新计数。
func (d *Database) resolveExistingTable(name string) (*Table, error) {
	if d.closedFlag.Load() {
		return nil, ErrClosed
	}
	if name == "" {
		name = DefaultTableName
	}
	if v, ok := d.byName.Load(name); ok {
		t := v.(*Table)
		if t.pin() {
			if d.closedFlag.Load() {
				t.unpin()
				return nil, ErrClosed
			}
			return t, nil
		}
	}
	return d.lookup(name, "", true)
}

func (d *Database) resolveTableForWrite(name string) (*Table, error) {
	t, err := d.resolveExistingTable(name)
	if (name == "" || name == DefaultTableName) && errors.Is(err, ErrCatalogNotFound) {
		_, err = d.createTable(DefaultTableName, UnknownKind, 0, nil)
		if err != nil && !errors.Is(err, ErrCatalogExists) {
			return nil, err
		}
		return d.resolveExistingTable(name)
	}
	return t, err
}

func (d *Database) resolveTableForQuery(name string) (*Table, error) {
	t, err := d.resolveExistingTable(name)
	if (name == "" || name == DefaultTableName) && errors.Is(err, ErrCatalogNotFound) {
		return nil, nil
	}
	return t, err
}

func (d *Database) resolveTypedTable(name string, want TableKind, wantCodec columncodec.Kind) (*Table, error) {
	t, err := d.resolveExistingTable(name)
	if err != nil {
		return nil, err
	}
	if t.kind != wantCodec {
		t.unpin()
		return nil, fmt.Errorf("%w: table %q is not %s", ErrTableKind, name, want)
	}
	return t, nil
}

func (d *Database) resolveRefTable(ref SeriesRef) (*Table, error) {
	if d.closedFlag.Load() {
		return nil, ErrClosed
	}
	if ref.tbl == nil || ref.s == nil || ref.tbl.owner != d {
		return nil, ErrInvalidSeriesRef
	}
	if t := ref.tbl.direct.Load(); t != nil && t.pin() {
		return t, nil
	}
	return d.resolveExistingTable(ref.tbl.name)
}

// -----------------------------------------------------------------------------
// 2. 通用写入与预解析句柄
// -----------------------------------------------------------------------------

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
	defer t.unpin()
	return t.writeValueBatch(pts)
}

// PrepareTag 解析或创建指定表内某个 tag 的不透明序列句柄（空表名映射到 "default"）。
// 句柄仍须传回当前 Database 的 Write*Ref 方法使用；关库或重开后立即失效。
func (d *Database) PrepareTag(tableName, tag string) (SeriesRef, error) {
	t, err := d.resolveTableForWrite(tableName)
	if err != nil {
		return SeriesRef{}, err
	}
	defer t.unpin()
	return t.PrepareTag(tag)
}

// PrepareTags 批量解析或创建指定表内一组 tag 的不透明序列句柄（空表名映射到 "default"）。
func (d *Database) PrepareTags(tableName string, tags []string) ([]SeriesRef, error) {
	t, err := d.resolveTableForWrite(tableName)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.PrepareTags(tags)
}

// WriteRef 使用预解析句柄写入通用 Variant 单点（由库层校验归属与关闭状态）。
func (d *Database) WriteRef(ref SeriesRef, ts int64, value variant.Variant) error {
	t, err := d.resolveRefTable(ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeValueBatchRefs([]ValueRefPoint{{Ref: ref, Timestamp: ts, Value: value}})
}

// WriteBatchRefs 使用预解析句柄批量写入通用 Variant 点（同批必须属于同一库表）。
func (d *Database) WriteBatchRefs(pts []ValueRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveRefTable(pts[0].Ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeValueBatchRefs(pts)
}

// -----------------------------------------------------------------------------
// 3. 原生零装箱分类型写入（Float / Int / Bool / String）
// -----------------------------------------------------------------------------

// WriteFloat 向浮点表写入原生 float64 单点（要求表已存在且为 float 类型）。
func (d *Database) WriteFloat(tableName, tag string, ts int64, value float64) error {
	t, err := d.resolveTypedTable(tableName, FloatKind, columncodec.Float64)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.Write(tag, ts, value)
}

// WriteFloatBatch 向浮点表批量写入原生 float64 点。
func (d *Database) WriteFloatBatch(tableName string, pts []Point) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveTypedTable(tableName, FloatKind, columncodec.Float64)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.WriteBatch(pts)
}

// WriteFloatRef 使用预解析句柄向浮点表写入原生 float64 单点。
func (d *Database) WriteFloatRef(ref SeriesRef, ts int64, value float64) error {
	t, err := d.resolveRefTable(ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.WriteRef(ref, ts, value)
}

// WriteFloatBatchRefs 使用预解析句柄向浮点表批量写入原生 float64 点。
func (d *Database) WriteFloatBatchRefs(pts []RefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveRefTable(pts[0].Ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.WriteBatchRefs(pts)
}

// WriteInt 向整数表写入原生 int64 单点。
func (d *Database) WriteInt(tableName, tag string, ts int64, value int64) error {
	t, err := d.resolveTypedTable(tableName, IntKind, columncodec.Int64)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeIntBatch([]IntPoint{{Tag: tag, Timestamp: ts, Value: value}})
}

// WriteIntBatch 向整数表批量写入原生 int64 点。
func (d *Database) WriteIntBatch(tableName string, pts []IntPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveTypedTable(tableName, IntKind, columncodec.Int64)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeIntBatch(pts)
}

// WriteIntRef 使用预解析句柄向整数表写入原生 int64 单点。
func (d *Database) WriteIntRef(ref SeriesRef, ts int64, value int64) error {
	t, err := d.resolveRefTable(ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeIntBatchRefs([]IntRefPoint{{Ref: ref, Timestamp: ts, Value: value}})
}

// WriteIntBatchRefs 使用预解析句柄向整数表批量写入原生 int64 点。
func (d *Database) WriteIntBatchRefs(pts []IntRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveRefTable(pts[0].Ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeIntBatchRefs(pts)
}

// WriteBool 向布尔表写入原生 bool 单点。
func (d *Database) WriteBool(tableName, tag string, ts int64, value bool) error {
	t, err := d.resolveTypedTable(tableName, BoolKind, columncodec.Bool)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeBoolBatch([]BoolPoint{{Tag: tag, Timestamp: ts, Value: value}})
}

// WriteBoolBatch 向布尔表批量写入原生 bool 点。
func (d *Database) WriteBoolBatch(tableName string, pts []BoolPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveTypedTable(tableName, BoolKind, columncodec.Bool)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeBoolBatch(pts)
}

// WriteBoolRef 使用预解析句柄向布尔表写入原生 bool 单点。
func (d *Database) WriteBoolRef(ref SeriesRef, ts int64, value bool) error {
	t, err := d.resolveRefTable(ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeBoolBatchRefs([]BoolRefPoint{{Ref: ref, Timestamp: ts, Value: value}})
}

// WriteBoolBatchRefs 使用预解析句柄向布尔表批量写入原生 bool 点。
func (d *Database) WriteBoolBatchRefs(pts []BoolRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveRefTable(pts[0].Ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeBoolBatchRefs(pts)
}

// WriteString 向字符串表写入原生 string 单点。
func (d *Database) WriteString(tableName, tag string, ts int64, value string) error {
	t, err := d.resolveTypedTable(tableName, StringKind, columncodec.String)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeStringBatch([]StringPoint{{Tag: tag, Timestamp: ts, Value: value}})
}

// WriteStringBatch 向字符串表批量写入原生 string 点。
func (d *Database) WriteStringBatch(tableName string, pts []StringPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveTypedTable(tableName, StringKind, columncodec.String)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeStringBatch(pts)
}

// WriteStringRef 使用预解析句柄向字符串表写入原生 string 单点。
func (d *Database) WriteStringRef(ref SeriesRef, ts int64, value string) error {
	t, err := d.resolveRefTable(ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeStringBatchRefs([]StringRefPoint{{Ref: ref, Timestamp: ts, Value: value}})
}

// WriteStringBatchRefs 使用预解析句柄向字符串表批量写入原生 string 点。
func (d *Database) WriteStringBatchRefs(pts []StringRefPoint) error {
	if len(pts) == 0 {
		return nil
	}
	t, err := d.resolveRefTable(pts[0].Ref)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.writeStringBatchRefs(pts)
}

// -----------------------------------------------------------------------------
// 4. 通用查询、条件过滤与聚合
// -----------------------------------------------------------------------------

// Query 查询指定表的原始点。空表名且默认表尚未创建时返回 nil, nil。
func (d *Database) Query(tableName, tag string, start, end int64) ([]ValueSample, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryValueSamples(tag, start, end)
}

// QueryWithOptions 带条件过滤、分页、结果上限与超时取消查询指定表。
func (d *Database) QueryWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]ValueSample, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryValueSamplesWithOptions(tag, start, end, opts)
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
	defer t.unpin()
	return t.queryWindowTable(tag, start, end, int64(window), fn, opts)
}

// Aggregate 对指定表在 [start, end] 内做单次流式全区间聚合。
func (d *Database) Aggregate(tableName, tag string, start, end int64, opts QueryOptions) (AggregateResult, bool, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return AggregateResult{}, false, err
	}
	defer t.unpin()
	return t.aggregateTable(tag, start, end, opts)
}

// QueryLatest 查询指定表某个 tag 的最新可见点。
func (d *Database) QueryLatest(tableName, tag string) (ValueSample, bool, error) {
	t, err := d.resolveTableForQuery(tableName)
	if err != nil || t == nil {
		return ValueSample{}, false, err
	}
	defer t.unpin()
	return t.queryLatestValueSample(tag)
}

// -----------------------------------------------------------------------------
// 5. 原生零装箱分类型查询（Float / Int / Bool / String）
// -----------------------------------------------------------------------------

func (d *Database) QueryFloat(tableName, tag string, start, end int64) ([]Sample, error) {
	t, err := d.resolveTypedTable(tableName, FloatKind, columncodec.Float64)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryFloatSamples(tag, start, end)
}

func (d *Database) QueryFloatWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]Sample, error) {
	t, err := d.resolveTypedTable(tableName, FloatKind, columncodec.Float64)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryFloatSamplesWithOptions(tag, start, end, opts)
}

func (d *Database) QueryLatestFloat(tableName, tag string) (Sample, bool, error) {
	t, err := d.resolveTypedTable(tableName, FloatKind, columncodec.Float64)
	if err != nil {
		return Sample{}, false, err
	}
	defer t.unpin()
	return t.queryLatestFloatSample(tag)
}

func (d *Database) QueryInt(tableName, tag string, start, end int64) ([]IntSample, error) {
	t, err := d.resolveTypedTable(tableName, IntKind, columncodec.Int64)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryIntSamples(tag, start, end)
}

func (d *Database) QueryIntWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]IntSample, error) {
	t, err := d.resolveTypedTable(tableName, IntKind, columncodec.Int64)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryIntSamplesWithOptions(tag, start, end, opts)
}

func (d *Database) QueryLatestInt(tableName, tag string) (IntSample, bool, error) {
	t, err := d.resolveTypedTable(tableName, IntKind, columncodec.Int64)
	if err != nil {
		return IntSample{}, false, err
	}
	defer t.unpin()
	return t.queryLatestIntSample(tag)
}

func (d *Database) QueryBool(tableName, tag string, start, end int64) ([]BoolSample, error) {
	t, err := d.resolveTypedTable(tableName, BoolKind, columncodec.Bool)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryBoolSamples(tag, start, end)
}

func (d *Database) QueryBoolWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]BoolSample, error) {
	t, err := d.resolveTypedTable(tableName, BoolKind, columncodec.Bool)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryBoolSamplesWithOptions(tag, start, end, opts)
}

func (d *Database) QueryLatestBool(tableName, tag string) (BoolSample, bool, error) {
	t, err := d.resolveTypedTable(tableName, BoolKind, columncodec.Bool)
	if err != nil {
		return BoolSample{}, false, err
	}
	defer t.unpin()
	return t.queryLatestBoolSample(tag)
}

func (d *Database) QueryString(tableName, tag string, start, end int64) ([]StringSample, error) {
	t, err := d.resolveTypedTable(tableName, StringKind, columncodec.String)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryStringSamples(tag, start, end)
}

func (d *Database) QueryStringWithOptions(tableName, tag string, start, end int64, opts QueryOptions) ([]StringSample, error) {
	t, err := d.resolveTypedTable(tableName, StringKind, columncodec.String)
	if err != nil {
		return nil, err
	}
	defer t.unpin()
	return t.queryStringSamplesWithOptions(tag, start, end, opts)
}

func (d *Database) QueryLatestString(tableName, tag string) (StringSample, bool, error) {
	t, err := d.resolveTypedTable(tableName, StringKind, columncodec.String)
	if err != nil {
		return StringSample{}, false, err
	}
	defer t.unpin()
	return t.queryLatestStringSample(tag)
}

// -----------------------------------------------------------------------------
// 6. 运维与观测（统一收口在库层）
// -----------------------------------------------------------------------------

// Expire 推进指定表的过期下界并淘汰整分区。
func (d *Database) Expire(tableName string, ts int64) (int, error) {
	t, err := d.resolveExistingTable(tableName)
	if err != nil {
		return 0, err
	}
	defer t.unpin()
	return t.Expire(ts)
}

// Flush 刷出指定表的数据（tableName 为 "" 时刷默认表）。
func (d *Database) Flush(tableName string) error {
	t, err := d.resolveExistingTable(tableName)
	if err != nil {
		return err
	}
	defer t.unpin()
	return t.Flush()
}

// Sync 等待当前库内所有已打开表的接入队列落入共享 WAL，再执行一次库级 WAL fsync。
func (d *Database) Sync() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	tables := make([]*Table, 0, len(d.open))
	var retiring []chan struct{}
	for _, t := range d.open {
		if t.pin() {
			tables = append(tables, t)
		} else {
			retiring = append(retiring, t.use.done)
		}
	}
	d.mu.Unlock()
	defer func() {
		for _, t := range tables {
			t.unpinQuiet()
		}
	}()
	for _, ch := range retiring {
		<-ch
	}
	if f := d.journal.failure.Load(); f != nil {
		return f.err
	}

	for _, t := range tables {
		t.filesMu.RLock()
		err := t.err()
		if err == nil {
			err = t.waitIngest()
		}
		t.filesMu.RUnlock()
		if err != nil {
			return err
		}
	}
	return d.journal.sync()
}

// Stats 返回指定表的刷出、合并与归档统计。
func (d *Database) Stats(tableName string) (Stats, error) {
	t, err := d.resolveExistingTable(tableName)
	if err != nil {
		return Stats{}, err
	}
	defer t.unpinQuiet()
	return t.Stats(), nil
}

// WriteBufferStats 返回指定表的写入内存预算统计。
func (d *Database) WriteBufferStats(tableName string) (WriteBufferStats, error) {
	t, err := d.resolveExistingTable(tableName)
	if err != nil {
		return WriteBufferStats{}, err
	}
	defer t.unpinQuiet()
	return t.WriteBufferStats(), nil
}

// PartCount 返回指定表当前的有效 part 数。
func (d *Database) PartCount(tableName string) (int, error) {
	t, err := d.resolveExistingTable(tableName)
	if err != nil {
		return 0, err
	}
	defer t.unpinQuiet()
	return t.PartCount(), nil
}
