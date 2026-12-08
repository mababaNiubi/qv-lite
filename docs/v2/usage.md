# V2 Go 用户手册

[返回 V2 手册](README.md) · [可运行示例](example/main.go) · [配置与运维](operations.md)

应用通过 `tsdbv2.OpenStore` 打开实例，在实例中按名字选择数据库，再取得表句柄。同一数据库的写入共用一条 WAL。tag 属于表，两个库可以使用相同的表名和 tag，各自保存独立的数据。表句柄可以长期复用，关闭时由持有实例的调用方执行 `Store.Close()`。[实例入口](../../tsdbv2/internal/engine/store.go) · [库表入口](../../tsdbv2/internal/engine/database.go)

## 从建库写到重开查询

下面的程序给两个厂区各建一张 `counter` 表，向同名设备 `pump-01` 乱序写入两个累计值。它先读出各自的范围结果，再显式同步、刷表、关闭，最后重新打开同一实例读取末值。东厂区的读数超过 2⁵³，用整数类型从头到尾保存。

从仓库根目录直接运行。命令使用仓库的 Go 模块和本地临时数据目录，结束后清理示例数据。

```sh
go run ./docs/v2/example
```

[完整 Go 源码](example/main.go) 处理了打开、写入、查询、关闭和重开各步的错误。下面摘出从库句柄写入一批点的核心调用，`db` 是已打开的具名库。

```go
func record(db *tsdbv2.Database) error {
	table, err := db.CreateTable("counter", tsdbv2.IntKind)
	if err != nil {
		return err
	}
	err = table.WriteBatch([]tsdbv2.ValuePoint{
		{Tag: "pump-01", Timestamp: 2_000_000_000, Value: variant.NewInt64(9_007_199_254_740_994)},
		{Tag: "pump-01", Timestamp: 1_000_000_000, Value: variant.NewInt64(9_007_199_254_740_993)},
	})
	if err != nil {
		return err
	}
	return table.Sync()
}
```

预期输出按纳秒时间戳升序排列。

```text
东厂区 范围 1000000000 9007199254740993
东厂区 范围 2000000000 9007199254740994
西厂区 范围 1000000000 7
西厂区 范围 2000000000 8
东厂区 重开末值 2000000000 9007199254740994
西厂区 重开末值 2000000000 8
```

## 建表、取表和查看定义

| 场景 | 新建 | 取得已有句柄 |
| --- | --- | --- |
| 命名数据库 | `store.CreateDatabase("plant")` | `store.Database("plant")` |
| 批量浮点输入 | `db.CreateFloatTable("temperature", 2)` | `db.FloatTable("temperature")` |
| 指定顶层类型 | `db.CreateTable("counter", tsdbv2.IntKind)` | `db.Table("counter")` |
| 声明结构字段 | `db.CreateStructureTable("status", fields)` | `db.Table("status")` |

每个入口都返回句柄和错误。重复创建返回 `ErrCatalogExists`，查找不存在的库或表返回 `ErrCatalogNotFound`。创建和重开宜分别处理。创建与查找并发时，创建方可以用 `errors.Is(err, tsdbv2.ErrCatalogExists)` 判断重名，再按名字取得表并核对定义。名称不能为空、`.` 或 `..`，也不能含路径分隔符或 NUL。[库表目录](../../tsdbv2/internal/engine/catalog_registry.go)

`db.DescribeTable("status")` 返回持久化的 `TableDefinition`，可以检查 `Kind`、`Revision`、`FloatPrecision`、`PartitionInterval` 以及递归字段列表 `Fields`。它可以读取冷表的定义。调用方修改返回的字段副本只影响自己的内存。[模式接口](../../tsdbv2/internal/engine/schema.go)

### 两种表句柄

- **FloatTable** 适用于采集值已经是 `float64` 的程序。单点写用 `Write(tag, ts, float64Value)`，多点写用 `WriteBatch([]tsdbv2.Point{...})`。范围结果是 `[]tsdbv2.Sample`，通过 `Tms` 和 `V` 读取时间和值。用 `FloatTable(name)` 取得其他类型的表会返回 `ErrTableKind`。
- **ValueTable** 适用于 V2 的六种顶层类型，包括浮点表。写入 `variant.Variant` 或一批 `[]tsdbv2.ValuePoint`。范围结果是 `[]tsdbv2.ValueSample`，通过 `Tms` 和 `Value` 读取。已知整数类型时使用 `AsInt64()`，动态读数先看 `Value.Type()`，无符号计数器使用 `AsUInt64()`。两个句柄都有 `QueryLatest`、`Sync`、`Flush` 和 `Expire`。[浮点接口](../../tsdbv2/internal/engine/database.go) · [带类型接口](../../tsdbv2/internal/engine/typed_table.go)

采集端反复轮询同一组 tag 时，`FloatTable` 可先用 `PrepareTags` 取得稳定句柄，再用 `WriteBatchRefs` 写 `[]tsdbv2.RefPoint`，省去每点的 tag 哈希和查表。句柄跨封存和 `Flush` 有效，关闭或重开库后要重新准备；它只支持浮点表。一次性 tag 集合或 tag 很少时直接使用 `WriteBatch`，准备和构造 `RefPoint` 的成本未必划算；高基数短序列收益最明显。tag 集合增长时只把新增 tag 传给 `PrepareTags`，已有 tag 不会重复创建；单个新增可用 `PrepareTag`，批量新增仍应使用 `PrepareTags`。[实现与边界](../../tsdbv2/internal/engine/prepared.go) · [逐字节对照](../../tsdbv2/internal/engine/prepared_test.go)

## 类型和输入边界

下表列出 `ValueTable` 接收的值。每个点都必须有顶层值。固定结构中的单个字段可以显式为 null。

| 建表类型 | 允许的输入和读取方式 |
| --- | --- |
| `FloatKind` | 接收有限的浮点、整数、布尔或可转为有限浮点的数字字符串，查询返回 `TypeFloat64`。托管浮点表精度 0 逐位保存浮点值，1–19 表示保留的小数位。用 `CreateTable` 建浮点表默认采用实例的 `Options.FloatPrecision`，也可在 `CreateFloatTable` 显式指定。原生 `FloatTable` 写入口直接接受 IEEE 754 的 `float64`，也支持特殊值，`ValueTable` 的数值转换会拒绝 NaN 和无穷。 |
| `IntKind` | 接收有符号整数、可放进 int64 的无符号整数、布尔、范围内的有限浮点及数值字符串。允许的小数字面量向零截断。整数字符串按精确数值解析，超出 int64 范围返回 `ErrIntegerRange`。查询返回 `TypeInt64`。 |
| `BoolKind` | 接收布尔、有限数值或 Go `strconv.ParseBool` 接受的字符串，例如 `"true"`、`"false"`、`"1"`、`"0"`。数值零为 false，非零为 true。查询返回 `TypeBool`。 |
| `StringKind` | 字符串按字节保存，允许空串。标量输入按类型转成文本，布尔转成 `"1"` 或 `"0"`，整数转十进制，无符号数保留完整数值，有限浮点转十进制文本。单值上限 `MaxTextBytes` 是 65,536 **字节**，包含边界值，超出返回 `ErrTextTooLong`。查询返回 `TypeString`。 |
| `UnknownKind` | 同一 tag 可依次上报有符号整数、无符号整数、有限浮点、布尔、字符串。查询逐点返回当时写入的原始标量类型。比如用 `variant.NewUInt64` 写入大计数器，回读得到 `TypeUInt64`。字符串同样受 `MaxTextBytes` 约束。传入对象或列表会得到类型错误。 |
| `StructureKind` | 接收 `variant.NewValueMap(...)` 等按已声明字段构成的对象。字段可为定型标量、动态标量或嵌套结构。查询返回 `TypeMap`。字段名对不上会返回 `ErrUnknownField`。单个字符串字段仍有 64 KiB 边界，规范化后的整点上限 `MaxStructureBytes` 是 128 KiB，计入字段 ID、状态和长度等开销。 |

对象上报使用已声明的结构表。调用 `CreateTable(name, tsdbv2.TableKind("json"))` 会返回 `ErrTableKind`。各类型的正常回读和恢复行为见 [固定数值回归](../../tsdbv2/internal/engine/typed_table_test.go)、[短字符串回归](../../tsdbv2/internal/engine/typed_string_test.go) 和 [结构与动态类型回归](../../tsdbv2/internal/engine/schema_test.go)。

## 固定结构与在线加字段

建表时传入 `[]tsdbv2.Field`。例如 `{Name: "alarm", Kind: tsdbv2.BoolKind}` 声明可选布尔字段，嵌套字段采用 `StructureKind` 并通过 `Fields` 列出子字段。浮点字段可单独设置 `Precision`。每个字段在同层的初始顺序决定其稳定 ID。

以 `alarm` 为例，同一张表能表达下面三种情况。读取时可调用 `field, present := row.Value.MapGet("alarm")`。

| 现场含义 | 上报对象中的内容 | 回读 |
| --- | --- | --- |
| 本次没有上报报警状态 | 省略键 `alarm` | `present == false` |
| 本次明确上报状态未知 | `"alarm": variant.NewEmpty()` | `present == true`，`field.Type() == variant.TypeEmpty` |
| 本次确认无报警 | `"alarm": variant.NewBool(false)` | `present == true`，类型为 `TypeBool`，值为 false |

`db.AddFields("status", []tsdbv2.Field{{Name: "rpm", Kind: tsdbv2.IntKind}})` 追加可选字段。扩展某个嵌套结构时，传入其已有名字和 `StructureKind`，在 `Fields` 中只列新增子字段。修改已有字段的类型、重复声明标量或重复添加同名字段会返回 `ErrFieldDefinition`。成功返回后，已有表句柄即可写新字段，旧行的新增字段仍为缺失。读写双方需要协调变更时，可读取 `DescribeTable` 的 `Revision` 和字段列表。[在线追加实现](../../tsdbv2/internal/engine/schema.go)

## 写入确认、查询与过期

- **时间和顺序。** 时间戳是从 Unix 纪元开始的非负 `int64` 纳秒，Go 的 `time.Time.UnixNano()` 可直接用于当代设备数据。秒或毫秒数须先换算。表允许乱序上报。范围 `Query(tag, start, end)` 包含两个端点，结果按时间升序。相同表、tag 和时间戳保留后写入的完整点，在结构表中，上一次点里的字段也会随整点被覆盖。同进程多个写者需指定覆盖次序时，应由调用方排序或串行提交。[写入入口](../../tsdbv2/internal/engine/write.go) · [范围查询](../../tsdbv2/internal/engine/query.go)
- **接收和持久化。** 一批只写一张表，可含多个 tag。`WriteBatch` 成功表示整批已接收。随后读本表会等待此前批次发布。调用 `Sync()` 并检查错误，可确认此前本表批次已达到持久化边界，`Flush()` 等待本表刷出及相关后台提交。WAL 达到保护水位时，新写入可能等待回收，关闭或持久化故障会唤醒等待者。结束时检查 `Store.Close()` 的错误，并在下一次打开后重新取得句柄。[发布与同步](../../tsdbv2/internal/engine/engine.go) · [刷表](../../tsdbv2/internal/engine/flush.go)
- **坏批。** 输入校验按整批完成。例如第一个点有效、第二个点带未声明的嵌套字段，`WriteBatch` 返回 `ErrUnknownField`，两个点都未进入队列，新 tag 也不会注册。应用可用 `errors.Is` 区分 `ErrIntegerRange`、`ErrValueType`、`ErrTextTooLong`、`ErrStructureTooLong` 等输入问题。后台 I/O 出错属于另一种情形，应检查随后返回的错误和磁盘状态，保留已接收的批次信息。[结构与动态值校验](../../tsdbv2/internal/engine/compound_value.go) · [坏批与重开用例](../../tsdbv2/internal/engine/schema_test.go)
- **读不到点。** 未注册的 tag 执行范围或末值查询会返回 `ErrTagNotFound`。已知 tag 在请求范围内没有可见点时，范围结果长度为 0，已知 tag 的点全部过期时，`QueryLatest` 返回 `found == false`，错误为 nil。末值按可见点的最大时间戳判定，补写较早的历史点会出现在范围查询里。[末值查询](../../tsdbv2/internal/engine/latest.go)
- **主动过期。** `table.Expire(t)` 持久推进本表的截止时间，新的读请求只保留 `ts >= t`。返回的整数是本次退役的数据区数量。截止线落在一个分区中间时，返回 0 也可能已经使许多行不可见。迟到数据早于有效截止线，写入会返回 `ErrExpired`。截止线只向前推进，物理空间回收还受分区、合并和读快照影响。[过期实现](../../tsdbv2/internal/engine/expiry.go)

实例配置、目录迁移和故障处理见[运行与维护](operations.md)。单目录独立浮点后端的入口是 `tsdbv2.Open(dir, opts)`，其精度范围为 0–7，现有单表应用的用法见 [tsdbv2 说明](../../tsdbv2/README.md)。
