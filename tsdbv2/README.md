# V2 存储后端

完整说明见 [V2 存储引擎手册](../docs/v2/README.md)。第一次接入可以先看[多库写入与重开示例](../docs/v2/usage.md)。当前开发版只支持新建实例和同格式重开。旧实验数据请用对应提交读取。

## 源码入口

业务代码使用 [tsdbv2 公开入口](tsdbv2.go)。实现和回归测试位于 [internal](internal)，从[源码导航](internal/engine/README.md)可以按写入、后台刷出、查询、恢复或编码找到对应职责。应用仍通过 `tsdbv2.OpenStore` 打开数据目录。

## 多库多表入口

`OpenStore(root, opts)` 打开实例目录。`store.CreateDatabase("厂区A")` 建库，`database.CreateFloatTable("温度", 2)` 创建按两位小数写入的浮点表。重开时分别调用 `store.Database("厂区A")` 和 `database.FloatTable("温度")`。拿到表句柄后可以直接调用 `WriteBatch([]Point{...})`、`Query`、`QueryLatest`、`Sync` 和 `Flush`。实例统一调用 `store.Close()` 排干写入并关闭句柄。各入口均返回错误，调用方应检查接收、同步及关闭的结果。[实例入口](internal/engine/store.go) · [库表入口](internal/engine/database.go) · [含子进程退出与恢复的示例](internal/engine/store_test.go)

```text
root/CATALOG
root/db-1/TABLES
root/db-1/wal/                        同库各表共享的日志和回收起点
root/db-1/t-1/{SERIES,MANIFEST,data/}  表的序列、检查点与 QVP 分区文件
```

表的精度和分区时长保存在 TABLES。共享 WAL 记录包含表 ID 和新 tag 的声明，查询等待本表发布；刷盘后根据各表检查点回收日志。单独复制表目录会遗漏仍在库级 WAL 里的数据。开发阶段、各类型接入顺序及压实后整库大小的统计口径见[开发计划](../docs/STORAGE_V2_DEVELOPMENT_PLAN.md)。

整数表使用 `database.CreateTable("累计量", tsdbv2.IntKind)`，布尔表使用 `BoolKind`。重开后调用 `database.Table(name)`。写入 `ValuePoint{Tag, Timestamp, Value}`，其中 Value 是 `variant.Variant`，范围和末值查询按表的声明类型返回。固定整数表接受可精确表示的整数字符串，超出 int64 范围会在整批入队前报错，包括以 UInt64 输入的超范围计数器。同一时间戳仍以后写入的点为准。[类型和句柄](internal/engine/typed_table.go) · [完整读写与重开示例](internal/engine/typed_table_test.go)

所有类型可读写 QVP v8，含定长短行组的数据区使用 QVP v9。旧程序遇到 v9 会拒绝打开，降级需恢复升级前的一致备份。数据区头记录物理列类型。它们共用时间向量、目录、外层帧和覆盖合并规则。整数在 WAL 中使用有符号变长整数，布尔值在每个表批中按位打包。压实分别使用 QVC Int64、Bool 列。库级 `WALBudgetBytes` 达到保护水位时，新写入会在接收前等待，同时后台刷出阻塞最老日志段的表。正在排队的批次仍可完成。[日志编码](internal/engine/scalar_ingest.go) · [值列](internal/qvp/value_column.go) · [库级背压](internal/engine/db_journal.go)

核算托管库的最终占用时，整库清单还包括 CATALOG、TABLES 和发生过日志回收的库所需的恢复起点 HEAD。HEAD 有两个 16 字节的交替槽，单列它的长度便于核对。运行期的 `.wal` 段另计。做备份必须带上仍有恢复作用的日志和 HEAD。Windows 上的进程退出回归覆盖进程重启；设备断电时的恢复能力还取决于文件系统与磁盘对同步写的保证。

文本表用 `database.CreateTable("运行状态", tsdbv2.StringKind)` 创建。每个值最多 `tsdbv2.MaxTextBytes`（65,536 字节），任何超限值都会让整批返回 `ErrTextTooLong`。空串与内嵌零字节可往返；布尔输入按 V1 转成 "1" 或 "0"，无符号整数保留完整十进制表示。文本存入分区文件里的 QVC String 列，只有命中的帧需要解压。V2 的可建表类型不包含 Json。[字符串与类型转换](internal/engine/typed_table.go) · [写入示例和边界](internal/engine/typed_string_test.go)

### 动态值和固定结构怎样入库

`database.CreateTable("状态事件", tsdbv2.UnknownKind)` 创建动态标量表。同一 tag 可以依次写入 float64、bool、int64、uint64 和短文本。范围查询的每一行及末值都保留各自的类型，包括完整的 uint64。具名浮点表和固定结构中的浮点字段可指定 1–19 位小数，0 表示保留原始浮点精度。接收超过 7 位的精度时，WAL 保存已经按表精度处理的浮点位。[类型转换](internal/engine/compound_value.go) · [精度恢复回归](internal/engine/managed_precision_test.go)

以下代码中的 `database` 是已打开的具名库，`variant` 来自 `github.com/mababaNiubi/variant`。它在原表增加可选字段，继续使用创建时取得的句柄。

```go
status, err := database.CreateStructureTable("泵状态", []tsdbv2.Field{
    {Name: "running", Kind: tsdbv2.BoolKind},
})
if err != nil { return err }
err = status.Write("pump-01", 1, variant.NewValueMap(map[string]variant.Variant{
    "running": variant.NewBool(false),
}))
if err != nil { return err }
err = database.AddFields("泵状态", []tsdbv2.Field{{Name: "alarm", Kind: tsdbv2.StringKind}})
if err != nil { return err }
err = status.Write("pump-01", 2, variant.NewValueMap(map[string]variant.Variant{
    "running": variant.NewBool(false), "alarm": variant.NewEmpty(),
}))
if err != nil { return err }
return status.Sync()
```

查两个点时，第一个对象只有 `running=false`，第二个对象多了显式为空的 `alarm`。整个点按时间戳覆盖。字段在其父结构中的编号和类型一经登记就固定，嵌套结构也支持追加字段。用 `database.DescribeTable("泵状态")` 可以读到当前版本和字段定义。写入未声明的字段、单个文本超过 65,536 字节或完整结构点超过 131,072 字节，都会在登记新 tag 前拒绝整批。结构点按实际存储的类型、字段编号、长度和值计量，字段名只登记在模式中。[建表与追加字段](internal/engine/schema.go) · [写入与长度核算](internal/engine/compound_value.go) · [恢复与合并后的逐点示例](internal/engine/schema_test.go)

一次写批使用同一模式版本。旧批先写入库级 WAL，新字段的定义写入并同步到 TABLES 后，后续批次才能使用它。归档仍在表原有的 QVP 分区文件内完成。结构或动态值的数据区在尾部保存模式版本。相同类型的标量连续写成一列，混合类型使用每行 4 位的类型映射和各自的值列。结构字段共用父行的时间轴，出现位置和非空位置分别编码；极宽结构的列头放不进帧时，可回退为有界的紧凑行。查整行或执行合并时，由这些信息恢复类型、缺失键及显式空值。[数据区格式](internal/qvp/part_format.go) · [动态类型列](internal/qvp/compound_column.go) · [结构字段列](internal/qvp/compound_column_fields.go)

## 浮点表快捷写入

### 重复 tag 的批量写

采集端反复轮询同一组 tag 时，可以先解析一次，之后每批写入不再计算 tag 哈希、也不再查序列表。句柄在同一张打开的表内跨封存和 `Flush` 保持有效，关闭或重开目录后必须重新准备。它只适用于浮点表；其他类型仍使用 `WriteBatch` 或 `ValueTable`。一次性 tag 集合或 tag 很少时直接使用 `WriteBatch` 即可，准备和构造 `RefPoint` 的成本可能抵消节省；高基数短序列的收益最明显。tag 集合增长时只把新增 tag 传给 `PrepareTags`，已有 tag 不会重复创建；单个新增可用 `PrepareTag`，批量新增仍应使用 `PrepareTags`。

```go
refs, err := table.PrepareTags(tags)
if err != nil { return err }
batch := make([]tsdbv2.RefPoint, len(tags))
for i, sample := range samples {
    batch[i] = tsdbv2.RefPoint{Ref: refs[i], Timestamp: sample.Tms, Value: sample.V}
}
if err := table.WriteBatchRefs(batch); err != nil { return err }
```

单点写入用 `WriteRef`，它和 `WriteBatchRefs` 走同一条路径，不需要为单点构造切片：

```go
ref, err := table.PrepareTag(tag)
if err != nil { return err }
if err := table.WriteRef(ref, sample.Tms, sample.V); err != nil { return err }
```

`WriteBatchRefs`、`WriteRef` 与 `WriteBatch` 使用相同的精度、保留期、时间戳、交接队列和 WAL 帧路径。`PrepareTags` 会创建尚未写入的 tag，和普通写入首次碰到新 tag 一样。托管表共用库级 WAL，首个引用某个高 ID 的批次会按 ID 顺序补声明中间已准备的 tag；一次准备大量暂时不写的 tag 会增加首个 WAL 块的名称字节。[准备与写入](internal/engine/prepared.go) · [写入入口](internal/engine/write.go) · [批准备生命周期和逐字节对照](internal/engine/prepared_test.go) · [单点句柄回归](internal/engine/writeref_test.go)

## 入库从哪里看

1. [接收](internal/engine/ingest.go)按表校验和复制批次。返回成功代表已接收。浮点的预解析句柄与普通批次使用同一条日志路径。
2. [表写线程](internal/engine/write.go)追加未发布的内存行，把子帧和新序列声明装进[一条记录](internal/engine/shared_table.go)。[库写线程](internal/engine/db_journal.go)统一追加、分配 LSN。成功后表才发布，查询等待本表已接收的批次。需要同步日志时调用表的 `Sync()`。
3. [刷出](internal/engine/commit.go)先持久化 SERIES 和分区数据，再确认库级日志水位，写清单，切换快照。每个日志段涉及的所有表都提交后，库才能回收该段。
4. [重开](internal/engine/database.go)按各表的清单水位回放。表的字段修订号决定如何解释已接收的结构点。旧点没有的字段保持缺失。

`WriteBufferBytes` 给每张 Float、Int、Bool 表分别设置接入和内存表额度。String、Unknown、Structure 按载荷和 `MemtableBytes` 封表。库级 WAL 预算另由 `WALBudgetBytes` 控制。[运行配置](../docs/v2/operations.md) · [有界回放](internal/engine/write_budget_recovery.go)

## 文件与迁移

备份时调用 `Store.Close()` 排干后复制整个实例目录。单表目录缺少库级日志、表定义和目录身份。文件结构详见[磁盘文件与编码](../docs/v2-guide/05-storage-and-encoding.md)，重启排查见[恢复流程](../docs/v2-guide/06-recovery-and-troubleshooting.md)。

## 验证与测量

在仓库根目录执行 `go test ./tsdbv2/...` 和 `go run ./docs/v2/example`。[研究与优化经验](../docs/v2/optimization-guide.md) · [写入历史研究](WRITE_PATH_RESEARCH.md) · [研究资产索引与交接](testdata/research/README.md) · [系统验证](SYSTEM_TESTS.md) · [性能基线](PERFORMANCE.md) · [查询长尾](QUERY_LATENCY.md)

历史基准中的独立 WAL、分区散文件和旧编码只在记录对应的提交上复现。
