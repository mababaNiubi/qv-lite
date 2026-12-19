# V2 存储后端

完整说明见 [V2 存储引擎手册](../docs/v2/README.md)。第一次接入可以先看[多库写入与重开示例](../docs/v2/usage.md)。下面保留独立浮点后端的实现细节、历史测量和单表演示。

## 源码入口

业务代码使用 [tsdbv2 公开入口](tsdbv2.go)。实现和回归测试位于 [internal](internal)，从[源码导航](internal/engine/README.md)可以按写入、后台刷出、查询、恢复或编码找到对应职责。应用仍通过 `tsdbv2.Open` 和 `tsdbv2.OpenStore` 打开数据目录。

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

浮点继续使用 QVP v5，新定长类型使用 QVP v6，部件头记录逻辑列类型。它们共用时间向量、目录、外层帧和覆盖合并规则。整数在 WAL 中使用有符号变长整数，布尔值在每个表批中按位打包。压实分别使用 QVC Int64、Bool 列。库级 `WALBudgetBytes` 达到保护水位时，新写入会在接收前等待，同时后台刷出阻塞最老日志段的表。正在排队的批次仍可完成。[日志编码](internal/engine/scalar_ingest.go) · [值列](internal/qvp/value_column.go) · [库级背压](internal/engine/db_journal.go)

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

一次写批使用同一模式版本。旧批先写入库级 WAL，新字段的定义写入并同步到 TABLES 后，后续批次才能使用它。归档仍在表原有的 QVP 分区文件内完成。结构或动态值的数据区使用 v7，尾部保存模式版本。相同类型的标量连续写成一列，混合类型使用每行 4 位的类型映射和各自的值列。结构字段共用父行的时间轴，出现位置和非空位置分别编码；极宽结构的列头放不进帧时，可回退为有界的紧凑行。查整行或执行合并时，由这些信息恢复类型、缺失键及显式空值。[数据区格式](internal/qvp/part_format.go) · [动态类型列](internal/qvp/compound_column.go) · [结构字段列](internal/qvp/compound_column_fields.go)

## 独立浮点表入口

一个数据目录对应一张表。每行是 tag、Unix 纪元起的非负纳秒时间戳和一个 `float64` 值。同一 tag 同一时间戳以最后一次写入为准。Go 应用通过 `tsdbv2.Open` 打开后端。现有 HTTP 服务的 `/api/v1` 入口使用 `tsdb.DB`。[打开表](internal/engine/engine.go) · [HTTP 服务初始化](../server/server.go) · [可运行的入库示例](#动手看一批数据入库)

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

`WriteBatchRefs`、`WriteRef` 与 `WriteBatch` 使用相同的精度、保留期、时间戳、交接队列和 WAL 帧路径；独立浮点表在相同输入下得到相同的分区文件字节和回读结果。托管表共用同一数据帧路径，回读一致，但预先准备而尚未写入的 tag 可能增加目录或 WAL 中的名称声明。`PrepareTags` 会创建尚未写入的 tag，和普通写入首次碰到新 tag 一样。托管表共用库级 WAL，首个引用某个高 ID 的批次会按 ID 顺序补声明中间已准备的 tag；一次准备大量暂时不写的 tag 会增加首个 WAL 块的名称字节。[准备与写入](internal/engine/prepared.go) · [写入入口](internal/engine/write.go) · [批准备生命周期和逐字节对照](internal/engine/prepared_test.go) · [单点句柄回归](internal/engine/writeref_test.go)

## 入库从哪里看

1. `Write` 和 `WriteBatch` 校验输入，解析 tag，将整批点复制到接入队列。成功返回表示队列已经接收这批数据。同一接入块内，相邻小批合成最多 256 点的 WAL 帧，大批独占一帧。worker 先写新序列记录，再按接入块写 WAL，成功后一次性发布内存行。查询等到自己的接入批号完成，恢复按持久化帧号推进水位。[写入入口与发布](internal/engine/write.go) · [队列与批所有权](internal/engine/ingest.go) · [断尾与重放回归](internal/engine/wal_coalesce_test.go)
2. 客户端可以立即调用 `Query` 或 `QueryLatest`。查询先等待此前接收的批次完成发布，再取得快照。需要等待序列目录和未提交 WAL 同步的调用方使用 `Sync`。`Options{Sync: Synced}` 启用后台分组同步。每组先记下已写入的最后一帧，再同步序列目录和这组 WAL。后续批次可以继续追加，下一组同步才确认它们的持久化水位。该模式的检查点先同步有更新的 `SERIES`，再同步数据区和清单。同步或刷出发生持久化错误后，后续写入会收到保存的错误。进程在接收后、写 WAL 前退出时，队列中尚未发布的点可能丢失。[同步入口](internal/engine/engine.go) · [分组同步与轮转](internal/wal/wal_sync.go) · [检查点顺序](internal/engine/commit.go) · [同步失败回归](internal/engine/durability_test.go)
3. 活动内存表默认到 32 MiB 或 120 秒封存，也可以显式调用 `Flush`。短序列缓冲按块分配，每个缓冲自带前四行。从首个 ID 起连续出现的序列共用切片索引，稀疏 ID 按实际命中数建映射。刷出先按分区和序列组织点，处理乱序与覆盖，再把值的原始 64 位表示交给 `tsdbv2/internal/columncodec`。每次提交向每个涉及的分区追加一个不可变数据区。[序列缓冲与索引](internal/memtable/index.go) · [刷出与排序](internal/engine/flush_rows.go) · [QVC 适配](internal/qvp/value_column.go)
4. 写完数据区后，单条 `MANIFEST` 记录登记新数据区和 WAL 水位。新快照发布后才回收被水位完全覆盖的旧 WAL。达到 256 KiB 的当前 WAL 段若已被完全覆盖，会在该检查点轮转。仍有未提交帧的段按正常 64 MiB 阈值轮转。[提交顺序](internal/engine/commit.go) · [WAL 回归](internal/engine/wal_rotation_test.go)

## 文件与迁移

```text
table/
  SERIES
  MANIFEST
  wal/00000000000000000001.wal
  data/p472222-000000000001.qvp
```

默认每小时一个时间分区，文件名中的两个数分别为分区号和文件代号。同一分区的后续刷出、历史补写和覆盖都追加在当前文件。下一次追加会超过 64 MiB 时滚动到新文件，单个数据区可以超过这个软目标。分区超过 `MaxParts`（默认 32 个有效数据区）时合并到新文件。旧文件在最后一个快照释放后回收。大于 4 MiB 的压缩结果在写入前暂存在 `data/.qv-extent-*.tmp`，正常提交后删除，异常退出后由恢复清理。[分区容器](internal/qvp/archive/store.go) · [暂存与流式复制](internal/qvp/archive/image.go) · [快照](internal/engine/snapshot.go)

迁移时先正常 `Close`，再复制整个表目录，在目标位置用相同的分区时长和写入精度重新 `Open`。`SERIES` 保存 tag 与序列 ID 的关系，`MANIFEST` 保存有效数据区、水位和过期截止值，剩余 WAL 参与恢复。`PartCount()` 返回有效数据区数。最终整库大小按同一批可见数据全部刷出、完成最终压缩与合并并回收旧文件后的状态统计。合计完整分区文件、SERIES、MANIFEST 及其他持久化元数据，目录内嵌的索引、帧头和校验随分区文件计一次。WAL 排除在该指标之外。总文件长度、每个可见点的字节数和文件系统分配空间分别报告。当前合并由每分区 MaxParts 触发，普通 Flush 或 Close 不保证合并到统一终态。运行时的 WAL、合并暂存及被快照持有的旧代另计容量。[恢复入口](internal/engine/recovery.go) · [统计](internal/engine/engine.go)

`Open` 在恢复前通过 `SERIES` 文件独占表目录。另一个实例重复打开同一张表会收到 `ErrTableInUse`。已有表缺少 `MANIFEST` 或 `SERIES` 时会报告缺失路径，补齐同一份备份后可重试。重开还会核对已有数据区的最早、最晚时间戳与分区号。传入的分区时长与已有数据冲突时返回 `ErrPartitionInterval`，改用建表时的配置即可重试。[表目录锁](internal/engine/table_lock.go) · [漏拷元数据回归](internal/engine/metadata_recovery_test.go) · [分区边界回归](internal/engine/partition_reopen_test.go) · [平台覆盖](SYSTEM_TESTS.md)

## 二进制布局

| 层 | 写入内容 | 查询如何使用 |
|---|---|---|
| 分区文件 `.qvp` | 一条或多条 `QVA1 头 + QVP2 正文`，连续追加。32 B 小端头依次是魔数 4 B、正文长度 8 B、数据区 ID 8 B、分区号 8 B、前 28 B 的 CRC32C 4 B。 | 恢复时按长度跳过正文，为清单中的 ID 建立文件、起点与长度的映射。[容器编码](internal/qvp/archive/store.go) · [恢复扫描](internal/qvp/archive/recovery.go) |
| QVP2 正文 v5 | 80 B 头、压缩帧、稀疏行组目录、32 B 尾。值列支持帧内十进制刻度。头部偏移 72 的小端 uint32 为零时目录原样存储，为正时记录 Zstd 解压字节数。尾部 CRC32C 覆盖实际存储的目录字节。 | 刷出直接发布写入器生成的索引。首次读帧可接管空闲的分区写句柄，遇到正在追加或同步的写句柄时独立打开文件。重开时校验头、尾、目录及其长度，再装入序列、时间和帧位置索引。[正文格式](internal/qvp/part_format.go) · [目录编码](internal/qvp/part_directory.go) · [归档句柄](internal/qvp/archive/handles.go) |
| 数据帧 | 13 B 头依次为原长、存储长度、原始内容 CRC32C（各 4 B）和编码标识（1 B）。标识 0 为原样载荷，1 为 Zstd。行组完整地放在同一帧内。 | 查询按偏移一次读取帧头与载荷，按标识还原并校验后放入缓存。[帧写入](internal/engine/part_writer.go) · [帧读取](internal/engine/part_frame.go) |
| 行组与序列 run | 组头、run 目录、共享时间向量区、值区。每个 run 是一个序列在组内的连续点，含一个完整的稠密 Float64 QVC 列。相同的时间向量只存一次。 | 从 run 目录定位目标序列的时间和值。精度 0 保留 IEEE 754 位，包括负零和 NaN 载荷。精度 1–7 按配置在写入时处理，内存、WAL 和落盘值可逐位比对。[行组解析](internal/qvp/rowgroup_reader.go) · [QVC 格式与十六进制样例](internal/columncodec/FORMAT.md) · [逐位回归](internal/engine/columncodec_test.go) |

新刷出每组至多 512 行。组内少于 16 个 run 时，封帧目标为 16 KiB，其余为 64 KiB。合并时每组至多 4,096 行，帧目标为 64 KiB。两条路径还在组的编码大小达到约 32 KiB 时提前封组，完整行组可能让实际大小越过目标。[行组与封帧选择](internal/engine/part_writer.go)

刷出和合并均使用列编码器的 `FrameTicks` 策略。它验证整组数值能否按十进制刻度逐位还原，再根据实际步长和取值范围选择布局。相邻短序列可用两字节起始刻度对齐，等间隔的单向变化可只写首次变化位置和间隔。同帧多条值列共同做 Zstd 压缩，查询命中帧后只解码目标序列的值列。[接入入口](internal/engine/part_store.go) · [值列写入](internal/columncodec/frame_ticks.go) · [值列读取](internal/columncodec/frame_ticks_decode.go)

每个数据区从 Zstd 默认档开始。如果上一帧原长至少 4 KiB、压缩后节省不足 1/16，后续提交的帧使用快速档。写入器按完成并写出的帧更新选择。每帧最终取原始载荷和压缩结果中较小的一个，平手时存原始载荷。目录始终使用默认档比较大小。[帧压缩](internal/engine/part_compression.go) · [交替输入与并行回读回归](internal/engine/part_compression_test.go)

行组中的 QVC 值列按 run 顺序连续排放。v5 在基准时间后用零字节标记新组头，run 目录只写值列长度，读者累加长度定位目标列。此前 v2～v4 的目录逐项给出值列偏移和长度。原始目录在 1 KiB 至 1 MiB 之间时尝试压缩，仅在实际节省字节时使用 Zstd。新库直接打开和合并此前的数据区，旧二进制打开含 v5 数据区的表时会报告版本错误。[两种行组目录](internal/qvp/rowgroup_values_test.go) · [旧库升级与覆盖写回归](internal/engine/part_upgrade_test.go) · [目录压缩回归](internal/engine/part_directory_test.go)

## 查询、合并与恢复

- **范围查**对快照中的分区做二分，再用序列和闭区间时间筛选行组。单序列数据区可直接二分行组的起止时间。归并时按各来源的首个时间戳选取下一段，整段复制到下一个来源开始的位置。相同时间优先取较新的写入。[范围入口](internal/engine/query.go) · [目录筛选](internal/engine/part_reader.go) · [查询归并](internal/engine/query_merge.go)
- **末值查**先取活动和已封存内存表中的最新样本。如果它处于保留期内，且时间戳达到快照的归档上界，就直接返回。否则从最近分区开始，在可能给出更新样本的数据区中查找。同一时间戳取最近写入的值。序列按提交代次缓存已确认的归档末值，或已验证的归档时间上界。[末值查询](internal/engine/latest.go) · [缓存与快照代次](internal/engine/latest_cache.go) · [边界回归](internal/engine/latest_bounds_test.go)
- 范围查和末值查共享每个 DB 的帧缓存，默认原始帧载荷上限 4 MiB、最多 4,096 项。`FrameCacheBytes` 可调，负数关闭。读写文件句柄分开，容器最多缓存 32 个读句柄和 8 个写句柄。[帧缓存](internal/engine/frame_cache.go) · [句柄复用](internal/qvp/archive/handles.go)
- **合并**按序列、时间戳和数据区新旧顺序归并有序游标。每个输入只保留当前帧和行组，输出先聚成同序列的 run 后再编码，避免把整条稠密序列载入内存。合并绕过查询帧缓存。合并达到阈值后由刷出线程执行，大分区重写时间会计入该次刷出延迟。[合并发布](internal/engine/merge.go) · [流式归并](internal/engine/merge_rows.go)
- **过期**把单调截止值写入清单。活动表、在途刷出、WAL 重放和合并都沿用这一边界，`ts == cutoff` 的点仍可见。整分区过期可直接回收文件，跨过截止线的分区在读时过滤，后续合并时清除过期行。[过期实现](internal/engine/expiry.go) · [过期重新可见回归](internal/engine/expiry_test.go)
- **恢复**先验证清单中的有效数据区，再修剪未提交尾部、回收无用文件并重放水位之后的 WAL。已确认正文索引损坏时保存该正文为 `.part.bad`，其余数据区仍可读。已提交区缺失或正文版本不支持时，打开失败，保留相关文件供恢复。读取命中损坏帧时，范围查和末值查都返回错误。[恢复](internal/engine/recovery.go) · [损坏隔离](internal/engine/archive_recovery_test.go) · [六阶段进程退出](internal/engine/crash_test.go)
- **WAL 重放**按编号读取文件，从清单水位的下一帧起校验序号。最后一段的未完成尾部可以修剪。中段损坏、活动帧序号缺失或重复、有效校验和下的未知版本或活动帧类型会使打开失败，保留日志供恢复。[重放](internal/wal/wal_recovery.go) · [缺段与恢复原件回归](internal/engine/wal_recovery_test.go)

## 验证与测量

持续写入当前在研究什么、预期改变哪个指标、实测能否支持判断，见[持续写入研究记录](WRITE_PATH_RESEARCH.md)。

安排优化工作、查开发踩坑与验收经验，见 [V2 研究与优化经验](../docs/v2/optimization-guide.md)。

系统回归的复现条件、参考模型、并发场景、全批量实测和验证边界见[时序库系统测试](SYSTEM_TESTS.md)。

统一压实后的整库字节、实采与高基数短序列的实际读帧数，以及有界抽样识别刻度和时间规律的误判见[终态归档研究](testdata/batchdiag/archive_profile/README.md)。

在相同行组和帧切点下，压实时间戳采用常见步长与例外时，各批量的持续吞吐、最终整库大小、四点窗口、首次末值和长范围实测见[六组实采对照](testdata/batchdiag/clock_steps/RESULTS.md)。

当前 V2 的四点窗口实际解码行数、千序列首次末值耗时、在线压实重编旧点数与完整帧可复用比例见[读帧与压实测量](testdata/batchdiag/frame_cost/RESULTS.md)。

压实时保留较大旧区，能少重编多少旧点、何时多留文件，以及对长范围查询和最终整库的影响，见[压实选区预测与实测](testdata/batchdiag/merge_schedule/RESULTS.md)。

```powershell
go test ./tsdbv2/... -run '^(TestWAL(Rotation|Sync).*|TestCoveredWALSmallCheckpoint|TestExpire.*|TestArchive.*|TestQVC.*|TestWorkerProfilingIsOptIn)$' -count=1
go test -p=1 ./... -count=1
go test -race -p=1 ./tsdbv2/... -count=1 -timeout=30m

$env:GOMAXPROCS = '4'
$env:QV2_AB = '1'
go test ./tsdbv2/... -run '^TestStorageMixedLoad$' -count=3 -v
```

混合负载固定点值与提交边界，先预写一批，再同时施加写入、范围查询和末值查询。输出写入点/秒和关闭后整个表目录的逻辑字节/点。`Range`、`Latest` 记录从计划到达至返回的延迟，`Arrival` 后缀记录调用前等待，`Call` 后缀记录实际调用耗时。`RangeWorst`、`LatestWorst` 将同一条最慢请求拆成前一请求积压、读者调度和 API 耗时。`QV2_TIMER_CONTROL=1` 会增加同频空定时器，记录该请求同一到达序号的对照延迟。[可复现负载](internal/engine/mixedload_test.go) · [分段口径](internal/engine/mixed_latency_test.go) · [长尾复查与批量对照](QUERY_LATENCY.md)

通过 `Open` 启动的写入 worker 由 Go 调度。需要定位每个点的 CPU 成本时，`TestWorkerBreakdown` 单独绑定操作系统线程并记录周期，`TestBlockTimes` 记录每个接入块和 WAL 追加的墙钟耗时。[线程成本测试](internal/engine/breakdown_test.go) · [接入块耗时测试](internal/engine/blocktimes_test.go)

单序列端到端基准写入同一个 `CPU` 序列，采样间隔 1 ms，共 86,400,000 点。三种入口分别逐点写、每批写 512 点和每批写 8192 点。写完立即查询全天，计时外逐行校验时间戳和两位小数的值。V2 再重开数据库，分别在默认帧缓存和关闭帧缓存时校验 2048 个随机四点窗口。全天返回切片约占 1.29 GiB。[V2 全天负载](internal/engine/e2e_bench_test.go) · [短窗口检查](internal/engine/e2e_short_range_test.go)

```powershell
$env:QV2_AB = '1'
$env:GOMAXPROCS = '4'
go test ./tsdbv2/... -run '^$' -bench '^BenchmarkE2E_(WriteAndQuery|WriteBatchAndQuery)$' -benchtime=1x -count=1 -timeout=30m -v
go test ./tsdbv2/... -run '^$' -bench '^BenchmarkV1FullDay$' -benchtime=1x -count=1 -timeout=30m -v
```

V2 使用缓冲 WAL（`SyncBuffered`）。`write-pts/s` 计到最后一次写入返回，`query-pts/s` 计到全部结果返回。Go 的 `ns/op` 还包括关闭耗时。`data-B/pt` 和 `total-B/pt` 分别取关闭后数据目录和整个表目录的逻辑字节数，再除以点数。V1 对照沿用异步刷出和 256 MiB WAL，将查询上限设为 86,400,000。它按相同的最近两位小数逐点比较，有取整差异时输出偏差点数和最大误差，并返回失败。[V1 对照](internal/engine/v1_e2e_bench_test.go) · [V1 原始负载](../tsdb/db_bench_test.go)

列编码和 Zstd 选档的同机对照覆盖逐点、定长、变长、并发批写，以及保留原始浮点的真实数据。可按批长查写入速度、查询延迟和历史关闭目录大小。[帧回退的现场对照与反例](testdata/batchdiag/frame_fallback/README.md) · [此前的 V1/V2 性能对照](PERFORMANCE.md)

## 独立文件与分区追加的历史布局对照

下表保留当时的测量口径。整库 B/点计入关闭后目录中保留的 WAL，这组结果未验收统一的最终合并状态。

Windows x64，i5-1135G7（4 核 8 线程），Go 1.26.5，`GOMAXPROCS=4`。两个后端均使用相同的 QVC、`Synced`、相同点值和查询计划，测试二进制预先编译，逐轮交替串行运行。基线是提交 `d20b640` 的独立 QVP2 文件布局。表中速度和 p99 取三轮中位数，空间包括数据文件、序列目录、清单和剩余 WAL。每轮先预写第一个批次，写速计入后续显式刷出的耗时。[负载源码](internal/engine/mixedload_test.go) · [逐轮读数与文件字节](testdata/storage_measurements.jsonl)

| 负载 | 布局 | 写入（万点/秒） | 范围 p99（ms） | 末值 p99（ms） | 整库 B/点 | 数据文件数 |
|---|---|---:|---:|---:|---:|---:|
| 1,000 序列，409.6 万点，目标 45 万点/秒，960 查/秒 | 独立文件 | 44.92 | 8.92 | 145.65 | 0.510 | 32 |
| 同上，128 次提交、3 次合并 | 分区追加 | 44.95 | 1.85 | 1.82 | 0.070 | 1 |
| 10 万序列，160 万点，目标 100 万点/秒，1,600 查/秒 | 独立文件 | 90.10 | 55.70 | 64.01 | 3.847 | 4 |
| 同上，4 次提交 | 分区追加 | 93.60 | 16.50 | 16.50 | 3.460 | 1 |

分区追加在持续写入负载中，每类查询三轮共 13,002 次。范围与末值分别有 133 和 135 次超过 5 ms，最大值分别为 60.43 和 53.86 ms。10 万序列下，每类 2,880 次查询分别有 289 和 283 次超过 5 ms，最大值为 55.83 和 58.08 ms。此次压力测试的写入量未到目标百万点/秒。[逐轮样本量、最大值与超时计数](testdata/storage_measurements.jsonl)

单看持久化数据文件，1,000 序列持续写入从 270,729 B 降为 253,024 B，WAL 从 1,783,179 B 降至 20 B。精度 0 的 262,144 个随机浮点样本则从 7.91 增至 8.03 数据 B/点，整库从 21.70 降至 8.89 B/点。短组对随机值有额外开销，检查点后的 WAL 回收对整库占用有独立影响。[各负载分项字节](testdata/storage_measurements.jsonl)

## 动手看一批数据入库

下面的程序用一个新目录写两个点，在刷出前读取它们，再提交部件、关闭、重开并查询末值。将代码保存为系统临时目录中的 `qv-readback.go`。

```go
package main

import (
	"fmt"
	"log"
	"os"

	"github.com/mababaNiubi/qv-lite/tsdbv2"
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("请传入一个新数据目录")
	}
	dir := os.Args[1]
	opts := tsdbv2.Options{FlushInterval: -1} // 关闭按表龄封存，便于观察手动刷出
	db, err := tsdbv2.Open(dir, opts)
	must(err)
	const tag = "sensor.temp"
	const t0 int64 = 1_700_000_000_000_000_000
	must(db.WriteBatch([]tsdbv2.Point{
		{Tag: tag, Timestamp: t0, Value: 20.5},
		{Tag: tag, Timestamp: t0 + 1, Value: 21.5},
	}))
	rows, err := db.Query(tag, t0, t0+1)
	must(err)
	fmt.Printf("刷出前 %d 行，%d 个数据区\n", len(rows), db.PartCount())
	must(db.Flush())
	fmt.Printf("刷出后 %d 个数据区\n", db.PartCount())
	must(db.Close())

	db, err = tsdbv2.Open(dir, opts)
	must(err)
	last, ok, err := db.QueryLatest(tag)
	must(err)
	if !ok {
		log.Fatal("重开后找不到末值")
	}
	fmt.Printf("重开后末值 %d %.1f\n", last.Tms, last.V)
	must(db.Close())
}
```

从仓库根目录在 PowerShell 运行。最后两行显示数据目录和实际写出的文件名。

```powershell
$demo = Join-Path ([IO.Path]::GetTempPath()) 'qv-readback.go'
$dir = Join-Path ([IO.Path]::GetTempPath()) ('qv-v2-' + [guid]::NewGuid().ToString('N'))
go run $demo $dir
$dir
Get-ChildItem -LiteralPath $dir -Recurse -File -Name
```

在新目录中，刷出前可查到 2 行、数据区数为 0。刷出后可见分区文件 `data/p472222-000000000001.qvp`。重开后的末值是时间戳 `1700000000000000001`、值 `21.5`。正常关闭后重开的示例验证已落盘的数据，提交中断与 WAL 恢复另有子进程退出测试。[提交中断回归](internal/engine/crash_test.go)
