# 01 架构与代码地图

这篇回答三个问题：**代码现在怎么拆包的、运行时谁拿着谁、想改某个功能应该打开哪几个文件。**

## 1. 包结构（就 1 个门面 + 7 个内部包）

对外只暴露 [tsdbv2.go](../../tsdbv2/tsdbv2.go)，它几乎不含逻辑，只是把 `internal/engine` 的类型、常量、错误变量和两个入口函数（`Open`、`OpenStore`）转发出去。

```text
tsdbv2/
├── tsdbv2.go                    公开 API 门面（只做转发）
└── internal/
    ├── engine/                  核心总管：库表管理、写入队列、刷盘、合并、查询、恢复、快照
    ├── wal/                     日志层：独立日志 Log 和共享日志 Shared（校验、同步、轮转、回收）
    ├── memtable/                内存表：16B 行、序列槽、分页索引、发布前缀、写预算结算
    ├── qvp/                     数据区正文格式：QVP2 头尾、帧、行组、稀疏目录、复合列 QCX1
    │   └── archive/             物理文件层：QVA1 分区文件追加、临时溢盘、句柄池、文件回收
    ├── columncodec/             V2 私有的 QVC 值列编解码（不与根目录旧包共用）
    └── disk/                    公共基础工具：CRC32C 校验、SyncDir、时间块编解码
```

依赖方向很干净：**上层调下层，下层不知道上层**。
- `engine` 编排一切。
- `wal` 和 `memtable` 不懂业务表类型，只管日志帧和行字节。
- `qvp` 负责把行组和索引编进 `QVP2`，值列交给 `columncodec`，物理文件交给 `qvp/archive`。
- `disk` 放大家共用的 CRC32C、目录同步和 `TimeBlock`。

## 2. 运行时对象关系（谁拥有谁）

```mermaid
flowchart TD
    Store["Store (多库根目录)"] --> RegistryC["namedRegistry (CATALOG + 锁)"]
    Store --> Database["Database (命名库)"]

    Database --> RegistryT["namedRegistry (TABLES + 锁)"]
    Database --> Journal["dbJournal (库级异步写线程 + 压力刷出 + 周期同步)"]
    Journal --> SharedWAL["wal.Shared (共享日志 + HEAD + 回收)"]
    Database --> DB["DB (单表引擎)"]

    Standalone["tsdbv2.Open()"] --> DB
    DB --> SharedState["sharedTable (仅托管表非空: 表ID/类型/schema)"]
    DB --> Cat["catalog (tag <-> sid, SERIES + 锁)"]
    DB --> PrivWAL["wal.Log (仅独立表非空)"]
    DB --> Man["manifest (MANIFEST 提交账本)"]
    DB --> Ingest["ingest (接入队列 + ingestLoop)"]
    DB --> Write["tableWrite (active 内存表 + WAL 编码缓冲)"]
    DB --> Flush["tableFlush (sealed 队列 + flushLoop)"]
    DB --> View["tableView (atomic snapshot 指针)"]
    DB --> Parts["partStore (帧缓存 + zstd 池 + archive.Store)"]

    View --> Snap["snapshot"]
    Snap --> Active["active tableBuffer"]
    Snap --> Sealed["sealed []tableBuffer"]
    Snap --> LiveParts["parts []part"]
    Parts --> Archive["archive.Store (QVA1 文件与句柄池)"]
```

读懂这张图，后面看任何源码就不会迷路：
- **独立表**没有 `Store`、`Database`、`dbJournal`、`sharedTable`，它自己独享 `wal.Log`。
- **托管表**没有自己的 `wal.Log`，它的 `DB.shared` 指向 `sharedTable`，写日志走 `shared.owner.journal`。
- 所有表无论独立还是托管，**都共用同一个 `DB` 结构体**（[engine.go](../../tsdbv2/internal/engine/engine.go)）。

## 3. 磁盘目录长什么样

### 多库多表（`OpenStore`）

```text
root/
├── CATALOG                          实例级库名→库ID登记表（兼实例独占锁）
└── db-1/                            库 ID=1 的目录
    ├── TABLES                       库级表名→表定义登记表（含表类型/精度/分区时长/结构字段，兼库锁）
    ├── wal/
    │   ├── HEAD                     双槽 16B 交替文件，记录共享日志回收起点
    │   └── 00000000000000000001.wal 共享日志段（以首条 LSN 命名）
    └── t-1/                         表 ID=1 的目录
        ├── SERIES                   16B 托管头(QVS1) + tag→sid 记录（兼表级关联标识）
        ├── MANIFEST                 提交账本（生效数据区、检查点水位、过期线、SERIES 前缀长度）
        └── data/
            ├── p472222-000000000001.qvp  分区 472222 第 1 代归档文件（QVA1 壳 + QVP2 正文）
            └── .qv-extent-*.tmp          >4 MiB 数据区写入时的临时文件（正常提交后删掉）
```

### 独立浮点表（`Open`）

```text
table/
├── SERIES                           tag→sid 记录（无 QVS1 头，兼独立表进程独占锁）
├── MANIFEST                         提交账本
├── wal/
│   └── 00000000000000000001.wal     私有日志段（以首帧 seq 命名）
└── data/
    └── p472222-000000000001.qvp     分区归档文件
```

> 分区号怎么算：`partitionOf(ts, interval)` 就是时间戳除以分区时长（默认 1 小时），向下取整（[flush_rows.go](../../tsdbv2/internal/engine/flush_rows.go)）。

## 4. 按文件查职责（代码地图）

### 公开入口与配置

| 文件 | 干什么 |
|---|---|
| [tsdbv2.go](../../tsdbv2/tsdbv2.go) | 导出类型、常量、错误、`Open`、`OpenStore` |
| [options.go](../../tsdbv2/internal/engine/options.go) | `Options` 全部参数及默认值（分区 1h、内存表 32MiB、封表 120s、`MaxParts=32`、`IngestBlock=2048`、帧缓存 4MiB） |

### 多库多表与元数据

| 文件 | 干什么 |
|---|---|
| [store.go](../../tsdbv2/internal/engine/store.go) | `OpenStore`、`CreateDatabase`、`Database`、`Close`；按库粒度用 `databaseSlot` 并发打开 |
| [database.go](../../tsdbv2/internal/engine/database.go) | `openDatabase`（扫描一次共享 WAL 恢复热表）、`CreateFloatTable`、`CreateTable`、`FloatTable`、`Table` |
| [catalog_registry.go](../../tsdbv2/internal/engine/catalog_registry.go) | 读写 `CATALOG`（魔数 `QVDB0001`）和 `TABLES`（魔数 `QVTB0001` + 库 ID + 16B 随机身份） |
| [schema.go](../../tsdbv2/internal/engine/schema.go) | `CreateStructureTable`、`AddFields`、`DescribeTable`、历史版本 `atRevision` |
| [catalog.go](../../tsdbv2/internal/engine/catalog.go) | 表内 `tag <-> sid` 映射（256 分片 map + 无锁直映缓存 `seriesCache`）、追加 `SERIES` 文件 |
| [manifest.go](../../tsdbv2/internal/engine/manifest.go) | `MANIFEST` 编码解码、截尾、满 1024 条重开时压成一条（`compact`） |
| [table_metadata.go](../../tsdbv2/internal/engine/table_metadata.go) | 防止已有表漏拷 `MANIFEST`/`SERIES` 后被当空表静默重建 |
| [table_lock.go](../../tsdbv2/internal/engine/table_lock.go) | 跨进程锁入口；具体实现在 [Windows](../../tsdbv2/internal/engine/table_lock_windows.go)（字节范围锁 `LockFile`）和 [Unix](../../tsdbv2/internal/engine/table_lock_unix.go)（`Flock`） |

### 写入与背压

| 文件 | 干什么 |
|---|---|
| [write.go](../../tsdbv2/internal/engine/write.go) | 浮点 `Write`/`WriteBatch`、写线程核心 `ingestBlock`、`appendBatch`、`appendWALAndPublish` |
| [prepared.go](../../tsdbv2/internal/engine/prepared.go) | 浮点预解析句柄 `PrepareTag`/`PrepareTags`/`WriteRef`/`WriteBatchRefs`（跳过每点哈希查表） |
| [ingest.go](../../tsdbv2/internal/engine/ingest.go) | 调用方→写线程的接入队列 `ingest`、`coalescedFrameRows=256` 拼帧、`ingestLoop`、`waitIngest`、`stopIngest` |
| [typed_table.go](../../tsdbv2/internal/engine/typed_table.go) | 6 种逻辑表类型（Float/Int/Bool/String/Unknown/Structure）的转换入口与 `ValueTable` 句柄 |
| [typed_integer.go](../../tsdbv2/internal/engine/typed_integer.go) | 整数表接收数字字符串时的精确解析（避免 >2^53 浮点精度丢失） |
| [scalar_ingest.go](../../tsdbv2/internal/engine/scalar_ingest.go) | 托管表 Int/Bool 写入校验与 WAL 帧编解码 |
| [text_ingest.go](../../tsdbv2/internal/engine/text_ingest.go) | String/Unknown/Structure 写入入队、WAL 载荷编解码和回放 |
| [compound_value.go](../../tsdbv2/internal/engine/compound_value.go) | Dynamic/Structure 打包成二进制 Cell（字段按编号排序，检查大小与未声明字段） |
| [compound_read.go](../../tsdbv2/internal/engine/compound_read.go) | 按指定模式版本解析/校验打包的 Cell |
| [frame.go](../../tsdbv2/internal/engine/frame.go) | 浮点列式 WAL 帧编码解码（`walFrameColumns=2`）与精度舍入 `roundValue` |
| [wal_payload.go](../../tsdbv2/internal/engine/wal_payload.go) | 独立表 WAL 帧分发（支持 `type=2` 新格式和 `type=1` 旧格式回放） |
| [shared_table.go](../../tsdbv2/internal/engine/shared_table.go) | 托管表专属：`QVS1` 头、写块尾部追加新序列名、按 LSN 回放共享记录 |
| [db_journal.go](../../tsdbv2/internal/engine/db_journal.go) | 库级共享 WAL 协调器：合批写线程（最多 64 请求/1 MiB）、软硬预算、压力刷出、周期同步 |
| [write_budget.go](../../tsdbv2/internal/engine/write_budget.go) | 独立浮点表 `WriteBufferBytes` 预算预留、结算、回收和压力封表 |
| [write_budget_recovery.go](../../tsdbv2/internal/engine/write_budget_recovery.go) | 独立表有预算时的两阶段回放（先验证再逐帧恢复，不够额度先提交前缀） |

### 刷盘、合并、过期、查询、恢复

| 文件 | 干什么 |
|---|---|
| [engine.go](../../tsdbv2/internal/engine/engine.go) | `DB` 结构、`Open`、启动后台协程 `startWorkers`、`Sync`、`syncLoop`、致命错误记录 `failed` |
| [flush.go](../../tsdbv2/internal/engine/flush.go) | 封表 `sealLocked`、队列上限 `maxSealedMemtables=2`、`Flush`、`flushLoop`、`ageLoop` |
| [flush_rows.go](../../tsdbv2/internal/engine/flush_rows.go) | 把内存表行按分区拆分；最多 8 个有序 run 走多路归并去重，否则稳定排序 |
| [commit.go](../../tsdbv2/internal/engine/commit.go) | 6 步提交协议 `commitMemtable`、统一提交账本+换快照 `publishCheckpointLocked` |
| [merge.go](../../tsdbv2/internal/engine/merge.go) | 超过 `MaxParts` 时触发单分区合并，重写为一个新 `part` |
| [merge_rows.go](../../tsdbv2/internal/engine/merge_rows.go) / [merge_cursor.go](../../tsdbv2/internal/engine/merge_cursor.go) | 流式堆归并多个 `part`（按 `sid, ts, id 新旧`），每次只解当前行组 |
| [expiry.go](../../tsdbv2/internal/engine/expiry.go) | `Expire(t)` 推进单调截止线、整分区淘汰 |
| [close.go](../../tsdbv2/internal/engine/close.go) | `Close` 排干写入和刷盘并关闭句柄；`abandon` 模拟崩溃直接停 |
| [snapshot.go](../../tsdbv2/internal/engine/snapshot.go) | `snapshot` 引用计数、`swap`、`acquire`、`release` |
| [query.go](../../tsdbv2/internal/engine/query.go) | 泛型范围查询 `rangeProjection`（Float/Word/Text 共用一套索引和去重逻辑） |
| [query_merge.go](../../tsdbv2/internal/engine/query_merge.go) | 查询多源最小堆归并（按段批量拷贝，同时间取较新源） |
| [latest.go](../../tsdbv2/internal/engine/latest.go) / [latest_cache.go](../../tsdbv2/internal/engine/latest_cache.go) | `QueryLatest`（先查内存表，不够新再逆序扫分区）与按提交代次的无锁 seq-lock 末值缓存 |
| [frame_cache.go](../../tsdbv2/internal/engine/frame_cache.go) | LRU 帧缓存（默认 4 MiB、最多 4096 项，只缓存未压缩但已 CRC 校验的原帧） |
| [recovery.go](../../tsdbv2/internal/engine/recovery.go) | 表级恢复：读清单→打开 `SERIES`→扫描归档→校验/隔离坏区→删孤儿→回放 WAL |
| [part_store.go](../../tsdbv2/internal/engine/part_store.go) / [part.go](../../tsdbv2/internal/engine/part.go) / [part_reader.go](../../tsdbv2/internal/engine/part_reader.go) / [part_writer.go](../../tsdbv2/internal/engine/part_writer.go) / [part_text_writer.go](../../tsdbv2/internal/engine/part_text_writer.go) / [part_compression.go](../../tsdbv2/internal/engine/part_compression.go) / [part_frame.go](../../tsdbv2/internal/engine/part_frame.go) | `DB` 视角的数据区读写、变长缓冲、自适应 zstd 档位、可选并行压缩池 |

### 底层存储包

| 包 | 关键文件 | 干什么 |
|---|---|---|
| `internal/wal` | [wal.go](../../tsdbv2/internal/wal/wal.go) / [wal_recovery.go](../../tsdbv2/internal/wal/wal_recovery.go) / [wal_sync.go](../../tsdbv2/internal/wal/wal_sync.go) | 独立表 `QVW2` 日志段追加、轮转、恢复扫描、分组同步、回收 |
| `internal/wal` | [shared_wal.go](../../tsdbv2/internal/wal/shared_wal.go) / [shared_wal_recovery.go](../../tsdbv2/internal/wal/shared_wal_recovery.go) | 多表共享 WAL：29B 帧头、按段跟踪各表 LSN、双槽 `HEAD`、找阻塞最老段的表 |
| `internal/memtable` | [table.go](../../tsdbv2/internal/memtable/table.go) / [index.go](../../tsdbv2/internal/memtable/index.go) / [budget.go](../../tsdbv2/internal/memtable/budget.go) | 16B `Row`、内联 4 行槽位、首段切片+稀疏分页索引、引用计数与额度结算 |
| `internal/qvp` | [part_format.go](../../tsdbv2/internal/qvp/part_format.go) / [part_directory.go](../../tsdbv2/internal/qvp/part_directory.go) / [frame.go](../../tsdbv2/internal/qvp/frame.go) / [rowgroup.go](../../tsdbv2/internal/qvp/rowgroup.go) / [rowgroup_reader.go](../../tsdbv2/internal/qvp/rowgroup_reader.go) / [merge_reader.go](../../tsdbv2/internal/qvp/merge_reader.go) / [value_column.go](../../tsdbv2/internal/qvp/value_column.go) | `QVP2` 正文格式、目录校验与编解码、帧头校验、行组共享时间向量、合并复用解包缓冲 |
| `internal/qvp` | [value_layout.go](../../tsdbv2/internal/qvp/value_layout.go) / [compound_cell.go](../../tsdbv2/internal/qvp/compound_cell.go) / [compound_column.go](../../tsdbv2/internal/qvp/compound_column.go) / [compound_column_fields.go](../../tsdbv2/internal/qvp/compound_column_fields.go) | 动态值和固定结构的 `Cell` 打包与 `QCX1` 列式压缩（含超宽回退） |
| `internal/qvp/archive` | [store.go](../../tsdbv2/internal/qvp/archive/store.go) / [image.go](../../tsdbv2/internal/qvp/archive/image.go) / [recovery.go](../../tsdbv2/internal/qvp/archive/recovery.go) / [handles.go](../../tsdbv2/internal/qvp/archive/handles.go) | `QVA1` 追加、>4 MiB 溢盘 `.tmp`、恢复扫描与修剪、32 读 / 8 写句柄槽复用 |
| `internal/columncodec` | [codec.go](../../tsdbv2/internal/columncodec/codec.go) / [frame_ticks.go](../../tsdbv2/internal/columncodec/frame_ticks.go) / [numbers.go](../../tsdbv2/internal/columncodec/numbers.go) / [states.go](../../tsdbv2/internal/columncodec/states.go) / [float.go](../../tsdbv2/internal/columncodec/float.go) | QVC 值列编解码，详见 [FORMAT.md](../../tsdbv2/internal/columncodec/FORMAT.md) |
| `internal/disk` | [checksum.go](../../tsdbv2/internal/disk/checksum.go) / [directory.go](../../tsdbv2/internal/disk/directory.go) / [time_block.go](../../tsdbv2/internal/disk/time_block.go) | CRC32C、目录 `SyncDir`（Windows 空操作，靠文件句柄 `FlushFileBuffers`）、时间块编解码 |
