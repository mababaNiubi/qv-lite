# 12 代码地图

[上一章：元数据文件格式](11-metadata-files.md) · [返回索引](README.md) · 下一章：[流程图与时序图](13-diagrams.md)

本章按子系统列出 `tsdbv2` 的文件职责、关键符号和对应测试，最后给出“想改某个行为应该先读哪里”的索引。文件很多是测试/基准，生产代码按下面的分组阅读即可。

## 1. 分层与文件

### 1.1 入口、目录与库

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `store.go` | 根目录、`CATALOG`、库惰性打开、关闭 | `Store`、`OpenStore`、`CreateDatabase`、`Database` |
| `database.go` | 库级恢复、表加载、建表、共享 WAL 接线 | `Database`、`openDatabase`、`load`、`createTable`、`flushTableByID` |
| `catalog_registry.go` | `CATALOG`/`TABLES` 追加日志、名称校验、目录锁 | `namedRegistry`、`catalogDefinition`、`allocate`、`publish`、`extend` |
| `db_journal.go` | 库写线程、组提交、WAL 准入、压力刷出、周期同步 | `dbJournal`、`writeLoop`、`admit`、`checkpoint`、`flushUnderPressure` |
| `table_metadata.go` | 不完整表检测 | `checkNewTable` |
| `close.go` | 表排干与文件关闭、崩溃注入 | `DB.Close`、`stopIngest`、`closeFiles`、`abandon` |

### 1.2 表引擎与配置

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `engine.go` | `DB` 结构、打开、worker 启动、`Sync`、统计 | `DB`、`openTableEngine`、`startWorkers`、`Sync` |
| `options.go` | 选项与默认值 | `Options`、`setTableDefaults`、`SyncLevel` |
| `snapshot.go` | 不可变快照与引用计数 | `snapshot`、`swap`、`installSnapshot`、`acquire`、`release` |
| `recovery.go` | 表级恢复、数据区打开/隔离、WAL 回放 | `recover`、`restoreParts`、`replayWAL`、`quarantine` |
| `expiry.go` | 按分区过期 | `Expire` |

### 1.3 写入与摄取

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `write.go` | 浮点写入入口、摄取块处理、WAL 追加/发布 | `WriteBatch`、`ingestBlock`、`appendBatch`、`drain` |
| `ingest.go` | 有界队列、块冻结、worker 循环、可见性屏障 | `ingest`、`ingestBlock`、`reserveBatch`、`acceptBatch`、`ingestLoop`、`waitIngest` |
| `typed_table.go` | 类型表接口、Variant 转换、查询包装 | `TableKind`、`ValueTable`、`valueTableView`、`valueWord` |
| `scalar_ingest.go` | Int/Bool 批量转换与 WAL 帧 | `writeValueBatch`、`appendScalarBatch`、`decodeScalarFrame` |
| `text_ingest.go` | String/Unknown/Structure 批量转换与 WAL 帧 | `enqueueText`、`appendTextBatch`、`replayPayloadFrame` |
| `schema.go` | 结构表字段定义、在线加字段、历史修订 | `Field`、`tableSchema`、`AddFields`、`atRevision`、`extendFields` |
| `compound_cell.go` | 规范行 cell 的解析/追加 | `cell`、`parseCell`、`appendCell`、`walkFields` |

### 1.4 WAL

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `shared_wal.go` | 共享记录格式、LSN、段摘要、检查点回收 | `sharedWAL`、`sharedRecord`、`append`、`syncThrough`、`checkpoint`、`pressure` |
| `shared_wal_recovery.go` | HEAD、段扫描、共享 WAL 恢复 | `readSharedHead`、`persistHead`、`openSharedWAL`、`scanSegment` |
| `shared_table.go` | 托管表的记录组装、声明、回放 | `sharedTable`、`finishShared`、`appendShared`、`applySharedRecordWithSchema`、`restoreSharedNames` |
| `wal.go` | 独立表 WAL 段/帧、轮转、截断 | `wal`、`walSegment`、`append`、`truncateBefore` |
| `wal_recovery.go` | 独立 WAL 扫描/回放 | `openWAL`、`replaySegment`、`decodeFramePayload` |
| `wal_sync.go` | 独立 WAL 同步（SERIES 后同步段） | `syncAfter`、`syncSegments` |
| `wal_sync_windows.go` | Windows 独立句柄同步 | `syncActiveWAL` |

### 1.5 内存表与 WAL 帧

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `memtable.go` | `row`、`seriesBuf`、`memtable`、发布协议 | `row`、`seriesBuf`、`memtable`、`publishAll`、`buffer`、`detach` |
| `memtable_series.go` | 稠密/稀疏序列索引、槽位分配 | `memSeries`、`seriesSlot`、`add`、`sorted`、`alloc` |
| `flush.go` | 封表、封表队列、刷出循环、按时间封表 | `sealLocked`、`Flush`、`flushLoop`、`ageLoop` |
| `flush_rows.go` | 刷出时的排序/去重/分区切分 | `encodeMemtable`、`rowsForFlush`、`orderedRows`、`mergeRuns`、`partitionOf` |
| `frame.go` | 浮点 WAL 列式帧编码/解码 | `frameBuilder`、`roundValue`、`addCoordinates`、`finish`、`decodeFrameColumns` |
| `frame_cache.go` | 查询帧 LRU | `frameCache`、`get`、`add` |
| `flushtiming.go` | 刷出耗时观测 | `flushTiming` |

### 1.6 序列目录与清单

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `catalog.go` | SERIES 记录、tag 哈希、sid 分配、缓存 | `catalog`、`series`、`openCatalog`、`resolve`、`create`、`flushPending` |
| `manifest.go` | MANIFEST 记录、live 集、压缩、持久化 | `manRecord`、`manifest`、`readManifestFile`、`append`、`compact` |

### 1.7 数据区与归档

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `part.go` | 数据区对象、索引加载、释放 | `part`、`open`、`loadIndex`、`indexFrames`、`release` |
| `part_store.go` | 数据区 ID、压缩资源、帧缓存 | `partStore`、`newWriter`、`openPartStore` |
| `part_image.go` | 数据区暂存（内存/临时文件） | `partImage`、`Write`、`patch`、`appendTo` |
| `part_writer.go` | 行组/帧/目录写出 | `partWriter`、`addMemRows`、`closeGroup`、`emitFrame`、`finish`、`seal` |
| `part_format.go` | QVP2 头/尾布局与校验 | `partLayout`、`header`、`footer`、`readPartLayout` |
| `part_directory.go` | 目录编码/解码、帧序校验、目录压缩 | `partDir`、`encodeDirectory`、`decodeDirectory`、`storeDirectory` |
| `part_frame.go` | 帧读取、解压、CRC、缓存 | `part.frame`、`readBuf`、`borrowReadBuf` |
| `part_compression.go` | Zstd 编码器池、并行压缩 | `compressPool`、`frameCodec`、`compress` |
| `part_reader.go` | 行组命中、run 解码、范围/末值读 | `hits`、`partReader`、`visitColumns`、`read`、`latestWord` |
| `part_text_writer.go` | 变长值列的暂存/分帧 | `textRunBuffer`、`addText`、`flushText` |
| `rowgroup.go` | 行组构造、时间向量复用 | `groupBuilder`、`addVector`、`finishRun`、`appendTo` |
| `rowgroup_reader.go` | 行组解析、run 遍历 | `rowGroupReader`、`openRowGroup`、`next`、`decodeGroupColumns` |
| `value_column.go` | 值列编码器包装、类型校验 | `valueColumnEncoder`、`decodeDenseColumn` |
| `value_layout.go` | 复合类型标记、载荷上限 | `compoundDynamic`、`compoundStructure`、`variablePayload`、`payloadLimit` |
| `compound_column.go` | QCX1 列式/混合/packed 编码解码 | `appendCompound`、`compoundBuilder`、`decodeCompound`、`compoundReader` |
| `compound_column_fields.go` | 结构字段列、位置编码、深度限制 | `fields`、`singleObject`、`appendRowPositions`、`positions` |
| `compound_read.go` | 规范行还原为 Variant | `readTableCell`、`unpackTableValue` |
| `compound_value.go` | 输入值的规范行编码 | `compoundEncoder`、`pack` |

### 1.8 归档与查询

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `archive.go` | QVA1 信封、文件选择、追加、退役 | `archiveStore`、`archiveFile`、`append`、`retire`、`remove` |
| `archive_handles.go` | 读写句柄池 | `archiveHandles` |
| `archive_recovery.go` | 归档扫描、对账、坏区保留、目录同步 | `discover`、`scan`、`reconcile`、`preserveDamaged`、`syncDir` |
| `query.go` | 范围查询、内存窗口、源选择 | `Query`、`rangeProjection`、`readSnapshot`、`appendRows`、`runWindow` |
| `query_merge.go` | 多源归并 | `mergeSamples`、`compareSource`、`replaceEarliest` |
| `latest.go` | 末值查询、归档末值 | `QueryLatest`、`latestFor`、`committedAfter`、`latestCommitted` |
| `latest_cache.go` | 每序列末值缓存（顺序锁） | `committedCache`、`store`、`load` |
| `merge.go` | 合并触发/范围/清单 | `mergeIfNeededLocked`、`mergeParts` |
| `merge_rows.go` | 多路归并、去重、输出 | `mergeRows`、`cursorHeap`、`mergeOutput` |
| `merge_cursor.go` | 数据区顺序游标 | `partCursor`、`load`、`rows`、`advance` |

### 1.9 通用

| 文件 | 职责 | 关键符号 |
|---|---|---|
| `codec.go` | CRC32C、时间块、旧浮点块、`maxRows` | `crc32c`、`appendTimeBlock`、`decodeTimeBlock`、`appendFloatBlock` |
| `clock_windows.go`/`clock_other.go` | 单调时钟 | `monotonicNanos` |
| `thread_windows.go`/`thread_other.go` | 线程周期计数（成本测试） | `threadCycles` |
| `table_lock*.go` | 目录独占锁 | `acquireTable`、`lockSeriesFile` |
| `ingest_profile.go` | worker CPU 成本探针 | `ingestProfile` |

## 2. 内部包

| 包 | 职责 | 入口 |
|---|---|---|
| `internal/columncodec` | QVC 块编码：Float/Int/Bool/String，tile 选型，`FrameTicks` | `Encoder.Append`、`Decode`、`DecodeRows`、`Options` |
| `internal/valuecompress` | 独立“二阶段”载荷（QVC + plain/zstd）记录 | `Encode`/`Decode`；当前 `tsdbv2` 未使用，QVP 自带帧压缩 |

`internal/columncodec/FORMAT.md` 是 QVC 的字节级规范；`README.md` 是选型说明。修改 QVC 时先读这两份，再改 `tsdbv2` 的 `value_column.go`/`part_*` 接入。

## 3. 测试地图

| 行为 | 测试 |
|---|---|
| 每个提交步骤崩溃 | `crash_test.go:TestCrashAtEveryCommitStep`、`TestCrashChildProcess`、`TestRecoveryToleratesTornFiles`、`TestCorruptionIsDetected` |
| 共享 WAL 交错检查点/回收 | `shared_wal_test.go:TestSharedWALInterleavedCheckpoints`、`TestSharedWALTornTailAndCorruption`、`TestSharedWALMissingSegmentAndUnknownTable` |
| 清单不能超过已持久 WAL | `shared_checkpoint_test.go:TestManagedManifestCannotPassDurableWAL` |
| 多表并发 worker | `database_concurrent_test.go:TestSharedWALConcurrentTableWorkers` |
| 结构表演进与回放 | `schema_test.go:TestStoreStructureEvolutionAndDynamicRecovery`、`TestStoreConcurrentFieldAdditions` |
| 多库恢复/目录所有权 | `store_test.go:TestStoreRecoveryInterleavedDatabases`、`TestStoreCatalogOwnershipAndIncompleteCopy` |
| 合并/过期 | `merge_test.go:TestMergeKeepsPartsBounded`、`TestMergeLateAndDuplicateRows`、`TestExpireDropsPartitions` |
| 变长列帧边界 | `part_text_test.go:TestTextArchiveFrameBoundsAndMerge` |
| 精度/WAL/归档一致 | `managed_precision_test.go:TestManagedPrecisionWALAndArchive` |
| 内存表短序列/run | `short_series_test.go`、`runs_test.go`、`memtable_short_series_test.go` |
| 帧/目录格式 | `frame_test.go`、`frame_time_test.go`、`part_directory_test.go`、`part_storage_test.go` |
| 查询窗口/归并 | `query_test.go`、`querywindow_test.go`、`query_merge_test.go`、`latest_bounds_test.go` |

## 4. 想改什么，先读哪里

| 目标 | 先读 | 再改 | 必须回归 |
|---|---|---|---|
| 调整写入批/队列行为 | `ingest.go`、`write.go` | `IngestBlock`、`coalescedFrameRows`、`reserveBatch/acceptBatch` | 并发写、崩溃、查询可见性 |
| 改 WAL 记录格式 | `shared_wal.go`、`shared_table.go`、`shared_wal_recovery.go` | `sharedRecord`、`append`、`scanSegment` | `shared_wal_test.go`、`crash_test.go` |
| 改 WAL 回收/预算 | `shared_wal.go`、`db_journal.go` | `checkpoint`、`blocker`、`databaseWALLimits` | 交错检查点、冷表阻塞、HEAD |
| 改内存表发布 | `memtable.go`、`ingest.go` | `publishAll`、`seriesBuf`、`waitIngest` | 查询屏障、并发读、race |
| 改浮点 WAL 编码 | `frame.go` | `frameBuilder`、`decodeFrameColumns` | `frame_test.go`、回放 |
| 改 QVP 头/目录/帧 | `part_format.go`、`part_directory.go`、`part_writer.go` | `partLayout`、`encodeDirectory`、`closeGroup` | 旧版本兼容、`part_*_test.go` |
| 改值编码/新增 QVC 方式 | `internal/columncodec` | 新方式号 + 编解码 | `FORMAT.md`、`columncodec_test.go`、精度回归 |
| 改复合列布局 | `compound_column.go`、`compound_column_fields.go` | `appendCompound`、`fields`、`positions` | `compound_column_test.go`、`schema_test.go` |
| 改查询/末值 | `query.go`、`latest.go`、`query_merge.go` | 源优先级、窗口、缓存 | 重复时间戳、过期边界、并发 |
| 改合并/过期 | `merge.go`、`merge_rows.go`、`expiry.go` | 触发阈值、游标、清单记录 | `merge_test.go`、崩溃恢复 |
| 改恢复策略 | `recovery.go`、`archive_recovery.go`、`manifest.go`、`catalog.go` | 校验/截断/隔离 | `crash_test.go`、`store_test.go` |

## 5. 阅读建议

1. **先读结构体，再读函数。** `DB`、`sharedTable`、`memtable`、`seriesBuf`、`part`、`snapshot`、`manRecord` 这七个结构体的字段注释基本覆盖了系统的状态。
2. **沿一条写路径读。** `WriteBatch → enqueue → ingestBlock → appendShared → journal.append → publishAll`，每一跳只看本层做什么、把什么交给下一层。
3. **沿一条读路径读。** `Query → readSnapshot → hits → frame → decodeGroupColumns → mergeSamples`，注意每一步的剪枝条件。
4. **对照崩溃测试读提交顺序。** `commit.go` 的六个 `CommitStep` 与 `crash_test.go` 的表驱动用例一一对应；理解每个步骤后的磁盘状态，比记函数名更重要。
5. **格式问题先查偏移表。** 第 03/05/06 章的偏移表按当前写端整理；遇到历史文件，先看 `readPartLayout`/`openWAL` 的版本分支。

## 6. 术语速查

| 术语 | 含义 |
|---|---|
| LSN | 库级日志序号，一条共享记录一个 |
| watermark | 清单中“已落盘到该 LSN”的水位 |
| checkpoint | 某张表的 LSN 水位，用于回收共享 WAL |
| sid | 表内序列 ID，从 0 连续 |
| pid | 时间分区号，`partitionOf(ts, interval)` |
| part / extent | 一次刷出/合并产生的不可变数据区 |
| run | 行组内同一序列的连续行 |
| tile | QVC 内选表示的单位，通常 512/4096 行 |
| FrameTicks | Float 的帧内十进制刻度编码（方式 0x19） |
| QCX1 | Unknown/Structure 的复合列编码 |
| HEAD | 共享 WAL 回收后的首段号，两个 16 B 槽 |
| seriesBytes | 清单记录中已持久 SERIES 的长度 |

如果文档与代码不一致，以代码为准，并回头修正对应章节的偏移表和不变量。
