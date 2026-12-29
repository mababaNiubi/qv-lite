# V2 源码导航

应用层入口在 [tsdbv2](../../tsdb/v2.go)（对外公开单库 `Open`/`DB` 与多库 `OpenStore`/`Store`/`Database`，**不对外暴露表句柄**；时间戳统一使用 Unix 纳秒；用法见 [V2 手册](../v2/usage.md)）。

```text
qv-lite
└── internal
    ├── engine      库表生命周期、写入队列、快照视图、提交合并、恢复与查询归并
    ├── wal         库级共享日志段、同步、连续性校验与回收
    ├── memtable    内存表行存储、序列槽位、无锁读前缀、引用计数与容量结算
    ├── qvp         数据区 QVP2 头尾、稀疏目录、行组帧与值列
    │   └── archive 分区归档容器 QVA1：追加、换代、句柄与物理回收
    ├── columncodec V2 的 QVC 值列编解码
    └── disk        CRC32C、目录同步与共用时间块编码
```

---

## 一、系统概念总图（先看整体再进代码）

```text
Store（实例目录：CATALOG + 实例独占锁）
 └── Database（命名库：TABLES + 库独占锁 + 16B 随机 Identity）
      ├── dbJournal（库级共享 WAL：所有表共用日志段、写队列与盘预算 WALBudgetBytes）
      └── Table（单张表：SERIES + 表独占锁 + MANIFEST + partStore）
           │
           │  ① 写入交接（table_write* → table_ingest → table_wal）
           │  调用方线程 ──► ingestBlock（active → queue[≤1]）──► 表写线程
           │                                                       │
           │                   写入内存表未发布区 + 组装 WAL 块 ◄───┘
           │                                │
           │                                ▼
           │                        dbJournal 追加并拿 LSN
           │                                │（成功后才 Publish，失败对读者不可见）
           │                                ▼
           │  ② 内存累积与封表（table_memtable → table_flush）
           │  tableBuffer(active) ──seal──► sealed 队列(≤2) ──► 后台刷盘协程
           │                                                       │
           │  ③ 六步提交与合并（table_flush_rows → table_commit → part_* → table_merge）
           │  同步 SERIES → partWriter 编 QVP2 → 追加 .qvp 归档 → syncThrough(LSN)
           │       → 写 MANIFEST（原子提交点）→ swap(snapshot) → journal.checkpoint
           │       → 按分区执行分层合并，优先选择规模相近的连续数据区
           │
           │  ④ 无锁读视图（table_snapshot → table_query / table_latest）
           └── snapshot{ active, sealed[], parts[], expireBefore, commitGen }
                查询 waitPublication 等此前接收的批次发布 → acquire(refs++) → 新→旧读/归并 → release(refs--)
```

三类持久化文件各自只管一件事：
- **目录与元数据**：`CATALOG`（有哪些库）、`TABLES`（有哪些表与结构版本）、`SERIES`（`tag ↔ sid`）、`MANIFEST`（哪批 `part` 生效、WAL 水位、过期线）。
- **未刷盘数据**：库级共享 `wal/`。
- **已刷盘数据**：表下 `data/` 的 `.qvp` 归档文件（按偏移保存多个 `part` 正文）。

---

## 二、核心对象、生命周期与关键限制

| 对象 | 职责（干什么） | 生命周期 | 关键限制 / 不变量 |
|---|---|---|---|
| `Store` / `DB` / `databaseSlot` | 多库根目录与实例锁；`DB` 为单库直开 `Open` 封装；`slot` 让同一库并发打开只恢复一次 | `Open` / `OpenStore` → 懒打开库 → `Close` 排干全部库并放锁 | 并发首开以 `CATALOG` 为准 |
| `Database` | **唯一对外操作门面**：建表、读写、预解析句柄、查询、聚合、维护与共享日志生命周期 | `openDatabase`（冷表只校验 `MANIFEST`/`SERIES`，有未落盘日志才拉起 `Table`）→ `close` | 绝不外泄 `*Table` 句柄；`SeriesRef` 仍须传回所属 `Database` 校验 |
| `dbJournal` | 协调所有表直写共享 WAL、软硬水位压力与回收触发 | 随库启动（压力刷盘 + 可选周期同步）→ 关库停压力后关闭 `wal.Shared` | `WALBudgetBytes` 默认 256 MiB：单段 ≤64 MiB、75% 软水位刷表、100% 硬水位堵新写（不持表锁）；`appendFramed` 预留 29B 头原地零拷贝追加 |
| `namedRegistry` | `CATALOG`/`TABLES` 追加式 JSON 登记表兼独占锁 | 打开回放 → 仅 DDL 追加 → 关闭 | 12B 帧头独立 CRC，防止损坏长度伪装成半截尾记录 |
| `Table` | 单表读写协调中枢，串联 8 把锁与 5 个子状态 | `openTable`（恢复 → 回放 → `finishStartup` 清空 `replay` 起后台）→ `close` | 8 把锁严格单向（见 [table.go](../../internal/engine/table.go)）；变长表禁用 `WriteBufferBytes` |
| `seriesCatalog` | 表内 `tag ↔ sid` 映射与 `SERIES` 持久化兼表锁 | 恢复读校验 → 运行期只增不改 → `MANIFEST` 提交前必先同步 | 256 分片 map + 1024 槽无锁直映缓存；`sid` 从 0 连续递增 |
| `manifest` | 表级原子提交账本（刷盘/合并/过期） | 打开重建 `live`（含 `seq`）→ 追加提交（原子点）→ 重开超 1024 条自动重写为 1 条 | `adds` 持久化 `(ID, Partition, Seq)`；未进入 `MANIFEST` 的 `part` 对重启不可见 |
| `ingestBlock` | 调用方 → 表写线程的批搬运单元（可打包多个完整用户批） | `active` 攒批 → `queue` 冻结待取 → 消费并移交预算 → 回收 `free` 或丢弃 | `maxQueued = 1`；小批 ≤256 行合进同一 WAL 子帧，大批绝不拆；变长表借 `MemtableBytes` 作软上限 |
| `writeBufferBudget` | 仅定长表（Float/Int/Bool）的**内存**准入账本 | 建表初始化（≥64 KiB）→ 写入预留 → `Settle` 移交内存表 → 引用归零归还 | **与 `WALBudgetBytes`（盘）完全无关**；`workspace = min(limit/16, 512 KiB)`；`slotSlack` 覆盖首点槽与行块、多点状态与小数组两组未满尾块 |
| `tableBuffer` | 内存表封装（行 + WAL 水位 `maxSeq` + 封表时刻） | `active`（边写边发布）→ `sealed`（只读待刷盘）→ `Detach` → `refs==0` 归还额度 | 封表必须**先挂 `snapshot.sealed` 再进 `flush.queue`**，防切换瞬间丢读 |
| `snapshot` | 某时刻不可变读视图 | `installSnapshot`（`refs=1`）→ `acquire`（`refs++`）→ 被 `swap` 换下 → `refs==0` 释放旧 `part` 和受预算内存表 | 绝不原地改切片；`closeFiles` 保持 `view.current` 非空（启用预算时换入空快照并 `Detach` 旧内存表），防并发 `writeCutoff()` 解引用空指针 |
| `partStore` / `partWriter` / `part` | QVP2 编码、帧缓存、索引与只读读取 | `newWriter`（刷盘走 `archive.Image`）/ `newMergedWriter`（合并走 `archive.DirectWriter` 懒创建直写新 `.qvp`）→ 攒行组封帧压缩 → `finish` → `seal` 转 `part` → 挂入 `snapshot` → `unlinked` + `refs==0` 调 `archives.Retire` | 目录压缩限 `[1 KiB, 1 MiB]`；帧目标 `16 KiB`（普通刷盘且 run<16）/ `64 KiB`；异步分层合并，支持取消，合并产物不再追加 |

---

## 三、容易混淆的概念对照

1. **`part` 与 `extent`**：指的是**同一种逻辑对象**（单个 QVP2 数据区）。`engine` 内部统一叫 `part`；底层归档包 `qvp/archive` 及部分历史报错/临时文件 `.qv-extent-*.tmp` 中沿用了 `extent` 一词。
2. **两套“预算”完全独立**：
   - `WALBudgetBytes`（[database_journal.go](../../internal/engine/database_journal.go)）：库级**磁盘**日志上限，管共享 `wal/` 占用。
   - `WriteBufferBytes`（[table_mem_budget.go](../../internal/engine/table_mem_budget.go)）：表级**内存**上限，仅对 Float/Int/Bool 定长表生效，管接入块、WAL 工作区及仍被引用的内存表。
3. **`MemtableBytes` 的三重用途**：它主责是活动内存表封表阈值（[table_write.go](../../internal/engine/table_write.go)）；在变长表里它还被复用为单个接入块的字节软上限（[table_ingest.go](../../internal/engine/table_ingest.go) 的 `ingestTextLimit()`）以及大 WAL 构帧缓冲的释放阈值（[table_wal.go](../../internal/engine/table_wal.go)）。
4. **三套“关闭/失败”状态各自管什么**：
   - `Table.failed`（`tbl.err()`）：写入/刷盘/同步记录的**首个致命错误**（关表末尾也会写入 `ErrClosed` 唤醒等待预算的调用方）。
   - `flush.closing`（`tbl.isClosing()` / `tbl.errClosed()`）：表是否已开始关闭或中止，供查询/过期入口快速拒绝。
   - `ingest.err` / `ingest.fail` / `ingest.closing` / `ingest.abort`：只在 `ingest.mu` 下保护接入队列自身；`fail` 只记写线程真实错误（不含正常关表的 `ErrClosed`），让 `stopIngest()` 在排干后仍能区分“正常关闭”和“写入失败”。

---

## 四、推荐阅读顺序（顺着数据流往下读）

| 阶段 | 文件 |
|---|---|
| 1. 实例、库、登记表 | [store.go](../../internal/engine/store.go) → [database.go](../../internal/engine/database.go) → [database_journal.go](../../internal/engine/database_journal.go) · [database_schema.go](../../internal/engine/database_schema.go) → [registry.go](../../internal/engine/registry.go) |
| 2. 表总览与元数据 | [table.go](../../internal/engine/table.go) → [options.go](../../internal/engine/options.go) → [series_catalog.go](../../internal/engine/series_catalog.go) → [manifest.go](../../internal/engine/manifest.go) |
| 3. 写入、接入与预算 | [table_write.go](../../internal/engine/table_write.go) · [table_write_prepared.go](../../internal/engine/table_write_prepared.go) · [table_write_scalar.go](../../internal/engine/table_write_scalar.go) · [table_write_payload.go](../../internal/engine/table_write_payload.go) → [table_ingest.go](../../internal/engine/table_ingest.go) · [table_mem_budget.go](../../internal/engine/table_mem_budget.go) → [table_wal.go](../../internal/engine/table_wal.go) · [wal_frame_float.go](../../internal/engine/wal_frame_float.go) |
| 4. 封表、提交、合并与过期 | [table_memtable.go](../../internal/engine/table_memtable.go) → [table_flush.go](../../internal/engine/table_flush.go) → [table_flush_rows.go](../../internal/engine/table_flush_rows.go) → [table_commit.go](../../internal/engine/table_commit.go) → [table_merge.go](../../internal/engine/table_merge.go) · [table_expire.go](../../internal/engine/table_expire.go) |
| 5. 统一门面、查询与缓存 | [api_database.go](../../internal/engine/api_database.go) · [api_types.go](../../internal/engine/api_types.go) · [api_query.go](../../internal/engine/api_query.go) · [table_snapshot.go](../../internal/engine/table_snapshot.go) → [table_query.go](../../internal/engine/table_query.go) → [query_merge.go](../../internal/engine/query_merge.go) · [query_scan.go](../../internal/engine/query_scan.go) → [query_filter.go](../../internal/engine/query_filter.go) · [query_aggregate.go](../../internal/engine/query_aggregate.go) · [table_latest.go](../../internal/engine/table_latest.go) → [latest_cache.go](../../internal/engine/latest_cache.go) |
| 6. 恢复与关闭 | [table_recovery.go](../../internal/engine/table_recovery.go) · [table_mem_budget_recovery.go](../../internal/engine/table_mem_budget_recovery.go) · [table_close.go](../../internal/engine/table_close.go) |
| 7. 分区数据区 `part` | [part.go](../../internal/engine/part.go) → [part_store.go](../../internal/engine/part_store.go) · [part_compression.go](../../internal/engine/part_compression.go) → [part_writer.go](../../internal/engine/part_writer.go) · [part_payload_writer.go](../../internal/engine/part_payload_writer.go) → [part_reader.go](../../internal/engine/part_reader.go) · [part_frame.go](../../internal/engine/part_frame.go) · [part_frame_cache.go](../../internal/engine/part_frame_cache.go) → [part_merge_cursor.go](../../internal/engine/part_merge_cursor.go) · [part_merge_rows.go](../../internal/engine/part_merge_rows.go) |
| 8. 值转换与复合值 | [value_parse_int.go](../../internal/engine/value_parse_int.go) · [compound_value.go](../../internal/engine/compound_value.go) · [compound_read.go](../../internal/engine/compound_read.go) |

运行测试：`go test ./...`；运行示例：`go run ./docs/v2/example`。高基数容量与分区诊断见[整库验收](../research/README.md)。

## 表代与刷盘等待

[内存表](../../internal/engine/../memtable/table.go)按块独立保存无指针首行，连续 SID 前缀直接定位槽块，余下 SID 分页。第二行才分配多点状态和连续小数组，时间倒退时建立分段状态。已发布的旧行在扩容后仍有效。预算结算后先唤醒等待者，仍有压力再封表。

[Flush](../../internal/engine/table_flush.go) 等待已接收批发布，在写锁内封存并捕获本表队列的提交序号，等待该目标完成。这个序号只用于进程内单表等待，与共享 WAL 的 LSN 独立。关闭仍等全队列。日志、归档和清单屏障不变。

`Stats.Memtables` 按代统计在用结构容量。`ActiveBytes` 取最近一次发布或回放，封表时归零。`SealedBytes` 从封存计至成功发布并解绑，失败而未发布的表仍在此列。`RetainedBytes` 仅计解绑后仍由旧视图保留的表。`PeakNonActiveBytes` 是后两者同时峰值，不能直接累加各自峰值。计量不含旧行数组、GC 滞留和目录，与写预算独立。见[生命周期计量](../../internal/engine/table_memory_stats.go)。

`Stats.Seals` 按入口记录实际封表次数。`ReachedSize` 与 `ReachedAge` 可以重叠。`LastChargedBytes` 和 `PeakChargedBytes` 记录结构容量加变长正文，达到 `MemtableBytes` 后按整块封存。`LastLogicalBytes` 只供历史对照。`LastCapacityBytes` 与 `PeakCapacityBytes` 是单代封存时的结构容量估计，含块内空槽及稀疏目录估计，不含旧快照、文本正文、外部工作区和分配器开销。`WriteBufferStats` 继续报告独立的定长写预算。

## 段读取与可选压缩

普通组与短行组共用区头，短行组使用[批量布局](../../internal/engine/../qvp/short_batch.go)，可直接按连续 SID 定位。首刷与合并共用 `qvp.Group`，写入校验行数、值数和顺序。读者先查目录与帧，按 Run 表定位时间和值，普通查询和扫描经 `visitRange` 取闭区间。借用切片只在回调内有效。QVC 没有瓦片偏移表。窗口查询仍顺序校验所有瓦片，按布局跳过无关行的数值重建。规则时间直接定位。`hitsWithRows` 只累计完全覆盖的单序列组用于结果预分配。物理读取粒度仍是帧。已有非重叠合并可复用整段，跨过期线时仍解码裁剪。同键冲突按原优先级重组。

无损浮点由引擎自动比较候选，参见[浮点重开、合并与精度测试](../../internal/engine/float_encoding_test.go)。
