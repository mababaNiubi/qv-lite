# 06 启动恢复、锁与排查手册

这篇回答三件事：**重启打开时到底按什么顺序干活、哪些损坏能自动修好而哪些会直接拒开、线上出症状去哪个文件找原因。** 代码主线在 [store.go](../../tsdbv2/internal/engine/store.go)、[database.go](../../tsdbv2/internal/engine/database.go)、[table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go)、[table_mem_budget_recovery.go](../../tsdbv2/internal/engine/table_mem_budget_recovery.go)、[wal_recovery.go](../../tsdbv2/internal/wal/wal_recovery.go) 和 [shared_wal_recovery.go](../../tsdbv2/internal/wal/shared_wal_recovery.go)。

## 1. 打开与恢复

### 多库多表 `OpenStore(root, opts)` → `Database(name)` → `Table(name)`

多库恢复有个很聪明的设计：**懒开冷表**。
1. `OpenStore` 只打开并锁住 `root/CATALOG`（不扫库目录）。
2. `Database(name)` 打开并锁住 `db-N/TABLES`（校验 `dbID` 和 `identity` 防拷贝错乱），检查 `wal/` 目录存在，然后调用 `openDatabase()`：
   - 先**只读**验证每张已登记表的 `MANIFEST` 和 `SERIES`（检查长度 >= `seriesBytes`、`QVS1` 头校验和、`tableID` 匹配），收齐所有表的 `watermark`。
   - 调用 `wal.OpenShared()`：从 `HEAD` 指向的段开始扫描库级日志。
   - **只有共享日志里有未落盘记录（`LSN > tableWatermark`）的表**，才会被顺带打开表引擎并回放；没有未落盘记录的冷表，启动时只花了读一次 `MANIFEST` 的成本。
   - 回放每条记录时，用记录头带的 `Schema` 版本号查历史模式（`t.shared.schema.Load().atRevision(r.Schema)`），所以就算 `AddFields` 之后崩溃，老批次依然按当时的字段编号精确还原。
   - 全部回放完才启动各热表的后台协程和 `dbJournal` 的后台线程。
3. 业务调 `Database.Table(name)` / `FloatTable(name)` 时，若表还没开，这时才真正加载它。

如果有启用额度的定长表需要回放，首遍扫描校验完整历史和每条记录的总行数。日志同步后再次扫描，仅恢复这些表。额度不够时先提交已经恢复的完整前缀，扫描结束后才回收日志段。单条记录超过额度会返回 `ErrWALFrameTooLarge`，可提高额度重开。变长表沿用按载荷封表的路径。

## 2. 损坏处理边界：哪些自愈，哪些直接拒开？

V2 对损坏采取“**能确定边界就安全自愈，有歧义或可能丢数据就宁可拒开、保留现场**”的原则：

| 异常情况 | 处理方式 | 为什么这么做 | 代码 |
|---|---|---|---|
| **最后一段** WAL 末尾有半截写入或 CRC 坏 | 截断坏尾（空段重建头或删），正常打开 | 崩溃时最后一次追加可能只写一半 | [wal_recovery.go](../../tsdbv2/internal/wal/wal_recovery.go)、[shared_wal_recovery.go](../../tsdbv2/internal/wal/shared_wal_recovery.go) |
| **中间段** WAL 损坏 | **拒绝打开**，保留文件 | 跳过中间段会造成未提交历史缺口 | 同上 |
| WAL 帧序号跳号 / 重复 / 检查点超过日志尾 | **拒绝打开**（`ErrWALSequence`） | 无法确定中间是不是缺了段 | 同上 |
| WAL 版本或活动帧类型不认识 | **拒绝打开**（`ErrUnsupportedWALFormat`） | 防止拿旧二进制踩坏新格式 | 同上 |
| `.qvp` 末尾多出 `MANIFEST` 没认领的数据 | `Reconcile` 时直接 `Truncate` 掉 | 属于上次刷盘没来得及写清单的残尾 | [archive/recovery.go](../../tsdbv2/internal/qvp/archive/recovery.go) |
| 已认领 `part` 的正文索引损坏/截断 | 把坏正文拷出来存为 `*.part.bad`，写入 `MANIFEST` 移除记录，计数 `DamagedParts++`，其余区正常打开 | 坏区范围精确可隔离，不拖垮整张表 | [table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go)、[L148-L170](../../tsdbv2/internal/engine/table_recovery.go) |
| 已认领 `part` **文件缺失** 或 **版本不支持** | **拒绝打开**，保留原文件 | 可能是备份漏拷或二进制太旧，补齐/升级后还能救回来 | [table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go) |
| 已有表漏拷了 `MANIFEST` 或 `SERIES` | **拒绝打开**（报缺失路径） | 绝不静默把老表当空表重建 | [series_catalog.go](../../tsdbv2/internal/engine/series_catalog.go) |
| 重开传的 `PartitionInterval` 和已有数据对不上 | **拒绝打开**（`ErrPartitionInterval`） | 改回建表时的间隔即可重试 | [table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go) |
| 运行时查询命中了坏帧 | `Query`/`QueryLatest` 返回损坏错误（不返回假数据） | CRC 校验失败直接暴露 | [qvp/frame.go](../../tsdbv2/internal/qvp/frame.go) |
| 托管表 `MANIFEST` 损坏 | **拒绝打开** | 托管表检查点关系到共享 WAL 能否回收，更严格 | [manifest.go](../../tsdbv2/internal/engine/manifest.go) |
| 未完成的 `.qv-extent-*.tmp` | 启动时自动删除 | 属于上次未完成写入或未删完的垃圾 | [table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go) |

## 3. 进程锁（防止双开写坏数据）

- 每张表锁住 `table/SERIES`。
- **多库实例**锁住 `root/CATALOG`。
- **命名库**锁住 `root/db-N/TABLES`。
- 重复打开返回 `ErrTableInUse`。
- 实现细节：
  - Linux / macOS 等：非阻塞 `syscall.Flock(LOCK_EX | LOCK_NB)`（[file_lock_unix.go](../../tsdbv2/internal/engine/file_lock_unix.go)）。
  - Windows：`LockFile` 锁住文件尾部极远位置（偏移 `0x7fffffff_fffffffe` 的 1 个字节），这样**不挡住**其他读/追加句柄对实际数据的正常访问（[file_lock_windows.go](../../tsdbv2/internal/engine/file_lock_windows.go)）。

## 4. 常见症状速查表（直接定位代码）

| 你遇到的现象 | 最可能原因 | 第一时间去哪看 |
|---|---|---|
| 打开报错 `ErrTableInUse` | 另一个进程/句柄还没关掉该目录 | [file_lock.go](../../tsdbv2/internal/engine/file_lock.go) |
| 打开报错 `ErrPartitionInterval` | 重开时 `Options.PartitionInterval` 和建表时不一致 | [table_recovery.go](../../tsdbv2/internal/engine/table_recovery.go) |
| 打开报错 `ErrWriteBufferOptions` | `WriteBufferBytes` 非零且小于 64 KiB | [store.go](../../tsdbv2/internal/engine/store.go)、[table_mem_budget.go](../../tsdbv2/internal/engine/table_mem_budget.go) |
| 写入卡住不动（托管表） | 共享 WAL 保留量到了 `WALBudgetBytes`，正在等阻塞最老段的那张表刷盘 | [database_journal.go](../../tsdbv2/internal/engine/database_journal.go)、[shared_wal.go](../../tsdbv2/internal/wal/shared_wal.go) |
| 写入卡住不动（定长表开预算） | `WriteBufferBytes` 额度被未刷内存表或**未释放的旧查询快照**占满 | [table_mem_budget.go](../../tsdbv2/internal/engine/table_mem_budget.go)、`Table.WriteBufferStats()` |
| 写入一直返回同一个老错误 | 后台曾发生一次持久化错误，`tbl.fail(err)` 锁死报错 | [table.go](../../tsdbv2/internal/engine/table.go) |
| `Write` 返回成功但刚写完进程崩了却丢点 | 只进了 `ingest` 队列还没落 WAL，或只进 OS 缓存没 `Sync` | [table_write.go](../../tsdbv2/internal/engine/table_write.go)、[table.go](../../tsdbv2/internal/engine/table.go) |
| 某张表刷完了，共享 WAL 却不缩水 | 同库**另一张表**在那个老日志段里还有未刷盘的记录 | [shared_wal.go](../../tsdbv2/internal/wal/shared_wal.go) |
| 合并或过期完，旧 `.qvp` 文件还在磁盘 | 还有查询拿着旧 `snapshot`，或者 Windows 上删文件暂被占用（留进 `pending`/`undone` 下次重试） | [table_snapshot.go](../../tsdbv2/internal/engine/table_snapshot.go)、[archive/store.go](../../tsdbv2/internal/qvp/archive/store.go) |
| `Close()` 后分区里还有好几个 `part` | 正常行为：合并只由 `> MaxParts`（默认 32）触发，关库不会强合 | [table_merge.go](../../tsdbv2/internal/engine/table_merge.go) |
| `PrepareTags` 之后托管表首个 WAL 变很大 | 提前准备了大量还没写的 tag，首个高 ID 写入块按顺序补声明了中间名字 | [table_wal.go](../../tsdbv2/internal/engine/table_wal.go) |
| 浮点数小数位和想象中差一点 | `FloatPrecision` 支持 `0–19`；写路径按 `math.Round(v * 10^p) / 10^p` 舍入 | [wal_frame_float.go](../../tsdbv2/internal/engine/wal_frame_float.go)、[options.go](../../tsdbv2/internal/engine/options.go) |
| `Query` 返回 `ErrTagNotFound` | 该 tag 从未写入（或只查了别的库/表），或 `PrepareTag` 也没调用过 | [table_query.go](../../tsdbv2/internal/engine/table_query.go) |
| 结构表写入报 `ErrUnknownField` / `ErrStructureTooLong` | 写了未声明字段（需先 `AddFields`），或打包超过 `131,072 B` | [compound_value.go](../../tsdbv2/internal/engine/compound_value.go) |

## 5. 备份与迁移避坑

- **必须先正常 `Close()` 再整目录拷贝**。分区时长和浮点精度按 TABLES 中保存的定义恢复。
- **绝对不要只拷托管库里的某一张子表目录（`db-N/t-M`）**：那样会丢掉还在 `db-N/wal/` 里的未刷盘数据。
- 如果你想统计“**最终整库大小**”，注意：计入所有 `.qvp`、`SERIES`、`MANIFEST`、`CATALOG`、`TABLES`（若发生过共享日志回收还有 `HEAD`）；排除运行时 `.wal`、`.tmp` 和旧快照占用的已退休文件。同时明确标注合并是否已经完成到统一状态（因为 `Close` 不自动合）。
