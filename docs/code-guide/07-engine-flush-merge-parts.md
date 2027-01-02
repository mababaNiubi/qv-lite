# 07. 刷盘、提交、合并、归档回收与 QVP2 数据区读写

[← 写入流水线](06-engine-write-pipeline.md) · [返回总目录](README.md) · [查询、快照与对外 API →](08-engine-query-api.md)

---

## 文件清单

下表按推荐阅读顺序排列，一共 16 个文件、2923 行源码，覆盖内存表封存到 `.qvp` 落盘、合并、过期、搬迁回收和帧级读写的全部路径。

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/engine/table_flush.go](../../tsdb/engine/table_flush.go) | 285 | 封表入口、封存队列、`issued/completed` 精准等待、`flushLoop` 与 `ageLoop` | 必精读 |
| [tsdb/engine/table_flush_rows.go](../../tsdb/engine/table_flush_rows.go) | 226 | 内存表按时间分区切段、同 sid 多 run 归并去重（同时间后写覆盖） | 必精读 |
| [tsdb/engine/table_commit.go](../../tsdb/engine/table_commit.go) | 158 | 六步原子提交、`CommitHook` 插桩、共享 `publishCheckpointLocked` | 必精读 |
| [tsdb/engine/table_expire.go](../../tsdb/engine/table_expire.go) | 47 | 单调推进 `expireBefore` 并整分区退役旧 part | 必精读 |
| [tsdb/engine/table_merge.go](../../tsdb/engine/table_merge.go) | 381 | `tier-k8-r8` 连续窗口选区、异步合并、硬上限背压、可取消关闭 | 必精读 |
| [tsdb/engine/table_archive.go](../../tsdb/engine/table_archive.go) | 134 | 稀疏 `.qvp` 文件搬迁回收（`RelocateHeader` 换新 ID） | 顺带看 |
| [tsdb/engine/part.go](../../tsdb/engine/part.go) | 134 | 不可变 `part` 元数据、目录加载校验、`unlinked + refs==0` 触发 `Retire` | 必精读 |
| [tsdb/engine/part_store.go](../../tsdb/engine/part_store.go) | 108 | 表级 `partStore`、目录压缩门槛、刷盘 `Image` 与合并 `DirectWriter` 分流 | 顺带看 |
| [tsdb/engine/part_writer.go](../../tsdb/engine/part_writer.go) | 229 | 攒行组、封帧阈值、自适应 Zstd 切换、`finish` 回填头尾、`seal` 零重读移交 | 必精读 |
| [tsdb/engine/part_payload_writer.go](../../tsdb/engine/part_payload_writer.go) | 98 | 变长表（String/Dynamic/Structure）run 缓冲与超目标单值独占帧 | 查字典 |
| [tsdb/engine/part_compression.go](../../tsdb/engine/part_compression.go) | 104 | `compressPool` 并行压缩、按提交顺序 FIFO 写出、`zstd.Encoder` 池 | 顺带看 |
| [tsdb/engine/part_reader.go](../../tsdb/engine/part_reader.go) | 237 | 稀疏目录二分筛选、行组读取、32 MiB 预分配上限、`latest` 倒序早停 | 必精读 |
| [tsdb/engine/part_frame.go](../../tsdb/engine/part_frame.go) | 133 | `seqReader` 顺序预读、`readBuf` 复用与 `rawGen` 失效标记、整帧 CRC 校验读取 | 必精读 |
| [tsdb/engine/part_frame_cache.go](../../tsdb/engine/part_frame_cache.go) | 117 | 每表 `frameCache`（4 MiB / 4096 条）与跨库共享 `framePool` 单锁双 LRU | 顺带看 |
| [tsdb/engine/part_merge_cursor.go](../../tsdb/engine/part_merge_cursor.go) | 118 | 流式行组游标 `partCursor`，混排直搬段 `rawVals` 与解码段 | 必精读 |
| [tsdb/engine/part_merge_rows.go](../../tsdb/engine/part_merge_rows.go) | 414 | 严格无重叠 `[]uint64` 堆直搬路径 vs 重叠 `cursorHeap` 去重路径、跨过期线裁剪 | 必精读 |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

上一篇讲到，写线程把数据写进共享 WAL，再发布进内存表 `tableWrite.active`。但内存不能一直涨，WAL 也不能无限攒。本层干的事就是把活内存表变成磁盘上的不可变 QVP2 数据区（`part`），并顺手解决四个后续问题：

1. **怎么不丢不重地切换**：前台读写不停，后台把旧表写成 `.qvp`、写完 `MANIFEST` 再通知共享 WAL 回收旧段。
2. **文件越写越碎怎么办**：同分区每刷一次就多一个 L0 区，后台按 `tier-k8-r8` 把规模相近的连续 8 个区合并成一个大区。
3. **老数据怎么删**：`Expire(t)` 把 `expireBefore` 往前推，整分区都早于 `t` 的直接从清单里踢掉；横跨 `t` 的区先靠查询过滤，合并时再把过期行剃掉。
4. **归档文件半死不活怎么办**：多个小数据区拼在同一个 `.qvp` 里，合并后老区死掉了，只要文件里还有哪怕一个活区就删不掉整个文件。`table_archive.go` 负责把活区拷去新代文件，让旧文件归零被删。

举个具体例子：一张默认配置的 `Float64` 表（`MemtableBytes = 32 MiB`、`PartitionInterval = 1h`、`maxParts = 32`），某台机器 10:55 到 11:05 写入了 150 万点，其中夹着 3 次迟到补报。写满 32 MiB 后触发 `sealLocked(sealSize)`：

- `table_flush.go` 把旧表挂进 `snapshot.sealed`，换上一张空的 `fresh` 当新 `active`，把旧表丢进最多容 2 张的 `flush.queue`。
- `table_flush_rows.go` 给每条序列按 run 归并（遇到同时间戳保留后到的），再在 11:00 边界切成 `pid=10` 和 `pid=11` 两段（按向下取整算）。
- `part_writer.go` 把每 512 行（或 32 KiB / 短行组 16 KiB）封成行组，攒到 16 KiB 或 64 KiB 封成帧，用 Zstd 压缩并塞进内存 `Image`（超过 4 MiB 自动溢盘到 `.qv-extent-*.tmp`）。
- `table_commit.go` 把这两段追加进 `data/p<pid>-<serial>.qvp`，同步被覆盖的 WAL，往 `MANIFEST` 追加一条记录，切换 `snapshot` 摘下 `sealed` 挂上两个同 `seq` 的新 `part`，最后向库级 `dbJournal` 上报水位 `m.maxSeq`。
- 以后同一分区攒够 8 个规模相近的区，后台 `mergeLoop` 用 `DirectWriter`（懒创建、超过 256 KiB 直写新 `.qvp`，不再走 `.tmp` 双写）合并成新 `part`；全靠引用计数 `refs` 挡着，正在跑的老查询不会读到被删掉的文件。

```mermaid
flowchart LR
    W["tableWrite.active (写线程发布)"] -->|"sealLocked (8 种原因)"| S["snapshot.sealed + flush.queue (cap=2)"]
    S -->|"flushLoop"| FR["table_flush_rows (run 归并 + 按 pid 切段)"]
    FR -->|"partWriter + Image (<=4MiB 内存)"| A["archive.Store (.qvp 追加)"]
    A -->|"table_commit (MANIFEST + swap)"| V["snapshot.parts (seq desc, id desc)"]
    V -->|"checkpoint(tbl.id, m.maxSeq)"| J["dbJournal (共享 WAL 回收)"]
    V -->|"Expire(t)"| E["table_expire (整分区退役)"]
    V -->|"mergeLoop (tier-k8-r8)"| M["part_merge_rows + DirectWriter"]
    M -->|"无合并任务且 dead>=live"| AR["table_archive (搬迁稀疏 .qvp)"]
    V -->|"acquire / partReader"| Q["查询路径 (frameCache / framePool)"]
```

顺带提一句代码里的包边界：底层落盘格式是仓库私有的 `QVP2`（正文，版本 11，兼容读取 10）套在 `QVA1`（归档封套）里面；`MANIFEST` 决定引擎认哪些 `partRef{ID, Partition}`，`archive.Store` 只管这些编号对应的物理偏移与文件句柄。

---

## 二、先拆最容易看晕的雷

### 雷 1：六步原子提交时序图与崩溃恢复表

`table_commit.go` 的提交协议是整张表不丢数据的命门。注意有个历史命名：常量 `StepPartsRenamed` 看名字像是以前“单 part 文件 rename”，现在实际动作是“经 `w.seal()` 追加进 `data/p<pid>-<serial>.qvp` 归档文件”。还有 `StepPartsWritten` 并不是在 `table_commit.go` 里触发，而是藏在 `table_flush_rows.go:54`（`w.finish()` 之后、`w.seal()` 之前）。

```mermaid
sequenceDiagram
    participant F as "flushLoop / commitMemtable"
    participant Cat as "series.persist (SERIES)"
    participant W as "writeMemtableParts (partWriter)"
    participant J as "dbJournal (共享 WAL)"
    participant M as "MANIFEST (mergeMu 下)"
    participant Snap as "snapshot (view.mu 下)"
    participant ML as "mergeLoop"

    F->>F: "hook(StepSealed)"
    F->>Cat: "步骤 1: 同步 SERIES 目录"
    F->>W: "步骤 2: 编码各分区并 w.finish()"
    W->>W: "hook(StepPartsWritten)"
    W->>W: "步骤 3: w.seal() 追加进 .qvp"
    F->>F: "hook(StepPartsRenamed)"
    opt "retireWAL == true"
        F->>J: "syncThrough(m.maxSeq)"
    end
    F->>M: "步骤 4: man.append(rec) (原子提交点)"
    F->>F: "hook(StepManifestCommitted)"
    F->>Snap: "步骤 5: swap 移出 sealed、插入 kept parts、commitGen++"
    F->>F: "m.Detach() + finishSealed(m)"
    F->>F: "hook(StepSnapshotSwapped)"
    opt "retireWAL == true"
        F->>J: "步骤 6: checkpoint(tbl.id, m.maxSeq)"
        F->>F: "hook(StepWALTruncated)"
    end
    F->>ML: "步骤 7: scheduleMerge(pids)"
```

崩溃在任意一步重启，会发生什么？对照这张表看最清楚：

| 崩溃位置 | 磁盘状态 | 重启后的结果 |
| --- | --- | --- |
| `StepSealed` 之前或 `series.persist` 失败 | 旧 `MANIFEST` 未动，新 part 尚未生成 | WAL 仍在，重启重放整段恢复 |
| `StepPartsWritten`（`finish()` 后、`seal()` 前） | 可能留下未追加进 `.qvp` 的 `.qv-extent-*.tmp` | `.tmp` 被清理，数据全靠 WAL 重放 |
| `StepPartsRenamed`（已追加 `.qvp`、`man.append` 前） | `.qvp` 尾部多出未登记字节，但 `MANIFEST` 没认领 | 重启归档对账裁掉未提交尾，数据仍靠 WAL 重放 |
| `syncThrough` 失败 | 同上，且 `MANIFEST` 水位还没推进 | 未覆盖的日志未被认领，不会跳丢未落盘 WAL |
| `StepManifestCommitted`（`man.append` 已落盘、`swap` 前） | 新 `part` 与新 `watermark` 已进 `MANIFEST` | 重启直接加载新 `part`，跳过 `<= watermark` 的旧 WAL |
| `StepSnapshotSwapped` / `StepWALTruncated` 之间 | 新 `part` 已提交，但还没来得及上报 `dbJournal` | 重启照样加载新 `part`；旧 WAL 多留一阵，下次 checkpoint 回收 |

补一个容易漏的细节：`publishFlush`（[table_commit.go:114-143](../../tsdb/engine/table_commit.go#L114-L143)）提交成功后，即便后面的 `checkpoint` 失败也**撤销不了已经生效的提交**，所以 `Stats.Commits` 和 `PartBytes` 在 `StepSnapshotSwapped` 之前就记账了。

### 雷 2：锁关系与 `sealLocked` 为什么不能反序

这批文件同时牵扯 7 把互斥锁，千万别搞混 `merge.mu` 和 `mergeMu`：

| 锁 | 保护什么 | 绝不抱着它做什么 |
| --- | --- | --- |
| `write.mu` | 活动内存表 `write.active` 的切换与封表入口 | 真正的压缩、写盘（只在等 `flush.queue` 空位时短等） |
| `flush.mu` | `flush.queue`、`running`、`issued/completed`、`err`、`closing` | 排序、编码、写 `.qvp`、`MANIFEST` 同步 |
| `merge.mu` | 后台合并队列 `pending`、`started`、`running`、`closing`、`err` | 读取行组、归并、写新 `.qvp`、提交 `MANIFEST` |
| `mergeMu` | **跨刷盘/合并/过期/归档搬迁的 `MANIFEST` 提交串行化** | 多路归并、帧解压、文件拷贝（只在最终复核 + `publishCheckpointLocked` 时短持） |
| `view.mu` | `view.current` 指针切换与新旧 `snapshot.refs` 加减 | 任何磁盘 I/O |
| `ingest.mu` | 接入队列、`WriteBufferBytes` 预算、`ingest.cond` | 调用 `sealForWritePressure()`（必须先释放 `ingest.mu`） |
| `framePool.mu` / `frameCache.mu` | 帧缓存 LRU 淘汰（启用 `framePool` 时统一只拿 `pool.mu`） | 读盘或 Zstd 解压 |

现在看那个最容易踩的顺序问题：为什么 [table_flush.go:163-171](../../tsdb/engine/table_flush.go#L163-L171) **必须先 `tbl.swap` 把旧表 `m` 挂进 `snapshot.sealed`，再拿 `flush.mu` 把 `m` 入 `flush.queue`**？

假设反过来（先入队、后挂 `snapshot.sealed`）：
1. `flushLoop` 立刻抢走 `m`，闪电完成 `commit(m)`，在 `publishFlush` 里执行 `removeMemtable(s.sealed, m)`——此时 `m` 压根还没进 `sealed`，等于删了个空！
2. 随后 `sealLocked` 才执行 `s.sealed = append([]*tableBuffer{m}, s.sealed...)`，把**已经提交并可能被回收额度、甚至已经被 `Detach` 掉的 `m`** 永久挂进 `snapshot.sealed`。
3. 轻则查询对同一个时间戳看到两份数据（`sealed` 里一份 + 新 `part` 里一份），重则读到已被释放的内存表或卡住额度永远还不掉。

反过来“先挂 `sealed` 再入队”就没有这个窗口：`flushLoop` 拿到 `m` 时，`m` 一定已经在 `snapshot.sealed` 里，且 `write.active` 已经换成了空表 `fresh`。读者要么看到旧快照里的 `active = m`，要么看到切换后的 `sealed = [m, ...]`，要么看到提交后的新 `part`，绝不会短暂看丢，也不会挂成僵尸表。

### 雷 3：QVP2 + QVA1 磁盘字节布局与 `part` 退役状态机

每个 `.qvp` 文件（命名 `p<分区号>-<12位代号>.qvp`）是一个 `QVA1` 归档，里面可以顺序追加多个 `QVP2` 数据区（`p.f` 的偏移 0 永远从 `QVP2` 正文第 0 字节算起，外层 `32B` 封套由 `archive.Span` 隐藏）：

```text
.qvp 文件（默认满 64 MiB 换代）:
  +-------------------+-------------------------------------+-------------------+---
  | QVA1 封套头 32B   | QVP2 数据区正文 1 (size 字节)       | QVA1 封套头 32B   | ...
  +-------------------+-------------------------------------+-------------------+---
  QVA1 头: "QVA1"(4B) | size u64(8B) | partID u64(8B) | pid u64(8B) | crc32c(4B)

单个 QVP2 数据区正文（小端，CRC32C）:
  +-------------------------------------------------------------------+ 0
  | Header 80B:                                                       |
  |   "QVP2"(4) | ver=11(1) | codec(1) | kind(1) | flags(1)           |
  |   (flags bit0=Flush, bit1=ShortGroups)                            |
  |   pid(8) | id(8) | rows(8) | sidLo(4) | sidHi(4)                  |
  |   minTs(8) | maxTs(8) | dirOff(8) | dirLen(4) | frames(4)         |
  |   dirRawLen(4, 0=未压缩) | crc32c(4)                              |
  +-------------------------------------------------------------------+ 80
  | Frame 0: [rawLen(4) | compLen(4) | rawCRC(4) | codec(1) | payload]|
  |          codec: 0=PlainFrame, 1=ZstdFrame                         |
  |          payload 解压后是连续若干个行组 (普通组或 00 00 开头短行组) |
  | Frame 1 ... Frame N-1                                             |
  +-------------------------------------------------------------------+ dirOff
  | 稀疏行组目录 (dirLen 字节): 差分 varint 编码的 SidLo/SidHi/TsLo/  |
  |   TsHi/Rows/Frame/Off/RawLen + 每帧 compLens                      |
  |   原始长度在 [1 KiB, 1 MiB] 且 Zstd 严格变小时才压缩               |
  +-------------------------------------------------------------------+ dirOff+dirLen
  | Footer 32B:                                                       |
  |   "QVP2"(4) | dirOff(8) | dirLen(4) | dirCRC(4)                   |
  |   schemaRevision(4) | reserved(4) | crc32c(4)                     |
  +-------------------------------------------------------------------+ size
```

再把 `part` 的物理退役条件画成状态机：

```mermaid
stateDiagram-v2
    [*] --> Created: "seal() / openSpan()"
    Created --> Live: "installSnapshot (refs >= 1, unlinked=false)"
    Live --> Live: "查询 acquire 或 pinMergeInputs (refs++)"
    Live --> Unlinked: "合并/过期/搬迁提交 (unlinked=true, 表释放旧快照)"
    Unlinked --> Unlinked: "仍有老查询或合并持有 (refs > 0)"
    Unlinked --> Retired: "最后一个 release() 使 refs 归 0"
    Retired --> [*]: "archives.Retire(ref) (文件内 extents==0 时删 .qvp)"
```

注意两条边角：
1. 若 `publishFlush` 里发现新刷出的 `part` 已经 `p.maxTs < cutoff`，它压根没挂过快照（`refs == 0`），直接调用 `p.remove()` 退休。
2. 合并或搬迁前如果 `tbl.merge.cancel` 被置位或输入被并发 `Expire` 移出，产物也没挂过快照，同样直接 `merged.remove()`。

### 雷 4：刷盘 vs 合并参数分流 & `tier-k8-r8` 窗口规则

| 维度 | 普通刷盘 (`merged=false`) | 分层合并 (`maxParts >= 8`) | 小阈值折叠 (`maxParts < 8`) |
| --- | --- | --- | --- |
| 写入器 | `archive.Image`（`<= 4 MiB` 内存，超则溢盘 `.tmp`） | `archive.DirectWriter`（`<= 256 KiB` 内存，超则直写新 `.qvp`） | `archive.DirectWriter` |
| `activateArchive` | `true`（同分区后续 L0 可继续追加进同一 `.qvp`） | `false`（防止新 L0 追加进长寿 L1/L2 文件） | `true` |
| 行组行数上限 `groupRows` | `512`（`qvp.FlushGroupRows`） | `4096`（`qvp.MergeGroupRows`） | `4096` |
| 行组字节目标 | `32 KiB`（短行组 `16 KiB`） | `32 KiB`（短行组 `16 KiB`） | `32 KiB`（短行组 `16 KiB`） |
| 帧未压缩目标 | 短行组或 `runs < 16` 时 `16 KiB`，否则 `64 KiB` | 短行组时 `16 KiB`，否则 `64 KiB` | 同左 |
| 帧硬上限 `FrameLimit` | `256 KiB`（`4 * 64 KiB`） | `256 KiB` | `256 KiB` |
| `flagFlush`（bit0） | 置 `1` | 置 `0`（搬迁也会清 `0`） | 置 `0` |
| 值列直搬 `rawMinRows` | 不适用 | 严格无重叠且定长表为 `256`，否则 `0` | 同左 |

`pickMergeParts` 在 `maxParts >= 8`（默认 `maxParts = 32`）时按两级规则挑连续切片（列表按 `seq desc, id desc` 排）：

- **常规级（均衡窗口）**：从 `lo = 0` 往右滑长度 `8`（`mergeTierFanout`）的窗口，把窗口内 8 个区的行数（0 行按 1 计）排序得到 `w[0..7]`，只要 **`w[7] <= 4 * w[3]`**（最大区不超过中位偏小第 4 名的 4 倍，能扛住 1~3 个极小碎区），立刻选中 `[lo : lo+8]`。
- **兜底级（超硬上限）**：没找到均衡窗口，且 `len(parts) > maxParts`，选**总行数最小**的连续 `min(8, len)` 窗口，保证必然缩减区数且不误拉历史大区。

---

## 三、逐文件精读

### 3.1 [tsdb/engine/table_flush.go](../../tsdb/engine/table_flush.go)（285 行）

**职责与谁调它**：管活动内存表如何封存、排队、交由后台 `flushLoop` 刷盘，以及 `Flush()` 如何精准等待。全仓库实际共有 **8 种 `sealReason`**（代码顶部注释只列了 6 种，漏了 `sealReplay` 和 `sealStore`）：

| `sealReason` | 实际触发位置 | 触发条件 |
| --- | --- | --- |
| `sealSize` | `table_write.go:113,157` | `m.sealCharge(capacity) >= MemtableBytes`（默认 32 MiB） |
| `sealAge` | [table_flush.go:279-281](../../tsdb/engine/table_flush.go#L279-L281) | `ageLoop` 每 `max(FlushInterval/4, 1ms)` 巡检，表非空且存活 `>= FlushInterval`（默认 120s） |
| `sealExplicit` | [table_flush.go:175](../../tsdb/engine/table_flush.go#L175) | 调用方显式 `tbl.Flush()` |
| `sealClose` | `table_close.go:36` | 关表排干接入队列后封存最后一张活动表 |
| `sealMemory` | `table_mem_budget.go:229` | 表级 `WriteBufferBytes` 额度不足，且当前无正在跑或排队的刷盘 |
| `sealWAL` | `database.go:344` | 库级共享 `WALBudgetBytes` 达软水位（75%）触发 `flushThrough(sealWAL)` |
| `sealReplay` | `table_wal.go:62`、`table_mem_budget_recovery.go:120` | 启动回放 WAL 时内存表超阈值或预算 |
| `sealStore` | `store_resources.go:347` | 多表实例级 `StoreMemtableBytes` 压力触发 `flushThrough(sealStore)` |

**关键结构体 `tableFlush`（[table_flush.go:107-119](../../tsdb/engine/table_flush.go#L107-L119)）**：

| 字段 | 存什么 | 谁改 | 保护锁 |
| --- | --- | --- | --- |
| `queue` | 按封表顺序排的待刷内存表切片（上限 `maxSealedMemtables = 2`） | `sealLocked` 追加、`flushLoop` 摘头并置 `nil` | `flush.mu` |
| `running` | 当前 `flushLoop` 是否正在执行 `commit(m)` | `flushLoop` | `flush.mu` |
| `issued` / `completed` | **进程内单表 FIFO 提交序号**（与共享 WAL LSN 完全无关） | `issued` 在 `write.mu` + `flush.mu` 下递增；`completed` 在 `flush.mu` 下递增 | `flush.mu` |
| `err` | 首次刷盘错误，出现即终止等待方 | `flushLoop` | `flush.mu` |
| `closing` | 兼作表级“已开始关闭”标记（`isClosing`/`errClosed` 都看它） | `table_close.go` | `flush.mu` |
| `scratch` | 刷盘排序复用工作区 | 运行期仅 `flushLoop` 独占，启动期仅回放独占 | 无（单线程独占） |

**核心函数执行步骤**：

1. `sealLocked(why)`（[table_flush.go:134-172](../../tsdb/engine/table_flush.go#L134-L172)，调用方必须持 `write.mu`）：
   - 空表（`m.Rows == 0 && m.maxSeq == 0`）直接返回（第 136-138 行）。
   - 拿 `flush.mu`，若 `len(queue) >= 2 && err == nil` 就 `cond.Wait()` 阻塞把背压传回写线程（第 142-145 行）。拿到空位后先看 `tbl.err()` 和 `flush.err`，有错直接放锁返回（第 146-152 行）。
   - 记封表统计 `recordSeal`；如果启用了 `WriteBufferBytes`，调用 `returnWriteBuffer(m.SealBudget())` 归还未用的增长预留（第 155-158 行）。
   - 新建空 `fresh` 替换 `tbl.write.active`，**先** `tbl.swap` 把 `m` 放进 `snapshot.sealed` 头部、换上 `s.active = fresh`（第 163-166 行），**再**拿 `flush.mu` 执行 `issued++`、入队并 `Broadcast()`（第 167-171 行）。
2. `flushThrough(why)` 与 `waitFlushThrough(target)`（[table_flush.go:177-212](../../tsdb/engine/table_flush.go#L177-L212)）：
   - 先等调用前的接入批全部发布（`waitIngest()`）。
   - 持 `write.mu` 调 `sealLocked(why)`，立刻快照 `target := tbl.flush.issued` 然后放锁。
   - **怎么做到不追赶后续新写入？** 因为单表 `flushLoop` 严格 FIFO，等 `completed >= target` 即可（第 199 行）！如果这时 `completed < target` 却退出了循环，优先返回 `f.err`，否则返回 `ErrClosed`。全部完成后还顺带检查一次 `tbl.mergeErr()`（第 211 行）。
   - 它和共享 WAL 的 LSN 彻底解耦：哪怕一张空表调用 `Flush()`，`sealLocked` 不递增 `issued`，`waitFlushThrough` 直接放行；别的表往共享 WAL 写了多少 LSN 也不干扰本表的 `issued/completed`。
3. `flushLoop()`（[table_flush.go:218-265](../../tsdb/engine/table_flush.go#L218-L265)）：
   - 摘队头时显式把 `queue[0] = nil` 再切片前移，防止底层数组拽着旧内存表不让 GC（第 233-234 行）。
   - 放开 `flush.mu` 后，若启用预算先 `m.Retain()`（保证提交切快照期间额度不提前消失），调 `tbl.commit(m)`，**立刻** `releaseWriteMemtable(m)`，**然后才** `waitMergeBackpressure(pids)`——绝不抱着内存表额度等合并背压（第 241-251 行）。
   - 若 `err == nil`，`completed++`；若首次出错则置 `flush.err` 并调 `tbl.fail(err)`（第 256-262 行）。

**读这里最容易问号脸的代码**：
- 第 264-265 行 `flushLoop` 循环末尾**没有 `tbl.flush.mu.Unlock()`**！别慌，它是故意保持加锁跳回第 222 行 `for ... { tbl.flush.cond.Wait() }` 的；另外第 264 行在持有 `flush.mu` 时调 `tbl.notifyWriteBuffer()`（内部会拿 `ingest.mu`），所以锁序是 `flush.mu -> ingest.mu`，读 `table_mem_budget.go` 时别反转。
- 第 222 行等待条件是 `(len(queue) == 0 || err != nil) && !closing`。一旦出错，`flushLoop` 不会把队列里剩余的表继续刷盘，而是干等 `closing` 置真后直接丢弃 `queue = nil`（第 226 行）。

---

### 3.2 [tsdb/engine/table_flush_rows.go](../../tsdb/engine/table_flush_rows.go)（226 行）

**职责与谁调它**：被 `table_commit.go:54` 的 `tbl.writeMemtableParts(m)` 调用。把已封存内存表按时间分区切开、排序去重并写进各个分区的 `partWriter`。

**关键常量与结构**：
- `maxMergeRuns = 8`（第 24 行）：序列最多有 8 个有序 run 才走多路归并，更多或未跟踪 run 时退回 `slices.SortStableFunc`。
- `maxFlushSortRows = (32<<20)/16 + 2048`（2,099,200 行，第 28 行）：限制 `flushScratch.ordered` 的留存容量；遇到超大单序列照样分配临时切片刷盘，只是不写回 `s.ordered` 撑爆缓存（第 134-139 行）。

**核心函数执行步骤**：

1. `writeMemtableParts(m)`（[table_flush_rows.go:39-65](../../tsdb/engine/table_flush_rows.go#L39-L65)）：
   - 按 `opts.CompressWorkers` 创建本次刷盘临时的 `compressPool`（`<= 1` 返回 `nil`），函数退出时 `defer pool.close()`。
   - 调 `encodeMemtable(m, pool)` 拿到各分区 `writers`，挂 `defer abortWriters(writers)` 兜底（若 `seal()` 成功，内部 `Image.Close()` 变成空操作）。
   - 依次 `w.finish()`，然后触发 `tbl.hook(StepPartsWritten)`（第 54 行），再依次 `w.seal()` 生成 `[]*part`。
2. `encodeMemtable(m, pool)`（[table_flush_rows.go:75-115](../../tsdb/engine/table_flush_rows.go#L75-L115)）：
   - 读取当前快照的 `cutoff := tbl.view.current.Load().expireBefore`（第 77 行；后面 `publishFlush` 还会再读一次防并发推进）。
   - 遍历内存表每条序列：先调 `rowsForFlush`，再按 `partitionOf(ts, interval)` 切连续段。首尾同分区时整段直接送进 `w.addMemRows`，省掉逐行除法（第 95-100 行）。
   - `partitionOf`（[table_flush_rows.go:219-226](../../tsdb/engine/table_flush_rows.go#L219-L226)）对负时间戳做向下取整（`if ts < 0 && q*i != ts { q-- }`），避免负时间戳向零截断混进 0 号分区。
3. `rowsForFlush(b, cutoff, buf)`（[table_flush_rows.go:116-128](../../tsdb/engine/table_flush_rows.go#L116-L128)）：
   - 只要 `unordered || dup` 就调 `buf.orderedRows`，**绝不原地修改内存表底层切片**，因为并发旧快照还在读它。
   - 若 `rows[0].TS < cutoff`，二分裁剪掉已过期前缀（第 124-127 行）。
4. `mergeRuns(out, rows, runs, cur, end)`（[table_flush_rows.go:156-200](../../tsdb/engine/table_flush_rows.go#L156-L200)）——**同 sid 怎么按 run 归并并保证后写覆盖？**

看一个 2-run 具体例子：`rows = [(10, A), (20, B), (15, C), (20, D)]`，`runs = [2]`，即 run 0 = `[0,2)`，run 1 = `[2,4)`。越靠后的下标代表越晚写入：

- 第 1 轮：倒序扫 `r = 1 -> 0`。`r=1` 头部 `ts=15`（`best=1, limit=Max`）；`r=0` 头部 `ts=10 < 15`（`limit=15, best=0`）。从 run 0 连续吐 `< 15` 的行：吐 `(10, A)`，`last = 0`，`cur[0] = 1`。
- 第 2 轮：`r=1` 头部 `ts=15`；`r=0` 头部 `ts=20`（`limit=20, best=1`）。从 run 1 连续吐 `< 20` 的行：吐 `(15, C)`，`last = 2`，`cur[1] = 3`。
- 第 3 轮：**关键点来了**。`r=1` 头部 `ts=20`（`best=1`）；`r=0` 头部 `ts=20`，因为判据是严格小于 `ts < rows[cur[best]].TS`（第 173 行），`20 < 20` 为假，落进 `else` 把 `limit` 设成 `20`、`best` 仍是 `1`！吐 `(20, D)`，`last = 3`，`cur[1] = 4`。
- 第 4 轮：只剩 `r=0` 的 `(20, B)`（下标 `i = 1`）。进内层循环发现 `rows[1].TS == out[2].TS`（都是 20），检查 `if i > last`（`1 > 3` 为假），直接丢弃 `(20, B)`！最终输出 `[(10, A), (15, C), (20, D)]`，后写 `(20, D)` 稳赢。

**读这里最容易问号脸的代码**：
- 为什么 `if i == start || rows[i].TS < limit`（第 188 行）要放行 `i == start`？因为第 3 轮里 `limit` 刚好等于 `rows[start].TS`（20），不放行 `i == start` 的话就会死循环 0 行前进；放行第一行后，遇到下一行 `>= limit` 才停，同时靠外层 `r = k-1` 倒序 + `i > last` 把旧值挡掉。
- `buf.TS` 和 `buf.val` 在 `encodeMemtable` 里按 `qvp.MergeGroupRows`（4096）懒初始化（第 85-88 行），即使普通刷盘每次行组上限只有 512，也复用了同一组切片。

---

### 3.3 [tsdb/engine/table_commit.go](../../tsdb/engine/table_commit.go)（158 行）

**职责与谁调它**：刷盘提交主入口 `commit` / `commitMemtable`，以及刷盘、合并、过期、归档搬迁四条路径共用的 `publishCheckpointLocked`。

**核心函数执行步骤**（时序与崩溃表见第二节“雷 1”）：
- `commitMemtable(m, retireWAL)`（[table_commit.go:44-110](../../tsdb/engine/table_commit.go#L44-L110)）：
  - 启动有界回放（`table_mem_budget_recovery.go`）调用时传 `retireWAL = false`，避免在扫描日志中途把仍在读的旧段提前删掉；正常刷盘 `commit(m)` 传 `true`。
  - 第 49 行先 `tbl.series.persist()` 同步 `SERIES`，确保 WAL 删掉后每个 `sid` 还能还原标签名。
  - 第 61-66 行 `retireWAL == true` 时调 `tbl.owner.journal.syncThrough(m.maxSeq)`，就算关了周期 WAL 同步（`SyncOff`），推进 `MANIFEST` 水位前也要确保覆盖范围内的日志真落盘了。
  - 第 84-85 行 `m.Detach()` 断开旧内存表对写缓存的指针，`tbl.finishSealed(m)` 更新 `Stats.Memtables`（如果还有老查询快照挂着 `m`，就转计入 `Retained`）。
  - 第 99-108 行提取 `published` 的 `pid` 列表调 `tbl.scheduleMerge(pids)`，并返回 `pids` 供 `flushLoop` 做背压检查。
- `publishFlush(m, parts, seriesBytes)`（[table_commit.go:114-143](../../tsdb/engine/table_commit.go#L114-L143)）：
  - 持 `mergeMu`，重新读最新 `cutoff := tbl.view.current.Load().expireBefore`。编码期间如果并发 `Expire` 推进了过期线，完全落在 `cutoff` 之前的 `part` 直接 `p.remove()` 扔掉（第 122-127 行）。
  - 同一次刷盘产生的多个分区 `part` 共用**同一个** `seq := tbl.man.nextPartSeq()`（第 128-131 行）。
  - 调 `publishCheckpointLocked`：先 `tbl.man.append(rec)`（同步落盘），再 `hook(StepManifestCommitted)`，再 `tbl.swap` 移出 `sealed`、插入 `kept`、`commitGen++`。

**读这里最容易问号脸的代码**：
- 第 74-76 行统计 `PartBytes` 遍历的是 `parts` 而不是 `kept`，所以就算某个分区刚编码完就撞上并发 `Expire` 被扔掉，它的写盘字节数依然算进 `Stats.PartBytes`，而 `scheduleMerge` 只看 `published`（`kept`）。

---

### 3.4 [tsdb/engine/table_expire.go](../../tsdb/engine/table_expire.go)（47 行）

**职责与谁调它**：对外 `Table.Expire(t)`，淘汰 `ts < t` 的数据（`ts == t` 保留）。

**执行步骤**：
1. 拿 `mergeMu`，依次检查 `errClosed()` 和 `err()`（第 13-20 行）。
2. 如果 `t <= snap.expireBefore`，直接 `return 0, nil`——保证过期下界**严格单调递增**（第 22-24 行）。
3. 算 `firstKept := partitionOf(t, tbl.opts.PartitionInterval)`。因为 `snap.parts` 按 `pid` 升序排列，二分找到第一个 `p.pid >= firstKept` 的下标 `n`，`retired := snap.parts[:n]` 就是所有**整分区都落在 `t` 之前**的 `part`（第 26-28 行）。直接比较分区号还能避开计算最大分区结束时间戳时 `int64` 溢出。
4. 即使 `n == 0`（没有整分区被踢掉），依然往 `MANIFEST` 追加一条带 `expireBefore: t` 的记录并切换快照（第 29-42 行），防止进程重启回放旧 WAL 时已过期数据死而复生。
5. `swap` 里给每个被踢 `part` 置 `p.unlinked.Store(true)`，克隆 `s.parts[n:]`，推进 `s.expireBefore = t` 和 `s.commitGen++`。

**读这里最容易问号脸的代码**：
- `Expire(t)` 只删整分区，**不删横跨 `t` 的那个分区里的过期行**。那些行暂时靠查询/刷盘过滤挡着，要等后续合并时 `part_merge_rows.go` 物理裁剪。
- 第 43 行一旦 `publishCheckpointLocked` 失败，这里直接 `tbl.fail(err)` 毒化整张表（不像 `table_archive.go` 那样允许可选维护失败）。

---

### 3.5 [tsdb/engine/table_merge.go](../../tsdb/engine/table_merge.go)（381 行）

**职责与谁调它**：单表唯一的后台合并协程 `mergeLoop`、连续窗口选区 `pickMergeParts`、硬上限背压 `waitMergeBackpressure` 和可取消关闭 `stopMerge`。

**关键结构 `tableMerge`（[table_merge.go:30-39](../../tsdb/engine/table_merge.go#L30-L39)）**：

| 字段 | 存什么 | 谁改 | 保护锁 |
| --- | --- | --- | --- |
| `pending` | 待检查合并的 `pid` 集合（map 去重） | `scheduleMerge`、`waitMergeBackpressure`、`mergeLoop`、`stopMerge` | `merge.mu` |
| `started` | 后台 `mergeLoop` 是否已启动（`false` 时 `scheduleMerge` 退回同步合并防回放死锁） | 表初始化时 | `merge.mu` |
| `running` | 当前是否正在跑 `mergeOneStep` | `mergeLoop` | `merge.mu` |
| `closing` | 是否已进入关闭流程 | `stopMerge` | `merge.mu` |
| `cancel` | 原子布尔标志，给归并内层循环和归档搬迁快速轮询 | `stopMerge` | 原子操作 |
| `err` | 首次非取消合并错误（会被 `flushThrough` 末尾的 `tbl.mergeErr()` 透出） | `mergeLoop` | `merge.mu` |

**核心函数执行步骤**：

1. `pickMergeParts(parts, maxParts)`（[table_merge.go:42-83](../../tsdb/engine/table_merge.go#L42-L83)）：
   - `maxParts < 8` 时沿用整分区折叠（只要 `len > maxParts` 就全合并，兼容小阈值测试）。
   - `maxParts >= 8` 时滑连续 8 区窗口（`mergeTierFanout = 8`），把窗口内行数（最小算 1）拷贝排序后判 `w[7] <= 4*w[3]`，命中即返回 `parts[lo : lo+8]`。
   - 若无均衡窗口且 `len(parts) > maxParts`，滑窗找总行数最小的连续 `min(8, len)` 窗口。
2. `scheduleMerge(pids)`（[table_merge.go:103-134](../../tsdb/engine/table_merge.go#L103-L134)）：
   - `merge.started == true`：只往 `pending` 里塞 `pid` 并 `Broadcast()`，立刻返回不挡刷盘。
   - `merge.started == false`（启动回放阶段）：原地同步循环 `mergeOneStep(pid)` 直到 `!more`。
3. `waitMergeBackpressure(pids)`（[table_merge.go:163-180](../../tsdb/engine/table_merge.go#L163-L180)）：
   - 仅当 `pids` 中有分区当前 `part` 数**严格大于 `maxParts`** 时，把这些超限 `pid` 放进 `pending`、叫醒 `mergeLoop` 并 `cond.Wait()` 等待消化。
   - 在 `flushLoop` 中它必须在 `releaseWriteMemtable(m)` 之后调用（见 [table_flush.go:246-249](../../tsdb/engine/table_flush.go#L246-L249)）。
4. `mergeOneStep(pid)`（[table_merge.go:220-316](../../tsdb/engine/table_merge.go#L220-L316)）——**`mergeMu` 何时持有、何时释放？**
   - **锁外**：调 `pinMergeInputs(pid)` 短拿 `view.mu` 找到 `selected` 并全部 `refs.Add(1)`（第 224 行）。注意 `len(selected) == 0` 时转调 `tbl.reclaimArchive(pid)`（第 226 行）——稀疏文件搬迁只在正常合并排干后才跑！
   - **锁外**：逐个调 `tbl.parts.archives.Seal(pid, p.path)` 阻止新 L0 再追加进即将被合并的 `.qvp`（第 233-235 行）。
   - **锁外**：记录 `mergedSeq := selected[0].seq`（连续切片的最大顺序号，绝不跨中间 `seq` 防止老值复活），调用 `mergePartsWithOptions` 跑完整个多路归并、压缩和 `DirectWriter` 落盘（第 236-241 行）。
   - **短持 `mergeMu`**（第 246-302 行）：复核 `cancel` 和 `tbl.err()`；核对 `selected` 每个指针是否都还在最新 `cur.parts` 里——如果有任一区被并发 `Expire` 踢掉了，删掉刚写的 `merged`、解锁并返回 `more = true` 重新选区（第 260-267 行）；如果合并期间 `expireBefore` 推进到盖住了新产物 `merged.maxTs`，就删掉 `merged` 并置 `nil`，在一条 `MANIFEST` 记录里直接退休旧区（第 269-272 行）。然后调 `publishCheckpointLocked`，把 `old` 全部置 `unlinked = true`，插入 `merged` 并 `sortParts(out)`。
   - **锁外**：通知 `archives.Obsolete(ref)` 累计各旧归档文件的死字节数，更新合并统计，返回 `more = true` 让 `mergeLoop` 继续复查该分区（第 303-316 行）。
5. `stopMerge()`（[table_merge.go:92-99](../../tsdb/engine/table_merge.go#L92-L99)）：先 `cancel.Store(true)`，再拿 `merge.mu` 置 `closing = true`、清空 `pending`、唤醒 `mergeLoop`。

**读这里最容易问号脸的代码**：
- 为什么 `pinMergeInputs`（[table_merge.go:332](../../tsdb/engine/table_merge.go#L332)）专门调用了 `slices.Clone(selected)`？因为原切片底层数组是整张表的 `snap.parts`，不克隆的话合并期间会把其他分区的旧 `*part` 指针也拽在手里不让释放。
- 第 296-300 行 `publishCheckpointLocked` 失败时，**故意没有调用 `merged.remove()`**，也不动旧归档！因为 `man.append` 可能已经把记录写进了磁盘、只是 `sync` 报错，重启时靠归档对账按实际生效的 `MANIFEST` 清理多余文件。
- `mergePartsWithOptions` 里 `w.finish()` 结束后直接读 `w.pos + archiveHeaderSize`（第 380 行）计算 `MergeBytes`，并在 `merged.rawRows = w.rawRows`（第 379 行）记下值列直搬行数用于算 `MergeReencodedRows = merged.rows - merged.rawRows`。

---

### 3.6 [tsdb/engine/table_archive.go](../../tsdb/engine/table_archive.go)（134 行）

**职责与谁调它**：仅由 `mergeOneStep` 在该分区无正常合并任务时调用 `reclaimArchive(pid)`，负责搬迁死字节占比过半的稀疏 `.qvp` 文件。

判断“稀疏”的规则在 [tsdb/qvp/archive/lifetime.go:25-39](../../tsdb/qvp/archive/lifetime.go#L25-L39)：`f.dead >= f.end - f.dead && f.dead < f.end`，也就是**死字节 >= 活字节（>= 50%）且不是全死**（全死文件等 `Retire` 直接删就行）。

**执行步骤**：
1. 调 `archives.TakeSparse(pid)` 弹出一个候选 `path` 和它当时的死字节 `credit`（第 14 行）。
2. 在快照里捞出所有属于 `(pid, path)` 的存活 `part`，逐个 `refs.Add(1)` 并从 `credit` 中扣除 `p.size + archiveHeaderSize`（第 18-27 行）。如果 `len(inputs) == 0 || credit < 0`，说明现在活数据反而比死数据多了，放弃搬迁，返回 `true, nil` 继续看下一个候选（第 33-35 行）。
3. 用 128 KiB 缓冲循环调用 `copyArchivePart(p, buf)`（第 47-63、96-134 行）：
   - 分配全新 `ref.ID`（`tbl.parts.nextID.Add(1) - 1`），用 `DirectWriter` 拷贝正文。
   - **关键点**：`off == 0` 时调用 `qvp.RelocateHeader(chunk[:80], oldRef, ref.ID)`，把 80B 头里的 `partID` 改成新 ID、清掉 `flagFlush` 并重算头 CRC32C——**帧、目录、schemaRevision 一个字节不改**（第 110-114 行）。
   - `Commit(true, false)` 成功后记 `ArchiveCopyBytes += p.size + archiveHeaderSize`（第 126 行），并 `openSpan` 继承原 `p.seq`。
   - 如果拷贝遇错（且不是 `errMergeCanceled`），**只给 `ArchiveCopyErrors++` 并返回 `true, nil`**（第 56-57 行），不毒化健康表（防 ENOSPC 拖垮整张表）。
4. 短持 `mergeMu` 复核 `cancel`、`tbl.err()` 以及 `inputs` 是否全部仍在当前快照（防止并发 `Expire` 踢掉了其中几个）。置 `attempted = true`（第 78 行，此后再出错由重启对账负责清理，defer 不再删替换区），调 `publishCheckpointLocked` 换上新 `part`、给旧 `part` 置 `unlinked = true`，最后 `ArchiveReclaims++`（第 92 行）。

**读这里最容易问号脸的代码**：
- 为什么搬迁一定要换**全新 `part.id`**？注释点得很准：如果沿用旧 ID，当 `MANIFEST` 同步结果不确定（可能落盘也可能没落盘）时，重启恢复无法区分新文件还是旧文件；换新 ID 后两边各占一个编号，清单认谁谁留、没认的删掉，没有二义性。

---

### 3.7 [tsdb/engine/part.go](../../tsdb/engine/part.go)（134 行）

**职责与谁调它**：定义只读不可变的 `part` 结构体、从归档打开并校验索引（`loadIndex` / `indexFrames`）以及引用计数退役（`release` / `remove`）。

**关键字段**：`id` / `pid` / `seq`（`seq` 是 `MANIFEST` 逻辑顺序号，同分区按 `seq desc, id desc` 判新旧）、`f`（`archive.Span` 封装的 `io.SectionReader`，偏移从正文 0 起算）、`foff`（每帧在正文里的起始偏移）、`dir`（内存稀疏目录）、`refs`（`atomic.Int32`）、`unlinked`（`atomic.Bool`）、`rawRows`（仅合并提交当次统计直搬行数用）、`flushOutput` / `shortGroups` / `kind`。

**核心函数**：
- `loadIndex()`（[part.go:61-84](../../tsdb/engine/part.go#L61-L84)）：调 `qvp.ReadLayout` 校验 80B 头和 32B 尾，读 `dirLen` 字节算 CRC32C；若 `layout.DirRawLen > 0` 用表共享 `zstd.Decoder` 解压并核对解压长度，最后 `qvp.DecodeDirectory` 解出目录和每帧压缩长度 `lengths`。
- `indexFrames(layout, lengths)`（[part.go:86-121](../../tsdb/engine/part.go#L86-L121)）：核对 `SchemaRevision` 和 `kind`、调用 `p.dir.ValidateFrames(len(lengths))`，累加 `foff[i]`（每次加 `13 + length`），最后校验总行数等于 `layout.Rows`、总偏移刚好踩到 `layout.DirOff`。
- `release()`（[part.go:127-134](../../tsdb/engine/part.go#L127-L134)）：`if p.refs.Add(-1) != 0 { return }`，归零后再看 `p.unlinked.Load()` 为真才调 `p.remove()` → `archives.Retire(ref)`。

**读这里最容易问号脸的代码**：
- `p.remove()` 的返回值在 `release()` 里被忽略了（第 132 行）。不是漏写，而是底层 `archive.Store.Retire`（`tsdb/qvp/archive/store.go:179-185`）遇到文件被外部句柄暂锁删不掉（典型如 Windows）时会把文件塞进 `a.pending`，下次追加或关表再重试。

---

### 3.8 [tsdb/engine/part_store.go](../../tsdb/engine/part_store.go)（108 行）

**职责与谁调它**：一张表共享的 `partStore`：归档入口 `archives`、解压器 `decoder`、两套 Zstd 编码器池（`encoders` 默认档 / `fastEncoders` 快速档）、前台帧缓存 `cache`、`nextID` 发号器。

**关键逻辑**：
- `openPartStore`（[part_store.go:33-53](../../tsdb/engine/part_store.go#L33-L53)）：
  - `zstd.NewReader` 设了 `WithDecoderMaxMemory(1<<20)`（1 MiB），这就是为什么目录压缩上限也是 `1 MiB`。
  - 归档目录在 `<dir>/data`，`minBody = HeaderSize + FooterSize`（112B），`rollBytes = 0`（取默认 `64 MiB`）。
  - 如果启用 `opts.resources`（多表实例），把 `s.cache.pool` 指向跨表共享的 `opts.resources.frames`。
  - **策略分流**：`opts.FloatPrecision > 0` 时设为十进制 `FrameTicks`；无损列（`!Decimal`）设成 `RepairFrameTicks`（精确网格失败后仅在修补更小时采用）。
- `storeDirectory(d, compLens)`（[part_store.go:73-83](../../tsdb/engine/part_store.go#L73-L83)）：目录编码后原始字节必须在 `[1024, 1 MiB]` 区间，且默认档 Zstd 压缩后**严格变小**才存压缩版；否则返回 `rawLen = 0` 原样存。
- `initPartWriter`（[part_store.go:93-108](../../tsdb/engine/part_store.go#L93-L108)）：`merged == false` 用 `FlushGroupRows`（512）+ `archives.NewImage()`；`merged == true` 用 `MergeGroupRows`（4096）+ `archives.NewDirectWriter(ref)`。开头先写 80B 零占位头，等 `finish()` 回填。

**读这里最容易问号脸的代码**：
- `partName(id)` 和 `partitionDir(root, pid)`（第 64-68 行）还留在这个文件里，但现在的归档路径格式已经是 `data/p<pid>-<12位serial>.qvp`，这两个函数属于旧版单 part 文件时代的遗留小辅助。

---

### 3.9 [tsdb/engine/part_writer.go](../../tsdb/engine/part_writer.go)（229 行）

**职责与谁调它**：把有序 `(sid, ts)` 行攒成行组、封帧、压缩（直连或交 `compressPool`）、补齐头尾并提交归档。

**核心函数与阈值**：
- `groupRoom()`（[part_writer.go:61-66](../../tsdb/engine/part_writer.go#L61-L66)）：满足任一条件就先 `closeGroup()`：
  - `g.Rows() >= pw.groupRows`（刷盘 512 / 合并 4096）；
  - `g.RawLen() >= qvp.GroupTarget`（32 KiB）；
  - `g.Short() && g.RawLen() >= 16<<10`（短行组提前按 16 KiB 封组）。
- `addRawValues(sid, ts, rawVals)`（[part_writer.go:70-78](../../tsdb/engine/part_writer.go#L70-L78)）：直搬路径专用。如果当前行组非空且塞不下这一整段（超 `groupRows` 或 `GroupTarget`），先封组再追加，同时累加 `pw.rawRows`。
- `closeGroup()`（[part_writer.go:100-128](../../tsdb/engine/part_writer.go#L100-L128)）：
  - **帧目标切换**：默认 `64 KiB`（`FrameTarget`）；如果是短行组，或者“普通刷盘且 `g.Runs() < 16`”，帧目标降为 **`16 KiB`**（减小短序列查询读放大）。
  - 如果 `len(pw.raw) > 0 && len(pw.raw)+g.RawLen() > target`，先把上一帧发出去（`emitFrame`）。
  - 强校验 `(sidLo, first)` 相对上一行组严格递增，防止写坏顺序（第 117-122 行），然后把行组追加进 `pw.raw` 并登记稀疏目录 `pw.dir.Add`。
- `emitFrame()` 与 `writeFrame()`（[part_writer.go:130-160](../../tsdb/engine/part_writer.go#L130-L160)）：
  - 超 `FrameLimit`（256 KiB）直接报错。
  - **自适应 Zstd 档位切换**（第 151 行）：`pw.fastFrame = len(raw) >= 4<<10 && len(raw)-len(comp) < len(raw)/16`。意思是：如果上一帧至少 4 KiB 且压缩节省不足 1/16（6.25%），下一帧改用 `SpeedFastest`；反过来如果后来某帧低于 4 KiB 或节省 >= 1/16，又会切回 `SpeedDefault`。
  - **不划算就存原样**（第 153-156 行）：`if len(comp) >= len(raw)`（包括打平）改用 `qvp.PlainFrame`（0），省得读的时候白解压。
- `finish()` 与 `seal()`（[part_writer.go:163-229](../../tsdb/engine/part_writer.go#L163-L229)）：
  - `finish()` 顺序：`flushPayload` → `closeGroup` → `emitFrame` → `pool.drain()` → `storeDirectory` → 写目录 → 写 32B 尾 → 回填 80B 头。
  - `seal()` 完成后把内存里的 `pw.dir` 和 `pw.compLens` **直接移交给新 `part`** 调 `indexFrames`（第 225 行），完全不重读磁盘索引。

**读这里最容易问号脸的代码**：
- 启用 `compressPool` 并行压缩时，`pw.fastFrame` 是在 `writeOldest()` 回调 `writeFrame` 时才更新的（第 151 行），而 `pool.submit` 读取的是当前 `w.fastFrame`。也就是说在途帧还没写完时，连续提交的帧看到的是“最近刚落盘那一帧”的档位判断，不是紧挨着的上一帧。

---

### 3.10 [tsdb/engine/part_payload_writer.go](../../tsdb/engine/part_payload_writer.go)（98 行）

**职责与谁调它**：专管变长载荷表（String / Dynamic / Structure）的 `payloadRunBuffer`，被 `part_writer.go:83` 和 `part_merge_rows.go:383` 调用。

**核心逻辑**：
- 两个预估常数：`textRowOverhead = 16`（时间差、长度、标记每行预留 16B）、`textRunOverhead = 96`（每 run 预留 96B）。
- `addMemPayload`（第 22-41 行）：每次最多切 `pw.groupRows` 条，把字符串下标从 `source` 字典表里解出来塞进 `addPayload`，用完立刻 `clear(text)` 防留存字符串引用。
- `addPayload`（第 46-85 行）：
  - 若 `sid` 变了且缓冲非空，先 `flushPayload()`。
  - 按预算 `qvp.GroupTarget - g.RawLen() - 96 - r.estimated` 贪心塞行；如果某个值超过 `qvp.PayloadLimit(kind)` 直接报错。
  - **超目标单值独占行组和帧**：注意第 67 行条件 `(n > 0 || len(r.TS) > 0 || pw.g.Rows() > 0)`——如果行组和缓冲全空，哪怕第一条值就超过 `32 KiB`，也允许塞进来（`n` 变 1），接着因为 `cost >= budget` 立刻 `flushPayload()` + `closeGroup()` 独占一组并触发帧发送。
- `flushPayload`（第 87-98 行）：算剩余帧容量 `room := qvp.FrameLimit - g.RawLen() - 96 - 10*len(r.TS)` 调 `g.AddText`，完事 `clear(r.values)` 清指针。

---

### 3.11 [tsdb/engine/part_compression.go](../../tsdb/engine/part_compression.go)（104 行）

**职责与谁调它**：单次刷盘或合并期间的并发帧压缩池 `compressPool`。

**核心设计**：
- `s.workers <= 1` 直接返回 `nil`，在调用协程原地压缩（第 29-31 行）。
- **并发度与内存上界**：起 `s.workers` 个工作协程（`options.go:84` 上限 32），`jobs` 缓冲通道和 `pending` 切片容量都是 `s.workers`，所以同一时刻跨所有分区最多只有 `CompressWorkers` 个未压缩完整帧在途。
- **并行压缩、保序写出**：工作协程只干纯 CPU 的 `store.compress(job.raw, nil, job.fast)`，算完 `close(job.done)`（第 43-49 行）。`submit` 把任务追加到 `pending` 队尾；只有队满时才调 `writeOldest()` 阻塞等队头 `<-job.done` 并调 `job.writer.writeFrame`，最后把 `job.raw[:0]` 返给 `partWriter` 复用（第 52-68 行）。因此即便后提交的帧先压完，写盘顺序和目录帧号仍严格按提交顺序走。
- `newFrameEncoder`（第 81-93 行）：`WithEncoderConcurrency(1)`、`WithWindowSize(1<<20)`（1 MiB，与解码器一致）、`WithLowerEncoderMem(true)`、`WithZeroFrames(true)`，分别放进 `s.encoders`（默认档）和 `s.fastEncoders`（快速档）两个 `sync.Pool`。

**读这里最容易问号脸的代码**：
- 为什么 `worker()` 里传给 `compress` 的 `dst` 是 `nil`（第 46 行），没有复用 `comp` 切片？因为多个 `worker` 各自压完还要等队头顺序写出，每帧都要独立拿着 `job.out` 直到 `writeOldest()` 写完才释放，所以直接新分配最简单且不串帧。

---

### 3.12 [tsdb/engine/part_reader.go](../../tsdb/engine/part_reader.go)（237 行）

**职责与谁调它**：查询与合并游标共用的行组筛选和读取层。

**关键函数执行步骤**：
1. `hitsWithRows(sid, start, end, dst)`（[part_reader.go:25-48](../../tsdb/engine/part_reader.go#L25-L48)）：
   - `d.SingleSeries(sid)` 为真时（整区只有这一条序列，行组时间严格递增不重叠），直接二分 `TsHi >= start` 和 `TsLo > end`。
   - 否则先二分 `SidHi >= sid`，扫到 `SidLo > sid` 即停，逐组判时间交集。
   - **保守预估行数**：只累加被查询窗口完全覆盖且 `SidLo == SidHi == sid` 的行组行数；混合组和半覆盖组不计入预分配提示。
2. `partReader.groupData(g)`（[part_reader.go:84-110](../../tsdb/engine/part_reader.go#L84-L110)）：
   - 缓存条件：`r.frame != g.frame || r.raw == nil || (r.rawGen != 0 && r.rawGen != r.buf.rawGen)`。只要没被其他 `partReader` 借用 `readBuf` 覆写掉，同一帧内的多个行组就不用再调 `p.frame`。
   - 若 `qvp.IsShort(data)`（前两字节是 `00 00`），强校验 `r.part.shortGroups` 标志和 `qvp.ShortMatches`（第 103-108 行）。
3. `readPartSamples`（[part_reader.go:166-189](../../tsdb/engine/part_reader.go#L166-L189)）：
   - 泛型复用于 `Float64`、`Word`（Int/Bool）和 `Text`（变长）。
   - 根据 `hitsWithRows` 预分配容量时封顶 **32 MiB**（定长最多预留 `(32<<20)/16` 行，变长 `(32<<20)/24` 行）。
4. `latestPartSample`（[part_reader.go:215-237](../../tsdb/engine/part_reader.go#L215-L237)）：
   - 二分 `SidLo > sid` 找到终点 `end`，从 `end - 1` **倒序**往回扫（只要 `SidHi >= sid`），跳过 `TsHi < cutoff` 的组，调 `visitRange(..., cutoff, math.MaxInt64, true, ...)` 只取最后一点。找到第一个就立刻返回。

---

### 3.13 [tsdb/engine/part_frame.go](../../tsdb/engine/part_frame.go)（133 行）

**职责与谁调它**：提供合并游标的顺序预读缓冲 `seqReader`、单次查询复用的 `readBuf` 对象池，以及帧级读盘与解压校验 `p.frame(i, b)`。

**核心机制**：
1. `seqReader`（[part_frame.go:11-50](../../tsdb/engine/part_frame.go#L11-L50)）：包在已有 `io.ReaderAt` 外面，**不新开 OS 文件句柄**（句柄仍受归档句柄池管控）。每次未命中就一次性读 `min(cap(buf), endLimit-off)` 进缓冲。
2. `readBuf` 与 `readBufs`（[part_frame.go:53-82](../../tsdb/engine/part_frame.go#L53-L82)）：
   - 归还池时若 `cap(comp) > 1 MiB` 或 `cap(raw) > FrameLimit`（256 KiB）就直接丢弃给 GC，防止偶发大帧长期占内存。
   - **合并游标不借池，也不挂前台缓存**（`b.cache = nil`），防止大合并冲掉查询热点。
3. `p.frame(i, b)`（[part_frame.go:87-133](../../tsdb/engine/part_frame.go#L87-L133)）：
   - 先查 `b.cache.get(ref, i)`；命中直接返回缓存里的不可变字节，**不推进 `b.rawGen`**。
   - 因为目录存了每帧压缩长度，帧尾就是 `foff[i+1]`（最后一帧是 `p.dirOff`），所以一次 `ReadAt` 就能读完 `13B 帧头 + 压缩载荷`（第 102-121 行）。
   - 读盘后、调 `qvp.DecodeFrame` 前**先**执行 `b.rawGen++`（第 123 行）——就算解码中途报错，工作区可能已经被改脏了，所以必须先推进代次让其他共用 `readBuf` 的 `partReader` 失效。
   - `qvp.DecodeFrame`（`tsdb/qvp/frame.go:22-47`）校验长度、`FrameLimit`、按 `PlainFrame`/`ZstdFrame` 解出原字节并核对 `CRC32C`。成功后如果 `b.cache != nil` 再写入缓存。

---

### 3.14 [tsdb/engine/part_frame_cache.go](../../tsdb/engine/part_frame_cache.go)（117 行）

**职责与谁调它**：缓存已解压且通过 CRC 校验的不可变原始帧，供前台查询加速。默认每表上限 `4 MiB`、最多 `4096` 条（防海量极小帧撑爆 `container/list` 节点）；`FrameCacheBytes < 0` 时返回 `nil` 禁用。

**关键设计——单锁双级 LRU**：
- 单表独立模式（`c.pool == nil`）：用 `c.mu` 保护 `c.order` 和 `c.byKey`。
- 多表共享模式（`c.pool != nil`，由 `Options.StoreFrameCacheBytes` 开启）：`lockForCache()` 返回 `&c.pool.mu`（第 88-93 行），**全库所有表共用这一把锁**同时维护每表 `c.order` 和全局 `pool.order`。
- `add`（[part_frame_cache.go:61-86](../../tsdb/engine/part_frame_cache.go#L61-L86)）：
  - 单帧超过 `c.limit` 或 `pool.limit` 直接不缓存。
  - 先按表内预算和 `4096` 条上限淘汰本表最老项，再按 `pool.limit` 淘汰全局最老项——因为全库共用一把锁，这里可以直接把**别的表**的 `cacheEntry` 从它所属的 `e.owner` 里安全摘掉，没有任何锁序死锁风险。
  - `entry.payload = slices.Clone(raw)`（第 83 行），保证跟查询的 `readBuf.raw` 彻底脱钩，以后怎么覆写 `readBuf.raw` 都污染不到缓存。

**读这里最容易问号脸的代码**：
- `frameKey` 只含 `{partRef{ID, Partition}, frame}`，没有 table ID（第 9-12 行）。跨库同号 `part` 为什么不会串数据？因为 `byKey` 是**每表一份**的，`framePool` 只存双向链表 `order` 用于全局淘汰，根本不按 `frameKey` 做共享查找。

---

### 3.15 [tsdb/engine/part_merge_cursor.go](../../tsdb/engine/part_merge_cursor.go)（118 行）

**职责与谁调它**：合并时的流式行组游标 `partCursor`，每次只在内存里保留**一个行组**。

**关键结构 `mergeRun`（[part_merge_cursor.go:9-15](../../tsdb/engine/part_merge_cursor.go#L9-L15)）**：允许同一行组混排两种段：
- **直搬段**（`len(rawVals) > 0`）：直接指着只读帧缓冲 `raw` 里的 QVC 原始字节（下次 `load()` 前不可变），跳过值列解码。
- **解码段**：数值或文本抄进 `c.val.Words` / `c.val.Text`；`isTicks = true` 时 `Words` 里存的是同精度 `frameTicks` 整数刻度（不用先除成 `float64` 再乘回去）。

**核心函数 `load()`（[part_merge_cursor.go:33-80](../../tsdb/engine/part_merge_cursor.go#L33-L80)）**：
- 先记下上一个行组末尾的 `(prevSID, prevEnd)`。
- 执行 `clear(c.val.Text)` 清空旧字符串指针让 GC 及时回收（第 46 行）。
- 调 `c.decode.DecodeMergeColumns` 解析当前目录项 `c.entry`（传入 `rawMinRows`、`useTicks`、`places`）。
- 强制校验跨行组严格递增（`sid < prevSID || sid == prevSID && TS[0] <= prevEnd` 直接返回 `errCorrupt`，第 73-75 行）。

`rawRun()`（[part_merge_cursor.go:88-94](../../tsdb/engine/part_merge_cursor.go#L88-L94)）只在 `len(r.rawVals) > 0 && c.pos == 0` 时返回直搬段——只要这个 run 已经部分消费过，就绝不直搬。

---

### 3.16 [tsdb/engine/part_merge_rows.go](../../tsdb/engine/part_merge_rows.go)（414 行）

**职责与谁调它**：合并的核心引擎 `mergeRowsCancelable`，被 `table_merge.go:365` 调用。它把输入按时间排好后分两条快慢路径：

**共用准备（[part_merge_rows.go:226-267](../../tsdb/engine/part_merge_rows.go#L226-L267)）**：
- 先剔掉 `p.rows == 0 || p.maxTs < cutoff` 的空/过期区。
- 给每个游标分配 `seqReader` 顺序预读缓冲：**总预算硬封顶 `4 MiB`（`mergeReadBufMaxTotal`），单游标 `16 KiB .. 128 KiB`**（不足 16 KiB 就不挂 `seqReader`）。
- 计算 `useTicks`：仅当 `Float64 && Decimal && FrameTicks` 时启用整数刻度直通。
- 把 `active` 按 `(minTs asc, maxTs asc, seq asc, id asc)` 排序，检查是否满足**严格无重叠**（所有 `i` 都有 `active[i-1].maxTs < active[i].minTs`——哪怕只撞了一个边界时间戳也算重叠）。

**路径 A：严格无重叠快路径 `mergeNonOverlapping`（[part_merge_rows.go:157-218](../../tsdb/engine/part_merge_rows.go#L157-L218)）**：
- 对定长表打开 `rawMinRows = 256`（`mergeRawPassMinRows`）。
- 因为时间区间互不重叠，**不需要按时间戳比较去重**。直接用一个无接口装箱的 `[]uint64` 小顶堆，键打包为 **`(uint64(sid) << 32) | uint64(order)`**（`order` 是 `active` 的下标，越小时间越早）。
- 弹出堆顶 `c` 后，循环吐光 `c` 里属于当前 `sid` 的所有 run，再把 `c` 剩余的下一个 `sid` 重新压回堆。
- **跨过期线怎么处理？** 看 `emitCursorRun`（[part_merge_rows.go:111-153](../../tsdb/engine/part_merge_rows.go#L111-L153)）：
  - 若 `ts[0] >= cutoff` 且是直搬段：直接 `out.flush()` 刷空暂存，然后 `out.w.addRawValues(sid, ts, rawVals)` 原样搬走！
  - 若 `ts[0] < cutoff` 且是直搬段：**不能直搬**！调用 `c.decode.DecodeRawWords` 解开值列（第 126 行），二分找到 `first`，把 `words[first:]` 送给 `out.add` 重新编码。

**路径 B：重叠通用路径 `cursorHeap`（[part_merge_rows.go:43-90, 269-316](../../tsdb/engine/part_merge_rows.go#L43-L90)）**：
- `rawMinRows` 传 **`0`**（关闭值列直搬，因为重叠区需要行级去重）。
- 小顶堆排序优先级：**`sid` 升序 → 当前时间戳升序 → `seq` 降序 → `part.id` 降序**。所以同时间戳下堆顶永远是更新提交的那个 `part`。
- `heads.prefix(ts)`（第 73-90 行）：找次小游标（下标 1 或 2）。若 `sid` 不同或本段尾时间 `<` 次小首时间，整段吐完；否则二分切到次小首时间之前，保证至少吐 1 行（同时间戳每次只吐 1 行）。
- 配合 `mergeOutput.addRun`（[part_merge_rows.go:369-372](../../tsdb/engine/part_merge_rows.go#L369-L372)）：发现 `o.have && sid == o.sid && ts[0] == o.last`，就自动把重复时间戳的旧行切掉（`ts = ts[1:]`），保留刚才堆顶吐出的新值！
- 取消检查：重叠路径每 **64 轮**查一次 `iter&63 == 0 && cancel.Load()`（第 286 行）；无重叠路径每游标创建及每外层/单游标 run 循环查一次。

**合并输出缓冲 `mergeOutput`（[part_merge_rows.go:320-414](../../tsdb/engine/part_merge_rows.go#L320-L414)）**：
- 把同一 `sid` 的相邻碎片拼成整段再调 `AddFrameTicks` 或 `AddStoredWords`，防止每吐 1 行就拆出一堆碎 QVC run。
- 如果缓冲里攒的是 `ticks` 突然混进来一段非 `ticks`（或反过来），当场按 `math.Float64bits(float64(int64(q)) / o.scale)` 还原成 `float64` 位模式并把 `o.isTicks` 置 `false`（第 389-407 行）。

**读这里最容易问号脸的代码**：
- [part_merge_rows.go:340-345](../../tsdb/engine/part_merge_rows.go#L340-L345) `mergeOutput.flush()` 在 `len(o.TS) == 0` 时专门调了 `o.w.flushPayload()`。这是防变长表的一个隐蔽 bug：短字符串 run 还躺在 `pw.text` 缓冲里没刷进 `pw.g`，如果不先刷一下，外层 `mergePartsWithOptions` 会看到 `w.rows == 0 && w.g.Rows() == 0` 而误判“所有行都已过期”，把活数据当空分区直接吞掉！
- 为什么 `siftDownUint64` 要手写 20 行而不复用 `container/heap`？无重叠快路径下键只有 8 字节，用 `container/heap` 每次 `Push/Pop` 都要做 `*partCursor` 或整数接口装箱，手写切片堆零分配。

---

## 四、合上代码自测

1. **问**：如果 `sealLocked` 把“入 `flush.queue`”写在了“更新 `snapshot.sealed`”前面，且并发恰好卡在这里，会发生什么具体现象？
   **答**：后台 `flushLoop` 可能在 `sealLocked` 执行 `tbl.swap` 之前就跑完 `commit(m)`，此时 `removeMemtable(s.sealed, m)` 找不到 `m`；随后 `sealLocked` 把已经提交甚至被 `Detach` 的 `m` 塞进 `snapshot.sealed`，导致查询重复看到同一份数据、或者额度/内存表永久挂在快照上。

2. **问**：一张 `Float64` 表并发写了 3 个批次后，其中一处写入线程调用 `tbl.Flush()`。它等待的结束条件和共享 WAL LSN 有关系吗？如果同时还有别的协程持续写入，它会卡死追赶新写入吗？
   **答**：与共享 WAL LSN 无关。`flushThrough` 持 `write.mu` 调 `sealLocked` 后立刻快照单表 FIFO 序号 `target := tbl.flush.issued`，然后只等 `flush.completed >= target`（加上 `err`、`closing` 退出条件）。之后新写入封的新表会让 `issued` 继续往上涨，但不会影响本次 `Flush()` 返回。

3. **问**：某个 `part` 合并成功、`MANIFEST` 追加失败（比如 `sync` 报错），`mergeOneStep` 为什么不立刻删掉新生成的 `merged`？
   **答**：因为 `man.append` 可能已经把完整的替换记录落到了磁盘上，只是同步阶段报错。贸然删掉 `merged` 可能会把清单已认领的文件删丢；保持新旧归档不动，重启时由归档对账按实际生效的 `MANIFEST` 裁掉未引用的那份。

4. **问**：严格无重叠合并已经开了 `rawMinRows = 256` 直搬值列，什么情况下一个 500 行的定长 run 依然会被解码再重新编码？
   **答**：当该 run 横跨过期线 `cutoff`（`ts[0] < cutoff`）时。`emitCursorRun` 会调 `c.decode.DecodeRawWords` 解出所有值列，二分裁掉 `< cutoff` 的前缀，再走 `out.add` 重新编码。

5. **问**：为什么多表共享 `framePool` 时，两个不同表里正好都有 `{ID: 1, Partition: 10}` 的第 0 帧，却不会读串数据？为什么 `add` 淘汰别的表的缓存项不会死锁？
   **答**：`byKey` map 是每张表 `frameCache` 各自持有的，`framePool` 只维护跨表的双向链表 `order` 做全局 LRU 淘汰，不做跨表按键查找；而且启用 `framePool` 后所有表都通过 `lockForCache()` 统一只拿 `pool.mu` 这一把锁，摘除 `e.owner` 的链表节点时无需再拿第二把锁。
