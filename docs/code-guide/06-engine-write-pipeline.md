# 06. 写入流水线：从调用方入队、WAL 构帧到内存表发布

[← Store、Database 与 Table 骨架](05-engine-store-and-table.md) · [返回总目录](README.md) · [封表、刷盘、合并与数据区 part →](07-engine-flush-merge-parts.md)

## 文件清单

这 12 个文件（共 2,776 行）负责把外部传进来的各种点（浮点、整数、布尔、字符串、动态 `Unknown`、嵌套 `Structure`）校验好、送进单表接入队列、编成共享 WAL 二进制记录落盘、再原子发布进内存表供查询读取。

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/engine/table_write.go](../../tsdb/engine/table_write.go) | 203 | 浮点写入口 `Write`/`WriteBatch` 与单表写线程主流程 `ingestBlock` | 必精读 |
| [tsdb/engine/table_ingest.go](../../tsdb/engine/table_ingest.go) | 433 | 调用线程到写线程的有界接入队列（`active`/`queue`/`free`）与 `ingestLoop` | 必精读 |
| [tsdb/engine/table_wal.go](../../tsdb/engine/table_wal.go) | 283 | 共享 WAL 记录封装（尾随序列声明）、回放解码 `decodeRecord` 与 `finishStartup` | 必精读 |
| [tsdb/engine/wal_frame_float.go](../../tsdb/engine/wal_frame_float.go) | 277 | 浮点列式 WAL 子帧编解码（`frameBuilder`、`col`、`roundValue`、`decodeFrameColumns`） | 必精读 |
| [tsdb/engine/table_mem_budget.go](../../tsdb/engine/table_mem_budget.go) | 269 | 定长表内存预算 `WriteBufferBytes` 的预留、结算、回收与压力封表 | 必精读 |
| [tsdb/engine/table_memtable.go](../../tsdb/engine/table_memtable.go) | 68 | `memtable.Table` 外壳 `tableBuffer`，挂载 `maxSeq`、`payloadBytes`、`sealCharge` | 顺带看 |
| [tsdb/engine/table_write_scalar.go](../../tsdb/engine/table_write_scalar.go) | 194 | 通用 `Variant` 分发入口 `writeValueBatch` 与 Int64/Bool 子帧编解码 | 必精读 |
| [tsdb/engine/table_write_payload.go](../../tsdb/engine/table_write_payload.go) | 148 | String/Unknown/Structure 变长载荷入队、WAL 子帧与回放校验 | 必精读 |
| [tsdb/engine/table_write_prepared.go](../../tsdb/engine/table_write_prepared.go) | 495 | `SeriesRef` 预解析句柄快路径，以及 Int/Bool/String 原生零装箱批量入口 | 顺带看 |
| [tsdb/engine/compound_value.go](../../tsdb/engine/compound_value.go) | 204 | 结构表字段布局编译、规范行打包、上限校验与 1B 长度前缀回填 | 顺带看 |
| [tsdb/engine/compound_read.go](../../tsdb/engine/compound_read.go) | 95 | Unknown/Structure 紧凑载荷回读解包与 `materialize=false` 只校验模式 | 查字典 |
| [tsdb/engine/value_parse_int.go](../../tsdb/engine/value_parse_int.go) | 107 | 把十进制/十六进制数字文本按向零截断解析为 `int64` | 查字典 |

---

## 一、先建立直觉

这层解决一个很实际的问题：如果 16 个业务协程同时往一张表写点，直接抢一把大锁写内存表又写 WAL，锁竞争和零碎 `Write` 系统调用会把吞吐量打废。反过来，如果什么都扔进无限 channel 后台慢慢写，内存会炸，读者也不知道自己刚写的数据什么时候能查到。

所以 qv-lite 给每张表配了**唯一一个写线程 `ingestLoop`** 和一个**容量极小的接入队列（最多 1 个已冻结块）**：

- **调用方线程干脏活**：等库级盘预算、做整批参数校验、算 tag 哈希查 `seriesCatalog`（拿 `*series` 指针）、把入参点拷进 `ingestBlock`。
- **表写线程干串行热路径**：一把搬空队列、先往 `memtable` 写线程私有区 `wrows` 塞数据、顺手把各子帧编进复用的 `walBuf`、原地交给 `dbJournal.appendFramed` 拿回 `lsn`，**WAL 成功后**才调用 `m.Publish()` 让读者看到这一整块，然后按 `publicationProgress.advance` 唤醒正在等发布的读者。

举个具体数字例子：假设 4 个协程各自调用 `WriteBatch` 写入 100 个浮点点，表默认 `ingestBlockRows = 2048`、`coalescedFrameRows = 256`。

1. 前两个 100 行批次相继拼进 `active` 块的同一个子帧（累计 200 行 <= 256），`frameEnds = [200]`。
2. 第三个 100 行批次进来时，200 + 100 = 300 > 256，于是新开一帧，`frameEnds = [200, 300]`。
3. 此时写线程正好空着并醒来，把 `active` 冻结进 `queue` 搬走（哪怕还没攒够 2048 行）。
4. 写线程在 `walBuf` 开头空出 29B，紧跟写入两个子帧、新序列声明和定义区长度，调 `appendFramed` 拿到 `lsn=42`。
5. 接着调 `m.Publish()`、把 `active.maxSeq` 更新为 `42`、调用 `in.publication.advance(published, 42)` 唤醒等在 `publishedThrough()` 上的查询协程。

下面这张图是浮点批次从进入 `WriteBatch` 到对读者可见的完整流转（变长表和预解析句柄的入口差异见第二节表 4）：

```mermaid
flowchart TD
    A["调用方: WriteBatch(pts)"] --> B["tbl.err() 与 waitWALBudget() (库级盘预算)"]
    B --> C["整批校验: writeCutoff / ts >= 0 / len(Tag) <= maxSeriesName"]
    C --> D["reserveBatch(): 拿 ingest.mu, 等空位或写内存预算"]
    D --> E["resolveSeries(tag) 并值复制进 active ingestBlock"]
    E --> F["acceptBatch(): endBatch() 合并子帧 (<=256 行)"]
    F --> G{"pts >= blockPoints 或 textBytes >= MemtableBytes?"}
    G -- 是 --> H["freezeLocked(): active 移入 queue (maxQueued=1)"]
    G -- 否 --> I["留在 active 等后续批或写线程来取"]
    H --> J["若 !in.busy 唤醒写线程; accepted.Store(seq); 解锁 ingest.mu"]
    I --> J
    J -. 异步交接 .-> K["ingestLoop(): 拿 ingest.mu, freezeLocked, 搬走 queue 并 Broadcast"]
    K --> L["ingestBlock(): 拿 write.mu"]
    L --> M["预算表检查 GrowthHint, 超阈值先 sealLocked"]
    M --> N["m.BeginBlock(); walBuf 开头预留 29B 头"]
    N --> O["逐子帧 appendBatch / appendPayloadBatch 写 wrows 并编 walBuf"]
    O --> P["appendWALBlock(): 尾随新 sid 声明 + declLen(4B)"]
    P --> Q["dbJournal.appendFramed(): 原地填 29B 头与 CRC, 拿回 lsn"]
    Q -- 失败 --> R["tbl.fail(err); 绝不调用 Publish()"]
    Q -- 成功 --> S["m.Publish() 原子切换读前缀; active.maxSeq = lsn"]
    S --> T["若启用预算: blk.reserved -= m.Settle(); trimWriteWorkspace()"]
    T --> U["in.publication.advance(published, lsn) 唤醒等发布的查询"]
    U --> V["sealCharge >= MemtableBytes 时调 sealLocked(sealSize)"]
    V --> W["recycleLocked(): clear 并放回 free 或丢弃"]
```

> **提示**：你可能会在其他地方听过 `notifyIngest` 这个名字，但在当前真实源码里已经拆开了，没有这个函数：
> - 正常块成功发布：写线程在不持有 `ingest.mu` 时调 `in.publication.advance(published, blk.publishedLSN)`（[table_publication.go:35-42](../../tsdb/engine/table_publication.go#L35-L42)）。
> - 失败、中止或正常关表置错：持有 `ingest.mu` 时调 `in.notifyPublicationLocked()`（[table_publication.go:23-31](../../tsdb/engine/table_publication.go#L23-L31)）。
> - 查询只读 `publication.accepted.Load()` 再锁 `publication.mu` 等待，不抢 `ingest.mu`；`Flush`/`Sync`/模式变更才走 `waitIngest()` 拿 `ingest.mu` 冻结 `active`。

---

## 二、先拆最容易看晕的雷

### 雷 1：两套等待通知 + 四把锁的先后顺序

写链路里同时存在 `ingest.mu`、`ingest.publication.mu`、`write.mu`、`flush.mu`（外加结构表的 `schemaGate`）。最容易看懵的是“为什么已经有了 `ingest.cond` 还要再搞一个 `publication.changed`”以及“为什么压力封表非要绕一圈等释放 `ingest.mu`”。

原因很简单：
- 查询协程只关心“我来之前已经接收的前缀 `accepted` 发布了没”。如果查询去抢 `ingest.mu`，就会和正在解析批次、等预算的写协程互相堵。把 `publication` 单独拆出去，写线程每发完一块就通知它，写和查互不踩脚。
- `write.mu` 保护 `write.active`、`walBuf` 和 `sealLocked`；`flush.mu` 保护 `flush.queue`。如果持着 `ingest.mu` 去调 `sealForWritePressure()` 拿 `write.mu`，就和 `waitIngest`/`Flush` 的加锁顺序打架，容易死锁。

锁顺序约定（绝不能倒过来）：

```mermaid
flowchart LR
    SG["schemaGate.RLock (仅结构表)"] --> IN["ingest.mu"]
    IN --> PUB["ingest.publication.mu"]
    W["write.mu"] --> F["flush.mu"]
    W --> M["memtable.Table.mu (内部)"]
```

还有个隐蔽点：`ingest.cond` 在启用 `WriteBufferBytes` 时是**写线程和所有等待预算的调用方共用的**！所以 `wakeIngestLocked()` 在有预算时必须 `Broadcast()` 而不是 `Signal()`，否则可能误叫醒另一个同样在等预算的写协程，真正能排干数据的写线程反而继续睡死（[table_ingest.go:211-220](../../tsdb/engine/table_ingest.go#L211-L220)）。

### 雷 2：一条共享 WAL 记录里到底装了啥字节

所有整数都是小端（Little Endian）。写线程在 `walBuf` 开头空出 29B 帧头，往后依次追加子帧、首次引用的序列声明、最后放 4B 定义区长度。**为什么把序列定义区放末尾而不是放开头？** 因为写端顺着往后 `append` 不用回填长度；回放时直接从记录倒数 4 字节跳过去先还原 `sid -> tag`，再回头解子帧。

整条共享 WAL 帧的字节布局（头部定义核对自 [shared_wal.go:15-24](../../tsdb/wal/shared_wal.go#L15-L24) 与 [wal.go:24](../../tsdb/wal/wal.go#L24)）：

```text
+---------------------------------- 29B 共享 WAL 帧头 (appendFramed 原地回填) ----------------------------------+
| n(4B) | crc32c(4B) | type=3(1B) | lsn(8B) | tableID(4B) | schemaRev(4B) | ^n(4B)                              |
+-------+------------+------------+---------+-------------+---------------+-------------------------------------+
  n = len(frame)-8     覆盖[8:]                                             防伪造长度吞后续记录

+-------------------------------------- Payload (table_wal.go 拼接) --------------------------------------------+
| [len u32 | 子帧 1] [len u32 | 子帧 2] ... | [sid u32 | tagLen u32 | tag]* | [declLen u32]                     |
+-------------------------------------------+-------------------------------+-----------------------------------+
  len 不含自身 4B                            按 sid 严格连续递增声明          记录末尾倒数 4B，指明定义区字节数
```

子帧本身分三种格式（浮点没有 `kind` 字节，Int/Bool/变长共用同一个子帧头）：

```text
1) 浮点列式子帧 (wal_frame_float.go, 无 kind 字节):
   [base varint] [rows uvarint] [flags u8] [scale u8?]
   [sid deltas varint * rows]
   [time deltas varint * rows?]           <-- 若 flags 置位 colTimeSame(1) 则整列省略
   [raw 位图 ceil(rows/64)*8B?]           <-- 仅当 colScaled(2) 和 colRaw(4) 同时置位才出现
   [定标值 zigzag varint * scaled行数?]   <-- colScaled(2)
   [原始 IEEE 754 8B * raw行数?]          <-- colRaw(4)

2) Int64 / Bool 子帧 (table_write_scalar.go):
   [kind u8] [flags u8(仅 colTimeSame)] [base varint] [rows uvarint]
   [sid deltas varint * rows] [time deltas varint * rows?]
   Int64 值区: [zigzag varint * rows]
   Bool  值区: [位图 ceil(rows/8)B]       <-- 尾字节超出 rows 的高位必须全 0

3) String / Unknown / Structure 子帧 (table_write_payload.go):
   [kind u8] [flags u8(仅 colTimeSame)] [base varint] [rows uvarint]
   [sid deltas varint * rows] [time deltas varint * rows?]
   值区: [byteLen uvarint | payload bytes] * rows
```

### 雷 3：三个长得很像的预算/阈值彻底分清

很多人一上来会把 `WALBudgetBytes`、`WriteBufferBytes`、`MemtableBytes` 搅成一锅粥。它们管的东西完全不同：

| 配置项 | 管的是什么 | 作用范围 | 默认值 / 下限 | 触发后的动作 |
| --- | --- | --- | --- | --- |
| `WALBudgetBytes` | **磁盘** `wal/` 目录保留字节 | 整个命名库，所有表 | 默认 256 MiB（75% 软水位开始催刷表） | `waitWALBudget()` 在拿任何表锁前阻塞调用方，防止卡住刷盘释放日志段 |
| `WriteBufferBytes` | **内存**（接入块 + 固定 `workspace` + 仍被引用的内存表） | 单张**定长表**（Float/Int/Bool）；变长表在 `openTable` 里强行置 `0` 禁用 | `0`（禁用）；启用则下限 `64 KiB` | `reserveWriteBlock()` 阻塞等待并置 `pressure=true`；额度在写完块后移交内存表，最后一份引用归零时归还 |
| `MemtableBytes` | 活动表结构容量 + 变长正文**软阈值** | 单表；变长表还借它当单块接入字节上限（`ingestTextLimit`）和 `walBuf` 释放阈值 | 默认 `32 MiB` | 发布后 `sealCharge >= MemtableBytes` 就封表；预算表另外在写块前用 `GrowthHint` 预判一次翻倍 |

`WriteBufferBytes` 里的每一分钱（`stats.Used`）是怎么流转的：

```mermaid
stateDiagram-v2
    [*] --> 固定工作区: "newWriteBufferBudget(): 预扣 workspace = min(limit/16, 512KiB)"
    固定工作区 --> 接入块预留: "reserveWriteBlock(): + n*RowReservation (+ 新块 slotSlack + 切片开销)"
    接入块预留 --> 内存表名下: "ingestBlock 结束: blk.reserved -= m.Settle()"
    接入块预留 --> 归还池子: "recycleWriteBlock(): 退回未用余量; 仅留<=1个常规空闲块(仍计入 Used)"
    内存表名下 --> 封表退差额: "sealLocked(): 调 m.SealBudget() 退回未用扩容预留"
    封表退差额 --> 引用归零归还: "commit 释放刷盘引用 + 全部旧 snapshot.release() 后归还剩余 writeBytes"
    引用归零归还 --> 固定工作区
    固定工作区 --> [*]: "closeWriteBuffer(): 释放 free 块并退回 workspace"
```

### 雷 4：4 条写路径横向对比

外部虽然有十几个 `Write*` 方法，实际只走 4 份代码路径：

| 文件 | 适用表类型 | 入口方法 | 传参形态 | 是否预解析 `sid` | 校验/转换特点 |
| --- | --- | --- | --- | --- | --- |
| `table_write.go` | Float64 | `Write`、`WriteBatch` | `Point`（原生 `float64`） | 否，入队后 `resolveSeries` | 舍入放到写线程，允许 NaN/Inf（落 raw 区） |
| `table_write_prepared.go` | 全部 6 种 | `WriteRef`、`WriteBatchRefs`、`writeIntBatch(Refs)`、`writeBoolBatch(Refs)`、`writeStringBatch(Refs)`、`writeValueBatchRefs` | `*RefPoint` 或原生 `*Point` | `*Refs` 路径免哈希查表（重开后按名重绑） | `Ref.valid` 放最前拦非法句柄；`String` 入队做 `strings.Clone` |
| `table_write_scalar.go` | 通用入口（实际编解码仅 Int64/Bool） | `writeValueBatch` | `ValuePoint`（`variant.Variant`） | 否 | 结构表先拿 `schemaGate.RLock()`；变长表直接转交 `enqueuePayload`；定长表调用 `valueWord` |
| `table_write_payload.go` | String/Unknown/Structure | `enqueuePayload`（由 `writeValueBatch` 调用） | `ValuePoint` | 否 | 先整批编码成 `[]string` 再算 `size` 入队；String 必须 `strings.Clone`；Structure 经 `compoundEncoder.pack` |

---

## 三、逐文件精读

下面按最顺眼的阅读顺序，把 12 个文件全部拆开看。

### 1. `tsdb/engine/table_memtable.go`（68 行）

这文件就是个薄壳，把 `tsdb/memtable.Table` 和表引擎自己关心的水位、计数、计时打包进 `tableBuffer`。

**关键结构体 `tableBuffer`**（[table_memtable.go:20-34](../../tsdb/engine/table_memtable.go#L20-L34)）：

| 字段 | 存什么 | 谁改 / 哪把锁保护 |
| --- | --- | --- |
| `memtable.Table` | 底层序列槽位、行数组（16B/行无指针 `Row{TS, Word}`）、变长文本池 `wtexts`/`texts`、预算引用计数 `writeRefs` | 写线程独占写，发布时拿内部 `Table.mu` |
| `payloadBytes` | 变长字符串正文总字节数（`CapacityBytes()` 已含 16B 字符串头，不含正文） | 写线程在 `appendPayloadBatch` / `replayPayloadFrame` 经 `addPayload` 累加 |
| `views` / `sealedBytes` / `retired` | 统计视图占用 | 仅在 `statsMu` 下访问 |
| `liveRows` | 本次开表后新发布的行数（不含启动回放行） | 写线程在 `ingestBlock` 累加 |
| `maxSeq` | 本内存表覆盖的最高共享 WAL LSN（提交 L0 时用作 MANIFEST 水位） | 写线程在 `appendWALBlock` 或回放 `decodeRecord` 推进 |
| `created` | 创建时间（供后台 `ageLoop` 检查 `FlushInterval`） | `newMemtable()` 初始化 |
| `sealedAt` / `sortNanos` | 封表单调纳秒时刻与刷盘排序耗时 | 封表和刷盘线程 |

**核心方法**：
- `sealCharge(capacity int64)`（[table_memtable.go:38-40](../../tsdb/engine/table_memtable.go#L38-L40)）：直接返回 `capacity + m.payloadBytes`。它故意只算**当前活动代**，不扣封存表也不扣旧快照——否则慢查询钉住一份旧快照，新活动代每次写一点就会误触发小表封存。
- `newActiveMemtable()`（[table_memtable.go:50-57](../../tsdb/engine/table_memtable.go#L50-L57)）：启用 `WriteBufferBytes` 时调 `memtable.New(tbl.write.budget.slotLimit)`，用缩小的槽位块上限防止小预算被一个没填满的尾块吃光。
- `append` / `appendWord`（[table_memtable.go:61-67](../../tsdb/engine/table_memtable.go#L61-L67)）：仅在单线程回放时使用，转调 `RestoreFloat`/`Restore`，写完直接发布读前缀。

---

### 2. `tsdb/engine/table_write.go`（203 行）

全链路主干骨架：上面接调用方 `WriteBatch`，下面接表写线程 `ingestBlock`。

**关键结构体 `tableWrite`**（[table_write.go:25-34](../../tsdb/engine/table_write.go#L25-L34)）：

| 字段 | 存什么 | 谁改 / 哪把锁保护 |
| --- | --- | --- |
| `mu` | 序列化 `ingestBlock`、封表 `sealLocked`、压力封表 `sealForWritePressure` | 自身就是锁 |
| `active` | 当前活动 `*tableBuffer` | 持 `mu` 替换（封表时） |
| `walBuf` | 单表唯一复用的共享 WAL 构帧缓冲（开头预留 29B 头） | 运行期持 `mu`（恢复阶段单线程独占） |
| `frame` | 复用的 `frameBuilder` 列式编码工作区 | 同上 |
| `precMul` | `10^FloatPrecision`，`0` 表示保持原始 `float64` 位 | 建表初始化，只读 |
| `budget` | `*writeBufferBudget`（仅定长表启用） | 内部额度在 `ingest.mu` 下改 |

**调用方入口 `WriteBatch(pts []Point)`**（[table_write.go:47-74](../../tsdb/engine/table_write.go#L47-L74)）：
1. 空切片直接 `return nil`。
2. 先 `tbl.err()` 拦截已失败/已关闭的表。
3. 调 `tbl.waitWALBudget()`（转调 `tbl.owner.journal.admitTracked(&tbl.progress.wal)`，[table_write.go:78-80](../../tsdb/engine/table_write.go#L78-L80)）。这一步**没拿任何表锁**，所以卡在磁盘水位时不会把负责刷盘清 WAL 的协程堵死。
4. 读 `writeCutoff()`（取 `view.current.Load().expireBefore` 和 `now - Retention` 较大值，[table_write.go:84-90](../../tsdb/engine/table_write.go#L84-L90)），逐点检查过期、`Timestamp < 0`、`uint64(len(Tag)) > maxSeriesName`（`math.MaxUint32 - 4`）。
5. 全部通过后才调 `tbl.enqueue(pts)`，保证不会留半批在队列里。

**表写线程主流程 `ingestBlock(blk *ingestBlock)`**（[table_write.go:98-159](../../tsdb/engine/table_write.go#L98-L159)）：
全程持有 `write.mu`，保证整块原子落在同一张活动内存表上，不会把没发布的批次切到两代里。
1. **溢出翻倍预检查**（[table_write.go:106-120](../../tsdb/engine/table_write.go#L106-L120)）：如果 `m.GrowthHint() > 0`（只有启用 `WriteBufferBytes` 且已有 `cap > SmallRows(4)` 的溢出数组接近翻倍时才非 0），算 `gap = MemtableBytes - activeCapacity.Load()`；一旦 `hint >= gap`，逐点调 `m.CountGrowth(&blk.pts[i].s.Series)` 扣减翻倍增量，扣到 `<= 0` 就**提前 `sealLocked(sealSize)`** 换张空表再接整块。
2. **预留 29B 头并逐子帧追加**（[table_write.go:121-135](../../tsdb/engine/table_write.go#L121-L135)）：调 `m.BeginBlock()`；若 `len(blk.frameEnds) > 0` 先在 `walBuf` 开头填 29B 全零 `hdr`；按 `frameEnds` 切分，有 `blk.texts` 走 `appendPayloadBatch`，否则走 `appendBatch`。
3. **先 WAL 后 Publish**（[table_write.go:138-150](../../tsdb/engine/table_write.go#L138-L150)）：
   - `appendWALAndPublish(m)`（[table_write.go:187-203](../../tsdb/engine/table_write.go#L187-L203)）：如果 `len(walBuf) <= 29`（空块）直接清空返回；否则先调 `appendWALBlock(m.Touched())` 落共享 WAL，失败直接 `return err`，**绝不调 `Publish()`**！成功后调 `m.Publish()`、重算 `CapacityBytes()` 更新 `tbl.activeCapacity`、调 `tbl.chargeActive(m.sealCharge(capacity))` 上报库/Store 资源管理器，最后重置 `walBuf = walBuf[:0]`。
   - **结算预算必须排在判断 `err != nil` 之前**（[table_write.go:139-146](../../tsdb/engine/table_write.go#L139-L146)）：即使 `appendWALBlock` 失败了，行数据其实已经塞进 `m` 的私有 `wrows` 了，所以只要 `tbl.write.budget != nil`，无论成功失败都必须 `blk.reserved -= m.Settle()` 把额度从块账上移交给内存表并调 `trimWriteWorkspace()`。
   - 成功后捕获 `blk.publishedLSN = m.maxSeq`，累加 `m.liveRows`、`tbl.progress.published`、`tbl.progress.batches`。
4. **发布后容量封表**（[table_write.go:154-157](../../tsdb/engine/table_write.go#L154-L157)）：复用刚算好的 `tbl.activeCapacity.Load()`，若 `m.sealCharge(...) >= tbl.opts.MemtableBytes` 就调 `sealLocked(sealSize)`。

**浮点子帧函数 `appendBatch`**（[table_write.go:163-182](../../tsdb/engine/table_write.go#L163-L182)）：
- 非 `Float64` 表直接转交 `appendScalarBatch`。
- `Float64` 表在这里才做十进制舍入（不拖累调用线程分配切片）。
- 累加 `m.Rows += len(pts)`、`m.Bytes += int64(len(pts)) * 16`。

**读这里最容易问号脸的代码**：
1. **精度 8–19 为什么先舍入又标成 `raw`？** 看 [table_write.go:168,174](../../tsdb/engine/table_write.go#L168-L174)：`walScaleFits := tbl.opts.FloatPrecision <= maxScale`（`maxScale = 7`）。传给 `f.add` 的标志是 `scaled && walScaleFits`，因为 WAL 浮点子帧的 `scale` 字段设计上限是 7 位小数；所以 8–19 位精度先按 `precMul` 舍入，再强制存 8B IEEE 754 原始位，保证回放逐位一致。
2. **为什么 `writeCutoff()` 不加锁直接读 `view.current.Load()`？** 看 [table_write.go:83-84](../../tsdb/engine/table_write.go#L83-L84)，前提是 `closeFiles` 必须保留一个空快照而不是置 `nil`，否则并发写会直接空指针 panic。
3. **为什么 `appendWALAndPublish` 里 `m.Publish()` 前已经算完了 `walBuf`？** 因为 `m.Append(..., true)` 写的是 `wrows`（写线程私有），`m.Touched()` 只列出本块触及的序列；`appendWALBlock` 用 `m.Touched()` 登记新序列声明，WAL 返回无误后才一次 `m.Publish()` 推进读前缀。

---

### 3. `tsdb/engine/table_ingest.go`（433 行）

管理调用方到单表写线程的有界交接。核心常量 `coalescedFrameRows = 256`（[table_ingest.go:31](../../tsdb/engine/table_ingest.go#L31)）。

**关键结构体 `ingestBlock` 与 `ingest`**（[table_ingest.go:44-99](../../tsdb/engine/table_ingest.go#L44-L99)）：

| 结构体.字段 | 存什么 | 谁改 / 保护锁 |
| --- | --- | --- |
| `ingestBlock.publishedLSN` | 本块写完 WAL 后从活动代 `maxSeq` 捕获的 LSN | 写线程独占 |
| `ingestBlock.pts` / `texts` | 值复制的 `ingestPoint` 与变长载荷（一一对应） | 调用方持 `ingest.mu` 追加，写线程消费后清空 |
| `ingestBlock.textBytes` | 准入估算的变长内存（`ingestPoint` + 字符串头 + 正文） | `acceptBatch` 在 `ingest.mu` 下累加 |
| `ingestBlock.frameEnds` | `pts` 中各 WAL 子帧结束下标（左闭右开） | `endBatch()` 维护 |
| `ingestBlock.batches` | 本块打包的完整用户批次数 | `endBatch()` 递增 |
| `ingestBlock.reserved` | 仍挂在这块账上的表级内存预算 | `reserveWriteBlock` 加，`ingestBlock` 结算减，`recycleWriteBlock` 退 |
| `ingest.active` / `queue` / `free` | 攒批块 / 已冻结待取块（`maxQueued=1`）/ 空闲复用块池 | `ingest.mu` |
| `ingest.seq` / `done` | 累计已接收批次数 / 累计已处理并发布批次数 | `ingest.mu` |
| `ingest.publication` | 供查询独立等待的发布进度（含 `accepted` 原子计数与 `changed` 条件变量） | `accepted` 在 `ingest.mu` 内存，其余受 `publication.mu` 保护 |
| `ingest.err` / `fail` | `err` 对外快速拒写（含 `ErrClosed`）；`fail` 只记写线程真实错误 | `ingest.mu` |
| `ingest.busy` | 写线程是否醒着（醒着时休眠前必再查一次 `active`） | `ingest.mu` |

**生产端流程**：
- `enqueue`（[table_ingest.go:111-121](../../tsdb/engine/table_ingest.go#L111-L121)）：先 `reserveBatch(len(pts), 0)`，成功后再循环调 `resolveSeries` + 追加点，最后 `acceptBatch`。**注意 `reserveBatch` 到 `acceptBatch` 之间调用方一直持有 `ingest.mu`**（[table_ingest.go:132-136](../../tsdb/engine/table_ingest.go#L132-L136)）；如果 `reserveBatch` 失败返回，它已经在内部解过锁了。
- `reserveBatch(n, textBytes)`（[table_ingest.go:140-162](../../tsdb/engine/table_ingest.go#L140-L162)）：
  - 有 `budget`：转交 `reserveWriteBlock(n)`。
  - 无 `budget`：等 `len(queue) < maxQueued(1)`（放行时 `queue` 必为空，所以后面 `freezeLocked` 绝不会把 `queue` 撑到 2）；若 `needNewIngestBlock` 为真，先 `freezeLocked()` 再 `takeBlockLocked(n)`。
- `needNewIngestBlock` vs `shouldFreezeIngestBlock`（[table_ingest.go:169-209](../../tsdb/engine/table_ingest.go#L169-L209)）：
  - **追加前**用 `>` 检查 `len(blk.pts)+n > cap(blk.pts)` 或 `blk.textBytes+textBytes > ingestTextLimit()`（`tbl.opts.MemtableBytes`），防止锁内扩容切片或撑超变长软上限。
  - **追加后**用 `>=` 检查 `len(blk.pts) >= blockPoints` 或 `blk.textBytes >= ingestTextLimit()`，攒够了就立刻冻结发走。单批超过 `blockPoints`（默认 2048）时会独占一个块，绝不拆批。
- `acceptBatch`（[table_ingest.go:185-201](../../tsdb/engine/table_ingest.go#L185-L201)）：累加 `textBytes`、`endBatch()` 维护子帧边界（<= 256 行并入上一帧）、按需冻结、仅在 `!in.busy` 时唤醒写线程、更新 `accepted` 计数并解锁 `ingest.mu`。

**消费端 `ingestLoop`**（[table_ingest.go:250-349](../../tsdb/engine/table_ingest.go#L250-L349)）：
1. 锁 `ingest.mu`，**休眠前先调一次 `freezeLocked()`**；如果没块、未关闭、且没有 `budget.pressure`，置 `busy = false` 并 `cond.Wait()`；醒来置 `busy = true` 并再 `freezeLocked()`。
2. 一把搬走整个 `in.queue` 并置 `nil`；只要 `len(blocks) > 0` 就**立刻 `in.cond.Broadcast()`**，放行调用方去解析下一块，和当前块写 WAL 并行！
3. 如果 `in.abort`（仅模拟崩溃测试用）：直接丢块推进 `done`、`notifyPublicationLocked()`、回收块并退出。
4. 记录 `pressure` 标记并清零，**在调 `ingestBlock` 和 `sealForWritePressure` 之前先释放 `ingest.mu`**。
5. 逐块调用 `tbl.ingestBlock(blk)`；只要某块失败，后续块跳过写入，但仍会统计点数一起在末尾减掉 `in.pending`、加 `in.done`。**每成功一块**就立刻调 `in.publication.advance(published, blk.publishedLSN)` 唤醒读者。
6. 重新拿 `ingest.mu`：推进 `in.done`/`in.pending`；失败时写 `in.fail`/`in.err`、置 `in.closing = true`、调 `in.notifyPublicationLocked()`；回收块；若 `len(blocks) > 0` 且有预算，清掉 `b.pressure = false` 并 `Broadcast()`；解锁后若 `pressure && len(blocks) == 0` 才调 `tbl.sealForWritePressure()`，失败则调 `tbl.fail(failed)`。

**屏障函数**（[table_ingest.go:396-433](../../tsdb/engine/table_ingest.go#L396-L433)）：
- `waitIngest()`：供 `Flush`、`Sync`、模式变更使用。拿 `ingest.mu`，捕获 `target := in.seq`，必要时主动冻结 `active` 并唤醒写线程，等 `in.done >= target || in.fail != nil`。
- `stopIngest()`：供 `Close` 使用。置 `in.closing = true`，若 `in.err == nil` 置 `ErrClosed` 并 `notifyPublicationLocked()`，排干 `target` 后返回的是 **`in.fail`**（刻意忽略正常关表的 `ErrClosed`）。

**读这里最容易问号脸的代码**：
1. **`recycleLocked` 的已知不对称**（[table_ingest.go:371-387](../../tsdb/engine/table_ingest.go#L371-L387)）：预算路径（`recycleWriteBlock`）和变长表分支都会丢弃 `cap > blockPoints` 的一次性大块；**无预算的定长表分支没有检查 `cap`**，最多会把 2 个超大块一直留在 `in.free` 里复用！另外变长表回收时必须 `clear(blk.texts)`，否则字符串引用会钉死已移交内存表的旧文本阻止 GC。
2. **`endBatch()` 里那句 `if n > 1 { start = b.frameEnds[n-2] }`**（[table_ingest.go:54-67](../../tsdb/engine/table_ingest.go#L54-L67)）：`n == 1` 时 `start` 保持为 `0`，表示上一帧从头开始；如果 `end - start <= 256`，就把 `frameEnds[n-1]` 直接改大到 `end`，把两个小批并成一帧以省子帧头。
3. **为什么 `pressure && len(blocks) == 0` 才调 `sealForWritePressure()`？** 如果本轮刚刚处理完块（`len(blocks) > 0`），块预留已经结算完毕，先唤醒等待者重新算额度（顺手清掉 `b.pressure = false`），避免拿着结算前的陈旧信号把表封碎。

---

### 4. `tsdb/engine/table_mem_budget.go`（269 行）

专门管定长表（Float/Int/Bool）的 `Options.WriteBufferBytes`。**变长表在 [table.go:160-162](../../tsdb/engine/table.go#L160-L162) 被强制把 `WriteBufferBytes` 置 0 禁用**，因为变长文本长度不固定，改用 `MemtableBytes` 作为单接入块软上限更直白。

**常量与公式**（[table_mem_budget.go:37-76](../../tsdb/engine/table_mem_budget.go#L37-L76)）：
- 预算下限：`64 << 10`（64 KiB），否则报 `ErrWriteBufferOptions`。
- `workspace = min(limit/16, 512<<10)`（固定 WAL 构帧工作区，建表时直接计入 `Used` 和 `Peak`）。
- `walReaderWorkspace = 8 << 10`（8 KiB，预留给两阶段回放解码读缓冲）。
- `slotLimit = int(min(limit/4096, memtable.ChunkSlots))`（`ChunkSlots = 128`），小预算把每个槽位块缩小。
- `slotSlack = int64(slotLimit-1) * (memtable.SlotBytes + memtable.SmallBytes)`（给一块未满的尾部槽位块和小数组块留余量，防高基数短序列超发）。
- `bufferTransientBytes = 256`、`bufferIngestBytes = 32`、`bufferRowReservation = memtable.ReservationPerRow + 256`。
- `maxBatchRows = min((limit - workspace - walReaderWorkspace - slotSlack) / (bufferRowReservation + bufferIngestBytes), math.MaxInt32/128)`。单批超过它直接报 `ErrWriteBatchTooLarge`。

**核心函数按调用顺序**：
1. `reserveWriteBlock(n)`（[table_mem_budget.go:101-141](../../tsdb/engine/table_mem_budget.go#L101-L141)）：调用方已持有 `ingest.mu`。在循环里检查 `in.err` 和 `tbl.err()`；计算 `need = estimateBlockNeed(...)`（`n * bufferRowReservation`，若要新开块再加 `slotSlack`，若无法复用 `in.free[0]` 再加 `capacity * 32`）。只有 `need <= Limit - Used && len(in.queue) < maxQueued` 才一口气换块记账返回；否则调 `waitForWriteBudgetLocked`。
2. `takeReusableWriteBlockLocked(n)`（[table_mem_budget.go:145-157](../../tsdb/engine/table_mem_budget.go#L145-L157)）：预算模式下的 `in.free` 最多只留 1 个块；如果它的 `cap(spare.pts) < n`，**立刻丢弃并把 `spare.reserved` 从 `Used` 里退掉**，防旧小块挡住大批。
3. `waitForWriteBudgetLocked(outOfBudget)`（[table_mem_budget.go:175-189](../../tsdb/engine/table_mem_budget.go#L175-L189)）：若是队列满而不是没预算，只等 `progress.queue.wait`；若是没预算，把 `b.pressure = true` 并 `Broadcast` 叫醒写线程，然后 `Waiting++` 睡在 `progress.memory.wait` 上。
4. `recycleWriteBlock(blk)`（[table_mem_budget.go:196-208](../../tsdb/engine/table_mem_budget.go#L196-L208)）：先从 `Used` 减去 `blk.reserved`（此时已经扣掉了转交给内存表的 `m.Settle()`，退掉的就是多余预留）；如果 `!in.closing && len(in.free) == 0 && cap(blk.pts) <= in.blockPoints`，清掉切片内容，把底层切片额度 `cap(pts) * 32` 重新记回 `Used` 留在 `in.free`。
5. `trimWriteWorkspace()`（[table_mem_budget.go:211-217](../../tsdb/engine/table_mem_budget.go#L211-L217)）：块结算完检查 `walBuf + sid + time + vals + raw + mask*8` 总 `cap`，超过 `workspace` 就直接置 `nil` 丢弃重建。
6. `sealForWritePressure()`（[table_mem_budget.go:222-231](../../tsdb/engine/table_mem_budget.go#L222-L231)）：拿 `write.mu` → 拿 `flush.mu`，看 `running || len(queue) > 0`；只要刷盘已在排水，就**不封表**，否则调 `tbl.sealLocked(sealMemory)`。
7. `releaseWriteMemtable(m)` / `returnWriteBuffer(n)`（[table_mem_budget.go:235-248](../../tsdb/engine/table_mem_budget.go#L235-L248)）：`flush` 任务在 `commit(m)` 提交完 L0 后释放一份引用（[table_flush.go:242-248](../../tsdb/engine/table_flush.go#L242-L248)），每个查询快照在 `release()` 归零时各释放一份（[table_snapshot.go:47-51,92-95](../../tsdb/engine/table_snapshot.go#L92-L95)）。**只有 `m.Release()` 把 `writeRefs` 减到 0 时**才会返回剩余 `writeBytes` 并 `Broadcast` 唤醒等待写入的协程。
8. `closeWriteBuffer()`（[table_mem_budget.go:259-269](../../tsdb/engine/table_mem_budget.go#L259-L269)）：关表时丢弃 `walBuf`/`frame`、退还 `in.free` 里的切片额度、再退还 `workspace`。

**读这里最容易问号脸的代码**：
1. **为什么 `sealLocked` 时还要退一次 `m.SealBudget()`？** 封存后表不再扩容，所以 [memtable/budget.go:86-91](../../tsdb/memtable/budget.go#L86-L91) 把“为下一次翻倍提前收取但没用到的预留”先退回，剩下历代真实分配的数组等刷盘与旧读者都退出再退。
2. **为什么小块被 `takeReusableWriteBlockLocked` 丢弃后不用重新判断 `need`？** 因为紧接着 [table_mem_budget.go:120](../../tsdb/engine/table_mem_budget.go#L120) 传进 `estimateBlockNeed` 的 `reuseSpare` 是 `false`，会重新把新分配切片的 `capacity * 32` 算进 `need`，再和刚扣减后的 `Limit - Used` 比较。

---

### 5. `tsdb/engine/table_wal.go`（283 行）

衔接单表与库级共享 WAL `dbJournal`，负责启动衔接、封装序列声明、和恢复解码。

**启动与收尾**：
- `prepareReplay()`（[table_wal.go:33-43](../../tsdb/engine/table_wal.go#L33-L43)）：先 `tbl.series.f.Sync()` 确保上一次写完 `SERIES` 记录已落盘，再算 `replay.cutoff = max(man.expireBefore, now - Retention)`。
- `finishStartup()`（[table_wal.go:46-68](../../tsdb/engine/table_wal.go#L46-L68)）：清空 `tbl.replay = nil` 释放回放临时状态；置 `tbl.nextDeclared = tbl.series.nextID.Load()`；若有 `Retention` 跑一次 `Expire(cutoff)`；如果回放结束时活动代 `sealCharge >= MemtableBytes`，先移入封存队列（`sealReplay`）；最后 `tbl.startWorkers()` 起后台协程。

**写入封装 `appendWALBlock(touched []*seriesBuf)`**（[table_wal.go:90-163](../../tsdb/engine/table_wal.go#L90-L163)）：
1. 遍历 `m.Touched()`，跳过 `s.ID < tbl.nextDeclared` 的老序列。
2. **预算表的快跳路径**（[table_wal.go:101-110](../../tsdb/engine/table_wal.go#L101-L110)）：如果启用了 `WriteBufferBytes`，且遇到**跳号**（`s.ID > nextDeclared`）或声明区总长超出了可用声明预算（`len(touched)*(256/4) + workspace/2`），直接调 `tbl.series.persist()` 把已分配的 `SERIES` 文件前缀同步落盘、把 `nextDeclared` 推到最新然后 `break`！免得补声明一大堆预注册名把写缓冲撑爆。
3. **无预算表的跳号补齐**（[table_wal.go:112-126](../../tsdb/engine/table_wal.go#L112-L126)）：如果 `PrepareTag(s)` 提前注册了某些暂时没写的 tag 导致 `s.ID > nextDeclared`，调 `tbl.series.byID()` 把中间缺的 ID 按顺序全部调 `appendSeriesDecl`（`sid u32 | tagLen u32 | tag`）补进去。
4. 校验总长度不超过 `math.MaxUint32 - (wal.SharedFrameHeaderSize - 8)`，末尾追加 `declLen u32`。
5. 调 `tbl.owner.journal.appendFramed(tbl.id, revision, buf)`（[database_journal.go:127-137](../../tsdb/engine/database_journal.go#L127-L137)）——它内部在 `wal.Shared.AppendFramed` 里原地填 29B 帧头和 CRC32C、零拷贝追加进当前段文件，返回 `lsn`。
6. 成功后写 `tbl.write.active.maxSeq = lsn`。
7. **变长表大缓冲回收**（[table_wal.go:156-160](../../tsdb/engine/table_wal.go#L156-L160)）：变长表若 `int64(cap(buf)) > tbl.ingestTextLimit()`（即 `MemtableBytes`），立刻释放 `walBuf` 和 `frame`。

**恢复回放 `decodeRecord`**（[table_wal.go:175-246](../../tsdb/engine/table_wal.go#L175-L246)）：
1. 检查 `lsn > watermark && lsn > active.maxSeq && len(payload) >= 4`。
2. 读倒数 4B 得到 `declLen`，切成子帧区 `payload[:split]` 和定义区 `payload[split:end]`。
3. 调 `restoreSeriesNames`（[table_wal.go:251-268](../../tsdb/engine/table_wal.go#L251-L268)）：已有 ID 检查名字一致，新 ID **严格要求 `nextID == id` 且名字未重复**，否则直接报 `errCorrupt`。
4. 启用预算时先调 `replayRows` 统计整条记录行数，若 `!validateOnly` 还要先 `reserveReplay(rows)`。
5. 按 `tbl.kind` 逐子帧解码：`Float64` 走 `decodeFrameColumns`；`String`/`Dynamic`/`Structure` 走 `replayPayloadFrame`；其他（`Int64`/`Bool`）走 `decodeScalarFrame`。
6. 如果 `validateOnly=true`（启用 `WriteBufferBytes` 首轮扫描），只校验不写入也不改 `maxSeq`；否则预算表 `b.add(active.Settle())`，最后**不管本块数据是不是全过期，都必须 `active.maxSeq = lsn`**，保证下次检查点覆盖这条 LSN。

**读这里最容易问号脸的代码**：
1. **为什么 `appendWALBlock` 在 `lsn` 写完后还要保留 `tbl.write.walBuf = buf`？** 因为 `appendSeriesDecl` 可能触发了切片扩容，不回写 `tbl.write.walBuf` 下一次就丢掉了复用的大底层切片（不过随后 `appendWALAndPublish` 会切 `[:0]`）。
2. **`validateOnly` 存在是为了什么？** 启用 `WriteBufferBytes` 时必须做两阶段恢复（见 [table_mem_budget_recovery.go:14-24](../../tsdb/engine/table_mem_budget_recovery.go#L14-L24)）：首轮 `validateOnly=true` 只验 CRC 和序列连续性不刷盘，防止日志尾部半截损坏时提前提交前缀。

---

### 6. `tsdb/engine/wal_frame_float.go`（277 行）

浮点列式 WAL 子帧编解码器。不攒行切片再二次遍历，而是边追加行边往 4 列缓冲写字节。

**常量与核心数据结构**：
- 标志位：`colTimeSame = 1`、`colScaled = 2`、`colRaw = 4`、`colFlags = 7`。
- 定标上限：`maxScaled = 1 << 53`（`float64` 无损表示整数的边界）、`maxScale = 7`、`pow10 = [8]float64{1..1e7}`。
- `col`（[wal_frame_float.go:70-98](../../tsdb/engine/wal_frame_float.go#L70-L98)）：`b []byte` 只扩不缩，`n int` 记有效字节数；`varint` 手写 zigzag 编码（`uint64(v)<<1 ^ uint64(v>>63)`）直接按索引填进 `b`，省掉 `binary.AppendVarint` 的切片头来回传递。
- `frameBuilder`（[wal_frame_float.go:61-67](../../tsdb/engine/wal_frame_float.go#L61-L67)）：持有 `sid, time, vals, raw col`、`mask []uint64`、`base int64`、`rows int`、`prev uint32`。

**核心函数**：
- `roundValue(v, mul)`（[wal_frame_float.go:42-55](../../tsdb/engine/wal_frame_float.go#L42-L55)）：
  - `mul == 0` 直接原样返回 `(v, 0, false)`。
  - `r := math.Round(v * mul)`；只有 `-2^53 <= r < 2^53` 且不是 `-0.0`（`rounded == 0 && math.Signbit(rounded)`）才返回 `scaled = true`。NaN、Inf、负零、超大值全部退回 `raw` 区，防止一个异常值拖累整批或破坏 NaN 载荷位。
- `addCoordinates(sid, ts)`（[wal_frame_float.go:124-137](../../tsdb/engine/wal_frame_float.go#L124-L137)）：写 `sid - prev` 的 delta；只要当前为止时间戳全都等于 `base` 就不写 `time` 列。一旦出现首个非零 `d = ts - base`，**先把前面 `f.rows` 行补上 `f.rows` 个 `0` 字节**（zigzag 下 `0` 就是 `0x00`），再写当前 `d`。
- `appendColumns(dst, scale)`（[wal_frame_float.go:139-168](../../tsdb/engine/wal_frame_float.go#L139-L168)）：只有 `hasScaled` 才写 `scale` 字节；**只有 `hasScaled && hasRaw` 同时为真才写 `mask` 位图**（单一区时所有行归该区，省掉位图）。
- `decodeFrameColumns`（[wal_frame_float.go:175-277](../../tsdb/engine/wal_frame_float.go#L175-L277)）：解出 `sids`、`times`，先填全部定标值 `float64(v) / p`，再填全部 `raw` 值，校验 `len(b) == 0`，最后按**原始写入下标顺序**回调 `replay(sids[i], times[i], vals[i])`，保证同时间戳“后到者赢”。

**读这里最容易问号脸的代码**：
1. **为什么 `decodeFrameColumns` 没有检查 `sid` 和 `ts` 加法溢出？** 对比 [table_write_scalar.go:143](../../tsdb/engine/table_write_scalar.go#L143) 的 `readScalarHeader` 会发现：标量帧严查了 `d < -prev || d > math.MaxUint32-prev` 和 `d < -base || d > math.MaxInt64-base`，而 `decodeFrameColumns`（[wal_frame_float.go:211](../../tsdb/engine/wal_frame_float.go#L211)）只直接 `uint32(int64(prev)+d)` 和 `base+d`，靠上层 `decodeRecord` 里的 `rp.byID[id] == nil || ts < 0` 兜底拦截。
2. **为什么负零 `-0.0` 要进 `raw` 区？** 整数 `0` 没有正负之分，走定标区回来会变成 `+0.0`，丢掉符号位；[wal_frame_float.go:49-51](../../tsdb/engine/wal_frame_float.go#L49-L51) 专门挡住 `-0.0` 保证逐位无损。
3. **为什么 `roundValue` 上界是 `r < maxScaled` 而不是 `<=`？** 源码 [wal_frame_float.go:47](../../tsdb/engine/wal_frame_float.go#L47) 写了左闭右开 `[-2^53, 2^53)`，超出就走 `raw` 存 8B。

---

### 7. `tsdb/engine/table_write_scalar.go`（194 行）

管两件事：通用 `Variant` 入口分发 `writeValueBatch`，以及 Int64/Bool 子帧的编解码。

**入口 `writeValueBatch(pts []ValuePoint)`**（[table_write_scalar.go:25-70](../../tsdb/engine/table_write_scalar.go#L25-L70)）：
1. 顺序检查：空批 → `tbl.err()` → `waitWALBudget()` → 读 `writeCutoff()`。
2. 如果 `tbl.kind == qvp.Structure`，**在 `waitWALBudget()` 之后**拿 `tbl.schemaGate.RLock()`（[table_write_scalar.go:36-40](../../tsdb/engine/table_write_scalar.go#L36-L40)），保证整批点都用同一个模式版本编码（`AddFields` 拿写锁）。
3. 如果 `qvp.VariablePayload(tbl.kind)`（String/Dynamic/Structure），直接转交 `tbl.enqueuePayload(pts, limit)`。
4. 定长表（Float/Int/Bool）先把整批点校验并用 `valueWord` 转进临时切片 `words := make([]uint64, len(pts))`（注意 `valueWord` 拒绝 `NaN`/`Inf`，与浮点专用 `WriteBatch` 不同）。全部合法后才调 `reserveBatch` → `resolveSeries` → `acceptBatch`。

**子帧编码与解码**：
- `appendScalarBatch`（[table_write_scalar.go:73-91](../../tsdb/engine/table_write_scalar.go#L73-L91)）：复用 `tbl.write.frame`！`Int64` 调 `f.vals.varint(int64(p.Word))`，`Bool` 置位 `f.mask[f.rows>>6]`；`finishScalar`（[table_write_scalar.go:105-119](../../tsdb/engine/table_write_scalar.go#L105-L119)）把 4B 长度先占位为 0，写完值区（Bool 只截断到 `(f.rows+7)/8` 字节）后回填 `uint32(len(dst)-start-4)`。
- `readScalarHeader`（[table_write_scalar.go:123-162](../../tsdb/engine/table_write_scalar.go#L123-L162)）：校验 `b[0] == byte(kind)`、`b[1]` 只能置位 `colTimeSame`、`base >= 0`、`rows > 0 && rows <= uint64(len(b)-n)`，以及前面提过的 `sid`/`ts` 严格防溢出校验。**注意变长表也复用这个帧头解码器**。
- `decodeScalarFrame`（[table_write_scalar.go:166-194](../../tsdb/engine/table_write_scalar.go#L166-L194)）：Bool 额外严查最后字节里超出 `rows` 的 unused 高位必须全为 `0`（`b[len(b)-1]>>(rows%8) != 0` 直接报 `errCorrupt`）；Int64 解完后检查 `len(b) == 0`。

---

### 8. `tsdb/engine/table_write_payload.go`（148 行）

处理 String / Unknown（`qvp.Dynamic`）/ Structure 三类变长载荷表。因为内存表的 `Row` 定宽 16B，所以 `Row.Word` 存的不是字节，而是 `memtable.Table.wtexts` 的切片下标。

- **入队 `enqueuePayload(pts, cutoff)`**（[table_write_payload.go:27-76](../../tsdb/engine/table_write_payload.go#L27-L76)）：
  - 估算字节：`size = len(pts) * (unsafe.Sizeof(ingestPoint{}) + stringHeaderBytes) + sum(len(v))`。其中 `stringHeaderBytes = memtable.TextHeaderBytes`（64 位下 16B）。
  - String 调 `valueText(p.Value)`；Unknown/Structure 调 `compoundEncoder.pack(schema, p.Value, scratch[:0])` 再转 `string(scratch)`。
  - **关键拷贝差异**（[table_write_payload.go:68-71](../../tsdb/engine/table_write_payload.go#L68-L71)）：只有 `String` 才调 `strings.Clone(v)`，防调用方切片截出的小字符串长期钉死大底层数组；Unknown/Structure 的 `string(scratch)` 已经是独立副本，不二次拷贝。
- **写线程构帧 `appendPayloadBatch`**（[table_write_payload.go:80-100](../../tsdb/engine/table_write_payload.go#L80-L100)）：
  - 先调 `base := m.AppendTexts(values)` 把文本批量塞进 `wtexts`，`Row.Word` 存 `uint64(base + i)`。
  - 复用 `f.appendScalarHeader(walBuf, tbl.kind)` 写帧头，值区按 `[len uvarint | raw bytes]*` 写入，同时调 `m.addPayload(int64(len(v)))` 记正文账，最后回填子帧长度。
- **回放 `replayPayloadFrame(frame, schema)`**（[table_write_payload.go:107-147](../../tsdb/engine/table_write_payload.go#L107-L147)）：
  - 每条长度先卡 `qvp.PayloadLimit(tbl.kind)`（String = 64 KiB、Dynamic = 64 KiB + 11B、Structure = 128 KiB）。
  - **即使点已过期（`ts < rp.cutoff`），Unknown/Structure 也要调 `readTableCell(schema, packed, false)` 校验字节合法性**（[table_write_payload.go:124-130](../../tsdb/engine/table_write_payload.go#L124-L130)），不能让过期数据掩盖日志损坏。
  - String 只有未过期才拷出 `string(b[:size])` 脱离会被复用的解码缓冲。
  - 末尾调 `m.FinishTextReplay()`，在单线程回放时立刻把 `m.texts` 推到 `m.wtexts` 末尾。

**读这里最容易问号脸的代码**：
1. 变长表在 `replayPayloadFrame` 开头调 `replayPayload` 传的是 `tbl.schema.Load()`，而 `decodeRecord` 调它传的是记录头里的历史模式 `schema`。这样即使结构表后来加过字段（`AddFields`），旧 WAL 记录仍按当时的模式修订号校验。
2. 变长表 `m.Bytes` 怎么同时含头又含正文？`m.AppendTexts` 内部会按 `cap(wtexts)` 增长加 `TextHeaderBytes`（[memtable/table.go:361-366](../../tsdb/memtable/table.go#L361-L366)），`appendPayloadBatch` 再经 `m.addPayload` 加上正文字节，最后加 `16 * len(pts)` 行字节。

---

### 9. `tsdb/engine/table_write_prepared.go`（495 行）

两类用途：给高频固定测点提供跳过 tag 哈希查找的 `SeriesRef` 预解析句柄（覆盖全部 6 种表类型），以及给 Int/Bool/String 提供免 `variant.Variant` 装箱的原生批量写入。

**句柄身份与自动重开重绑**（[table_write_prepared.go:29-46](../../tsdb/engine/table_write_prepared.go#L29-L46)）：
- `tableIdentity` 持有 `owner *Database`、`id uint32`、`name string` 和原子指针 `direct atomic.Pointer[Table]`（关表/冷回收时清 `nil`）。
- `r.valid(t)` 允许 `r.tbl == t.identity`，**也允许冷回收重开后 `r.tbl.owner == t.owner && r.tbl.id == t.id`**。
- `r.seriesFor(t)` 在同实例时直接返回 `r.s`；如果重开过（`r.tbl != t.identity`），就退回 `t.resolveSeries(r.s.Tag)` 按名称重绑！因为预注册但没写过的 ID 可能重新分配过。

**函数分组一览**：
- `PrepareTags` / `PrepareTag`（[table_write_prepared.go:55-87](../../tsdb/engine/table_write_prepared.go#L55-L87)）：拿 `tbl.closeMu.Lock()`，防止和 `Close()` 并发在 `SERIES` 文件关闭后还注册新序列。
- `WriteBatchRefs` / `WriteRef`（[table_write_prepared.go:90-159](../../tsdb/engine/table_write_prepared.go#L90-L159)）：仅浮点表可用（否则报 `ErrPreparedNotFloat`）。先检查 `ref.valid(tbl)`，再 `waitWALBudget()`，再查时间，再 `reserveBatch` 入队。
- `writeIntBatch(Refs)`、`writeBoolBatch(Refs)`（[table_write_prepared.go:165-319](../../tsdb/engine/table_write_prepared.go#L165-L319)）：逻辑高度对称，Int 直接转 `uint64(pts[i].Value)`，Bool 转 `0/1`。
- `writeStringBatch(Refs)`（[table_write_prepared.go:321-406](../../tsdb/engine/table_write_prepared.go#L321-L406)）：直接校验 `len(pts[i].Value) > MaxTextBytes`（64 KiB），估算 `size` 后入队并做 `strings.Clone`。
- `writeValueBatchRefs`（[table_write_prepared.go:408-495](../../tsdb/engine/table_write_prepared.go#L408-L495)）：通用 `Variant` 的句柄版；校验顺序与 `writeValueBatch` 一样（`valid` → `waitWALBudget` → 结构表拿 `schemaGate.RLock()` → 变长或定长转换 → `reserveBatch` → `acceptBatch`）。

**读这里最容易问号脸的代码**：
1. **为什么提前 `PrepareTags` 一大堆不写的 tag 有副作用？** 因为 `PrepareTags` 已经按顺序分配了递增 `sid`；以后只要写了一个高 `sid` 的 tag，`appendWALBlock` 就必须把中间没写过的所有 tag 补声明进首个 WAL 块（或预算模式下调 `series.persist()` 同步目录前缀）。
2. **`writeValueBatchRefs` 持着 `schemaGate.RLock()` 去调 `reserveBatch`**（[table_write_prepared.go:425-427,457](../../tsdb/engine/table_write_prepared.go#L425-L457)）：如果队列或内存预算堵住了，正在等 `schemaGate.Lock()` 的 `AddFields` 也会跟着等。

---

### 10. `tsdb/engine/compound_value.go`（204 行）

把外部 `variant.Variant` 压成 Unknown 或 Structure 表的紧凑字节串（底层单元格式见 [compound_cell.go:10-124](../../tsdb/qvp/compound_cell.go#L10-L124)）。

- `Cell` 标签值：`CellNull=0`、`CellInt=1`、`CellUInt=2`、`CellFloat=3`、`CellBool=4`、`CellString=5`、`CellStruct=6`。
- `structureLayout` 与 `compileStructureLayout`（[compound_value.go:23-38](../../tsdb/engine/compound_value.go#L23-L38)）：按声明顺序把字段名编成 **1-based 永久 ID**，并递归编出子结构 `children`。
- `compoundEncoder.pack`（[compound_value.go:48-67](../../tsdb/engine/compound_value.go#L48-L67)）：拒绝顶层 `TypeEmpty`；`UnknownKind` 走 `dynamicCell` + `qvp.AppendCell`；`StructureKind` 设 `enc.maxEnd = len(dst) + MaxStructureBytes`（128 KiB）并递归 `enc.object`。
- `fieldCell`（[compound_value.go:91-126](../../tsdb/engine/compound_value.go#L91-L126)）：字段内允许 `TypeEmpty`（编成 `CellNull`）；`UnknownKind` 子字段允许动态标量但不允许容器；标量 `FloatKind` 若有 `Precision != 0`，会调 `roundValue(val, math.Pow10(f.Precision))` 舍入后再存 8B `CellFloat`。
- `enc.object`（[compound_value.go:128-204](../../tsdb/engine/compound_value.go#L128-L204)）：
  1. **提前拒宽对象**（[compound_value.go:132-136](../../tsdb/engine/compound_value.go#L132-L136)）：即便字段值为 null 也要占 `id(1B) + len(1B) + tag(1B) = 3B`，所以在扩容切片前直接判 `v.Len() > (enc.maxEnd-len(dst)-1)/3`，超了立刻报 `ErrStructureTooLong`。
  2. 遍历 `v.Range`，查 `l.ids[name]`，未知字段立刻报 `ErrUnknownField`；顺便记录是否天然按 ID 升序（`ordered`），**只有乱序才调 `slices.SortFunc`**。
  3. 写 `qvp.CellStruct` 标签，逐字段检查无重复 ID：普通字段校验 `qvp.PackedCellSize(c) <= enc.maxEnd-len(dst)` 后调 `qvp.AppendFieldCell`；**嵌套子对象**先写 `id uvarint` 和 **1 字节 `0` 占位**，递归写完正文后算 `len(dst)-pos-1`，只有 `>= 128B`（`n > 1`）才把正文整体右移 `n-1` 字节填入更宽 varint。

**读这里最容易问号脸的代码**：
1. 嵌套对象里 **没用 `maxScale = 7` 限制**，结构表内嵌的浮点字段直接 `roundValue` 后取 `rounded` 存 8B IEEE 754（丢弃定标整数 `n` 和 `scaled` 标志），并且每次都现算 `math.Pow10(f.Precision)`（[compound_value.go:118-120](../../tsdb/engine/compound_value.go#L118-L120)）。
2. `compoundEncoder.levels` 按嵌套深度复用 `[]presentField` 切片，避免每编码一行嵌套对象就重新 `make` 一次切片。

---

### 11. `tsdb/engine/compound_read.go`（95 行）

`compound_value.go` 的逆过程，带一个只校验不分配 map 的开关 `materialize`。

- `unpackTableValue(schema, packed)`（[compound_read.go:10-12](../../tsdb/engine/compound_read.go#L10-L12)）：查询回读入口，传 `materialize = true`。
- `readTableCell(schema, packed, materialize)`（[compound_read.go:16-25](../../tsdb/engine/compound_read.go#L16-L25)）：拒绝顶层 `CellNull`（和 `pack` 对称）。
- `readFieldCell`（[compound_read.go:27-94](../../tsdb/engine/compound_read.go#L27-L94)）：
  - 允许字段级 `CellNull` 返回 `variant.NewEmpty()`。
  - `StructureKind` 调 `qvp.WalkFields` 遍历（底层强制校验字段 ID 严格递增且长度合法，见 [compound_cell.go:100-123](../../tsdb/qvp/compound_cell.go#L100-L123)）；越界 `uint64(id) > uint64(len(fields))` 直接 `errCorrupt`；`materialize=false` 时不分配 `map[string]variant.Variant`，专供 WAL 回放复用字节做校验。
  - `UnknownKind` 禁止 `CellStruct`（防嵌套对象混进动态表）；其余标量严格比对 `Cell*` 标签，再按 `materialize` 决定要不要构造 `variant.Variant`。

---

### 12. `tsdb/engine/value_parse_int.go`（107 行）

供 [api_types.go:391](../../tsdb/engine/api_types.go#L391) 的 `valueWord` 调用，把文本数字按向零截断解析为 `int64`。

**为什么要手写 100 行而不是直接 `strconv.ParseFloat` 再强转 `int64`？**
因为 `float64` 只有 53 位尾数，超过 `2^53` 的相邻整数（比如 `9007199254740993`）经 `ParseFloat` 会被舍入成偶数，而且像 `"1e9999999"` 这种超大指数如果上 `math/big` 还会分配巨量内存。

**逐段逻辑**（[value_parse_int.go:13-107](../../tsdb/engine/value_parse_int.go#L13-L107)）：
1. **快路径**：`strconv.ParseInt(s, 10, 64)` 成功直接返回。
2. **语法与粗范围检查**：用 `strconv.ParseFloat(s, 64)` 拦住非法文本、NaN/Inf（`ErrValueType`）、溢出（`ErrIntegerRange`）；`|f| < 1` 直接向零截断返回 `0`；`|f| > 0x1p63` 直接返回 `ErrIntegerRange`。
3. 去掉下划线 `_` 和正负号，定上限 `limit = MaxInt64`（负数时 `+1` 变成 `2^63` 允许 `-9223372036854775808`）。
4. 区分十进制（`width=1, base=10, e/E`）和十六进制（`0x/0X`, `width=4, base=16, p/P`）。**`positions = len(before)*width + exp`** 记录当前字符距离小数点还剩几个位置。
5. 逐字符扫有效位：
   - `positions <= 0`：全是小数位，记 `fraction = fraction || digit != 0`。
   - `0 < positions < width`：只会在十六进制 `p/P` 指数劈开最后一个半字节时出现，右移提取整数位、掩码检查小数位、`mult = 1 << positions`。
   - 累加前用 `value > (limit-digit)/mult` 防 `uint64` 溢出。
6. 正指数可能在末尾补隐含零，再按 `positions` 乘完（同样防溢出）。
7. **边界坑点收尾**（[value_parse_int.go:100-102](../../tsdb/engine/value_parse_int.go#L100-L102)）：注意 `0x1p63` 的 float64 精确值是 `2^63`，前面没被 `|f| > 0x1p63` 拦住；如果它是负数且 `fraction == true`（比如 `-0x1p63` 后面带非零小数位），就越界了（`value == limit && fraction` 报 `ErrIntegerRange`）。**读这里顺便注意**：正数时 `limit = 2^63 - 1`，`value` 最多到 `2^63 - 1`，所以正数 `value == limit && fraction`（如 `9223372036854775807.5`）竟然也会被判定成 `ErrIntegerRange` 而不是向零截断成 `MaxInt64`——这是代码里的真实边界行为，改/测的时候要留心！

---

## 四、合上代码自测

**1. 写线程调用 `appendWALBlock` 返回了错误，为什么 `ingestBlock` 还是要执行 `blk.reserved -= m.Settle()`，而且不调用 `m.Publish()`？**

> 答案：因为进入 `appendWALBlock` 之前，本块各子帧的行数据已经通过 `m.Append` 写进了活动内存表的私有区 `wrows`（并可能触发了槽位或数组扩容）。不调 `Publish()` 是为了防止未落盘的脏数据被读者看到；但仍要调 `Settle()` 把已发生的内存分配额度从接入块账上移交给内存表，否则退出时 `recycleWriteBlock` 会把这份已用内存当成未用余量误退回，导致 `WriteBufferBytes` 账目少算。见 [table_write.go:139-149](../../tsdb/engine/table_write.go#L139-L149)。

**2. 启用 `WriteBufferBytes` 的定长表里，如果调用方先 `PrepareTags` 注册了 5000 个测点，但只往第 5000 个 `sid` 写 1 个点，WAL 里会不会塞入 5000 条序列声明？无预算的表呢？**

> 答案：**不会塞 5000 条，两条路径行为不同。** 无预算表会调用 `tbl.series.byID()` 把中间缺的 4999 个 tag 按 `sid` 升序全补进该条 WAL 记录尾部的定义区（否则回放 `restoreSeriesNames` 遇到跳号会报 `errCorrupt`）。而启用 `WriteBufferBytes` 时，[table_wal.go:101-110](../../tsdb/engine/table_wal.go#L101-L110) 一旦检测到 `s.ID > tbl.nextDeclared` 就会直接调 `tbl.series.persist()` 把已分配的 `SERIES` 目录前缀同步落盘并 `break`，避免跳号声明撑爆预算。

**3. 变长表（String/Unknown/Structure）的 `Options.WriteBufferBytes` 设成 16 MiB 会怎样？它用什么来限制接入队列别把内存撑爆？**

> 答案：`openTable`（[table.go:160-162](../../tsdb/engine/table.go#L160-L162)）会直接把变长表的 `opts.WriteBufferBytes` 强行置 `0` 禁用。变长表转而复用 `opts.MemtableBytes` 作为单个接入块的字节软上限（`ingestTextLimit()`），并在 `appendWALBlock` 写完一条超大记录后，如果 `int64(cap(walBuf)) > ingestTextLimit()` 就立即把 `walBuf` 和 `frame` 置空回收。

**4. 一张浮点表的 `FloatPrecision` 设成 `10`，写入 `1.234567890123` 时，WAL 里存的是十进制缩放整数还是 8B IEEE 754？回放出来的结果还保留第 11、12 位小数吗？**

> 答案：WAL 里存的是 **8B IEEE 754（`raw` 区）**，而且**不保留**第 11、12 位小数。因为 `maxScale = 7`，`appendBatch` 会先按 `precMul = 10^10` 把它舍入成 `1.2345678901`，再因为 `walScaleFits := 10 <= 7` 为 `false`，强制传 `scaled=false` 把舍入后的 float64 原样写进 `raw` 区，保证回放逐位一致。见 [table_write.go:168,174](../../tsdb/engine/table_write.go#L168-L174)。

**5. 为什么 `ingestLoop` 在刚搬空 `in.queue` 时就 `Broadcast()` 一次，处理完这批块又 `Broadcast()` 一次？第一次唤醒不会让等待 `WriteBufferBytes` 的协程误以为额度已经够了吗？**

> 答案：不会出错，因为所有等待方醒来后都在 `for` 循环里重新检查条件。第一次 `Broadcast()` 是为了让**卡在队列空位（`len(queue) >= maxQueued`）**的调用方立刻醒来去解析下一批并填满 `active`，与写线程写 WAL 并行；第二次 `Broadcast()` 是在 `ingestBlock` 完成预算结算（`Settle`）、清空旧 `b.pressure` 并回收块之后，唤醒**卡在预算额度**上的等待者重新计算 `Limit - Used`。见 [table_ingest.go:263-266,334-340](../../tsdb/engine/table_ingest.go#L263-L266)。
