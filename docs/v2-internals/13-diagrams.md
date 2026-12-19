# 13 流程图与时序图

[上一章：代码地图](12-code-map.md) · [返回索引](README.md)

本章把前 12 章的流程画成图。每张图只保留一条主路径，异常分支用 `alt`/注释标出；图下的“代码锚点”指向对应实现，细节以正文为准。

约定：

- “调用方”指执行 `WriteBatch`/`Query` 的应用 goroutine；
- “worker”指每张表的 `ingestLoop`；
- “库写线程”指每库一个的 `dbJournal.writeLoop`；
- 图中 `seq/done` 是 `ingest.seq`/`ingest.done`，`LSN` 是库级日志序号。

## 1. 进程与对象总览

```mermaid
flowchart TB
    subgraph APP["应用 goroutines"]
        C["写调用方"]
        R["读调用方"]
    end

    subgraph ROOT["Store（根目录）"]
        CAT["CATALOG"]
        REG["namedRegistry + 目录锁"]
        SLOT["databaseSlot<br/>惰性打开/共享恢复结果"]
    end

    subgraph DBLAYER["Database（一个库）"]
        TAB["TABLES"]
        J["dbJournal<br/>准入 + 压力"]
        WL["writeLoop<br/>组提交"]
        SW["sharedWAL<br/>LSN/段/HEAD"]
        PW["flushUnderPressure<br/>+ syncPeriodically"]
    end

    subgraph TABLE["DB（一张表）"]
        ING["ingest 队列<br/>active + queue"]
        IW["ingestLoop<br/>（worker）"]
        MT["active memtable<br/>+ sealedQ"]
        FL["flushLoop"]
        SNAP["snapshot<br/>active/sealed/parts"]
        CAT2["catalog<br/>SERIES"]
        MAN["manifest<br/>MANIFEST"]
        PS["partStore<br/>archives + frameCache"]
        ST["sharedTable<br/>schema/owner/nextDeclared"]
    end

    subgraph DISK["磁盘"]
        WF["wal/*.wal + HEAD"]
        QVP["data/*.qvp<br/>QVA1 + QVP2"]
        MF["MANIFEST/SERIES"]
    end

    C --> REG
    R --> SNAP
    REG --> SLOT
    SLOT --> TAB
    TAB --> J
    J --> WL
    WL --> SW
    SW --> WF
    C -->|"reserve/accept"| ING
    ING --> IW
    IW --> MT
    IW -->|appendShared| J
    IW -->|publishAll| SNAP
    MT --> FL
    FL -->|encode| PS
    FL -->|append| PS
    PS --> QVP
    FL --> MAN
    MAN --> MF
    FL --> SNAP
    CAT2 --> MF
    ST --> IW
    PW -->|"Flush(table)"| FL
    R --> MT
    R --> PS
```

读图要点：

- `Store` 只持有 `CATALOG` 和已打开库的槽位，不直接持有表。
- `Database` 持有共享 WAL 的写线程和压力任务；表 worker 只通过 `journal.append` 与库交互。
- `DB` 同时是“写引擎”和“读引擎”：`snapshot` 是读写交汇点，`manifest` 决定哪些数据区进入快照。
- `sharedTable` 是托管表附加状态，`DB.shared == nil` 时即独立浮点表，没有 `Database`/`journal`。

代码锚点：`store.go`、`database.go`、`engine.go`、`db_journal.go`、`shared_table.go`。

## 2. 协程与通信关系

```mermaid
flowchart LR
    subgraph CALLERS["调用方 goroutine"]
        WC["WriteBatch"]
        RC["Query / QueryLatest"]
        FC["Flush / Sync / Close"]
    end

    subgraph TABLE_G["每表 goroutines"]
        IG["ingestLoop"]
        FG["flushLoop"]
        AG["ageLoop<br/>FlushInterval 大于 0"]
        SG["syncLoop<br/>独立表且 Synced"]
    end

    subgraph DB_G["每库 goroutines"]
        LW["writeLoop"]
        PG["flushUnderPressure"]
        PSG["syncPeriodically<br/>Synced"]
    end

    subgraph TEMP["临时 goroutines"]
        CP["compressPool workers<br/>CompressWorkers 大于 1，每次提交"]
    end

    subgraph STATE["共享状态"]
        Q["ingest.mu/cond<br/>queue/pending/seq/done"]
        SM["sealMu<br/>active 追加/封表"]
        DM["db.mu/cond<br/>sealedQ/flushing"]
        SS["snapshot + snapMu"]
        FM["filesMu"]
        MM["mergeMu"]
        JC["journal.writes<br/>channel"]
        PC["journal.pressure<br/>channel(1)"]
        SW["sharedWAL<br/>mu/retire/barrier"]
    end

    WC --> Q
    RC --> Q
    FC --> Q
    IG --> Q
    IG --> SM
    IG --> JC
    IG --> SS
    FG --> DM
    FG --> MM
    FG --> SS
    FG --> CP
    PG --> PC
    PG -->|Flush| FG
    LW --> JC
    LW --> SW
    PSG --> SW
    RC --> SS
    RC --> FM
    FC --> FM
    SG --> SW
```

读图要点：

- 每张表固定有 `ingestLoop` + `flushLoop`；`ageLoop` 仅在 `FlushInterval > 0` 时启动；`syncLoop` 仅独立表且 `Synced` 时启动。
- 每库固定有 `writeLoop` + `flushUnderPressure`；`syncPeriodically` 仅 `Synced` 时启动。
- 查询**没有**独立后台 goroutine，直接在调用方执行；合并也跑在 `flushLoop` 上。
- `compressPool` 只在一次提交内存在，提交结束即关闭。
- `ingest.mu` 是写者与 worker 的交接点；`sealMu` 保证“一个块不被封表切开”；`mergeMu` 串行化发布/合并/过期；`filesMu` 保护文件句柄生命周期。

### 2.1 协程生命周期表

| 协程 | 所属 | 启动 | 退出 | 等待/唤醒 |
|---|---|---|---|---|
| `ingestLoop` | 表 | `startWorkers` | `quit` 关闭且队列处理完 | `ingest.cond`；`stopIngest` 等 `done` |
| `flushLoop` | 表 | `startWorkers` | `closing` 且 `sealedQ` 空 | `db.cond`；`Flush/Close` 等 `sealedQ+flushing` |
| `ageLoop` | 表 | `FlushInterval>0` | `quit` | 定时 ticker，`sealMu` |
| `syncLoop` | 独立表 | `Synced` | `quit` | 定时 ticker |
| `writeLoop` | 库 | `newDBJournal` | `stopWrite` 关闭 | `journal.writes` 通道 |
| `flushUnderPressure` | 库 | `newDBJournal` | `stopWatch` | `journal.pressure` 通道 |
| `syncPeriodically` | 库 | `Synced` | `stopWatch` | 定时 ticker |
| `compressPool` | 提交 | `commit` 且有多个 worker | `pool.close` | 每次提交结束 |

### 2.2 锁/通道职责

| 状态 | 保护/传递 | 关键规则 |
|---|---|---|
| `ingest.mu/cond` | `active/queue/free/pending/seq/done/err` | 写者 `reserve` 到 `accept` 期间一直持有；worker 处理完一个块后 `done += batches` |
| `sealMu` | `active` 追加与封表 | worker 追加整块；封表换新表；`Flush` 也拿它 |
| `db.mu/cond` | `sealedQ/flushing/flushErr/closing` | `sealedQ` 最旧在前，最多 2 张 + 1 张正在提交 |
| `snapMu` | 快照指针与引用计数 | 读者只在此加引用；更新用复制后原子替换 |
| `filesMu` | 文件句柄 | 查询/`Sync` 持读锁，`closeFiles` 持写锁 |
| `mergeMu` | 发布/合并/过期 | 三者的清单记录和快照替换互斥 |
| `journal.writes` | 表 → 库写线程 | 无缓冲通道；每表最多一个在途请求 |
| `journal.pressure` | 压力信号 | 容量 1，重复信号合并 |
| `sharedWAL.mu` | LSN/段摘要/checkpoint 映射 | 追加时一次分配连续 LSN |
| `sharedWAL.retire/barrier` | HEAD 回收/同步 | 回收串行；同步合并重叠请求 |

## 3. 写入路径时序（`WriteBatch`）

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant WB as WriteBatch
    participant J as dbJournal
    participant Q as ingest队列
    participant W as 表worker
    participant M as memtable
    participant L as 库写线程
    participant S as sharedWAL

    C->>WB: WriteBatch(pts)
    WB->>WB: err / 时间戳 / 保留期 / tag 长度
    WB->>J: admit()
    alt 保留量达到 hard 且有阻塞表
        J-->>WB: 等待 admission 条件
        Note over J: 压力任务刷出阻塞表后唤醒
    end
    J-->>WB: 允许准入

    WB->>Q: reserveBatch 加 ingest.mu
    alt 队列已有 1 个块
        Q-->>WB: cond.Wait
        Note over Q: worker 取走队列后广播
    end
    loop 每个点
        WB->>Q: resolveSeries（查/建 catalog）
        WB->>Q: append ingestPoint{s,ts,word}
    end
    WB->>Q: acceptBatch<br/>endBatch / seq++ / pending+=n
    WB-->>C: 返回（仅代表已接收）
    Note over C,W: 返回点早于下面的 WAL 写入与发布

    Q-->>W: cond.Signal（worker 睡着时）
    W->>Q: 取走 queue，queue=nil，广播
    W->>W: sealMu
    loop 每个块
        W->>M: appendUnpublished（wrows/wruns）
        W->>W: frameBuilder 编码时间/值列
        W->>W: appendShared 追加新 sid 声明
        W->>J: append(record)
        J->>L: writes 通道
        L->>L: 收集最多 64 个请求 / 约 1 MiB
        L->>S: append(batch) 一次 Write
        S-->>L: LSN（连续分配）
        L-->>J: 回填 LSN，唤醒请求
        J-->>W: 返回 LSN
        W->>M: maxSeq=LSN；publishAll（可见）
        W->>Q: done += batches；broadcast
    end
    W->>W: sealMu 释放
    W->>W: m.bytes 达到阈值? sealLocked
```

读图要点：

- 调用方在 `acceptBatch` 后就返回；`WriteBatch` 成功**不**代表 WAL 已写。
- 一个块的所有帧只产生一条共享记录；库写线程可把多张表的记录合并成一次 `Write`，但每条记录仍有独立 LSN/CRC。
- `publishAll` 在 `journal.append` 返回后；查询的 `waitIngest` 等的是 `done >= 调用时的 seq`。
- 队列满时，等待发生在复制点之前；不会出现半批入队。

代码锚点：`write.go:25`、`ingest.go:92`、`ingest.go:114`、`shared_table.go:125`、`db_journal.go:126`。

## 4. 一个摄取块的字节组装

```mermaid
flowchart LR
    A["ingestBlock.pts<br/>ingestPoint×N"] --> B["frameEnds<br/>每帧独占结束位置"]
    B --> F0["frame 0<br/>u32 len + 列内容"]
    B --> F1["frame 1<br/>u32 len + 列内容"]
    B --> FN["frame N<br/>u32 len + 列内容"]
    F0 --> P["payload<br/>frames + 声明区 + u32 声明长度"]
    F1 --> P
    FN --> P
    D["新 sid 声明<br/>sid u32 + nameLen u32 + name"] --> P
    P --> R["sharedRecord<br/>29 B 头 + payload"]
    R --> E["dbJournal 一次 Write<br/>可合并多表记录"]
```

尺寸：

```text
frame_bytes = 4 + columns
record_bytes = 29 + Σ(4 + columns_i) + Σ(8 + nameLen_j) + 4
```

`frameEnds` 来自 `endBatch`：连续的小批会并入当前帧，直到该帧超过 256 行；一批本身超过 256 行时独占新帧。声明区只包含本记录中首次出现的 sid，顺序必须等于 `nextDeclared` 递增。

代码锚点：`ingest.go:32`、`frame.go:158`、`shared_table.go:117`、`shared_table.go:125`。

## 5. 一个点的状态机

```mermaid
stateDiagram-v2
    [*] --> Accepted: WriteBatch 校验 + admit
    Accepted --> Queued: reserve/accept 复制进块
    Queued --> Lost: 进程崩溃
    Queued --> InWAL: worker 追加 wrows + journal.append
    InWAL --> InWALLost: 记录不完整（撕裂尾）
    InWAL --> Recoverable: 记录完整（CRC/LSN 通过）
    Recoverable --> Published: appendShared 返回后 publishAll
    InWAL --> Published: 同块发布
    Published --> LostAfterPublish: SyncOff 且未刷出崩溃
    Published --> Flushed: commit 清单持久
    Flushed --> Checkpointed: journal.checkpoint 推进
    Checkpointed --> [*]

    note right of Queued
        仅内存队列；进程退出即丢
    end note
    note right of InWALLost
        恢复扫描只截掉不完整尾记录
    end note
    note right of Published
        SyncOff 下可能只在 OS cache
    end note
```

严格说，“Lost”不是持久状态，而是崩溃后的结果：`Queued` 丢失；`InWAL` 取决于记录是否完整；`Published` 在 `SyncOff` 下仍可能丢。`Flushed` 之后由 MANIFEST 恢复，`Checkpointed` 之后对应 WAL 段可回收。

## 6. 封表与提交时序

```mermaid
sequenceDiagram
    autonumber
    participant W as 表worker
    participant SQ as sealedQ
    participant FL as flushLoop
    participant C as SERIES
    participant PW as partWriter
    participant A as archive
    participant J as journal
    participant M as MANIFEST
    participant S as snapshot
    participant MG as merge

    W->>W: sealMu
    W->>S: swap：active=新表，sealed 头插旧表
    W->>SQ: append 旧表（最旧在前）
    Note over W,SQ: 封表不等待刷出；sealedQ 满 2 才阻塞 worker
    W->>W: sealMu 释放

    FL->>SQ: 取队首
    FL->>C: flushPending + sync（托管表）
    FL->>PW: encodeMemtable 按 pid 建 writer
    PW->>PW: 行组/帧/目录/finish
    FL->>A: writer.seal -> archive.append
    Note over FL,A: 正文 + QVA1 头已写入，但尚无清单引用
    FL->>J: syncThrough(m.maxSeq)
    FL->>M: append(watermark, adds, seriesBytes)
    Note over FL,M: 托管表 durable fsync
    FL->>S: swap：移除 sealed，插入 parts，commitGen++
    FL->>W: m.detach()
    FL->>J: checkpoint(table, maxSeq)
    FL->>MG: mergeIfNeeded(pid)
```

提交步骤与崩溃注入点：

| 步骤 | 代码位置 | 崩溃后的磁盘状态 |
|---|---|---|
| `StepSealed` | `commit` 开头 | 无新文件；WAL 回放 |
| 编码 | `encodeMemtable` | 可能有 `.qv-extent-*.tmp` |
| `StepPartsWritten` | 所有 writer `finish` 后 | 暂存 image 完整，但未归档 |
| `StepPartsRenamed` | `archive.append` 后 | 有未引用 QVA1 区段 |
| `StepManifestCommitted` | `man.append` 后 | 清单有，快照未换 |
| `StepSnapshotSwapped` | `swap` 后 | 进程内可见；WAL 未回收 |
| `StepWALTruncated` | `checkpoint` 后 | 数据区独立可恢复 |

代码锚点：`flush.go:17`、`flush.go:84`、`commit.go:26`、`commit.go:117`、`archive.go:87`、`shared_wal.go:200`。

## 7. 提交状态机与崩溃窗口

```mermaid
stateDiagram-v2
    [*] --> Sealed: 封表入 sealedQ
    Sealed --> Encoded: encodeMemtable + finish
    Encoded --> Archived: archive.append
    Archived --> WALSynced: journal.syncThrough(maxSeq)
    WALSynced --> ManifestDurable: man.append(record, durable)
    ManifestDurable --> Visible: snapshot.swap
    Visible --> Checkpointed: journal.checkpoint
    Checkpointed --> [*]

    Sealed --> Recovered: 崩溃 → WAL 回放
    Encoded --> Recovered: 崩溃 → tmp 清理 + WAL 回放
    Archived --> Recovered: 崩溃 → 截掉未引用后缀
    ManifestDurable --> Recovered: 崩溃 → 清单加载，WAL 跳过
    Visible --> Recovered: 崩溃 → 清单加载
    Checkpointed --> Recovered: 重启

    note right of Archived
        归档已有字节，但清单没有引用
    end note
    note right of ManifestDurable
        重启后数据区可见；进程内读者要等 swap
    end note
```

对应磁盘清理：

- `Archived` 但未 `ManifestDurable`：文件没有 live 引用 → 删除；若同一文件还有更早的 live 区段 → 截到最后一个 live 末尾。
- `Encoded` 但未归档：`data/.qv-extent-*.tmp` 在 `removeOrphans` 删除。
- `ManifestDurable` 但未回收 WAL：清单 watermark 让回放跳过已覆盖记录。
- 任何阶段都不修改已提交的数据区；只追加/切换引用。

## 8. 范围查询时序

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant Q as DB查询
    participant I as ingest屏障
    participant CAT as catalog
    participant S as snapshot
    participant M as memtable
    participant P as partReader
    participant FC as frameCache
    participant A as archive
    participant MG as mergeSamples

    C->>Q: Query(tag,start,end)
    Q->>Q: filesMu.RLock
    Q->>I: waitIngest()
    Note over Q,I: 等调用前已接收的批次发布
    Q->>CAT: resolve(tag)
    alt tag 不存在
        CAT-->>Q: nil
        Q-->>C: ErrTagNotFound
    end
    Q->>S: acquire（refs++）
    Q->>S: start=max(start,expireBefore)

    Q->>M: active.lookup(locked=true)
    Q->>M: sealed.lookup(locked=false)（新到旧）
    Note over Q,M: run 内二分窗口；需要时排序/去重

    Q->>P: 按 pid 搜索 parts
    P->>P: hits：单序列按时间二分，多序列按 sid 二分
    P->>FC: 查帧缓存
    alt 缓存命中
        FC-->>P: raw frame
    else 缓存未命中
        P->>A: ReadAt 头+压缩载荷
        P->>P: zstd 解压 + raw CRC
        P->>FC: add（clone）
    end
    P->>P: decodeGroupColumns 过滤 sid，解时间块+QVC

    Q->>MG: mergeSamples(active,sealed,parts)
    MG-->>Q: 时间升序、同时间戳最新源
    Q->>S: release
    Q->>Q: filesMu.RUnlock
    Q-->>C: []Sample
```

读图要点：

- `waitIngest` 只保证“调用前已接收”的批次；查询读取时活动表可能已包含更晚的发布。
- 目录在数据区打开时已加载；`hits` 只排除确定不命中的行组，组内仍要解码后按 sid 过滤。
- 帧缓存命中省掉读盘/解压/CRC，不省 run 解码。
- 多源归并按“新到旧”优先级去重；同一时间戳保留活动表/新封表/新数据区的值。

代码锚点：`query.go:68`、`query.go:96`、`part_reader.go:15`、`part_frame.go:36`、`query_merge.go:43`。

## 9. 多源优先级与去重

```mermaid
flowchart TB
    A["活动内存表<br/>priority 0（最新）"] --> M["mergeSamples"]
    S1["封存内存表 1<br/>priority 1"] --> M
    S2["封存内存表 2<br/>priority 2"] --> M
    P1["分区 k 新代<br/>priority 3"] --> M
    P2["分区 k 旧代<br/>priority 4"] --> M
    P0["其他分区<br/>时间不重叠，顺序不影响去重"] --> M
    M --> O["按 ts 升序<br/>同 ts 只保留最小 priority"]
    O --> R["[]Sample"]
```

- 内存表内部已经“升序、唯一、后到者赢”；封表和数据区各自也唯一有序。
- 归并堆按 `(first timestamp, priority)` 排序；平局时先消费新源，后一个源的同时间戳首行被跳过。
- 同一分区内新代在前是去重的关键；不同分区的时间戳不会相同，跨分区的 priority 顺序不影响结果。

## 10. 末值查询时序

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant Q as QueryLatest
    participant I as ingest屏障
    participant S as snapshot
    participant M as memtable
    participant K as series末值缓存
    participant P as partReader
    participant A as archive

    C->>Q: QueryLatest(tag)
    Q->>Q: filesMu.RLock
    Q->>I: waitIngest()
    Q->>S: acquire
    Q->>M: 活动表 + 封存表取最大 ts
    Q->>Q: after=max(expireBefore-1, 内存最大 ts)
    alt 内存有值且没有更新归档
        Q-->>C: 内存末值
    end
    Q->>K: load(commitGen)
    alt 缓存命中且 ts>after
        K-->>Q: 精确值
        Q-->>C: 返回值
    else 缓存只给上界或未命中
        Q->>P: 从最新分区/最新代开始
        P->>A: 读帧（可能命中 frameCache）
        P->>P: 目录从后往前找 sid，解码最后一行
        P-->>Q: 严格大于 after 的末值
        Q->>K: store(gen, 精确值或 boundOnly)
        Q-->>C: 返回值/不存在
    end
```

读图要点：

- 内存表的值优先；只有 `maxPartTs > after` 才查归档，避免“内存已有最新值还去读盘”。
- 归档从最新分区开始，同分区从最新代开始；下界 `after` 随找到的值抬高。
- 文本表只缓存时间上界（`boundOnly`），不缓存值本身，避免钉住大字符串/帧。
- 缓存按 `commitGen` 失效；合并保持数据等价，不递增 `commitGen`，提交/过期递增。

代码锚点：`latest.go:22`、`latest.go:55`、`latest.go:97`、`latest_cache.go:17`。

## 11. 合并时序

```mermaid
sequenceDiagram
    autonumber
    participant FL as flushLoop
    participant MG as mergeIfNeeded
    participant S as snapshot
    participant CU as partCursor
    participant W as mergewriter
    participant A as archive
    participant M as MANIFEST
    participant AR as archiveStore
    participant OLD as 旧parts

    FL->>MG: mergeIfNeeded(pid)（提交后）
    MG->>S: acquire（固定输入，阻止过期释放）
    MG->>S: 收集该 pid 的所有 parts
    alt len(parts) <= MaxParts
        MG->>S: release
        MG-->>FL: 不合并
    end
    MG->>CU: 每输入一个 cursor，加载首组
    loop 堆非空
        CU-->>MG: 当前 run 的头
        MG->>MG: 取到下一个竞争 ts 的整段，平局取一行
        MG->>W: add（新代优先，旧代同 ts 跳过）
        MG->>CU: advance
    end
    MG->>W: finish + seal
    W->>A: archive.append（fresh 新文件）
    MG->>M: append(removes=旧, adds=新, watermark 不变)
    MG->>S: swap（旧 unlinked，新加入，排序）
    MG->>S: release
    S->>OLD: 最后一个读者释放后 remove
    AR->>AR: 文件 extents 归零后删除
```

平局规则：

```text
堆键：sid → 当前 ts → part.id（越大越新）
同 ts：新代先输出；旧代首行与输出末行相同 → 跳过
```

代码锚点：`merge.go:10`、`merge_rows.go:16`、`merge_rows.go:58`、`merge_cursor.go:25`。

## 12. 数据区生命周期

```mermaid
stateDiagram-v2
    [*] --> Staged: partImage 编码
    Staged --> DeletedTmp: 崩溃/放弃 → tmp 清理
    Staged --> Archived: archive.append
    Archived --> DeletedUnref: 崩溃在清单前 → 截断/删除
    Archived --> Live: MANIFEST adds
    Live --> Unlinked: 合并/过期/隔离坏区 removes
    Unlinked --> Deleted: 最后一个快照引用释放
    Live --> Quarantined: 打开时损坏
    Quarantined --> Deleted: .bad 保留，清单 removes
```

- `Live` 的唯一判据是 MANIFEST 的 live 集，不是“文件里有字节”。
- 归档文件可以同时含多个 `Live`/`Unlinked` 区段；只有最后一个区段退役才删文件。
- `Quarantined` 会先把正文复制到 `data/p=<pid>/<id>.part.bad`，再提交 `removes`；复制失败则清单不变、打开失败。

## 13. 过期时序

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant E as Expire
    participant MM as mergeMu
    participant S as snapshot
    participant M as MANIFEST
    participant P as parts

    C->>E: Expire(t)
    E->>MM: Lock
    E->>S: 读当前 expireBefore
    alt t <= expireBefore
        E-->>C: 0
    end
    E->>E: firstKept=partitionOf(t)
    E->>P: 二分找 pid>=firstKept
    E->>M: append(watermark, expireBefore=t, removes=整分区)
    E->>S: swap：删除退役 parts，expireBefore=t，commitGen++
    E->>P: 旧 parts unlinked
    E->>MM: Unlock
    E-->>C: 退役数量
```

- 只退役**整个分区**；跨过期线的数据区保留，查询用 `start=max(start,expireBefore)` 过滤，后续合并再物理去掉旧行。
- `expireBefore` 持久化在 MANIFEST，重开后仍生效。
- 提交期间 `Expire` 可能推进过期线；`publishFlush` 在 `mergeMu` 下重读 cutoff，丢弃刚编码好但全过期的数据区。

## 14. 恢复时序

```mermaid
sequenceDiagram
    autonumber
    participant ST as Store
    participant CAT as CATALOG
    participant DB as Database
    participant TAB as TABLES
    participant WM as 各表watermark
    participant SW as sharedWAL
    participant T as 表引擎
    participant M as MANIFEST
    participant SE as SERIES
    participant AR as archive
    participant P as parts

    ST->>CAT: 打开/创建 + 目录锁
    ST->>DB: Database(name)
    DB->>TAB: 读登记表
    loop 每个已登记表
        DB->>M: readManagedManifest
        DB->>SE: 读 16 B 头 + size>=seriesBytes
        DB->>WM: 得到 checkpoint watermark
    end
    DB->>SW: openSharedWAL(HEAD, segments)
    SW->>SW: 扫段：段头/记录/CRC/LSN
    loop LSN > 该表 checkpoint
        SW->>T: replay(record)（首次需要才 load）
        T->>M: 读清单
        T->>SE: openCatalog
        T->>AR: discover + scan QVA1
        T->>P: restoreParts（坏区隔离）
        T->>AR: reconcile + removeOrphans
        T-->>SW: applySharedRecordWithSchema
    end
    DB->>T: startShared（Expire + startWorkers）
    Note over DB,T: 冷表不加载，只付 watermark 检查
```

恢复顺序的关键点：

1. 先读所有表的 watermark，再扫 WAL；否则无法判断哪些记录已覆盖。
2. 表级恢复先 MANIFEST，再 SERIES，再归档/数据区；否则不知道哪些文件是 live。
3. 只有存在 `LSN > watermark` 的记录才 `load` 表；冷表不启动 worker。
4. WAL 回放按记录携带的 schema 版本解码；旧的正在使用的修订按需编译并缓存。

代码锚点：`store.go:32`、`database.go:40`、`recovery.go:15`、`shared_wal_recovery.go:102`、`shared_table.go:177`。

## 15. 表恢复流程与失败分支

```mermaid
flowchart TB
    A["DB.recover"] --> B["readManifestFile<br/>MANIFEST"]
    B -->|"缺失/托管坏记录"| FAIL["打开失败"]
    B --> C["openCatalog<br/>SERIES + 16B 头"]
    C -->|"size 小于 seriesBytes / 头不符 / ID 不连续"| FAIL
    C --> D["archives.discover<br/>扫 QVA1 信封，只索引 live"]
    D -->|"同一 live 区段重复"| FAIL
    D --> E["restoreParts<br/>打开 live 数据区"]
    E -->|"缺少文件/不支持版本/OS 错误"| FAIL
    E -->|"CRC/截断"| Q["quarantine：复制 .bad + 清单 removes"]
    E --> F["校验 pid 与时间范围"]
    F -->|"分区间隔冲突"| FAIL
    F --> G["archives.reconcile<br/>截未发布后缀/删空文件"]
    G --> H["removeOrphans<br/>清旧式 .part/.tmp"]
    H --> I{"托管表?"}
    I -->|"是"| J["prepareSharedReplay<br/>写/校验 SERIES 头，sync"]
    I -->|"否"| K["replayWAL + Expire"]
    J --> L["installSnapshot"]
    K --> L
    L --> M["startWorkers"]
    Q --> G
```

这张图把“可隔离的损坏”和“不能确认安全的错误”分开：

- `errCorrupt`/`io.EOF`/`io.ErrUnexpectedEOF` → 隔离该数据区，其余继续；
- 缺少文件、版本不支持、OS 错误、分区冲突 → 整个表/库打开失败；
- 归档信封损坏且清单引用的区段无法定位 → 失败，而不是假定不存在。

## 16. 关闭时序

```mermaid
sequenceDiagram
    autonumber
    participant ST as Store
    participant DB as Database
    participant J as dbJournal
    participant T as 表DB
    participant IN as ingestLoop
    participant FL as flushLoop
    participant F as 文件
    participant RG as 注册表

    ST->>DB: Close（每个已打开库）
    DB->>J: stopPressure
    Note over J: 停压力/周期任务，唤醒 admit 等待者
    DB->>T: Close（每张表）
    T->>IN: stopIngest（拒绝新批，等已交接批）
    T->>T: sealLocked（封当前表）
    T->>FL: 等 sealedQ 清空、flushing 结束
    T->>T: closing=true；close(quit)；done.Wait()
    T->>F: syncAll（非 SyncOff）
    T->>F: closeFiles（parts/WAL/SERIES/MANIFEST/archive）
    DB->>J: close（停 writeLoop，关 sharedWAL）
    DB->>RG: 关 TABLES 锁
    ST->>RG: 关 CATALOG 锁
```

- 先停“生产”再停“消费”：`stopIngest` 排干已接收批次，`sealLocked` 把活动表交给 `flushLoop`，等待全部提交。
- `close(quit)` 让 `ageLoop`/`syncLoop` 退出；`db.done.Wait()` 等所有表协程。
- `closeFiles` 先拿 `filesMu` 写锁和 `mergeMu`，再关快照数据区、WAL、catalog、manifest、归档。
- 关闭失败会通过 `errors.Join` 汇总返回；`Close` 之后写入返回 `ErrClosed`。

## 17. WAL 段回收状态

```mermaid
stateDiagram-v2
    [*] --> Active: 创建/轮转
    Active --> Closed: 达到段目标或主动轮转
    Closed --> Covered: 段内所有表 checkpoint >= last LSN
    Covered --> PrefixCandidate: 从最旧段起连续
    PrefixCandidate --> HeadAdvanced: 同步新首段 + persistHead
    HeadAdvanced --> Deleted: truncateBefore(first-1)
    Active --> Covered: 活动段全部覆盖
    Covered --> Active: 未达 min(256KiB,段目标)，保留追加
    PrefixCandidate --> Blocked: 任一表未覆盖
    Blocked --> PrefixCandidate: 该表 checkpoint 推进
```

- “段内所有表都能覆盖”才进入候选；冷表会阻塞它之后的整段前缀。
- 所有段都可回收时，只有活动段达到 `min(256 KiB, 段目标)` 才主动轮转；否则保留活动段继续写。
- HEAD 先持久，再删旧段；删除失败留待下次重试，不影响提交。

## 18. 文件布局总图

```mermaid
flowchart TB
    subgraph ROOT["根目录"]
        C["CATALOG<br/>8B 头 + JSON 记录"]
        subgraph DBDIR["db-ID/"]
            T["TABLES<br/>32B 头 + JSON 记录"]
            subgraph WALDIR["wal/"]
                W1["000...001.wal<br/>20B 段头 + 记录"]
                W2["000...123.wal"]
                H["HEAD<br/>2×16B 槽"]
            end
            subgraph TDIR["t-ID/"]
                S["SERIES<br/>16B 头 + 记录"]
                M["MANIFEST<br/>记录流"]
                subgraph DATA["data/"]
                    Q["pPID-SERIAL.qvp"]
                end
            end
        end
    end

    Q --> QVA["QVA1 头 32B"]
    QVA --> QVP["QVP2 头 80B"]
    QVP --> F["帧：13B 头 + 载荷"]
    F --> RG["行组：run 表 + 时间向量 + QVC/QCX1"]
    QVP --> DIR["目录：每组 sid/ts/rows/frame/off/len"]
    DIR --> FT["尾 32B"]
```

QVP2 正文大小：

```text
80 + Σ(13 + compLen_i) + dirLen + 32
```

## 19. 屏障与等待关系

```mermaid
flowchart LR
    subgraph WRITE["写侧"]
        A["acceptBatch<br/>seq++"]
        B["publishAll<br/>done += batches"]
    end
    subgraph WAIT["等待侧"]
        Q["Query/QueryLatest<br/>target=seq；等 done>=target"]
        S["Sync<br/>等 waitIngest，再 fsync WAL"]
        F["Flush<br/>等 waitIngest + sealedQ 清空"]
        C["Close<br/>等 stopIngest + 全部提交"]
    end
    A --> Q
    B --> Q
    B --> S
    B --> F
    B --> C
```

三种等待容易混淆：

| 调用 | 等到什么 | 没等到什么 |
|---|---|---|
| `Query` | 调用前已接收批次发布 | 之后接收的批次；数据区落盘 |
| `Sync` | 此前批次发布 + WAL fsync | 数据区编码/清单 |
| `Flush` | 此前批次发布 + 封表提交 | 库级 WAL 段全部回收 |
| `Close` | 全部已接收提交 + 文件关闭 | 未打开过的库 |

## 20. 一页速查

| 问题 | 图 |
|---|---|
| 对象谁持有谁 | §1 |
| 有哪些 goroutine，谁唤醒谁 | §2 |
| 一次 `WriteBatch` 怎么走 | §3、§4 |
| 什么时候可见/可恢复 | §5、§19 |
| 封表后提交到哪一步 | §6、§7 |
| 查询实际读了什么 | §8、§9 |
| 末值为什么快 | §10 |
| 合并/过期怎么换快照 | §11、§13 |
| 重开按什么顺序 | §14、§15 |
| 关闭为什么不会丢队列 | §16 |
| WAL/数据区何时能删 | §7、§12、§17 |
| 文件里有什么 | §18 |
