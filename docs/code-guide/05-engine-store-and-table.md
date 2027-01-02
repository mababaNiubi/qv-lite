# 05. 存储实例、数据库与表引擎骨架

[← 分区文件与归档 qvp/archive](04-tsdb-qvp-archive.md) · [返回总目录](README.md) · [写入流水线 →](06-engine-write-pipeline.md)

这 27 个文件加起来 3975 行，搭起了整个存储引擎的“架子”：从外部入口 `tsdb.Open`/`OpenStore`，到多库目录、冷表懒打开、资源回收、共享 WAL 协调、序列目录、`MANIFEST` 提交账本，再到单表启动恢复和关闭。

真正的写入编码、刷盘压缩、分层合并和查询扫描在后面几篇。这一篇解决的问题很实在：**一张表在内存里到底归谁管、什么时候真打开、什么时候被踢掉、崩溃后凭什么相信哪些文件、关库时怎么不丢批不死锁**。

## 文件清单表

| 文件 | 总行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/v2.go](../../tsdb/v2.go) | 184 | 外部调用方的公开总入口，4 段重导出 `engine` 包的类型、常量、错误与 `Open`/`OpenStore` | 顺带看 |
| [tsdb/engine/store.go](../../tsdb/engine/store.go) | 236 | 顶层多库实例 `Store`、单库封装 `DB`、`databaseSlot` 并发懒打开与 `Close` | 必精读 |
| [tsdb/engine/store_resources.go](../../tsdb/engine/store_resources.go) | 354 | 实例级资源管理器 `resourceManager`，按常驻表数、空闲时间、内存表容量做驱逐或催刷 | 必精读 |
| [tsdb/engine/database.go](../../tsdb/engine/database.go) | 358 | 命名库 `Database` 内部生命周期：冷表校验、一次扫 WAL 恢复、建表、查找与关库 | 必精读 |
| [tsdb/engine/database_journal.go](../../tsdb/engine/database_journal.go) | 232 | 库级共享 WAL 协调器 `dbJournal`：75% 软水位催刷、100% 硬水位准入阻塞、同步与段回收 | 必精读 |
| [tsdb/engine/database_schema.go](../../tsdb/engine/database_schema.go) | 151 | 结构表字段定义、嵌套深度与合法性校验、按 `introduced` 修订号重建历史模式 | 顺带看 |
| [tsdb/engine/registry.go](../../tsdb/engine/registry.go) | 358 | `CATALOG`/`TABLES` 追加式 JSON 登记表，12B 独立头 CRC，兼作实例/库级独占锁 | 必精读 |
| [tsdb/engine/catalog_metadata.go](../../tsdb/engine/catalog_metadata.go) | 74 | 不打开冷库查库身份、查 `TableID` 以及按分片抽样已登记测线 `SampleTags` | 查字典 |
| [tsdb/engine/options.go](../../tsdb/engine/options.go) | 89 | `SyncLevel`、`Options` 全字段定义与 `setDefaults()` 默认值兜底 | 查字典 |
| [tsdb/engine/file_lock.go](../../tsdb/engine/file_lock.go) | 27 | `acquireTable` 打开表目录 `SERIES` 文件并调用平台独占锁封装 | 查字典 |
| [tsdb/engine/file_lock_unix.go](../../tsdb/engine/file_lock_unix.go) | 27 | Unix 平台非阻塞 `syscall.Flock(LOCK_EX\|LOCK_NB)` 实现 | 查字典 |
| [tsdb/engine/file_lock_windows.go](../../tsdb/engine/file_lock_windows.go) | 24 | Windows 平台 `kernel32.dll!LockFile` 高位字节锁实现 | 查字典 |
| [tsdb/engine/file_lock_other.go](../../tsdb/engine/file_lock_other.go) | 43 | 无原生文件锁平台的进程内 `os.SameFile` 互斥兜底 | 查字典 |
| [tsdb/engine/table.go](../../tsdb/engine/table.go) | 278 | `Table` 结构体总览、建表初始化 `openTable`、启动 3–4 个后台协程与 `Sync`/`Stats` | 必精读 |
| [tsdb/engine/series_catalog.go](../../tsdb/engine/series_catalog.go) | 314 | `tag <-> sid` 映射（256 分片 map + 1024 起步直映缓存）及 `SERIES` 持久化 | 必精读 |
| [tsdb/engine/manifest.go](../../tsdb/engine/manifest.go) | 318 | 表级提交账本 `MANIFEST`：只读加载、尾残骸截断、超 1024 条自动 `compact` 与同步追加 | 必精读 |
| [tsdb/engine/table_publication.go](../../tsdb/engine/table_publication.go) | 65 | 独立读屏障 `publicationProgress`，让查询等发布时不用抢 `ingest.mu` | 顺带看 |
| [tsdb/engine/table_progress.go](../../tsdb/engine/table_progress.go) | 64 | `WriteProgress` 逆序采样与条件变量等待计数/耗时统计 `waitCounter` | 查字典 |
| [tsdb/engine/table_memory_stats.go](../../tsdb/engine/table_memory_stats.go) | 47 | 按内存表代统计 `Sealed`/`Retained` 结构容量（不绑定写预算也能看） | 查字典 |
| [tsdb/engine/probe_flush_timing.go](../../tsdb/engine/probe_flush_timing.go) | 76 | 刷盘流水线耗时与最近 64 次等待/提交区间的环形缓冲探针 | 查字典 |
| [tsdb/engine/sync_point.go](../../tsdb/engine/sync_point.go) | 45 | 轻量持久点句柄 `SyncPoint{db, lsn}`，只等发布并可只对最大 LSN 调 `Sync` | 顺带看 |
| [tsdb/engine/common.go](../../tsdb/engine/common.go) | 31 | `MaxStructureBytes`、`crc32c`、跨包错误别名与恢复临时列缓冲 `scratchRows` | 查字典 |
| [tsdb/engine/clock_windows.go](../../tsdb/engine/clock_windows.go) | 49 | Windows 高精度 `QueryPerformanceCounter` 单调纳秒时钟 | 查字典 |
| [tsdb/engine/clock_other.go](../../tsdb/engine/clock_other.go) | 11 | 非 Windows 平台退回 `time.Now().UnixNano()` 的时钟封装 | 查字典 |
| [tsdb/engine/table_recovery.go](../../tsdb/engine/table_recovery.go) | 166 | 单表 6 步启动恢复、损坏区另存 `*.bad` 隔离、归档对账与 `.tmp` 清理 | 必精读 |
| [tsdb/engine/table_mem_budget_recovery.go](../../tsdb/engine/table_mem_budget_recovery.go) | 196 | 启用 `WriteBufferBytes` 的定长表两阶段有界内存 WAL 回放（含 `r.Large` 大声明） | 必精读 |
| [tsdb/engine/table_close.go](../../tsdb/engine/table_close.go) | 158 | 正常关闭 `close` 7 步排干、模拟崩溃 `abortWorkers` 与 `closeFiles` 保活空快照 | 必精读 |

> 先排一个小雷：[table.go:50](../../tsdb/engine/table.go#L50) 和 [table.go:70](../../tsdb/engine/table.go#L70) 的注释里还写着 `api_tables.go`，但仓库里已经没有这个文件了（现在的对外门面都在 `api_database.go`、`api_query.go` 和 `api_types.go`）。读代码时以实际 `.go` 文件为准。

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

如果一个实例只开 1 张表，其实用不着 `Store`、`databaseSlot`、`dbJournal`、`resourceManager` 这么多层。写成现在这样，是为了扛住**“一个目录里几百个库/表，每台机器内存和磁盘 WAL 都有硬上限”**的场景。

举个具体例子：某个网关目录里有 2 个库，一共 500 张表，配置 `MaxResidentTables = 16`、`TableIdleTimeout = 5m`、`StoreMemtableBytes = 256 MiB`、`WALBudgetBytes = 256 MiB`。进程崩溃重启时：

1. 共享 `wal/` 里可能只有 3 张表留着未落盘的记录。另外 497 张“冷表”只校验一下 `MANIFEST` 和 `SERIES` 文件头，**不加载任何 `.qvp` 索引，也不起后台协程**。
2. 这 3 张脏表被 `openTable` 打开，各自拉起 3~4 个后台协程（`mergeLoop`、`flushLoop`、`ingestLoop`、可选 `ageLoop`）。
3. 之后前台突然读写第 4~20 张表，常驻数超过 16，`resourceManager` 后台协程就会按 `last` 访问时间从老到新，挑出 `users == 0` 的空闲表整块关闭回收；等下次再有人读写它，再透明地按 `d.lookup` 重开。
4. 几百张表共用一个 `wal/` 目录。只要其中一张冷表还攥着最老日志段里的未落盘数据，`dbJournal` 在磁盘占用到 192 MiB（75%）时就催它刷盘；冲到 256 MiB（100%）时直接挡住所有新写入准入，但绝不拿着表锁去等，免得反堵住刷盘线程。

```mermaid
flowchart TD
    Caller["业务代码 / tsdb.Open / OpenStore"] --> Store["Store (CATALOG 锁 + open map)"]
    Store --> Slot["databaseSlot (单库独立初始化锁)"]
    Slot --> DB["Database (TABLES 锁 + byName 缓存)"]
    DB --> Journal["dbJournal (共享 wal.Shared + 软硬水位)"]
    DB --> Table["Table (单表 SERIES 锁 + 3~4 后台协程)"]
    Store --> ResMgr["resourceManager (常驻表驱逐 + 全局内存催刷 + framePool)"]
    ResMgr -.->|"sweep() 刷盘或回收"| Table
    Journal -.->|"flushTableByID() 催冷表刷盘"| DB
    Table --> Series["seriesCatalog (SERIES + 256 分片 + 直映缓存)"]
    Table --> Man["manifest (MANIFEST 提交账本)"]
    Table --> Parts["partStore (data/*.qvp 归档与帧缓存)"]
```

目录结构落在磁盘上是这样：

```text
<store-dir>/
├── CATALOG                  # 实例级登记表（8B 头 "QVDB0002"），兼作整个 Store 的进程独占锁
└── db-1/                    # 数字 ID 由 CATALOG 递增分配，永不复用已有目录
    ├── TABLES               # 库级登记表（32B 头 "QVTB0002" + dbID + 16B Identity），兼作库级锁
    ├── wal/                 # 库级共享 WAL（所有表共用，默认单段 64 MiB、总硬水位 256 MiB）
    └── t-1/                 # 表目录，数字 ID 由 TABLES 递增分配
        ├── SERIES           # 序列目录（16B 头 "\x00\x00\x00\x00QVS1" + tableID + CRC），兼作表级锁
        ├── MANIFEST         # 提交账本（无文件头，每条记录含水印/增删 part/过期线/seriesBytes）
        └── data/            # .qvp 归档与崩溃隔离出来的 *.bad 文件
```

上游是 `api_database.go` / `api_query.go`（以及 HTTP/2 服务端等外部调用方，外部拿不到 `*Table`）；下游是 `tsdb/wal`（共享日志）、`tsdb/memtable`（内存表）、`tsdb/qvp/archive`（分区归档）和 `tsdb/disk`（`SyncDir` / `CRC32C`）。

---

## 二、先拆最容易看晕的雷

### 雷 1：四级所有权、冷表懒打开与 `resourceManager` 驱逐决策

最容易糊涂的地方是“这张表现在到底算不算打开”以及“后台驱逐和前台请求撞车了怎么办”。核心靠两个东西：`databaseSlot.mu`（隔离不同库的并发打开）和 `residency.users`（`-1` 代表正在回收，一旦变成 `-1` 这代 `*Table` 永不复活）。

```mermaid
flowchart TD
    Req["前台 API 请求 resolveExistingTable / lookup"] --> Fast{"byName 命中且 t.pin() 成功?"}
    Fast -->|"是 (users: n -> n+1)"| Use["执行读写，defer t.unpin() 更新 last"]
    Fast -->|"否 (未打开或 users == -1)"| LockDB["拿 d.mu，查 d.open[id]"]
    LockDB --> WaitDone{"t != nil 且 t.use.done != nil?"}
    WaitDone -->|"是 (正在被 sweep 关闭)"| UnlockWait["放开 d.mu，等 <-t.use.done 后重循环"]
    WaitDone -->|"否且 t == nil"| Open["d.load() -> openTable() -> finishStartup() -> register()"]
    Open --> Use

    Sweep["resourceManager.sweep() (单协程)"] --> Sort["g.mu 内抄出 users==0 的表，锁外按 last 升序排"]
    Sort --> Cond{"pressure==true 或 (idle>0 且 last<=cutoff)?"}
    Cond -->|"否"| MemCheck{"active > target?"}
    MemCheck -->|"否"| Stop["break 结束本轮"]
    MemCheck -->|"是 且 activeCharge>0"| FlushOnly["d.flushForStore(): CAS users 0->1，刷盘但不关表"]
    Cond -->|"是 (执行驱逐)"| Claim["d.mu 内二次核对 last 且 CAS users 0->-1"]
    Claim --> InstallDone["装 t.use.done，从 d.byName 删除，放 d.mu"]
    InstallDone --> CloseT["t.close() (若 done!=nil 会先 series.persist())"]
    CloseT --> Clean["d.mu 内: 出错记 retireErrors+journal.fail；delete(d.open)；g.forget；close(done)"]
```

这里有两个反直觉的细节：
- **为什么 `d.byName.Load` 之后 `pin()` 失败还要回 `d.lookup`？** 因为 `sweep()` 在 `d.mu` 内先 `CAS(0, -1)` 再 `d.byName.Delete`。夹在这两步之间，`byName` 还挂着快死的旧表，`pin()` 看到 `-1` 返回 `false`，调用方就退回 `d.lookup` 等 `<-t.use.done`，等旧代关完再重开新一代。
- **为什么 `flushForStore` 不用 `unpin()` 而是 `defer t.use.users.Add(-1)`？** 因为如果压力刷盘也更新 `last`，一张本来早该回收的冷表会被自己刷新成“热点表”，永远死不掉。同样的道理，`flushTableByID` 用的是 `t.unpinQuiet()`（减计数、按需发唤醒，但不改 `last`）。

### 雷 2：三套持久化元数据的二进制布局对比

这层有 3 种追加式文件，**格式长得像，但校验强度不一样**，读混了极易误判崩溃恢复行为（全部小端序，校验和全部为 CRC32C）：

```text
1) CATALOG（实例级登记表，文件头 8B）
+------------+----------------------------------------+
| "QVDB0002" | 记录 1 | 记录 2 | ...                  |
|    8B      |                                        |
+------------+----------------------------------------+

2) TABLES（库级登记表，文件头 32B，绑定父库 ID 和 16B 随机身份）
+------------+---------+--------------+------------+--------------------+
| "QVTB0002" | dbID u32| Identity 16B | CRC32C u32 | 记录 1 | 记录 2 ...|
|    8B      |   4B    |     16B      | 覆盖前28B  |                    |
+------------+---------+--------------+------------+--------------------+

   CATALOG 与 TABLES 共用的记录格式（12B 独立帧头 + JSON 正文）：
+-------------+--------------+--------------+---------------------+
| bodyLen u32 | bodyCRC u32  | headCRC u32  | JSON 正文           |
|     4B      |     4B       | 覆盖前8B (4B)| bodyLen 字节        |
+-------------+--------------+--------------+---------------------+
   -> 前 8B 有独立 CRC！length 坏掉会被判 errCorrupt 拒开，不会被误当半截尾记录截断。

3) SERIES（表级序列目录，文件头 16B）
+--------------------+------------+------------+--------------------+
| "\x00\x00\x00\x00" | tableID u32| CRC32C u32 | 记录 1 | 记录 2 ...|
| + "QVS1"  (8B)     |    4B      | 覆盖前12B  |                    |
+--------------------+------------+------------+--------------------+

   SERIES 记录格式（8B 头 + 4B sid + tag，无独立头 CRC）：
+-------------+--------------+---------+-------------------+
| bodyLen u32 | bodyCRC u32  | sid u32 | tag 字节          |
| = 4+len(tag)| 覆盖 sid+tag |   4B    | bodyLen - 4 字节  |
+-------------+--------------+---------+-------------------+

4) MANIFEST（表级提交账本，无文件头，超 1024 条重开时重写为 1 条）
+-------------+--------------+----------------------------------------------+
| bodyLen u32 | bodyCRC u32  | 正文（全 uvarint，无独立头 CRC）：            |
|     4B      | 覆盖正文 (4B)| watermark | addsCount | (id, pid, seq)* |     |
|             |              | removesCount | (id, pid)* | expireBefore |   |
|             |              | seriesBytes                                  |
+-------------+--------------+----------------------------------------------+
```

对比一眼就能看出来：`CATALOG`/`TABLES` 多了 4B `headCRC`，而 `SERIES` 和 `MANIFEST` 没有。所以 `MANIFEST` 解析时如果头 4B 的 `length` 本身被位翻转变超大，`off+8+n > len(data)` 会直接 `break` 把它当成末尾半条记录（`tornAt`）。另外 `readManifest` 在打开阶段只读不写盘，等 `restoreParts` 确认所有必需 `.qvp` 没缺、没版本冲突、没分区间隔冲突后，才在 `openAppend()` 里真正做截断和 `compact`。

### 雷 3：`Table` 的 8 把锁顺序铁律（含实测核对！）

[table.go:60-68](../../tsdb/engine/table.go#L60-L68) 注释里列了 8 把锁。我们直接对照实际 `.go` 代码逐条核实了一遍，**发现了一处注释顺序与实际代码反着来的地方**，以及几把没写进这 8 把列表里的锁：

| 注释序号 | 锁名 | 代码里实际保护什么 | 实测在持锁期间会再拿哪些锁 | 关键避坑点 |
| --- | --- | --- | --- | --- |
| 1 | `closeMu` | 串行化 `close()` 与 `PrepareTag(s)` | `ingest.mu`、`write.mu`、`flush.mu`、`merge.mu`、`filesMu`、`mergeMu`、`series` | 防止关表关掉 `SERIES` 后 `PrepareTag` 还在分配新 sid |
| 2 | `filesMu` | `RLock` 保活查询/`Sync`/`SyncPoint`；`Lock` 仅供 `closeFiles` | `closeFiles` 内持 `filesMu.Lock()` 再拿 `mergeMu.Lock()` | `writeCutoff()` 不拿 `filesMu` 直接读 `view.current`，所以 `closeFiles` 必须保留空快照 |
| 3 | `mergeMu` | 串行化 `publishFlush`、合并提交、`Expire` | `manifest.mu`、`view.mu` | 后台合并的文件读/归并/压缩全在 `mergeMu` 锁外执行 |
| 4 | `write.mu` | 串行化写线程 `ingestBlock` 与 `sealLocked` | `flush.mu`、`view.mu`、`statsMu`、`series.mu` | 持有它封表时，先 `swap` 快照再入 `flush.queue` |
| 5（注释） | `ingest.mu` | 接入队列、`seq`/`done`、表级写预算 `WriteBufferStats` | `publication.mu`（`notifyPublicationLocked`） | 绝不在此锁内拿 `write.mu` 或 `flush.mu` |
| 6（注释） | `flush.mu` | `queue`、`running`、`issued`/`completed`、`closing`、`err` | **`ingest.mu`**（[table_flush.go:261](../../tsdb/engine/table_flush.go#L261)、[table_flush.go:264](../../tsdb/engine/table_flush.go#L264)） | **注释写反了！** `flushLoop` 持 `flush.mu` 调 `fail()`/`notifyWriteBuffer()` 会锁 `ingest.mu`。没死锁只是因为 `ingest.mu` 从不反拿 `flush.mu` |
| 7 | `merge.mu` | 待合并分区集合 `pending`、`started`/`running`/`closing`/`err` | 无（纯叶子锁） | 严禁在此锁内拿上面任意一把锁 |
| 8 | `view.mu` | 切换 `snapshot` 指针与 `refs++` | `statsMu`（`installSnapshot` 调 `trackView`） | `release()` 在 `refs==0` 调 `trackView` 时不持 `view.mu` |

列表外的几把锁也要心里有数：
- `Store.mu`（`CreateDatabase` 内持它调 `openDatabase`，进而会拿 `d.mu` → `g.mu` → `write.mu`）；`Store.Close` 会先放 `Store.mu` 再拿 `slot.mu`。
- `d.mu`（`Database.mu`）与 `g.mu`（`resourceManager.mu`）：`d.mu -> g.mu` 出现在 `register()` 和 `sweep()` 收尾；`sweep()` 遍历 `g.tables` 时会先放 `g.mu` 再拿 `d.mu`，再放 `d.mu` 调 `t.close()`，绝不跨锁做 I/O。
- `schemaGate`（`sync.RWMutex`）：结构表写批拿 `RLock`，`AddFields` 拿 `Lock` 后等 `waitIngest()` 再拿 `d.mu` 写 `TABLES`。
- `statsMu`、`ingest.publication.mu`、`series.mu`、`series.shards[i].RWMutex`、`manifest.mu`、`dbJournal.admission.L`。

### 雷 4：3 套关闭/失败状态别搞混

排查“为什么写入报错了但查询还能跑”或者“为什么 `stopIngest()` 返回 `nil` 但表其实关了”，全靠分清这三套标记：

| 标记位置 | 保护锁/原子 | 谁会设置它 | 会不会置为 `ErrClosed` | 谁看它、代表什么 |
| --- | --- | --- | --- | --- |
| `Table.failed` | `atomic.Pointer[tableFailure]` | `tbl.fail(err)`（WAL/刷盘/压力刷盘/同步错误，或 `close()` 末尾、[table_close.go:65](../../tsdb/engine/table_close.go#L65)、`abortWorkers()`） | 会（在 `close()` 排干完成后，或 `abortWorkers()` 开头） | `WriteBatch`、`Sync`、`flushThrough`、`sealLocked`、`reserveWriteBlock`、`flushForStore`、`SyncPoint`；只记**首个**致命错误，触发时顺带 `notifyWriteBuffer()` |
| `Table.flush.closing` | `flush.mu` | `close()`（排干接入和刷盘队列之后，[table_close.go:47](../../tsdb/engine/table_close.go#L47)）、`abortWorkers()`（立即，[table_close.go:101](../../tsdb/engine/table_close.go#L101)） | 无错误值，是 `bool` | `isClosing()` / `errClosed()`（查询入口与 `close()` 防重入）、`waitFlushThrough`、`flushLoop` 退出条件 |
| `ingest.{closing, abort, err, fail}` | `ingest.mu` | `stopIngest()` 置 `closing=true` 且 `err=ErrClosed`；`abortWorkers()` 额外置 `abort=true`；写线程真实出错同时写 `err` 和 `fail` | `err` 会；**`fail` 绝不会** | `closing` 拒收新批并排干队列；`abort` 直接丢弃队列模拟崩溃；`err` 对新写和等待方快速返回；`fail` 只记写线程真实故障，供 `stopIngest()` 区分正常关闭与写失败 |

顺带再补一条库级状态：`dbJournal.stopping`（`atomic.Bool`）在 `Database.close()` 开头就置 `true`，`admit()` 会立刻返回 `ErrClosed`；但 `appendFramed()` **故意不看 `stopping`，只看 `j.failure`**，好让紧随其后的 `closeTables()` 把已经入队的批次安全写进 WAL。

---

## 三、逐文件精读

下面按推荐阅读顺序，把 27 个文件一个不落过一遍。重点文件拆到结构体字段、关键分支和反直觉坑点；小文件直接把逻辑讲透，不注水。

### 3.1 对外总入口与配置

#### [tsdb/v2.go](../../tsdb/v2.go)（184 行）

外部调用方只应导入 `tsdb` 包。这个文件零逻辑，用 Go 类型别名（`=`）把 `engine` 的导出符号按 4 段转出去：
1. 实例与库（[v2.go:16-38](../../tsdb/v2.go#L16-L38)）：`DB`、`Store`、`SyncPoint`、`Database`、`DefaultDatabaseName`、`DefaultTableName`、`Open`、`OpenStore`。
2. 表定义、预解析句柄与各类型点/样本（[v2.go:44-82](../../tsdb/v2.go#L44-L82)）：6 种 `TableKind`（`FloatKind`/`IntKind`/`BoolKind`/`StringKind`/`UnknownKind`/`StructureKind`）及 `MaxTextBytes`/`MaxStructureBytes`。
3. 条件过滤与聚合查询（[v2.go:88-127](../../tsdb/v2.go#L88-L127)）：操作符、`Filter`、`QueryOptions`、聚合函数、`Cond`/`And`/`Or`/`Not`。
4. 配置、统计与错误（[v2.go:133-184](../../tsdb/v2.go#L133-L184)）：`Options`、`SyncLevel`、`CommitStep` 及 28 个哨兵错误。

#### [tsdb/engine/options.go](../../tsdb/engine/options.go)（89 行）

定义 `SyncLevel`（`SyncOff` / `SyncBuffered` / `Synced`，[options.go:6-12](../../tsdb/engine/options.go#L6-L12)）和 `Options`（[options.go:18-60](../../tsdb/engine/options.go#L18-L60)），以及 `maxManagedPrecision = 19`。

`setDefaults()`（[options.go:65-89](../../tsdb/engine/options.go#L65-L89)）补齐的默认值很容易被记错，直接列成表：

| 字段 | 默认值/钳位逻辑 | 特殊语义 |
| --- | --- | --- |
| `FrameCacheBytes` | `== 0` 时设为 `4 << 20`（4 MiB） | 负数禁用每表帧缓存 |
| `PartitionInterval` | `<= 0` 时设为 `1h` | 决定 `Expire` 整分区粒度 |
| `MemtableBytes` | `<= 0` 时设为 `32 << 20`（32 MiB） | 变长表还复用它当单个接入块和 WAL 构帧释放阈值 |
| `FlushInterval` | `== 0` 时设为 `120s` | 负数禁用 `ageLoop` |
| `SyncInterval` | `<= 0` 时设为 `1s` | 仅 `Sync == Synced` 时生效 |
| `maxParts`（未导出） | `<= 0` 时设为 `32` | `< 8` 退回整分区折叠；测试可调小 |
| `CompressWorkers` | 钳位到 `[0, 32]` | 0 或 1 表示调用协程原地压缩 |
| `FloatPrecision` | 钳位到 `[0, 19]` | 0 表示无损保留原 float64 位 |
| `ingestBlockRows`（未导出） | `<= 0` 时设为 `2048` | 单批超 2048 绝不拆批 |
| `WALBudgetBytes` | **不在这里设！** | 在 `databaseWALLimits()` 里 `<= 0` 退回 `4 * 64 MiB = 256 MiB` |

注意两个容易看混的预算字段：`WriteBufferBytes` 管单张**定长表**的内存（变长表会被强行清 0），`WALBudgetBytes` 管整个库 `wal/` 目录的磁盘占用。

#### [tsdb/engine/common.go](../../tsdb/engine/common.go)（31 行）

重导出 `MaxStructureBytes = qvp.MaxStructureBytes`、`errCorrupt = disk.ErrCorrupt`、`ErrUnsupportedPartVersion`、`ErrWALSequence`、`ErrUnsupportedWALFormat`；提供 `crc32c(b)` 封装 `disk.CRC32C(b)`；以及恢复阶段独占复用的临时列缓冲 `scratchRows{sid, TS, val}`（[common.go:27-31](../../tsdb/engine/common.go#L27-L31)）。

---

### 3.2 实例、多库与资源回收

#### [tsdb/engine/store.go](../../tsdb/engine/store.go)（236 行）

- **谁调它**：`tsdb.Open` / `tsdb.OpenStore`，以及所有多库管理的调用方。
- **关键结构体**：
  - `Store`（[store.go:24-31](../../tsdb/engine/store.go#L24-L31)）：`mu` 保护 `open map[uint32]*databaseSlot`、`closed` 和 `registry` 的访问；`opts.resources` 挂着实例级 `resourceManager`。
  - `databaseSlot`（[store.go:33-38](../../tsdb/engine/store.go#L33-L38)）：每库一把独立的 `mu`，让并发打开不同库互不阻塞，同时保证同一库只跑一次 `openDatabase`。
  - `DB`（[store.go:44-47](../../tsdb/engine/store.go#L44-L47)）：单库直开封装，内嵌 `*Database`，`DB.Close()` 直接调 `db.store.Close()`（[store.go:70-75](../../tsdb/engine/store.go#L70-L75)）。
- **核心流程**：
  - `Open`（[store.go:53-67](../../tsdb/engine/store.go#L53-L67)）：调 `OpenStore` → `s.Database("default")` → 若 `ErrCatalogNotFound` 则 `CreateDatabase("default")`，失败会顺手 `_ = s.Close()`。
  - `OpenStore`（[store.go:78-116](../../tsdb/engine/store.go#L78-L116)）：校验 `WriteBufferBytes`（非 0 则必须 `>= 64<<10`）、`FloatPrecision`（`[0,19]`）和 5 个预算字段非负 → `setDefaults()` → `MkdirAll` → 打开 `CATALOG`（[store.go:95-111](../../tsdb/engine/store.go#L95-L111)）：如果不存在，读目录，空目录才用 `create=true`（`O_CREATE|O_EXCL`）；并发撞了 `os.IsExist` 或非空目录都退回 `create=false` 再试一次 → 建 `newResources(opts)`。
  - `CreateDatabase`（[store.go:119-152](../../tsdb/engine/store.go#L119-L152)）：持 `s.mu` → `registry.allocate` 分 `db-<id>` → `crypto/rand.Read` 生成 16B `Identity` → 创建 `TABLES`（写死 32B 头绑定 ID 与 `Identity`）→ `openDatabase` → `disk.SyncDir(dir)` → `registry.publish(d)`。注意只有在 `CATALOG` 发布成功后才放进 `s.open[d.ID]` 并 `dbs.Add(1)`；中途失败会 `db.close()`。
  - `Database`（[store.go:155-205](../../tsdb/engine/store.go#L155-L205)）：短持 `s.mu` 查 `registry.entries[name]` 并建/拿 `databaseSlot`，**放掉 `s.mu` 后再锁 `slot.mu`**。若 `slot.db == nil`，打开 `TABLES`（校验 `Identity`）、校验 `wal/` 子目录必须存在且是目录（否则返回 `errCorrupt` 拒开，[store.go:187-194](../../tsdb/engine/store.go#L187-L194)），再 `openDatabase`。
  - `Close`（[store.go:208-236](../../tsdb/engine/store.go#L208-L236)）：持 `s.mu` 置 `s.closed = true` 抄出 `dbs` map 并解锁 → 若 `g.stop != nil` 先 `close(g.stop)` 等 `<-g.stopped`（先停后台回收协程）→ 逐个锁 `slot.mu` 置 `slot.closed = true` 取走 `db`，锁外 `db.close()` 并 `dbs.Add(-1)` → 最后关 `s.registry.owner` 释放 `CATALOG` 锁。
- **读这里最容易问号脸的代码**：
  1. [store.go:106-110](../../tsdb/engine/store.go#L106-L110)：`len(children) != 0` 却还去调了一次 `openNamedRegistry(..., false, nil)`。这不是多余，而是防两个进程同时 `OpenStore`：第一次探测 `CATALOG` 不存在，到 `ReadDir` 之间另一方刚把 `CATALOG` 建好。如果不是 `CATALOG`（真是个无关非空目录），这一步会直接报错拒开。
  2. [store.go:196-200](../../tsdb/engine/store.go#L196-L200)：`Database` 失败时**没把 `err` 存进 `slot.err`**（`slot.err` 只在 `CloseDatabase` 失败时写），所以下次再调 `Database(name)` 还能重试打开（例如修复环境后），但 `CloseDatabase` 失败会把错误保留到 `Store.Close`。

#### [tsdb/engine/store_resources.go](../../tsdb/engine/store_resources.go)（354 行）

- **谁调它**：`Store.OpenStore` 创建；`Table.register` / `chargeActive` / `pin` / `unpin` / `unpinQuiet` 调用；`Store.Resources` / `CloseDatabase` / `Database.closeTables` / `DB.Resources` 也都在这里。
- **关键结构体**：
  - `residency`（[store_resources.go:20-24](../../tsdb/engine/store_resources.go#L20-L24)）：`users atomic.Int64`（`>0` 正在使用，`0` 空闲，`-1` 已独占回收且永不恢复）；`last atomic.Int64`（相对 `g.start` 的单调纳秒）；`done chan struct{}`（开始回收时在 `d.mu` 内创建，收完 `close`）。
  - `resourceManager`（[store_resources.go:26-39](../../tsdb/engine/store_resources.go#L26-L39)）：`target` = `StoreMemtableBytes`、`max` = `MaxResidentTables`、`idle` = `TableIdleTimeout`、`active` = 全局当前活动表计费和、`pressure` = 是否超过 `max`、`frames *framePool` = 全局解压帧池（`StoreFrameCacheBytes > 0` 时启用）。
- **协程启动条件**：只有 `max > 0 || idle > 0 || target > 0` 时才建 `wake`/`stop`/`stopped` 并起 `go g.loop()`（[store_resources.go:46-51](../../tsdb/engine/store_resources.go#L46-L51)）。如果全为 0，`t.use` 就是 `nil`，`pin()`/`unpin()` 全部零开销直返。
- **核心函数**：
  - `chargeActive(n)`（[store_resources.go:57-69](../../tsdb/engine/store_resources.go#L57-L69)）：用 `t.activeCharge.Swap(n)` 算差值加进 `g.active`；如果 `delta > 0` 且超 `g.target`，非阻塞发 `g.wake`。
  - `register()`（[store_resources.go:79-106](../../tsdb/engine/store_resources.go#L79-L106)）：在 `d.mu` 内调用。给 `t.stats.ResidencyID` 分个全局递增代数，挂进 `g.tables`，算 `over := g.max > 0 && len(g.tables) > g.max`，放 `g.mu` 后再锁 `t.write.mu` 结算回放后留下的活动表计费，超限则 `g.signal()`。
  - `pin()` / `unpin()` / `unpinQuiet()`（[store_resources.go:120-152](../../tsdb/engine/store_resources.go#L120-L152)）：`pin` 是 `CAS(n, n+1)` 遇到 `n < 0` 返回 `false`；`unpin` 写 `last` 后调 `unpinQuiet`；`unpinQuiet` 在 `users` 归零且 `pressure || active > target` 时发 `g.signal()`。
  - `sweep()`（[store_resources.go:173-239](../../tsdb/engine/store_resources.go#L173-L239)）：已在第二章画过流程图。关键在 [store_resources.go:206-216](../../tsdb/engine/store_resources.go#L206-L216) 的二次校验：在 `d.mu` 里 `CAS(0, -1)` 成功之后，**还要再比一次 `t.use.last.Load() != c.last`**，防止“刚看 `last` 到 `CAS` 之间恰好有人完整进出了一趟 `pin`/`unpin`”。如果变了，写回 `0`、放锁、发 `g.signal()` 跳过。
  - `sweep()` 失败处理（[store_resources.go:224-237](../../tsdb/engine/store_resources.go#L224-L237)）：`t.close()` 若报错，不仅记 `d.retireErrors[t.id] = err`，还会调 `d.journal.fail(err)` 拖停整库共享 WAL 准入，同时 `g.failures.Add(1)`，最后照常 `delete(d.open, t.id)`、`g.forget(t)`、`close(t.use.done)`。
  - `flushForStore(t, last)`（[store_resources.go:336-351](../../tsdb/engine/store_resources.go#L336-L351)）：内存压力走“只刷不关”。在 `d.mu` 内核对 `last` 并 `CAS(0, 1)`、`d.pressureJobs.Add(1)`，放锁后调 `t.flushThrough(sealStore)`，失败则 `t.fail(err)`。
  - `closeTables()`（[store_resources.go:308-331](../../tsdb/engine/store_resources.go#L308-L331)）：关库时先在 `d.mu` 里把正在被 `sweep` 回收的表（`t.use.done != nil`）放进 `waits`，其余放进 `tables`；放锁先等完所有 `<-ch`，再逐个 `t.close()` 和 `g.forget(t)`。
  - `Resources()`（[store_resources.go:242-274](../../tsdb/engine/store_resources.go#L242-L274)）：不会打开冷表；若启用了全局 `g.frames` 帧池，用 `p.used` 覆盖单表 `frameStats.size()` 累加。
- **读这里最容易问号脸的代码**：
  1. [store_resources.go:278-305](../../tsdb/engine/store_resources.go#L278-L305)：`CloseDatabase(name)` 在 `slot.db == nil` 时返回 `slot.err`（之前关库失败的错误一直留着，直到 `Store.Close`），而且不会把 `slot` 从 `s.open` 删掉。
  2. [store_resources.go:345](../../tsdb/engine/store_resources.go#L345)：`flushForStore` 结束时用 `defer t.use.users.Add(-1)` 没调 `unpinQuiet()`。因为 `sweep()` 是在单个 `loop()` 协程里同步调它的，`Add(-1)` 返回后立刻就会继续下一轮循环，所以不会漏唤醒。
  3. [store_resources.go:115](../../tsdb/engine/store_resources.go#L115)：`forget()` 写 `if len(g.tables) <= g.max { g.pressure.Store(false) }`。当 `g.max == 0` 时 `pressure` 永远不会被置 `true`，所以这段逻辑不会误动。

#### [tsdb/engine/catalog_metadata.go](../../tsdb/engine/catalog_metadata.go)（74 行）

4 个不惊动冷资源的查询小方法：
- `DatabaseIdentities()`（[catalog_metadata.go:6-17](../../tsdb/engine/catalog_metadata.go#L6-L17)）与 `DatabaseIdentity(name)`（[catalog_metadata.go:34-46](../../tsdb/engine/catalog_metadata.go#L34-L46)）：锁 `s.mu` 把 16B `Identity` `hex.EncodeToString` 返回，不打开任何数据库。
- `TableID(name)`（[catalog_metadata.go:20-31](../../tsdb/engine/catalog_metadata.go#L20-L31)）：锁 `d.mu` 查 `d.registry.entries[name].ID`，不打开表。
- `SampleTags(name, limit)`（[catalog_metadata.go:49-74](../../tsdb/engine/catalog_metadata.go#L49-L74)）：`limit < 1` 返 `ErrQueryLimitExceeded`；调 `resolveExistingTable(name)`（会 `pin` 并可能懒开表）→ 依次 `RLock` 扫 `t.series.shards` 攒够 `limit` 条即停。结果无序，也不保证这些 tag 还有未过期可见点。

---

### 3.3 登记表与结构模式

#### [tsdb/engine/registry.go](../../tsdb/engine/registry.go)（358 行）

- **谁调它**：`Store`（管理 `CATALOG`）、`Database`（管理 `TABLES`）和 `AddFields`（调 `extend`）。
- **关键常量与结构**：
  - `catalogHeaderMagic = "QVDB0002"`、`tablesHeaderMagic = "QVTB0002"`、`registryRecordHeaderSize = 12`（[registry.go:39-43](../../tsdb/engine/registry.go#L39-L43)）。
  - `catalogDefinition`（[registry.go:57-67](../../tsdb/engine/registry.go#L57-L67)）：一个结构体借 `omitempty` 扛 3 种记录——建库（`ID/Name/Identity`）、建表（`ID/Name/Kind/Schema=1/Precision/Partition/Fields`）、加字段（`ID/Name/Schema=old+1/Added`）。
  - `namedRegistry`（[registry.go:71-78](../../tsdb/engine/registry.go#L71-L78)）：持有 `file`、`owner`（锁句柄）、`entries`、`lastID`、`tables`（区分 `CATALOG` 与 `TABLES`）、`failed`（一旦写/Sync 失败就永久锁死）。
- **核心函数**：
  - `validCatalogName`（[registry.go:79-81](../../tsdb/engine/registry.go#L79-L81)）：拒绝空串、`.`、`..`、非法 UTF-8、`/`、`\`、`\x00`。
  - `registryHeader`（[registry.go:84-93](../../tsdb/engine/registry.go#L84-L93)）：`CATALOG` 是 8B；`TABLES` 是 32B，尾部 4B CRC 覆盖前 28B（魔数 + `parent.ID` + 16B `Identity`）。把库目录换错位置时这里直接拒开。
  - `encodeRegistryRecord` / `decodeRegistryRecord`（[registry.go:96-129](../../tsdb/engine/registry.go#L96-L129)）：前 8B（`bodyLen` + `bodyCRC`）有自己独立的 4B `headCRC`（[registry.go:117-119](../../tsdb/engine/registry.go#L117-L119)）。只有 `headCRC` 通过且 `bodyLen > len(data)-12` 时才返回 `incomplete=true`，允许截断。
  - `openNamedRegistry`（[registry.go:131-164](../../tsdb/engine/registry.go#L131-L164)）：先 `OpenFile` 再拿独占锁 `lockExclusiveFile(f)`；`create=true` 写头 + `f.Sync()` + `disk.SyncDir(dir)`；`create=false` 调 `r.read(header)`。失败会 `owner.Close()` 并包装路径。
  - `read`（[registry.go:166-203](../../tsdb/engine/registry.go#L166-L203)）：若文件头不匹配先尝试 `repairEmptyCatalogHeader`；循环解码调用 `restoreDefinition`；若 `pos < len(data)`（末尾有半截记录）原地 `Truncate(pos)` + `Seek(pos)` + `Sync()`。
  - `repairEmptyCatalogHeader`（[registry.go:207-226](../../tsdb/engine/registry.go#L207-L226)）：只修 `CATALOG`（不修 `TABLES`），且要求文件字节是 `"QVDB0002"` 的真前缀、同时目录里只有 `CATALOG` 这一个条目，补齐剩余字节并同步文件与目录。
  - `allocate`（[registry.go:230-252](../../tsdb/engine/registry.go#L230-L252)）：递增 `r.lastID` 并 `os.Mkdir(path, 0755)`；遇到 `os.IsExist(err)` 直接 `continue` 跳号，避免上一次创建崩溃留下的孤儿目录被新表名认领。
  - `restoreDefinition`（[registry.go:260-317](../../tsdb/engine/registry.go#L260-L317)）：严格校验 3 种记录字段互斥——比如 `restoreAddFields` 要求 `r.tables` 为真、表已存在且是 `StructureKind`、`ID` 一致、`d.Schema == old.Schema+1` 且其余无关字段全为空；建表记录要求 `d.ID > r.lastID`、`Schema == 1`、非浮点表 `Precision == 0`、`Partition > 0`；建库记录要求 `len(Identity) == 16`。
  - `publish` / `extend` / `appendRecord`（[registry.go:319-358](../../tsdb/engine/registry.go#L319-L358)）：`publish` 先 `disk.SyncDir` 确保新子目录目录项落盘，再追加并 `Sync()`，最后才写内存 `r.entries`。写或同步出错会置 `r.failed = err`，后续 DDL 全拒。
- **读这里最容易问号脸的代码**：
  - [registry.go:179](../../tsdb/engine/registry.go#L179)：循环条件 `len(data)-pos >= registryRecordHeaderSize`，如果尾端只剩下 1~11 字节，直接退出循环走进 `pos < len(data)` 的截断分支。这没毛病，因为连 12B 帧头都没写完，肯定是崩溃留下的残骸。

#### [tsdb/engine/database_schema.go](../../tsdb/engine/database_schema.go)（151 行）

管结构表（`StructureKind`）的字段树、修订号和校验：
- `Field`（[database_schema.go:22-28](../../tsdb/engine/database_schema.go#L22-L28)）：字段在父切片里的下标 `+1` 就是永久 1-based 字段编号；未导出的 `introduced uint32` 记的是该字段在哪个修订号加入（从 `TABLES` 追加历史恢复），`publicFields`（[database_schema.go:42-49](../../tsdb/engine/database_schema.go#L42-L49)）对外返回时会深拷贝并把 `introduced` 清 0。
- `tableSchema` / `schemaFor`（[database_schema.go:55-68](../../tsdb/engine/database_schema.go#L55-L68)）：`StructureKind` 会调用 `compileStructureLayout(fields)` 编译运行期布局；`atRevision(rev)`（[database_schema.go:71-79](../../tsdb/engine/database_schema.go#L71-L79)）只在 WAL 恢复遇到旧修订号时调用，`fieldsAt` 遇 `f.introduced > rev` 就 `break`（因为字段只追加不重排，后面的只可能更大）。
- `extendFields` / `appendFieldsAt`（[database_schema.go:94-151](../../tsdb/engine/database_schema.go#L94-L151)）：检查嵌套深度 `< maxStructureDepth`（`qvp.MaxStructureDepth`）；拒绝空名、非法 UTF-8、同批重名或通过指针 `active[src]` 构成的环；`Precision` 只允许 `FloatKind` 且 `[0, 19]`；`Fields` 只允许 `StructureKind`；若同名字段已存在，只允许双方都是 `StructureKind` 且新 `Fields` 非空（递归追加子字段并保留旧的 `introduced`）。
- 配合 `api_database.go` 里的 `AddFields`（[api_database.go:116-151](../../tsdb/engine/api_database.go#L116-L151)）：锁 `t.schemaGate.Lock()` → 调 `t.waitIngest()` 排干旧版本批次 → 锁 `d.mu` 调 `d.registry.extend(...)` 同步落盘 `TABLES` → 原子更新 `t.parts.schemaRevision` 和 `t.schema`。只卡这一张结构表。

---

### 3.4 数据库门面与共享日志协调

#### [tsdb/engine/database.go](../../tsdb/engine/database.go)（358 行）

- **谁调它**：`Store.CreateDatabase` / `Store.Database` 调 `openDatabase`；`api_database.go` 调 `createTable` / `table` / `lookup`；`dbJournal` 回调 `flushTableByID`；`Store.Close` / `CloseDatabase` 调 `close`。
- **关键结构体** `Database`（[database.go:26-37](../../tsdb/engine/database.go#L26-L37)）：`retireErrors`（自动回收失败的永久错误）、`pressureJobs sync.WaitGroup`（追 `flushForStore` 任务）、`mu`、`dir`、`opts`、`registry`、`journal`、`open map[uint32]*Table`、`byName sync.Map`（热点缓存）、`closed` + `closedFlag atomic.Bool`（无锁快速拦截）。
- **核心函数**：
  - `openDatabase`（[database.go:43-156](../../tsdb/engine/database.go#L43-L156)）：
    1. 顶部 `defer` 做失败兜底：按 `started[id]` 区分——已起协程的表调 `abortWorkers()`，未起协程的表只调 `closeFiles()`（[database.go:54-60](../../tsdb/engine/database.go#L54-L60)），再关 `journal` 和 `reg.owner`。
    2. 遍历 `reg.entries` 调 `catalogTableWatermark(td, def.ID)`（[database.go:69-80](../../tsdb/engine/database.go#L69-L80)）收集每张表的 `watermark`，**此时冷表根本不 `openTable`**。
    3. 如果 `opts.WriteBufferBytes > 0`，先给所有定长表（`FloatKind`/`IntKind`/`BoolKind`）算出 `limits[id] = b.replayLimit()` 传给 `wal.OpenSharedLimited`（[database.go:90-103](../../tsdb/engine/database.go#L90-L103)）。
    4. 回调里：校验 `def` 存在且 `0 < r.Schema <= def.Schema` → 懒调 `d.load(def)` 真正打开这张脏表 → 若 `t.write.budget != nil`，置 `bounded = true` 并调 `t.decodeBudgetRecord(r, true)`（只校验）；否则用 `history` 缓存重建历史 `tableSchema` 并调 `t.decodeRecord(..., false)`（直接回放进内存表）。
    5. 如果 `bounded == true`，调 `d.replayBounded(log)` 做第二轮有界回放（失败则 `log.Close()` 返回）。
    6. 在 `d.mu.Lock()` 下创建 `newDBJournal`、对所有已加载脏表依次 `finishStartup()`（标记 `started[id] = true`）并 `register()`，放锁后再调 `d.journal.checkPressure()`（[database.go:132-147](../../tsdb/engine/database.go#L132-L147)）。
  - `catalogTableWatermark`（[database.go:155-184](../../tsdb/engine/database.go#L155-L184)）：只读 `MANIFEST`、打开 `SERIES` 检查 `info.Size() >= m.seriesBytes`、读 16B 头调 `seriesHeaderOffset`，返回 `m.watermark`。
  - `createTable`（[database.go:207-242](../../tsdb/engine/database.go#L207-L242)）：锁 `d.mu` → `registry.allocate` → `initTableFiles` → `d.load` → **先 `series.sync()`、`man.sync()`、`disk.SyncDir(dir)`，再 `registry.publish(def)`** → `t.finishStartup()` → `t.register()`。失败会从 `d.open` 删掉并 `closeFiles()`。
  - `table` 与 `lookup`（[database.go:244-307](../../tsdb/engine/database.go#L244-L307)）：`table()` 只是 `lookup(name, want, false)`（不 `pin` 也不写 `byName`）；`lookup()` 锁 `d.mu`，校验类型，循环检查 `d.retireErrors[def.ID]` 和 `t.use.done`（有人正在回收就放 `d.mu` 等 `<-ch` 再重查），没有则懒 `d.load` + `finishStartup` + `register`；若 `pin=true` 则 `t.pin()` 并写入 `d.byName`。
  - `flushTableByID`（[database.go:313-345](../../tsdb/engine/database.go#L313-L345)）：`dbJournal` 压力刷盘回调。`t == nil` 时在 `d.mu` 内复核 `_, blocker := d.journal.wal.Pressure()`——不是自己了就返回 `nil`（说明刚才回收完），否则报错 `missing dirty table`。`t.pin()` 失败说明正在被回收，放锁等 `<-t.use.done` 并查 `d.journal.failure`。成功拿到 pin 就 `defer t.unpinQuiet()` 并调 `t.flushThrough(sealWAL)`。
  - `close`（[database.go:347-358](../../tsdb/engine/database.go#L347-L358)）：先置 `closedFlag = true`，再锁 `d.mu` 置 `closed = true` 并 `byName.Clear()`，放锁依次：`journal.stopPressure()` → `pressureJobs.Wait()` → `closeTables()` → `journal.close()` → `registry.owner.Close()`。
- **读这里最容易问号脸的代码**：
  - [database.go:137-149](../../tsdb/engine/database.go#L137-L149)：为什么非要锁住 `d.mu` 才建 `newDBJournal` 和调 `finishStartup()`？因为 `newDBJournal` 一启动就起了 `flushUnderPressure` 协程，万一恢复阶段 `WAL` 就超了 75%，它随时可能回调 `flushTableByID`。锁住 `d.mu` 就能把还没 `finishStartup` 的半成品表彻底挡在外面。

#### [tsdb/engine/database_journal.go](../../tsdb/engine/database_journal.go)（232 行）

- **谁调它**：表写入准入调 `admitTracked`（[table_write.go:79](../../tsdb/engine/table_write.go#L79)）；写线程调 `appendFramed`（[table_wal.go:141](../../tsdb/engine/table_wal.go#L141)）；提交检查点调 `checkpoint`；`Sync`/`SyncPoint` 调 `sync`/`syncThrough`；后台协程调 `d.flushTableByID`。
- **阈值公式** `databaseWALLimits`（[database_journal.go:28-34](../../tsdb/engine/database_journal.go#L28-L34)）：

| 参数 | 公式 | 默认值（`WALBudgetBytes == 0`） | 用途 |
| --- | --- | --- | --- |
| `hard` | `opts.WALBudgetBytes`（`<=0` 取 `4 * 64 MiB`） | `256 MiB` | `admit()` 硬水位，阻塞新写入 |
| `segment` | `max(1, min(64 MiB, hard/4))` | `64 MiB` | 传给 `wal.OpenSharedLimited` 的单段轮转上限 |
| `soft` | `hard - hard/4`（防 `hard*3` 溢出） | `192 MiB` | 75% 软水位，触发 `flushUnderPressure` 刷最老阻塞表 |

- **核心结构体** `dbJournal`（[database_journal.go:37-47](../../tsdb/engine/database_journal.go#L37-L47)）：`wal *wal.Shared`、`pressure`（容量 1 的通知 chan）、`stopWatch`、`watchers`、`stopOnce`、`failure atomic.Pointer[tableFailure]`、`stopping atomic.Bool`、`admission *sync.Cond`。
- **后台协程**：`newDBJournal`（[database_journal.go:49-65](../../tsdb/engine/database_journal.go#L49-L65)）一定起 `flushUnderPressure`，仅 `opts.Sync == Synced` 时再起 `syncPeriodically(opts.SyncInterval)`。注意没有独立“WAL 写线程”——各表写线程直接调 `j.wal.AppendFramed` 在 `wal.Shared` 内部互斥锁下写盘，省掉一层 channel 交接。
- **核心函数**：
  - `admitTracked(w)`（[database_journal.go:72-97](../../tsdb/engine/database_journal.go#L72-L97)）：快路径先看 `j.wal.RetainedSize() < j.hard`，直接一次原子读返回 `admissionError()`。慢路径锁 `j.admission.L`，循环查 `size, blocker := j.wal.Pressure()`；如果 `size < j.hard || blocker == 0` 就放行（`blocker == 0` 说明没有脏表可刷了，不放行会永久死锁）。阻塞前还会 `j.checkPressure()` 再踢一脚后台刷盘。**关键点：调用时未持任何表锁！**
  - `appendFramed` / `append`（[database_journal.go:126-147](../../tsdb/engine/database_journal.go#L126-L147)）：只查 `j.failure`，不查 `j.stopping`；出错则 `j.fail(err)` 锁死并广播唤醒阻塞写方；成功后 `j.checkPressure()`。
  - `checkpoint`（[database_journal.go:163-170](../../tsdb/engine/database_journal.go#L163-L170)）：调 `j.wal.Checkpoint(tableID, through)`；成功后 `checkPressure()` + `wakeWriters()`。
  - `syncThrough(lsn)`（[database_journal.go:176-181](../../tsdb/engine/database_journal.go#L176-L181)）：查 `j.failure` 后调 `j.wal.SyncThrough(lsn)`；`sync()` 就是 `syncThrough(0)`。
  - `flushUnderPressure`（[database_journal.go:199-214](../../tsdb/engine/database_journal.go#L199-L214)）与 `syncPeriodically`（[database_journal.go:183-197](../../tsdb/engine/database_journal.go#L183-L197)）：注意只要 `j.flush(table)` 或 `j.sync()` 返一次非 nil 错误，就会置 `j.fail(err)` 并直接 `return` 退出协程。
  - `stopPressure` / `close`（[database_journal.go:216-232](../../tsdb/engine/database_journal.go#L216-L232)）：`stopOnce` 置 `stopping=true`、`wakeWriters()`、`close(stopWatch)`，再 `watchers.Wait()`；`close()` 还会关 `j.wal` 并把 `j.failure` 和关闭错误 `errors.Join` 起来。
- **读这里最容易问号脸的代码**：
  - [database_journal.go:127-130](../../tsdb/engine/database_journal.go#L127-L130)：为什么 `admitTracked` 会拦 `j.stopping`，`appendFramed` 却不拦？因为 `Database.close()` 先调 `stopPressure()`（把 `stopping` 置 `true`，挡住所有还没过准入的新写请求），然后才调 `closeTables()` 把已经入队的批次排干写进 WAL。如果 `appendFramed` 也拦 `stopping`，关库时已接进内存的批次就全丢了。

---

### 3.5 表引擎总览与元数据

#### [tsdb/engine/table.go](../../tsdb/engine/table.go)（278 行）

- **谁调它**：`Database.load` 调 `openTable`；`finishStartup` 调 `startWorkers`；外部 `Sync`/`Stats`/`PartCount`/`DamagedParts` 都在这里。
- **关键结构体** `Table`（[table.go:97-146](../../tsdb/engine/table.go#L97-L146)）：
  - 身份与所属：`identity *tableIdentity`、`use *residency`、`dir`、`opts`、`owner *Database`、`lock io.Closer`、`id`、`kind columncodec.Kind`。
  - 模式与回放：`schema atomic.Pointer[tableSchema]`、`schemaGate sync.RWMutex`、`nextDeclared uint32`、`replay *replayState`（`finishStartup` 后置 `nil` 释放）。
  - 五大子系统：`series`、`man`、`parts` + 5 个子状态（`ingest`、`write`、`flush`、`merge`、`view`）。
  - 统计与关闭：`failed`、`closeMu`、`filesMu`、`mergeMu`、`CommitHook`（测试故障注入）、`quit`/`done`、`activeCharge`/`activeCapacity`、`progress`、`statsMu`/`stats`。
- **关键函数**：
  - `openTable`（[table.go:154-205](../../tsdb/engine/table.go#L154-L205)）：如果是变长表（`qvp.VariablePayload(kind)`），**强行把 `opts.WriteBufferBytes = 0`** → `setDefaults()` → `newWriteBufferBudget` → `acquireTable(dir)`（拿 `SERIES` 独占锁）→ `openPartStore` → 初始化 3 个 `sync.Cond` → 固定 `ingest.maxQueued = 1`，`blockPoints = min(opts.ingestBlockRows, budget.maxBatchRows)`（启用预算时）→ `FloatPrecision > 0` 时预计算 `precMul = math.Pow10(...)` → 调 `tbl.recover()`，失败则 `tbl.closeFiles()`。
  - `startWorkers`（[table.go:207-221](../../tsdb/engine/table.go#L207-L221)）：置 `merge.started = true`，起 `mergeLoop`、`flushLoop`、`ingestLoop`，仅 `FlushInterval > 0` 时再起 `ageLoop`。
  - `Sync`（[table.go:225-236](../../tsdb/engine/table.go#L225-L236)）：`filesMu.RLock()` → 查 `tbl.err()` → `waitIngest()` → `tbl.owner.journal.sync()` → `tbl.fail(err)`。
  - `fail`（[table.go:250-254](../../tsdb/engine/table.go#L250-L254)）：`CompareAndSwap(nil, &tableFailure{err})` 只留首个错误，成功才调 `notifyWriteBuffer()`。
  - `Stats`（[table.go:266-273](../../tsdb/engine/table.go#L266-L273)）：锁 `statsMu` 拷贝 `stats`，再调 `sampleProgress(&s.Write)` 和填入 `tbl.activeCapacity.Load()`。
- **读这里最容易问号脸的代码**：
  - [table.go:263](../../tsdb/engine/table.go#L263)：`DamagedParts()` 直接读 `tbl.stats.DamagedParts` 没加 `statsMu`。它只在 `openTable -> recover()` 里改一次，运行期永远只读，所以没有竞争。
  - [table.go:190-194](../../tsdb/engine/table.go#L190-L194)：`tbl.ingest.maxQueued = 1` 写死了（不是配置项）。因为 `reserveBatch` 等 `len(queue) < maxQueued` 放行时 `queue` 必为空，紧接着 `freezeLocked()` 把旧 `active` 扔进 `queue` 绝不会超限。

#### [tsdb/engine/series_catalog.go](../../tsdb/engine/series_catalog.go)（314 行）

- **谁调它**：建表调 `initTableFiles`；冷表检查调 `seriesHeaderOffset`；打开表调 `openSeriesCatalog`；写入调 `resolve`/`create`；刷盘与大声明调 `persist`；关闭调 `sync`/`close`。
- **常量与结构**：`seriesFileMagic = "\x00\x00\x00\x00QVS1"`（前 4 字节故意是 `\x00`），`seriesFileHeaderSize = 16`，`maxSeriesName = math.MaxUint32 - 4`（约 4 GiB，因为 4B 长度里含 `sid`），`seriesCatalogShards = 256`（[series_catalog.go:34-39](../../tsdb/engine/series_catalog.go#L34-L39)）。
  - `seriesCatalog`（[series_catalog.go:90-99](../../tsdb/engine/series_catalog.go#L90-L99)）：256 个 `RWMutex + map[string]*series` 分片 + 一个无锁直映表 `cache atomic.Pointer[seriesCache]` + `nextID atomic.Uint32`（因为从 0 严格连续递增，它就是当前序列总数）+ 受 `mu` 保护的 `f`/`pending`/`dirty`/`fileBytes`。
- **核心函数**：
  - `initTableFiles`（[series_catalog.go:47-56](../../tsdb/engine/series_catalog.go#L47-L56)）：只在新建表目录里建 `data/`、写 16B `SERIES` 头和空 `MANIFEST`。
  - `openSeriesCatalog`（[series_catalog.go:115-180](../../tsdb/engine/series_catalog.go#L115-L180)）：先建 1024 槽 `seriesCache` → 读全文件，检查 `len(data) >= required` 和 `seriesHeaderOffset` → 逐条解码：检查 `length >= 4`、`crc32c(body)`、`id == c.nextID.Load()`、tag 不重复、**且 `required` 没落在某条记录的正中间**（[series_catalog.go:148-151](../../tsdb/engine/series_catalog.go#L148-L151)）→ 循环后核对 `off >= required` → 如有末尾半截残骸（`off < len(data)`）则 `Truncate(off)` → `Seek(off)` → 调 `rebuildCache()` 按实际序列数把直映表扩到位。
  - `resolve(tag)`（[series_catalog.go:183-197](../../tsdb/engine/series_catalog.go#L183-L197)）：用全局随机种子 `hashSeed` 的 `maphash.String` 算 `h`；先无锁查 `t.slot[h&t.mask]`（匹配 `s.Tag == tag` 直接返回）；冲突或未命中回退查 `shards[h&255]`，找到后用 `CompareAndSwap(nil, s)` 填进空槽（不挤掉别人）。
  - `create(tag)`（[series_catalog.go:200-223](../../tsdb/engine/series_catalog.go#L200-L223)）：拿分片写锁 double check → **再拿 `c.mu` 分配 `nextID.Add(1)-1` 并立即把编码字节追加到 `c.pending`（放 `c.mu`）** → 写进 `sh.m[tag]` 并放分片锁 → `CAS(nil, s)` 顺手塞缓存 → 当 `nextID > len(t.slot)/4`（负载超 25%）时调 `rebuildCache()`。
  - `rebuildCache`（[series_catalog.go:225-240](../../tsdb/engine/series_catalog.go#L225-L240)）：槽位数从 1024 翻倍直到 `>= 4*nextID`，上限 `1<<26`（67,108,864 槽）。
  - `persist()`（[series_catalog.go:243-253](../../tsdb/engine/series_catalog.go#L243-L253)）：`c.mu` 下先 `flushPendingLocked()`（把 `pending` `Write` 到 OS 并置 `dirty=true`、累加 `fileBytes`），再 `syncLocked()`（仅 `dirty` 时 `f.Sync()`），返回 `(nextID, fileBytes, nil)` 供 `MANIFEST` 记检查点。
- **读这里最容易问号脸的代码**：
  1. [series_catalog.go:208-213](../../tsdb/engine/series_catalog.go#L208-L213)：为什么要先在 `c.mu` 里把记录追加进 `pending` 才允许放进 `sh.m[tag]`？因为如果反过来，另一协程可能先看到新 `sid` 并触发 `persist()`，结果 `SERIES` 里跳过了这条还没追加进 `pending` 的记录，检查点就碎了。
  2. [series_catalog.go:220-239](../../tsdb/engine/series_catalog.go#L220-L239)：`rebuildCache` 没加全局锁，两个协程同时跨过 1/4 阈值会各自建一张表互相覆盖 `c.cache`。这不会丢数据——最差只是丢几次直映命中，回退去 `shards` 查一下就行。
  3. [series_catalog.go:153-155](../../tsdb/engine/series_catalog.go#L153-L155)：前面刚校验了 `id != c.nextID.Load()` 报错，紧接着又写了 `if id >= c.nextID.Load() { c.nextID.Store(id + 1) }`——这只是自增 `nextID` 的顺手写法，别以为允许跳号。

#### [tsdb/engine/manifest.go](../../tsdb/engine/manifest.go)（318 行）

- **谁调它**：`catalogTableWatermark` 和 `recover()` 调 `readManifest`；`restoreParts` 调 `openAppend`；`commit`/`merge`/`Expire`/`quarantine` 调 `append`；`close` 调 `sync`/`close`。
- **常量与结构**：`manifestRewriteAt = 1024`（[manifest.go:34](../../tsdb/engine/manifest.go#L34)）。`partEntry{Ref, Seq}` 的 `Seq` 是单调递增顺序号——合并产物继承所选切片的最大 `Seq`，防止异步合并后大 `partID` 反过来盖掉新数据。
  - `manifest`（[manifest.go:139-151](../../tsdb/engine/manifest.go#L139-L151)）：`live map[partRef]uint64`（`partRef -> Seq`）、`watermark`、`maxSeq`、`seriesBytes`、`expireBefore`、`tornAt`（无截断为 `-1`）、`appendErr`（一旦失败永久锁死）。
- **核心函数**：
  - `manRecord.encode` / `decode`（[manifest.go:54-131](../../tsdb/engine/manifest.go#L54-L131)）：全 `uvarint`；`encode` 强制 `seriesBytes >= 16`（`seriesFileHeaderSize`）；`decode` 严格要求 `cut <= math.MaxInt64`、`16 <= size <= math.MaxInt64` 且 `n+k == len(src)`（不留尾随垃圾字节）。
  - `readManifest`（[manifest.go:169-204](../../tsdb/engine/manifest.go#L169-L204)）：**只读不改盘**。逐条验证 CRC 并回放 `adds`/`removes`，`watermark`/`seriesBytes`/`expireBefore` 都取 `max`（单调不减）；遇末尾残骸只把偏移记到 `m.tornAt`。
  - `openAppend`（[manifest.go:206-226](../../tsdb/engine/manifest.go#L206-L226)）：删残留 `.tmp` → 若 `tornAt >= 0` 则 `Truncate` → 若 `m.records > 1024` 则调 `compact()` → 以 `O_WRONLY|O_APPEND` 打开。
  - `compact`（[manifest.go:229-260](../../tsdb/engine/manifest.go#L229-L260)）：按 `(Partition, ID)` 排序所有 `live` part，编码成**1 条** `manRecord` 写进 `MANIFEST.tmp` → `Sync()` → `Close()` → `os.Rename` 原子替换 → `m.records = 1` → `disk.SyncDir`。
  - `append`（[manifest.go:272-295](../../tsdb/engine/manifest.go#L272-L295)）：锁 `m.mu`；若 `m.appendErr != nil` 立刻返错；强制钳制 `seriesBytes` 和 `expireBefore` 不回退；写帧并 `Sync()`——**返回 `nil` 就意味着已经 `fsync` 落盘**；失败会把结果记死在 `m.appendErr`，因为磁盘状态已经不确定了，必须重启恢复。
- **读这里最容易问号脸的代码**：
  - [manifest.go:179-181](../../tsdb/engine/manifest.go#L179-L181)：`n := int(binary.LittleEndian.Uint32(data[off:]))` 紧跟 `if off+8+n > len(data) { break }`。不像 `registry.go` 有 12B 独立头 CRC，这里如果 4B 长度位翻转成超大数，会当成半截尾记录停下，留到 `openAppend` 里截掉（但 32 位机器上 `int(uint32)` 若为负数就危险了，V2 默认跑 64 位）。

---

### 3.6 启动恢复与关闭

#### [tsdb/engine/table_recovery.go](../../tsdb/engine/table_recovery.go)（166 行）

单表启动恢复的 6 步流水线（在 `Database` 扫共享 WAL 之前完成）：

```mermaid
flowchart TD
    S1["1. readManifest (只读, 不改盘)"] --> S2["2. openSeriesCatalog (验头/ID/required, 截半截尾)"]
    S2 --> S3["3. archives.Discover (只读扫 data/*.qvp)"]
    S3 --> S4["4. restoreParts (逐区验索引/版本/分区间隔)"]
    S4 --> S4a{"遇到什么错?"}
    S4a -->|"缺文件/未知版本/OS错/间隔冲突"| Abort["直接 return err 拒开, 保留原现场"]
    S4a -->|"errCorrupt / EOF / UnexpectedEOF"| Q["先 openAppend, 再 quarantine 另存 *.bad 并移除 MANIFEST 引用"]
    S4a -->|"正常"| S5["5. archives.Reconcile (重取 liveRefs) + Seal 非 flushOutput + removeOrphans"]
    Q --> S5
    S5 --> S6["6. prepareReplay (Sync SERIES + 算 cutoff)"]
```

- `recover()`（[table_recovery.go:26-65](../../tsdb/engine/table_recovery.go#L26-L65)）：在 `restoreParts()` 之后**重新调了一次 `tbl.man.liveRefs()`** 传给 `archives.Reconcile`，因为刚刚 `quarantine` 可能已经移除了损坏区。当 `maxParts >= mergeTierFanout`（8）时，非 `flushOutput`（即合并产物）的归档文件会被 `Seal`（禁止重开后继续往长寿合并文件追加）；稀疏归档区塞进 `tbl.merge.pending` 留给后台清理。
- `restoreParts()`（[table_recovery.go:67-107](../../tsdb/engine/table_recovery.go#L67-L107)）：把 `errCorrupt`、`io.EOF`、`io.ErrUnexpectedEOF` 攒到 `damaged` 切片里，先扫完所有生效 part 确认没有 `os.ErrNotExist`、`ErrUnsupportedPartVersion` 或 `ErrPartitionInterval`（分区间隔与历史数据 `[minTs, maxTs]` 冲突），**确定可开后才调 `tbl.man.openAppend()` 修改账本**，然后逐个调 `quarantine` 并累加 `tbl.stats.DamagedParts`。
- `quarantine()`（[table_recovery.go:111-128](../../tsdb/engine/table_recovery.go#L111-L128)）：先把坏区正文完整复制到 `<part>.bad` 并 `Sync()` + `SyncDir()`，再往 `MANIFEST` 追加 `removes: []partRef{ref}` 并 `delete(tbl.man.live, ref)`。如果复制 `.bad` 或写 `MANIFEST` 中途崩了，旧引用还在，下次重开能原样重试。
- `removeOrphans()`（[table_recovery.go:130-144](../../tsdb/engine/table_recovery.go#L130-L144)）：删 `data/` 下残留的 `.qv-extent-*.tmp`。
- `preserveDamaged()`（[table_recovery.go:146-166](../../tsdb/engine/table_recovery.go#L146-L166)）：`MkdirAll` → `O_CREATE|O_TRUNC|O_WRONLY` → `io.Copy` → `Sync` → `Close` → `SyncDir`。

#### [tsdb/engine/table_mem_budget_recovery.go](../../tsdb/engine/table_mem_budget_recovery.go)（196 行）

为什么启用 `WriteBufferBytes` 的定长表不能边扫 WAL 边刷盘？两个冲突：
- 一次性全塞内存会爆预算；
- 边读边刷盘并回收旧 WAL 段，万一日志尾部有损坏，前面已经提交并删段就无法保证原子恢复了。

于是这里拆成**两阶段回放**：
1. **首轮（`database.go` 调 `wal.OpenSharedLimited`）**：回调走 `decodeBudgetRecord(r, true)`（`validate=true`），只校验 CRC、序列连续性、子帧格式和单记录总行数不超 `maxBatchRows`，绝不往磁盘刷任何前缀。
2. **二轮（`replayBounded`，[table_mem_budget_recovery.go:28-58](../../tsdb/engine/table_mem_budget_recovery.go#L28-L58)）**：先 `log.Sync()` 确保完整历史落盘 → 给每张启用预算的表临时加账 `b.replayLimit() + walReaderWorkspace` → `log.Replay` 对预算表走 `decodeBudgetRecord(r, false)`（非预算表首轮已回放完，直接跳过）→ 结束退回临时账，并对 `man.currentWatermark() > 0` 的预算表统一补发 `log.Checkpoint(id, through)`。

各函数关键边界：
- `replayRows(frames)`（[table_mem_budget_recovery.go:62-95](../../tsdb/engine/table_mem_budget_recovery.go#L62-L95)）：整条共享 WAL 记录只有一个 LSN，必须整条计数和预留，不能拆子帧。注意 `tbl.kind != columncodec.Float64` 时（Int/Bool）每个子帧开头多 2 字节（kind + flags），要先跳过再读 `base varint` 和 `count uvarint`；超过 `maxBatchRows` 返 `ErrWALFrameTooLarge`。
- `reserveReplay(rows)`（[table_mem_budget_recovery.go:99-113](../../tsdb/engine/table_mem_budget_recovery.go#L99-L113)）：`need = rows*memtable.ReservationPerRow + b.slotSlack`。如果装不下，或活动表 `sealCharge >= MemtableBytes`，就同步调 `flushReplayMemtable()` 腾空间；刷完还装不下就直接返 `ErrWALFrameTooLarge`。
- `flushReplayMemtable()`（[table_mem_budget_recovery.go:117-126](../../tsdb/engine/table_mem_budget_recovery.go#L117-L126)）：调用 `tbl.commitMemtable(m, false)`——**第二个参数 `retireWAL=false` 是命门**，绝不能在二次扫描还没读完时就把正在读的旧 WAL 段删掉。
- `decodeBudgetRecord(r, validate)`（[table_mem_budget_recovery.go:135-196](../../tsdb/engine/table_mem_budget_recovery.go#L135-L196)）：处理带 `r.Large != nil` 的大记录（比如一批只写几个点、却顺带补声明了海量 `PrepareTag` 名字）。读末尾 4B 得到声明区长度 `n` → `split := src.Size() - 4 - n` → 校验 `split+4 <= replayLimit()` → 仅在 `validate == true` 时用 `bufio.NewReader(io.NewSectionReader(...))` 流式把声明区还原进 `seriesCatalog`（不把整个声明区一次性读进内存）→ 把 `frames[:split]` 拷到 `split+4` 长度切片里（末尾 4 个零字节充当空声明区长度），复用 `tbl.decodeRecord(r.LSN, frames, nil, validate)`！

#### [tsdb/engine/table_close.go](../../tsdb/engine/table_close.go)（158 行）

正常关闭 `close()`（[table_close.go:27-72](../../tsdb/engine/table_close.go#L27-L72)）必须严格按这 7 步走，一步不能调换：
1. 锁 `closeMu`（挡住 `PrepareTag(s)`）；若 `tbl.isClosing()` 直接返 `ErrClosed`。
2. 调 `tbl.stopIngest()`：置 `ingest.closing=true`、`ingest.err=ErrClosed`，排干已入队批次；只把写线程真实故障 `ingest.fail` 记入 `err`。
3. 锁 `write.mu` → `sealLocked(sealClose)` 封掉最后一张活动表 → 若 `err == nil` 取 `tbl.err()`。
4. 锁 `flush.mu` → `waitLocked()` 等封表队列刷空 → 置 `flush.closing = true` 并广播。
5. 调 `tbl.stopMerge()`（置 `cancel=true` 取消未完归并）→ `close(tbl.quit)` → `tbl.done.Wait()` 等全部后台协程退出 → 合并 `tbl.mergeErr()`。
6. 两个很关键的收尾判断（[table_close.go:59-64](../../tsdb/engine/table_close.go#L59-L64)）：
   - 如果这次 `close` 是 `resourceManager` 触发的自动回收（`tbl.use != nil && tbl.use.done != nil`），额外调 `tbl.series.persist()`！这样“只 `PrepareTag` 了但还没写过点”的空测线在自动回收重开后不会变成未知测线。
   - 如果 `tbl.opts.Sync != SyncOff`，调 `syncAll()`（依次 `series.sync()`、`man.sync()`、`owner.journal.sync()`）。
7. 调 `tbl.fail(ErrClosed)` → 调 `tbl.closeFiles()`。

对比 `abortWorkers()`（[table_close.go:89-108](../../tsdb/engine/table_close.go#L89-L108)）：供启动回滚与测试模拟进程崩溃使用。**不拿 `closeMu`、不排干队列、不封表、不 sync**，直接置 `ingest.closing=true, ingest.abort=true, ingest.err=ErrClosed`、`tbl.fail(ErrClosed)`、`flush.closing=true`、`stopMerge()`、`close(quit)`、`done.Wait()`、`closeFiles()`。

`closeFiles()`（[table_close.go:120-158](../../tsdb/engine/table_close.go#L120-L158)）细节：
- 先清空 `identity.direct` 并 `chargeActive(0)`。
- 依次拿 `filesMu.Lock()` 和 `mergeMu.Lock()`，等在途查询和 `Sync` 全退出。
- 启用 `WriteBufferBytes` 时，不把 `view.current` 置 `nil`，而是 `swap` 进一个 `active/sealed/parts` 全为 `nil` 的**空快照**，再 `Detach()` 旧内存表；因为 `writeCutoff()` 不持 `filesMu` 就读 `view.current.Load().expireBefore`，置 `nil` 会直接空指针 panic。
- 最后依次调 `closeWriteBuffer`、`series.close`、`man.close`、`parts.close`、`lock.Close`。

---

### 3.7 发布屏障、进度、统计与诊断小文件

#### [tsdb/engine/table_publication.go](../../tsdb/engine/table_publication.go)（65 行）

把“查询等待读己所写”和“写线程处理下一批”拆开，避免查询去抢 `ingest.mu` 顺带冻结小批：
- `accepted atomic.Uint64` 在 `ingest.mu` 内递增；`done`/`lsn`/`err`/`failed` 受 `p.mu` 保护。
- 锁顺序是 `ingest.mu -> p.mu`（`notifyPublicationLocked`，[table_publication.go:23-31](../../tsdb/engine/table_publication.go#L23-L31)）。失败/关闭推进 `done` 时不更新 `lsn`，但会复制 `in.err` 和 `in.fail != nil`。
- 写线程成功发布整块后调 `advance(done, lsn)`（[table_publication.go:35-42](../../tsdb/engine/table_publication.go#L35-L42)）同时推进 `done` 和 `lsn`。
- `publishedThrough()`（[table_publication.go:52-65](../../tsdb/engine/table_publication.go#L52-L65)）只捕获**一次** `target := p.accepted.Load()`，所以后面不断涌来的新写入不会饿死本次查询；`p.changed` 条件变量还是懒初始化的。

#### [tsdb/engine/sync_point.go](../../tsdb/engine/sync_point.go)（45 行）

`SyncPoint` 只存 `{db *Database, lsn uint64}`（[sync_point.go:5-8](../../tsdb/engine/sync_point.go#L5-L8)），不挂内存表、快照或文件锁。
- `Database.SyncPoint(table)`（[sync_point.go:12-31](../../tsdb/engine/sync_point.go#L12-L31)）：`resolveExistingTable` → `filesMu.RLock()` → `t.err()` → `t.publishedThrough()` → 查 `d.journal.failure`，返回 `{d, lsn}`（注意返回时不代表已落盘！）。
- `p.Sync()`（[sync_point.go:40-45](../../tsdb/engine/sync_point.go#L40-L45)）：检查 `p.db == nil || p.db.closedFlag.Load()` 后调 `p.db.journal.syncThrough(p.lsn)`。同一次开库内可以对多表各取一个 `SyncPoint`，只挑 `LSN()` 最大的那个调 `Sync()` 就够确认前面的全部持久化。

#### [tsdb/engine/table_progress.go](../../tsdb/engine/table_progress.go)（64 行）

定义 `WriteProgress`（[table_progress.go:12-26](../../tsdb/engine/table_progress.go#L12-L26)）、`writeCounters` 和 `waitCounter.wait(c)`（记录 `Cond.Wait()` 次数与墙钟时长）。
- `sampleProgress`（[table_progress.go:44-64](../../tsdb/engine/table_progress.go#L44-L64)）有两个小心机：`WALSyncedLSN` 和 `WALRetainedBytes` 是**整库共享值**，不能逐表相加；采样顺序是逆流水线的（先读 `Published`，再读 `Accepted`），这样就算并发推进，无符号减法 `AcceptedRows - PublishedRows` 也不会下溢成天文数字。

#### [tsdb/engine/table_memory_stats.go](../../tsdb/engine/table_memory_stats.go)（47 行）

不依赖 `WriteBufferBytes`，按内存表代统计 `MemtableStats`（[table_memory_stats.go:5-12](../../tsdb/engine/table_memory_stats.go#L5-L12)）。只在 `installSnapshot`（`delta = +1`）和最终 `release`（`refs == 0` 时 `delta = -1`）调 `trackView`（[table_memory_stats.go:16-33](../../tsdb/engine/table_memory_stats.go#L16-L33)）。封表刷完解绑时调 `finishSealed(m)`（[table_memory_stats.go:35-47](../../tsdb/engine/table_memory_stats.go#L35-L47)）：先从 `Sealed` 减去，如果仍有旧查询视图攥着（`m.views > 0`），打标 `m.retired = true` 并转记进 `Retained`，直到最后一个视图归零才扣掉。

#### [tsdb/engine/probe_flush_timing.go](../../tsdb/engine/probe_flush_timing.go)（76 行）

刷盘性能诊断用的轻量计时器 `flushTiming`（[probe_flush_timing.go:7-17](../../tsdb/engine/probe_flush_timing.go#L7-L17)），用 `tally{n, total, max}` 汇总 `sealWait`、`queueWait`、`commit`、`sort` 耗时，并用两个定长 64 格环形缓冲 `ring` 保存最近 64 次封表等待和提交区间（[probe_flush_timing.go:35-53](../../tsdb/engine/probe_flush_timing.go#L35-L53)），时钟取自 `monotonicNanos()`。

---

### 3.8 平台封装小文件

#### [file_lock.go](../../tsdb/engine/file_lock.go)（27 行） + [unix](../../tsdb/engine/file_lock_unix.go)（27 行） + [windows](../../tsdb/engine/file_lock_windows.go)（24 行） + [other](../../tsdb/engine/file_lock_other.go)（43 行）

`acquireTable(dir)` 以 `O_RDWR` 打开永不替换的 `SERIES` 文件并调用 `lockExclusiveFile(f)`（`CATALOG` 和 `TABLES` 也复用同一个 `lockExclusiveFile`）：
- **Unix**（`darwin/dragonfly/freebsd/illumos/linux/netbsd/openbsd`）：`syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)`，`EINTR` 重试，`EWOULDBLOCK` 映射为 `ErrTableInUse`，`interprocessTableLock = true`。
- **Windows**：调用 `kernel32.dll` 的 `LockFile`，锁偏移设为 `dwFileOffsetLow = 0xfffffffe`、`dwFileOffsetHigh = 0x7fffffff`、长度 `1`（即 `0x7ffffffffffffffe` 处 1 字节，远超真实文件正文，免得挡住自身句柄读写追加）；errno `33`（`ERROR_LOCK_VIOLATION`）映射为 `ErrTableInUse`，`interprocessTableLock = true`。
- **Other**：`interprocessTableLock = false`，用全局 mutex 保护的 `localTables.owners` map 靠 `os.SameFile(info, owned)` 只做进程内互斥，关闭时从 map 删条目并关文件。

#### [clock_windows.go](../../tsdb/engine/clock_windows.go)（49 行） + [clock_other.go](../../tsdb/engine/clock_other.go)（11 行）

Windows 上 Go 的默认单调时钟跟着约 1ms 的定时器中断跳变，短延迟探针全测出 `0`。所以 `clock_windows.go` 用 `sync.Once` 惰性加载 `QueryPerformanceCounter` 和 `QueryPerformanceFrequency`（若老系统缺失符号触发 `Addr()` panic 就 `recover` 降级回 `time.Now().UnixNano()`），换算纳秒时先整除再算余数 `c/qpcHz*1e9 + c%qpcHz*1e9/qpcHz` 避免 `c * 1e9` 溢出 `int64`。非 Windows 直接返回 `time.Now().UnixNano()` 和 `time.Since(time.Unix(0, earlier))`。

---

## 四、合上代码自测

1. **重启一个有 500 张表的库，只有 3 张表在共享 WAL 里有未落盘记录。另外 497 张冷表打开期间会做哪些磁盘操作？会起后台协程吗？**
   <details><summary>点开看答案</summary>
   不会起后台协程，也不调 <code>openTable</code>、不扫 <code>data/*.qvp</code>。只会在 <code>catalogTableWatermark</code> 里做 3 件事：<code>readManifest</code> 只读解析 <code>MANIFEST</code>（不截断不 compact）、打开 <code>SERIES</code> 校验文件长度 <code>&gt;= m.seriesBytes</code>、读前 16B 校验魔数/tableID/CRC，取出 <code>m.watermark</code> 交给共享 WAL 当旧段回收依据。
   </details>

2. **某个协程先 `PrepareTag("unused")` 却一直没写入，随后 `resourceManager` 因为 `MaxResidentTables` 把这张空闲表自动回收了，再后来业务按名重开这张表查 `"unused"`。为什么不会丢？如果改用 `Database.Close()` 再重开呢？**
   <details><summary>点开看答案</summary>
   <code>Table.close()</code>（<code>table_close.go:59-61</code>）专门判断了 <code>tbl.use != nil &amp;&amp; tbl.use.done != nil</code>（也就是被自动回收触发的关闭），会额外调用 <code>tbl.series.persist()</code> 把未刷出的 <code>pending</code> 序列记录落盘。而正常 <code>Database.Close()</code> 时 <code>t.use.done</code> 是 <code>nil</code>，不会调 <code>series.persist()</code>（<code>syncAll()</code> 里的 <code>series.sync()</code> 只刷已经 <code>Write</code> 过并置 <code>dirty=true</code> 的字节，不含 <code>pending</code>）。
   </details>

3. **开启 `WriteBufferBytes` 的定长表在二次有界回放 `replayBounded` 期间，如果活动内存表写满了触发 `flushReplayMemtable()`，为什么必须给 `commitMemtable` 传 `retireWAL = false`？**
   <details><summary>点开看答案</summary>
   因为二次回放正在 <code>log.Replay(...)</code> 流式读取共享 WAL 的旧段，如果提前上报检查点删掉了正在读的段，回放会中断；等所有段扫完后，<code>replayBounded</code> 会统一对 <code>man.currentWatermark() &gt; 0</code> 的表补调 <code>log.Checkpoint(id, through)</code>。
   </details>

4. **`MANIFEST` 记录格式和 `CATALOG`/`TABLES` 记录格式都在前面放了 `length` 和 `bodyCRC`，崩溃恢复时遇到损坏的长度字段，两者的处理行为有什么不同？**
   <details><summary>点开看答案</summary>
   <code>CATALOG</code>/<code>TABLES</code> 有 12B 独立帧头（第 8~12 字节是覆盖前 8B 的 <code>headCRC</code>），长度字段被破坏会直接判 <code>errCorrupt</code> 拒开，绝不误截；<code>MANIFEST</code> 没有独立头 CRC，如果前 4B <code>length</code> 损坏成一个超大值，<code>readManifest</code> 的 <code>off+8+n &gt; len(data)</code> 会 <code>break</code> 把它当成半截尾记录记入 <code>tornAt</code>，然后在 <code>openAppend()</code> 时截断。
   </details>

5. **`table.go` 顶部注释把锁顺序写成 `5. ingest.mu` 在 `6. flush.mu` 之前，实际代码里有违反吗？为什么没死锁？**
   <details><summary>点开看答案</summary>
   有。<code>table_flush.go:254-264</code> 的 <code>flushLoop</code> 在持有 <code>flush.mu</code> 的情况下调用了 <code>tbl.fail(err)</code> 和 <code>tbl.notifyWriteBuffer()</code>，两者都会去锁 <code>tbl.ingest.mu</code>，实际顺序是 <code>flush.mu -&gt; ingest.mu</code>。没死锁是因为 <code>ingest.mu</code> 临界区内部从不反过来拿 <code>flush.mu</code> 或 <code>write.mu</code>。
   </details>
