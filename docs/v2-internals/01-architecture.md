# 01 架构与对象模型

[返回索引](README.md) · 下一章：[写入路径](02-write-path.md)

本章回答三个问题：代码里有哪些长期存活的对象、谁拥有谁；每个对象由哪把锁保护；磁盘目录和各类 ID 如何对应到这些对象。读完后应能从一个文件路径或一个字段名反推到具体结构体。

## 1. 分层

```text
Store                      一个根目录，持有 CATALOG（库名 → 库 ID/身份）
  └── Database             一个具名库，持有 TABLES（表名 → 表 ID/类型），一条共享 WAL
        └── DB             一张表的引擎：catalog、memtable、parts、manifest、worker
              ├── sharedTable   托管表附加状态（schema、owner、序列声明水位）
              ├── catalog       SERIES：tag ↔ sid
              ├── memtable      正在写/已封存的行
              ├── partStore     归档文件、帧缓存、压缩器、下一数据区 ID
              └── manifest      MANIFEST：可见数据区、watermark、过期线
```

独立入口 `tsdbv2.Open(dir, opts)` 直接构造 `DB`，此时 `DB.shared == nil`：没有 `Database`、没有共享 WAL，`DB.wal` 是自己的私有日志。托管入口 `OpenStore` 创建的 `DB` 一定带 `sharedTable`，日志追加、同步和回收都走 `Database.journal`。

代码入口：`OpenStore`（[store.go:32](../../tsdbv2/store.go#L32)）、`Open`（[engine.go:115](../../tsdbv2/engine.go#L115)）、`openSharedTable`（[shared_table.go:33](../../tsdbv2/shared_table.go#L33)）。

## 2. 关键结构体

### 2.1 Store

[store.go:13](../../tsdbv2/store.go#L13)

| 字段 | 类型 | 含义 |
|---|---|---|
| `mu` | `sync.Mutex` | 保护 `open`、`closed` 和槽位创建 |
| `dir` | `string` | 根目录绝对/相对路径 |
| `opts` | `Options` | 打开时固化的配置，传给每个库和表 |
| `registry` | `*namedRegistry` | `CATALOG` 文件及加锁句柄 |
| `open` | `map[uint32]*databaseSlot` | 库 ID → 已打开库；惰性打开 |
| `closed` | `bool` | `Close` 后拒绝新请求 |

`databaseSlot` 让同一库的并发打开共享一次恢复结果：`slot.mu` 串行化恢复，`slot.db` 保存结果，`slot.closed` 防止 `Store.Close` 之后还能拿到句柄。

### 2.2 Database

[database.go:28](../../tsdbv2/database.go#L28)

| 字段 | 类型 | 含义 |
|---|---|---|
| `dir` | `string` | `db-<id>/` |
| `opts` | `Options` | Store 配置副本 |
| `registry` | `*namedRegistry` | `TABLES` 文件及加锁句柄 |
| `journal` | `*dbJournal` | 共享 WAL 的写线程、准入、压力任务 |
| `open` | `map[uint32]*DB` | 表 ID → 已打开表；打开后保留到库关闭 |
| `closed` | `bool` | 库关闭标志 |

`Database` 自己不保存 WAL 文件句柄；句柄在 `journal.wal.log`（`*wal`）里。`journal` 的 `flush` 回调指向 `Database.flushTableByID`，用于 WAL 压力时按表触发刷出。

### 2.3 DB（表引擎）

[engine.go:51](../../tsdbv2/engine.go#L51)

| 字段 | 含义 |
|---|---|
| `dir`、`opts`、`owner` | 表目录、固化配置、目录锁（`lockSeriesFile`） |
| `cat *catalog` | SERIES 索引与写入器 |
| `wal *wal` | 仅独立表使用 |
| `shared *sharedTable` | 托管表状态；独立表为 `nil` |
| `man *manifest` | MANIFEST 状态与追加器 |
| `parts *partStore` | 归档、压缩、帧缓存、下一区段 ID |
| `ingest ingest` | 写线程与调用方之间的有界队列 |
| `active *memtable` | 当前写入的内存表 |
| `frameB frameBuilder` | worker 复用的 WAL 编码缓冲（单线程使用） |
| `walBuf []byte` | 当前块的 WAL 载荷/帧组装缓冲（worker 使用） |
| `sealedQ []*memtable` | 等待刷出的封表，最旧在前 |
| `snap atomic.Pointer[snapshot]` | 当前查询快照 |
| `snapMu` | 安装/获取快照时保护引用计数 |
| `mergeMu` | 串行化“发布数据区/合并/过期” |
| `sealMu` | 串行化 worker 追加块与封表切换 |
| `filesMu` | 查询/同步持有读锁，关闭文件时持写锁 |
| `mu` + `cond` | 保护 `sealedQ`、`flushing`、`flushErr`、`closing` |
| `failed atomic.Pointer[dbFailure]` | 首个致命错误，后续调用快速失败 |
| `closeMu` | 只允许一个 `Close` 执行排干 |
| `stats`、`ftiming`、`droppedRows` | 统计与测试观测 |

`DB` 同时服务托管表和独立表，差异由 `shared` 是否为 `nil` 分派：

- `appendBatch`：`shared != nil && kind != Float64` 走标量/文本路径，否则走浮点列式。
- `drain`：托管表调用 `appendShared`，独立表写 `db.wal` 并直接发布。
- `Sync`：托管表同步 `journal`，独立表同步 `cat` + `wal`。
- `commit`：托管表在清单记录里写 `seriesBytes`，并在提交前 `journal.syncThrough`。

### 2.4 sharedTable

[shared_table.go:21](../../tsdbv2/shared_table.go#L21)

| 字段 | 含义 |
|---|---|
| `schema atomic.Pointer[tableSchema]` | 当前表定义；结构表在线加字段时整体替换 |
| `schemaGate sync.RWMutex` | 结构表写入批在旧定义下完成准入；`AddFields` 持写锁 |
| `owner *Database` | 共享 WAL 与库锁的持有者 |
| `id uint32` | 表 ID（写进每条 WAL 记录和 SERIES 头） |
| `kind columncodec.Kind` | 物理列类型：`Float64/Int64/Bool/String` 或复合 `0x80/0x81` |
| `nextDeclared uint32` | 下一个尚未在 WAL 声明名称的 sid |
| `byID map[uint32]*series` | 仅恢复期使用：按 sid 找序列 |
| `scratch scratchRows` | 恢复期解码复用缓冲 |
| `cutoff int64` | 恢复/写入的保留期下界 |

### 2.5 series

[catalog.go:25](../../tsdbv2/catalog.go#L25)

```go
type series struct {
    id   uint32
    name string
    last committedCache   // 仅 QueryLatest 的已落盘末值缓存
    cur  atomic.Pointer[seriesBuf] // 当前内存表中的缓冲，封表后清空
}
```

`series` 除 `last` 和 `cur` 外不可变。`cur` 让 worker 每个点少一次 map 查找；封表时 `memtable.detach` 把 `cur` 清掉，避免旧内存表被序列对象长期引用。

### 2.6 part 与 snapshot

[part.go:14](../../tsdbv2/part.go#L14)、[snapshot.go:11](../../tsdbv2/snapshot.go#L11)

- `part`：不可变区段。`f io.ReaderAt` 指向归档文件的 section（或旧式 `.part` 文件），`dir` 是内存目录，`foff` 是每帧物理偏移，`refs` 是快照引用计数，`unlinked` 表示已从清单退役、等最后一个读者释放后删除。
- `snapshot`：查询看到的 `active`、`sealed`（新到旧）、`parts`（分区升序、同分区新到旧）、`expireBefore`、`commitGen`。快照本身不可变，更新方式是复制字段后原子替换指针（[snapshot.go:49](../../tsdbv2/snapshot.go#L49)）。

## 3. 磁盘目录

```text
<root>/
  CATALOG                         库目录登记（append-only + fsync）
  db-<dbid>/
    TABLES                        表登记（append-only + fsync）
    wal/
      00000000000000000001.wal    共享 WAL 段，文件名是 20 位首 LSN
      00000000000000001234.wal
      HEAD                        两个 16 B 槽，记录回收后的首段号
    t-<tid>/
      SERIES                      tag → sid；托管表带 16 B 头
      MANIFEST                    数据区提交日志
      MANIFEST.tmp                清单压缩时的临时文件
      data/
        p<pid>-<12位序号>.qvp     归档文件，可含多个 QVA1 区段
        p=<pid>/<id>.part         旧式松散区段（仅兼容读，不再新写）
```

| 文件 | 谁写 | 谁读 | 关键内容 |
|---|---|---|---|
| `CATALOG` | `Store.CreateDatabase` | `Store.OpenStore` | 库 ID、名称、16 B 库身份 |
| `TABLES` | `Database.createTable`/`AddFields` | `Database` 打开 | 表 ID、类型、精度、分区间隔、字段修订 |
| `SERIES` | worker（`cat.flushPending`）、commit 前 `cat.sync` | 所有查询/恢复 | sid + tag 名，逐条 CRC |
| `MANIFEST` | 提交、合并、过期、隔离坏区 | `DB.recover` | 数据区增删、watermark、`seriesBytes`、过期线 |
| `.qvp` | `commit`/`merge` | 查询、合并 | `QVA1` 头 + `QVP2` 正文 |
| `.wal` | `journal.writeLoop`/`sharedWAL` | 库打开时扫描 | 共享记录 |
| `HEAD` | 回收时 | 库打开时 | 首段 LSN |

`partitionDir` 和 `partName` 仍保留旧式路径（[part_store.go:61](../../tsdbv2/part_store.go#L61)）；新写的数据一律进入归档，`loose` 路径只在打开历史目录或隔离坏区时出现。

## 4. ID 体系

| ID | 分配位置 | 作用域 | 持久化位置 |
|---|---|---|---|
| 库 ID | `namedRegistry.allocate` | `CATALOG` 内唯一 | `CATALOG` 记录、`db-<id>` 目录、`TABLES` 头 |
| 表 ID | `namedRegistry.allocate` | `TABLES` 内唯一 | `TABLES` 记录、`t-<id>` 目录、`SERIES` 头、WAL 记录 |
| sid | `catalog.nextID` | 表内唯一、从 0 连续 | `SERIES` 记录、WAL 声明、行组 run |
| 数据区 `id` | `partStore.nextID` | 表内唯一 | `QVA1` 头、`QVP2` 头、MANIFEST |
| 分区 `pid` | `partitionOf(ts, interval)` | 表内 | 文件名、`QVP2` 头、MANIFEST |
| LSN | `sharedWAL.append` | 库内连续 | WAL 记录、表 `maxSeq`/checkpoint、MANIFEST watermark |
| 模式修订 `Revision` | `AddFields` 递增 | 表内 | `TABLES` 记录、WAL 记录、`QVP2` 尾 |
| `commitGen` | 每次快照提交/过期递增 | 进程内 | 不持久化，用于末值缓存失效 |

两个容易混淆的点：

1. **表 ID 是库内 ID，不是全局 ID。** 两个库的同名表、甚至同号表，各自解释；`SERIES` 头和 WAL 记录都带表 ID，防止复制目录后错配。
2. **sid 在同一表内按“准入顺序”分配，但从 0 开始且连续。** `catalog.create` 在 `ingest.mu` 保护下调用，worker 依赖“新序列按 ID 递增首次出现”这个不变式（[shared_table.go:131](../../tsdbv2/shared_table.go#L131)）。

## 5. 锁与并发模型

### 5.1 协程

| 协程 | 启动位置 | 职责 |
|---|---|---|
| `ingestLoop` | 每表一个 | 取摄取块、写内存表、组装 WAL 载荷、发布行 |
| `flushLoop` | 每表一个 | 取封表、编码数据区、提交清单、合并 |
| `ageLoop` | `FlushInterval > 0` | 按时间封表 |
| `syncLoop` | 仅独立表且 `Synced` | 定期同步私有 WAL |
| `writeLoop` | 每库一个 | 合并各表记录、调 `sharedWAL.append`、分配 LSN |
| `flushUnderPressure` | 每库一个 | 软水位以上挑阻塞表并 `Flush` |
| `syncPeriodically` | 每库且 `Synced` | 定期同步共享 WAL |
| 查询调用方 | 每请求 | 等摄取屏障、抓快照、读内存/归档 |

### 5.2 锁顺序

代码没有显式锁层级常量；以下是实际获取/交接的大致顺序（相邻两项不一定是同时持有）：

```text
Store.mu → databaseSlot.mu            （打开库）
Database.mu → DB 内部锁               （建表/取表）
ingest.mu → sealMu                    （准入/交接与 worker 追加的先后）
sealMu → db.mu → cond                 （封表排队）
mergeMu → manifest.mu                 （发布/合并/过期）
filesMu(R) → part/snapshot 读          （查询）
filesMu(W) → mergeMu → 各文件关闭      （关闭）
```

关键规则：

- `reserveBatch` 持有 `ingest.mu` 直到 `acceptBatch` 解锁；series 解析和 ID 分配都在这段临界区内，因此“准入顺序 = sid 分配顺序 = 块内顺序”。
- worker 在 `sealMu` 下追加一个完整块，封表也在 `sealMu` 下切换；一个块不会被封表切成两半。
- 查询只从 `snap` 取指针并增引用；内存表发布用写锁，读者读已发布前缀时不再持锁。
- `filesMu` 的读锁覆盖整个查询/同步，`Close` 拿写锁后关闭文件，避免读到已关闭句柄。

### 5.3 错误传播

- worker 首次失败写入 `ingest.fail` 和 `ingest.err`；等待中的写者、`waitIngest`、`Sync`、`Flush` 都会看到。
- `db.fail` 记录首个致命错误到 `failed`，之后 `WriteBatch`、`Query`、`Open` 的后续阶段快速失败。
- 库日志写线程失败写 `journal.failure`，并唤醒 `admit` 的等待者；后续 `journal.append` 直接返回错误。
- `flushLoop` 失败写 `flushErr`；`Flush`/`Close` 等待条件会返回它，且后续封表不再推进（`sealLocked` 看到错误直接返回）。

## 6. 生命周期

### 6.1 Store 打开

`OpenStore` 只做四件事（[store.go:32](../../tsdbv2/store.go#L32)）：

1. 校验 `FloatPrecision` 和 `WALBudgetBytes`，补默认值。
2. 创建根目录，打开/创建 `CATALOG` 并加目录锁。
3. 若 `CATALOG` 不存在且目录为空，创建并写入 8 B 头 `QVDB0001` 后 fsync；非空目录但没有 `CATALOG` 则报错，避免把无关目录当库。
4. 返回 `Store`，**不打开任何库**。

### 6.2 建库

`CreateDatabase`（[store.go:67](../../tsdbv2/store.go#L67)）：

```text
registry.allocate → 创建 db-<id>/ → 生成 16 B Identity
→ openNamedRegistry(db-<id>, "TABLES", create, parent)
→ openDatabase（扫 WAL、恢复有记录的表）
→ syncDir(db-<id>) → registry.publish（CATALOG 追加并 fsync）
```

顺序保证：目录和 `TABLES` 头先持久，库名最后发布；中途崩溃最多留下未登记的目录，后续 `allocate` 遇到已存在目录会跳过该 ID。

### 6.3 建表

`createTable`（[database.go:202](../../tsdbv2/database.go#L202)）：

```text
registry.allocate t-<id> → 填 Kind/Schema/Precision/Partition/Fields
→ d.load(def)（打开表并恢复，但不启动 worker）
→ cat.sync() → man.sync() → syncDir(t-<id>)
→ registry.publish（TABLES 追加并 fsync）
→ t.startShared()（启动表 worker）
```

空表的 `SERIES`/`MANIFEST` 必须先存在并同步，表名才能出现在 `TABLES`；这样恢复不会遇到“有表名、无元数据”的半成品。

### 6.4 打开已有库/表

- `Store.Database(name)`：查 `CATALOG`，按库 ID 找槽位；并发打开同一库时只有一个执行恢复，其余等 `slot.mu`。
- `openDatabase`：先对**每个**登记表读 `MANIFEST` 和 `SERIES` 头，得到检查点 watermark；再打开共享 WAL 并扫描；回放过程中才 `load` 有未覆盖记录的表；最后启动这些表的 worker。冷表只付一次清单和 SERIES 头读取。
- `Database.Table/FloatTable`：查 `TABLES`，已打开直接返回；否则 `load` + `startShared`。

“打开过的表由库保留到 Store 关闭”意味着闲置表仍占索引、缓存、句柄和协程；没有自动关闭单表的路径。

### 6.5 关闭

`Store.Close` → 每个已打开 `Database.close` → 每个 `DB.Close`：

```text
stopIngest（拒绝新批，等已交接批完成）
→ seal 当前内存表 → 等 sealedQ 清空、flushing 结束
→ closing=true，唤醒 flushLoop 退出
→ close(quit)，等 ingest/flush/age/sync 协程
→ 非 SyncOff 时 syncAll（SERIES、MANIFEST、WAL）
→ closeFiles（快照持有的 part、WAL、catalog、manifest、归档、目录锁）
```

库级再 `journal.close`（停压力任务、关写线程、关 WAL），最后关 `TABLES`。

## 7. 不变量清单

读后续章节时，遇到以下条件被破坏，基本可以判定实现或恢复有问题：

1. 同一表内 `sid` 连续、无重复；`SERIES` 记录按 ID 顺序追加，托管表头绑定表 ID。
2. 一个摄取块只产生一条 WAL 记录；记录内所有帧属于同一表、同一模式修订。
3. 新 sid 首次出现时，声明必须在该记录载荷里，且 ID 等于 `nextDeclared`，按递增顺序。
4. `memtable.maxSeq` 是放入该内存表的最高 LSN；清单 watermark 覆盖它之前，对应数据区必须已经追加到归档且（托管表）日志已同步。
5. 数据区一旦进入快照就不可变；合并/过期只通过换快照和清单记录退役旧区段。
6. 同一 `(sid, timestamp)` 的可见值由最新来源决定：活动内存表 → 较新封表 → 较新数据区。
7. 托管表的 `MANIFEST.seriesBytes` 不超过已同步的 `SERIES` 长度；检查点 LSN 不超过日志尾部。
8. 归档文件里未被清单引用的后缀可以截掉；被清单引用的区段不能静默丢弃，只能隔离并记 `removes`。

下一章从 `WriteBatch` 开始，沿调用链看这些不变量如何被维持。
