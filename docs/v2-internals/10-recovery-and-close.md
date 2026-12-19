# 10 恢复与关闭

[上一章：提交与合并](09-commit-and-merge.md) · [返回索引](README.md) · 下一章：[元数据文件格式](11-metadata-files.md)

恢复不是“把文件读一遍”，而是按固定顺序建立三层一致性：根目录能定位库、库能定位表、表能定位到已提交的数据区和未覆盖的 WAL 记录。本章按打开顺序说明每一步的校验、允许修复的残尾、会拒绝打开的损坏，以及关闭时为什么必须先排干。

相关源码：`store.go`、`database.go`、`recovery.go`、`catalog.go`、`manifest.go`、`archive_recovery.go`、`shared_wal_recovery.go`、`close.go`、`table_metadata.go`。

## 1. Store 打开

`OpenStore`（[store.go:32](../../tsdbv2/store.go#L32)）：

```text
校验 Options（FloatPrecision 0..19，WALBudgetBytes >= 0）
MkdirAll(root)
openNamedRegistry(root, "CATALOG", create=false)
  不存在：
    目录为空 → 创建 CATALOG，写 8 B 头 QVDB0001，fsync，syncDir
    目录非空 → 再尝试一次打开（可能是并发首次打开）；仍失败则报错
```

`namedRegistry.read`（[catalog_registry.go:89](../../tsdbv2/catalog_registry.go#L89)）：

- 头必须完全匹配；若只有 `CATALOG` 一个文件且内容是头的真前缀，视为“首次创建中断”，补写头并同步。
- 记录格式：`u32 len | u32 crc(body) | u32 crc(first 8) | JSON body`。
- 完整记录 CRC/JSON/名字非法 → `errCorrupt`；尾部不足 12 B 或长度越界 → 截断到最后一条完整记录。
- 库记录要求 `len(Identity)==16`，不允许 `Kind/Schema/Precision/Partition/Fields`。

`Store` 本身不打开任何库；`Store.Database` 才触发库恢复。

## 2. Database 打开

`openDatabase`（[database.go:40](../../tsdbv2/database.go#L40)）先做**冷表检查点扫描**，再开 WAL：

```text
defs, marks := {}
for 每个 TABLES 记录:
    watermark := catalogTableWatermark(t-<id>, id)
        MANIFEST 必须存在
        readManagedManifest
        SERIES 必须存在且 size >= manifest.seriesBytes
        SERIES 头 16 B 必须匹配表 ID
    defs[id] = def; marks[id] = watermark

MkdirAll(wal/)
size := databaseWALLimits(opts)
wal := openSharedWAL(walDir, size, marks, replayCallback)
d.journal = newDBJournal(wal, opts, d.flushTableByID)
for 已打开的表: t.startShared()
d.journal.checkPressure()
```

为什么先读检查点：WAL 回收的正确性依赖“每张表（包括从未打开过的冷表）都已落盘到哪个 LSN”。冷表只读清单和 SERIES 头，不加载数据区目录，也不启动 worker。

### 2.1 回放回调

`openSharedWAL` 每遇到 `LSN > marks[table]` 的记录调用：

```go
def, ok := defs[r.TableID]
if !ok || r.Schema == 0 || r.Schema > def.Schema { error }
t, err := d.load(def)                       // 首次遇到才打开表
schema := history[{table, revision}]        // 按需编译并缓存旧修订
t.applySharedRecordWithSchema(lsn, payload, schema)
```

- 记录头携带 `Schema`，所以结构表可以用写入时的字段布局解码，即使当前定义已经扩展。
- `d.load` 会完整执行表级恢复（下一节），但 `shared != nil` 时 `openTableEngine` 不启动 worker；`startShared` 在扫描结束后统一启动。
- 如果记录引用了未登记的表、schema 为 0 或大于当前修订，直接失败；不会“跳过未知记录”。

### 2.2 启动表 worker

扫描完成后：

```go
for id, t := range d.open {
    t.startShared()   // byID=nil; scratch 归零; nextDeclared=cat.nextID
                      // Retention > 0 时先 Expire(cutoff)
                      // startWorkers()
}
```

`startShared` 重置恢复期临时状态，确保 `nextDeclared` 接上已恢复的序列 ID；然后才允许写入。

## 3. 表级恢复

`DB.recover`（[recovery.go:15](../../tsdbv2/recovery.go#L15)）顺序固定：

```text
1. readManifestFile(MANIFEST, managed=shared!=nil)
2. openCatalog(SERIES, tableID, man.seriesBytes)
3. archives.discover(man.live)          // 只读扫描 QVA1 信封，索引 live 引用
4. active = newMemtable()
5. restoreParts()                       // 打开 live 数据区、校验分区、隔离损坏
6. archives.reconcile(man.live)         // 截断未发布后缀、删除无 live 的文件、设活动文件
7. removeOrphans(man.live)              // 清理旧式 .part/.tmp
8. 托管表: prepareSharedReplay()
   独立表: replayWAL(cutoff); Retention>0 时 Expire
```

### 3.1 MANIFEST

`readManifestFile`（[manifest.go:125](../../tsdbv2/manifest.go#L125)）：

- 每条记录 `u32 len | u32 crc | body`，body 是 `watermark + adds + removes + 可选 expireBefore + 可选 seriesBytes`。
- 顺序应用：`adds` 加入 live 集，`removes` 删除；`watermark/seriesBytes/expireBefore` 取最大值。
- 尾部不足 8 B 或长度越界 → 记为 `tornAt`（可截断）。
- **托管表**：完整记录的 CRC/解码错误直接失败；**独立表**：遇到第一条坏记录就停止，保留之前的 live 集。
- `openAppend`：删除 `MANIFEST.tmp`；若 `tornAt >= 0` 截断；记录数超过 1024 时压缩成一条“live 全量”记录（写 tmp、fsync、rename、syncDir）；最后以 O_APPEND 打开。
- `seriesBytes` 只在托管提交时写；合并/过期记录不写，恢复取历史最大值。

### 3.2 SERIES

`openCatalog`（[catalog.go:70](../../tsdbv2/catalog.go#L70)）：

1. 文件长度必须 `>= required`（清单记录的最长已持久前缀）；否则 `errCorrupt`。
2. 托管表先校验 16 B 头：`00 00 00 00 QVS1 | tableID u32 | crc u32`；独立表没有头。
3. 逐条记录：`u32 bodyLen | u32 crc | body`，body = `sid u32 | name`。
4. 托管表额外要求：
   - `bodyLen >= 4`；
   - `sid` 必须等于当前 `nextID`（从 0 连续、无洞）；
   - 名称不能重复；
   - 清单的 `required` 不能落在一条记录中间。
5. 尾部记录长度越界/CRC 错：托管表直接失败；独立表停止并截断。
6. `fileBytes` 设为有效前缀长度；打开 O_RDWR，截掉残尾，seek 到末尾；重建 tag 缓存。

### 3.3 归档扫描

`archiveStore.discover`（[archive_recovery.go:39](../../tsdbv2/archive_recovery.go#L39)）只读：

```text
按文件名 p<pid>-<serial>.qvp 排序（目录读取顺序）
逐文件 scan:
    off = 0
    while off <= end-32:
        读 QVA1 头
        magic/CRC 不对 → break（broken）
        size/pid/边界不对 → break
        off += 32
        if ref 在 live 集:
            索引 span{off, size}
            重复 live ref → error
        off += size
    brokenAt = off != end 时的 off
```

它**不校验 QVP2 正文**，只确认信封能把 live 数据区定位到文件偏移。扫描到坏信封就停；若清单引用的区段不在已索引范围，`missing` 会拒绝打开，而不是假定它不存在。若文件在坏信封前还有 live 区段，`reconcile` 会把文件截到最后一个 live 区段末尾。

### 3.4 打开 live 数据区

`restoreParts`（[recovery.go:63](../../tsdbv2/recovery.go#L63)）：

- 对每个 live `partRef` 调 `partStore.open`：
  - 先查归档索引；找不到再试旧式 `data/p=<pid>/<id>.part`；
  - `loadIndex` 校验 QVA1/QVP2 头尾、目录 CRC/解压、帧偏移、行数总和、kind。
- 失败分类：
  - `errCorrupt`、`io.EOF`、`io.ErrUnexpectedEOF` → 记录为 damaged，稍后隔离；
  - 缺少文件、不支持的版本、OS 错误 → 直接失败（不能证明只是损坏，可能是迁移不完整）。
- 校验 `partitionOf(part.minTs) == pid && partitionOf(part.maxTs) == pid`；否则 `ErrPartitionInterval`。这防止改过分区间隔后把数据区放错位置。
- 统计总行数、时间范围，排序后安装初始快照。

### 3.5 隔离损坏数据区

`quarantine`（[recovery.go:142](../../tsdbv2/recovery.go#L142)）：

```text
source = 归档 span 的 SectionReader，或旧式 .part 文件
preserveDamaged(source, data/p=<pid>/<id>.part.bad, durable)
   创建目录、写副本、按需 fsync、syncDir
man.append({watermark: current, removes: [ref]}, durable)
delete(man.live, ref)
DamagedParts++
```

- 先保留副本，再写删除记录；中途失败时清单不变，下次打开可以重试。
- 被隔离的数据区里的点会缺失；其他有效数据区不受影响。
- 如果只存在于坏区、且没有更旧副本，同一时间戳的旧值可能仍被查询读到（取决于其他数据区）。

### 3.6 归档对账

`reconcile`（[archive_recovery.go:111](../../tsdbv2/archive_recovery.go#L111)）：

```text
ends = {}
for live span: ends[file] = max(ends[file], span.off+span.size)
for 每个文件:
    end := ends[file]
    if end == 0: 删除整个文件（没有任何 live 区段）
    else if file.end != end: Truncate(end)   // 丢掉未发布后缀/坏尾
    设置该 pid 的活动文件为 serial 最大者
```

这一步处理“归档追加成功但清单未提交”的崩溃：未引用的尾部被截掉。若文件里还有更早的 live 区段，只截后缀，不删文件。

### 3.7 清理旧式孤儿

`removeOrphans`（[recovery.go:168](../../tsdbv2/recovery.go#L168)）：

- `data/.qv-extent-*.tmp` 删除（编码中途留下的临时镜像）；
- `data/p=<pid>/` 下的 `*.tmp` 删除；
- `*.part` 若不在 live 集则删除；
- 空目录删除。

当前写端不再生成 `.part`，这一步只为兼容旧目录和清理失败重试。

### 3.8 托管表的恢复准备

`prepareSharedReplay`（[shared_table.go:69](../../tsdbv2/shared_table.go#L69)）：

- `SERIES` 为空且清单有空记录 → 说明是新建表，写 16 B 头；
- `SERIES` 为空但清单有记录 → 损坏（有提交却无序列名）；
- 无论是否新写，都 `f.Sync()`：上一次检查点可能写了 SERIES 但没来得及 fsync；
- `cutoff = max(man.expireBefore, now-retention)`。

独立表没有这一步；`replayWAL` 用 `man.watermark` 作为 `openWAL` 的起点，回放 `seq > watermark` 的帧。序列记录缺失时 `droppedRows++` 并丢行（独立表的宽容路径）；托管表遇到未知序列则直接损坏。

## 4. WAL 回放细节

### 4.1 托管记录

`applySharedRecordWithSchema`（[shared_table.go:177](../../tsdbv2/shared_table.go#L177)）：

```text
if lsn <= man.watermark || lsn <= active.maxSeq: corrupt
if len(payload) < 4: corrupt
end = len-4; n = u32 at end
if n >= end: corrupt
split = end - n
restoreSharedNames(payload[split:end])
for frames := payload[:split]:
    u32 size; size>0 且不越界
    Float: decodeFrameColumns
    String/compound: replayPayloadFrame(schema)
    Int/Bool: decodeScalarFrame
    restore(id, ts, word):
        series 不存在或 ts<0 → corrupt
        ts >= cutoff → active.appendWord
active.maxSeq = lsn          // 即使所有行都过期
```

- 声明区先恢复名称；`restoreSharedNames` 要求新 sid 等于 `cat.nextID`，且名称不重复。
- 帧必须全部消耗完；`missing` 标志在每帧后检查，避免未知 sid 被静默跳过。
- 过期行不回内存表，但 `maxSeq` 仍推进，保证检查点能越过它们。

### 4.2 独立帧

`replayWAL`（[recovery.go:108](../../tsdbv2/recovery.go#L108)）用 `openWAL` 扫描私有日志：

- 段头/记录头/CRC 校验；最后一段遇到完整坏记录时会停止并截断（比共享 WAL 宽松），中间段仍报错；
- 只对 `seq > watermark` 的帧检查序号连续并回放；已覆盖帧的序号不再重放，也不参与连续性判断；
- `ts < cutoff` 跳过；找不到 sequence 时 `droppedRows++`；
- `frameSeq = nextSeq-1`；若日志尾超过 watermark，`active.maxSeq` 设为尾部，确保下一次提交能推进检查点；
- `Retention > 0` 时再 `Expire(cutoff)`。

## 5. 打开失败的判定表

| 现象 | 处置 |
|---|---|
| `CATALOG` 非空目录但缺失/头损坏 | 打开 Store 失败 |
| `TABLES` 头中的库 ID/身份不匹配 | 打开库失败 |
| 某表 `MANIFEST` 缺失 | `catalogTableWatermark` 失败，库不打开 |
| 某表 `SERIES` 小于清单 `seriesBytes` | 库不打开 |
| `SERIES` 头表 ID 不匹配/CRC 错 | 库不打开 |
| `SERIES` 托管记录 ID 不连续/名称重复 | 库不打开 |
| WAL 缺少 HEAD 指向的段 | `ErrWALSequence` |
| WAL 任一段的完整记录 CRC/类型/反码长度/LSN 错误 | 库不打开 |
| WAL 中间段尾部不完整 | 库不打开 |
| WAL 最后一段尾部不完整 | 截断到最后完整记录；仅段头则重建 |
| 某表 checkpoint > 已验证日志尾 | `ErrWALSequence` |
| 记录引用未知表/未知 schema | 库不打开 |
| 归档信封损坏且清单引用的区段无法定位 | 报错（不能确认安全） |
| 数据区 QVP2 头/目录/帧损坏 | 隔离该区段，继续打开；`DamagedParts++` |
| 数据区版本不支持 | 直接失败（不是可隔离的损坏） |
| 数据区时间范围与 `pid` 不符 | `ErrPartitionInterval` |
| 归档中有未被清单引用的后缀 | 截断 |
| 归档文件没有 live 区段 | 删除文件 |
| 旧式 `.part` 不在 live 集 | 删除 |

注意：**打开成功 ≠ 每个帧都读过**。`restoreParts` 只读目录和头尾；帧在首次查询时解压并校验 CRC。若帧损坏，查询返回错误，而打开时不会发现。

## 6. 关闭

### 6.1 Store

`Store.Close`（[store.go:152](../../tsdbv2/store.go#L152)）：

```text
s.mu: closed = true; 取已打开库列表
for slot:
    slot.mu: slot.closed = true; 取 db
    db.close()
registry.owner.Close()   // 释放 CATALOG 目录锁
```

未打开过的库不会被关闭/刷出；它们在下一次 `Store.Database` 时恢复。

### 6.2 Database

`Database.close`（[database.go:305](../../tsdbv2/database.go#L305)）：

```text
d.mu: closed = true; 取表列表
journal.stopPressure()          // 停压力任务，唤醒准入等待者
for t: t.Close()                // 排干并提交每张表
journal.close()                 // 停写线程、关 WAL
registry.owner.Close()          // 释放 TABLES 锁
```

### 6.3 表

`DB.Close`（[close.go:9](../../tsdbv2/close.go#L9)）：

```text
closeMu
stopIngest()                    // 拒绝新批，等已交接批完成
sealMu → sealLocked()           // 封当前表
等 sealedQ 清空、flushing 结束
closing = true; broadcast       // flushLoop 退出
close(quit); done.Wait()
非 SyncOff: syncAll             // SERIES、MANIFEST、WAL
fail(ErrClosed)
closeFiles()
```

`closeFiles`（[close.go:99](../../tsdbv2/close.go#L99)）：

```text
filesMu.Lock
mergeMu.Lock
flushBuf = 零值
关闭快照中的每个 part
关闭 WAL
关闭 catalog
关闭 manifest
关闭 partStore（帧缓存、zstd decoder、归档句柄）
释放表目录锁
```

顺序保证：

- 先等 worker/flush 退出，再关文件；
- `filesMu` 写锁阻止新查询进入；
- `mergeMu` 阻止提交/合并/过期在关闭时改快照；
- 归档句柄最后关，part 的 section reader 可能还引用它们。

### 6.4 崩溃注入

`DB.abandon`（[close.go:67](../../tsdbv2/close.go#L67)）是测试专用：设置 `ingest.abort`、丢弃队列、停协程、直接关文件，不提交、不刷出。它模拟“进程突然消失”，用于 `crash_test.go` 验证恢复。

## 7. 持久性边界

| 模式 | `WriteBatch` 返回 | `Sync` | `Flush`/`Close` | 备注 |
|---|---|---|---|---|
| `SyncOff` | 仅入队/发布 | 显式同步 WAL | 提交清单 | 独立表的 WAL/清单不自动 fsync；崩溃可能丢已发布点 |
| `SyncBuffered` | 同上 | 同上 | 同上 | 只到 OS cache，进程崩溃可活，断电不可 |
| `Synced` | 同上 | 周期组同步 | 同上 | 默认 1 s；托管表提交前仍强制 `syncThrough` |
| 托管表任意模式 | 仅入队/发布 | 同步共享 WAL | 提交清单 | 提交路径恒持久化 SERIES/清单/检查点，不依赖周期同步 |

Windows 上 `syncDir` 是空操作（[archive_recovery.go:14](../../tsdbv2/archive_recovery.go#L14)），文件内容通过 `FlushFileBuffers` 同步，但新建目录项的断电持久性没有同等保证；跨平台迁移应以关闭后的整个 Store 为单位。

下一章补齐 CATALOG/TABLES/SERIES/MANIFEST/HEAD 的字节布局，最后是代码地图。
