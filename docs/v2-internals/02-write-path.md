# 02 写入路径：从 `WriteBatch` 到可见

[上一章：架构](01-architecture.md) · [返回索引](README.md) · 下一章：[WAL 格式](03-wal-format.md)

本章沿一条点的路径走完前台和后台：谁校验、谁分配 sid、什么时候进 WAL、什么时候查询能看见、`Sync`/`Flush`/`Close` 各等到哪一步。所有耗时操作的归属也在这里说清，后续章节只展开字节格式。

## 1. 入口与三个时间点

公开入口：

| 入口 | 代码 | 适用表 |
|---|---|---|
| `WriteBatch([]Point)` | [write.go:25](../../tsdbv2/write.go#L25) | Float 表（独立或托管） |
| `Write(tag, ts, val)` | [write.go:17](../../tsdbv2/write.go#L17) | 单点包装 |
| `ValueTable.WriteBatch([]ValuePoint)` | [typed_table.go:80](../../tsdbv2/typed_table.go#L80) | Int/Bool/String/Unknown/Structure |
| `Write` | [typed_table.go:77](../../tsdbv2/typed_table.go#L77) | 单点包装 |

三个时间点必须分开记：

```text
① WriteBatch 返回          ② 查询可见                    ③ 可恢复
   已入队、已分配 sid          该批的 WAL 记录写完            检查点覆盖该批 LSN
   （可能还在内存队列）        并发布内存行                   + 数据区/清单已提交
        │                         │                              │
        └── 进程立刻崩溃会丢 ─────┴── 崩溃后从 WAL 回放 ─────────┘
```

- ① 之后调用方可以复用输入切片；点已复制进摄取块。
- ② 由 `drain`/`appendShared` 在 WAL 追加成功后调用 `publishAll` 达成。
- ③ 由 `commit` 的清单记录和检查点达成；`Sync` 只保证 ② 之前已接收的批写入 OS/磁盘，不保证已编码成数据区。

## 2. 前台：校验、准入、入队

### 2.1 浮点表校验

`DB.WriteBatch`（[write.go:25](../../tsdbv2/write.go#L25)）按顺序做：

```text
err()                          已有致命错误 → 直接返回
shared != nil → journal.admit() 库级 WAL 硬水位准入（见 5.1）
limit = max(snapshot.expireBefore, now - Retention)
逐点检查 ts >= limit           否则 ErrExpired
逐点检查 ts >= 0               否则 ErrNegativeTime
逐点检查 len(tag) <= maxSeriesName
enqueue(pts)
```

`Retention` 只在这里和恢复/过期时使用；它产生的是写入截止时间，不是查询过滤条件（查询另有 `expireBefore`）。

### 2.2 类型表的规范化

`writeValueBatch`（[scalar_ingest.go:13](../../tsdbv2/scalar_ingest.go#L13)）在入队前完成整批转换：

- 结构表先在 `schemaGate.RLock` 下固定当前修订；`AddFields` 持写锁，保证一批点不会跨两个字段定义。
- Int：字符串/无符号/浮点/整数都转成 `uint64(int64)`；越界返回 `ErrIntegerRange`。
- Bool：接受可转 bool 的值；Float 的 NaN/Inf 先拒绝。
- Float（`ValueTable` 路径）：拒绝 NaN/Inf，保存原始 64 位；`FloatTable` 的 `Point` 入口不做这个拒绝，NaN/Inf 会按原始位进入 WAL/QVP。
- String/Unknown/Structure：`enqueueText` 逐点转成规范文本或 `QCX1` 行字节；String 会 `strings.Clone`，避免队列持有调用方大字符串的子串。

**整批先验证再入队**：任何一点转换失败，整批都不会占用队列或分配 sid。

### 2.3 准入背压

托管表在解析 tag 之前调用 `journal.admit()`（[db_journal.go:80](../../tsdbv2/db_journal.go#L80)）：

```go
if wal.retainedSize() < hard { return admissionError() }
for {
    size, blocker := wal.pressure()
    if size < hard || blocker == 0 { return nil }
    checkPressure()
    admission.Wait()
}
```

- `hard` 默认 `WALBudgetBytes`，未设置时 `4 * 64 MiB = 256 MiB`。
- 只有“保留量已达硬水位**且**存在阻塞表”时才等待；没有阻塞表（所有段都能回收）时允许继续。
- 等待者没有表锁、没有排队票号；已接收的写入和压力刷出可以继续推进，不会被新调用卡住。
- `checkPressure` 往容量 1 的 `pressure` 通道发信号，唤醒库的 `flushUnderPressure`。

### 2.4 解析 series 与复制点

`DB.enqueue`（[ingest.go:92](../../tsdbv2/ingest.go#L92)）在 `reserveBatch` 持有 `ingest.mu` 的临界区内执行：

```go
blk, err := db.reserveBatch(len(pts), 0)
for i := range pts {
    s := db.resolveSeries(pts[i].Tag)   // 查 catalog；不存在则 create
    blk.pts = append(blk.pts, ingestPoint{s: s, ts: pts[i].Timestamp, word: math.Float64bits(pts[i].Value)})
}
db.acceptBatch(blk, len(pts))
```

三个要点：

1. **sid 分配顺序 = 准入顺序。** `resolveSeries` 在 `ingest.mu` 内调用 `catalog.create`；worker 之后按同样的块顺序处理，因此新序列首次出现时 ID 必然递增。
2. **`ingestPoint` 只有 24 字节**（指针 8 + 时间 8 + 值 8），不含 tag；tag 已在 catalog 中。
3. **块是复用的。** `takeBlockLocked` 从 `free` 取容量足够的块；`recycleLocked` 清空字符串引用后放回，最多保留两个空闲块。

### 2.5 摄取块与冻结

```go
type ingestBlock struct {
    pts       []ingestPoint
    texts     []string // 仅 String/复合表，和 pts 平行
    textBytes int64
    frameEnds []int    // 每个 WAL 帧在 pts 中的独占结束位置
    batches   int      // 这个块承载的准入确认数
}
```

`endBatch`（[ingest.go:32](../../tsdbv2/ingest.go#L32)）把一次 API 批次并入当前帧：

- 若当前帧（`frameEnds` 最后一项）加入本批后行数 `<= 256`，把小批并入同一帧；
- 否则新开一帧。
- `frameEnds` 是 worker 切分“帧”的依据；**块内一个帧仍然是一条 WAL 记录里的一个帧**。

冻结条件（`reserveBatch`/`acceptBatch`）：

| 条件 | 位置 | 效果 |
|---|---|---|
| 当前块容量不够 | `reserveBatch` | 冻结旧块，取/分配新块 |
| `textBytes` 达到 `MemtableBytes` | `reserveBatch` 和 `acceptBatch` | 变长表按字节而不是点数限制块 |
| 累计点数 `>= IngestBlock`（默认 2048） | `acceptBatch` | 冻结块 |
| 队列已有 1 个块 | `reserveBatch` 的 `len(queue) >= maxQueued` | 写者等待 worker 取走 |
| 库关闭/worker 失败 | `reserveBatch` | 返回 `ErrClosed` 或失败原因 |

`maxQueued` 在 `openTableEngine` 里写死为 1（[engine.go:151](../../tsdbv2/engine.go#L151)）。因此每个表最多“一个活动块 + 一个排队块”；写者等待发生在复制点之前，不会出现半批入队。

### 2.6 入队计数

`acceptBatch`：

```go
blk.endBatch()
in.seq++                 // 已交接批次数
in.pending += n          // 已交接未处理点数
冻结判断
if !in.busy { in.cond.Signal() }
in.mu.Unlock()
```

`seq` 是可见性屏障的坐标：`waitIngest` 记下 `target=seq`，等 `done >= target`。`done` 只在 worker 处理完整个块（WAL 写完 + 发布）后增加。

## 3. 后台：worker 处理一个块

### 3.1 取块

`ingestLoop`（[ingest.go:199](../../tsdbv2/ingest.go#L199)）：

```text
lock
freezeLocked()                 // 把写者留在 active 的尾巴也排进队列
while queue empty && !closing: wait
blocks = queue; queue = nil
broadcast                      // 队列空出来，写者可以继续交接
abort? → 丢弃并退出             // 崩溃注入
for each block: ingestBlock(blk)
done += 块内批次数; pending -= 点数
广播条件变量
```

worker 一次可能取到多个块（写者在此期间继续填队列），但每个块独立调用 `ingestBlock`；一个块内所有帧共享一次 WAL 追加。

### 3.2 写内存表与构造帧

`DB.ingestBlock`（[write.go:62](../../tsdbv2/write.go#L62)）在 `sealMu` 下：

```go
m := db.active
m.block++
blockTouched := m.pubTouched[:0]
for _, end := range blk.frameEnds {
    if len(blk.texts) > 0 {
        blockTouched = db.appendTextBatch(m, blk.pts[start:end], blk.texts[start:end], blockTouched)
    } else {
        blockTouched = db.appendBatch(m, blk.pts[start:end], blockTouched)
    }
    start = end
}
m.pubTouched = blockTouched
err := db.drain(blockTouched)   // 写 WAL + 发布
if m.bytes >= MemtableBytes { db.sealLocked() }
```

`appendBatch`（浮点）逐点：

1. `roundValue` 应用 `FloatPrecision`：有精度时把值量化成 `n / 10^scale`，并判断能否用缩放整数表示；NaN/Inf/负零/超 53 位走原始 64 位。
2. `m.appendUnpublished` 把 `row{ts, word}` 追加到序列的 **worker 私有** `wrows`，并维护 `wruns`、`wUnordered`、`wDup`。
3. `frameB.add` 把 sid 差、时间差、缩放值或原始位追加到列缓冲。
4. `frameB.finishShared` 在 `walBuf` 末尾写 4 B 帧长和列内容。

`appendScalarBatch` 和 `appendTextBatch` 复用同一套 series/时间列，只替换值区：

- Int：`f.vals.varint(int64(word))`；
- Bool：每行一位，`f.mask`；
- String/Unknown/Structure：`m.wtexts` 追加值，`row.word` 存 `wtexts` 下标；WAL 值区逐行 `uvarint(len)+bytes`。

### 3.3 写共享 WAL

`drain`（[write.go:171](../../tsdbv2/write.go#L171)）在托管表调用 `appendShared`（[shared_table.go:125](../../tsdbv2/shared_table.go#L125)）：

```text
遍历本块触达的 series（按首次追加顺序）
  若 sid < nextDeclared：已声明，跳过
  若 sid > nextDeclared：不连续，报错
  否则追加声明：sid u32 | 名称长度 u32 | 名称字节
追加声明区总长度 u32
记录 = {TableID, SchemaRevision, Payload}
journal.append(records)
db.active.maxSeq = 返回的 LSN
db.active.publishAll(touched)
```

`journal.append` 把请求交给库的 `writeLoop`（[db_journal.go:126](../../tsdbv2/db_journal.go#L126)）：

```text
取第一个请求
最多再收集 63 个，或载荷累计达到 1 MiB
拼成一条 []sharedRecord（每个表一条记录，各自保留表 ID/schema/载荷）
sharedWAL.append(batch) 一次 Write
把 LSN 写回每个 record，唤醒各自等待者
```

注意合并的是**多个表的记录**，不是一张表的帧；每个记录仍是独立的 `29 B` 头和独立 CRC。一次 Write 最多约 1 MiB + 最后一个请求的超出部分。

### 3.4 发布

`publishAll`（[memtable.go:137](../../tsdbv2/memtable.go#L137)）对整个块只取一次内存表写锁：

```go
m.mu.Lock()
if m.wtexts != nil { m.texts = m.wtexts[:len:len] }
for _, b := range touched {
    n := len(b.wrows)
    b.rows = b.wrows[:n:n]      // 三个下标：长度/容量都截到 n
    b.runs = b.publishedRuns()
    b.unordered = b.unordered || b.wUnordered
    b.dup = b.dup || b.wDup
}
m.mu.Unlock()
```

`[:n:n]` 的作用：读者拿到的切片容量也是 n，之后 worker 继续 append 只会换底层数组或写到容量外，不会修改读者可见范围。发布后 `done` 增加，查询的 `waitIngest` 才能返回。

### 3.5 完整时序

```text
调用方线程                  worker 线程                    库写线程
──────────                  ───────────                    ────────
校验/准入
reserve (ingest.mu)
解析 series/分配 sid
复制点
accept: seq++, signal
unlock                      wait 醒来
                            取 blocks
                            sealMu
                            append wrows/frame
                            appendShared 组装
                            journal.append ───────────────► 收 1..64 个请求
                                                             sharedWAL.append
                                                             Write + 分配 LSN
                            ◄────────────────────────────── 返回 LSN
                            maxSeq = LSN
                            publishAll（可见）
                            done++, broadcast
                            sealMu unlock
                            m.bytes >= 阈值? seal
```

## 4. `Sync`、`Flush`、`Close`

### 4.1 `Sync`

`DB.Sync`（[engine.go:188](../../tsdbv2/engine.go#L188)）：

```text
filesMu.RLock
err()
waitIngest()                    // 等此前交接的批全部发布（含 WAL 写入）
shared: journal.sync()          // 同步共享 WAL 当前尾部
独立:   wal.syncAfter(cat.sync) // 先同步 SERIES，再同步日志
```

`Sync` 的契约是“此前已发布/已接收的点可以从日志恢复”，不是“已刷成数据区”。托管表即使 `SyncOff`，提交检查点前也会 `journal.syncThrough(maxSeq)`，因为清单不能引用一个不存在的日志尾部。

### 4.2 `Flush`

`DB.Flush`（[flush.go:55](../../tsdbv2/flush.go#L55)）：

```text
waitIngest()
sealMu.Lock(); sealActive(); sealMu.Unlock()   // 把当前活动表封住
db.mu.Lock()
for len(sealedQ)>0 || flushing { cond.Wait() }
return flushErr
```

`sealActive` 在 DB 已失败时直接返回错误；否则 `sealLocked` 把活动表放入 `sealedQ` 并换新表。`Flush` 等的是**所有**封表提交完，包括本次触发的合并。

### 4.3 `Close`

`DB.Close`（[close.go:9](../../tsdbv2/close.go#L9)）：

```text
closeMu
stopIngest()               // 拒绝新批，等已交接批完成
sealMu → sealLocked()      // 封当前表
等 sealedQ 清空 / flushing 结束
closing = true; broadcast  // flushLoop 退出
close(quit); done.Wait()   // ingest/flush/age/sync
非 SyncOff: syncAll
fail(ErrClosed)
closeFiles
```

`Close` 会提交已接收的全部数据；托管表的 `commit` 会推进库 WAL 检查点。之后 `Database.close` 关 journal，`Store.Close` 关各库和目录锁。

## 5. 三处背压

| 位置 | 触发 | 等待者 | 解除 |
|---|---|---|---|
| 摄取队列 | 队列已有 1 块 | `WriteBatch` 在 `reserveBatch` | worker 取走队列 |
| 封表队列 | `len(sealedQ) >= 2` | worker 在 `sealLocked`（可传到前台调用链） | `flushLoop` 提交一张 |
| WAL 预算 | `retained >= hard` 且有阻塞表 | `WriteBatch` 在 `journal.admit` | 阻塞表刷出并推进检查点/回收 |

三者的语义不同：

- 前两者是**表内**内存压力，等待会沿 `ingest` 条件变量传回写者；
- 第三者是**库级**磁盘/日志压力，涉及多表；被阻塞的可能是另一张冷表，压力任务会主动 `Flush` 它。

已接收的批次、正在合并的一次多表追加、以及尚未物理删除的旧段，都可能让保留量短时超过阈值；`hard` 是准入阈值，不是硬上限。

## 6. 失败与丢失边界

| 时点 | 失败表现 | 已经发生的事 | 重启后 |
|---|---|---|---|
| 校验阶段 | 整批拒绝 | 无 | 无影响 |
| `admit` 等待 | 返回库错误/`ErrClosed` | 无 | 无影响 |
| 入队后、WAL 写前 | `WriteBatch` 已返回成功；进程崩溃则丢 | 点只在内存队列 | 丢失（与未 `Sync` 的接收语义一致） |
| WAL 写失败 | worker 置 `fail`；后续写/查询/`Sync` 返回错误 | 可能已部分写，记录 CRC 保护 | 扫描到最后一条完整记录 |
| WAL 写成功、发布前 | 进程崩溃：点可从 WAL 恢复 | 记录完整 | 回放 |
| 发布后、刷出前 | 查询可见；`Sync` 可保证日志持久 | `maxSeq` 已推进 | 回放 |
| 提交中 | 见第 09 章崩溃窗口 | 清单/归档可能处于中间状态 | 按提交顺序判定 |

`WriteBatch` 的错误只代表**本次调用**没有完成入队或库已失败；之前成功返回的批次仍可能已发布。要确认“调用返回前的数据已持久”，必须在同一线程调用 `Sync`（或等待 `Flush`）。

## 7. 成本归属

| 阶段 | 运行线程 | 主要成本 |
|---|---|---|
| 校验/转换 | 调用方 | 类型转换、tag 哈希、字符串复制 |
| 入队 | 调用方 | 一次 `ingest.mu`、复制 24 B/点 |
| 内存表追加 | worker | append + run 标记 + 帧列编码 |
| WAL 组装 | worker | 新序列声明、帧长度/CRC |
| WAL 写 | 库写线程 | 一次 `Write`，多表合并 |
| 发布 | worker | 一次写锁/块 |
| 编码 QVP | flushLoop | 排序（如需）+ QVC 编码 + Zstd |
| 归档/清单 | flushLoop | `Write`/`fsync`（取决于 `Sync`） |

因此 `WriteBatch` 的延迟主要由“准入 + 队列是否满 + 复制”决定，而吞吐受 worker 编码和库写线程影响；不要把 `Flush` 的耗时算进前台写入。

下一章展开 `journal.append` 写出的字节：段头、记录头、载荷和回收。
