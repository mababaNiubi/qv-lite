# 02 写入全流程

这篇追着一批数据走完从 `WriteBatch` 进去、到能被查到、再到最终落盘的每一步。代码主线在 [write.go](../../tsdbv2/internal/engine/write.go)、[ingest.go](../../tsdbv2/internal/engine/ingest.go) 和 [db_journal.go](../../tsdbv2/internal/engine/db_journal.go)。

## 一张图看懂写入接力

```text
调用线程（用户 goroutine）
  1. 检查 db.err() 是否已出错/关闭
  2. 托管表先过库级 WAL 预算准入（waitWALBudget）
  3. 整批校验（过期线、负时间、tag 长度、类型转换/字段校验）
  4. 进 ingest 队列：拿锁 → 等队列空位/独立表预算 → 解析 tag 拿 *series → 复制点到 active 块
  5. 记批号 seq++ → 满 blockPoints(默认2048)就冻结入队 → 唤醒后台写线程 → 返回 nil
                                 │
                                 ▼
后台写线程（每张表 1 个 ingestLoop）
  6. 冻住当前 active 块，一把取走队列里的块（同时唤醒等待的写入者）
  7. 持 write.mu：
     - 把块里每帧写进活动内存表的“未发布区” wrows（读者暂时看不到）
     - 同时把这帧编进 write.walBuf
  8. 写 WAL：
     - 独立表：先 flushPending 写出新 tag 到 SERIES，再一次写 wal.Log
     - 托管表：在块尾附上新 tag 名和 schemaRevision，交 dbJournal.writeLoop 合批写 wal.Shared
  9. WAL 写入成功 → 调 memtable.Publish()（这一刻查询才能看见！）
 10. 若活动内存表 Bytes >= MemtableBytes（默认 32 MiB）→ 调 sealLocked() 封表交给刷盘线程
 11. 更新 done += batches，唤醒 waitIngest() 里等待的查询/Flush/Sync
```

## 几个最关键的细节

### 1. 谁干什么活？（为什么分“调用线程”和“后台写线程”）

- **解析 tag 哈希和复制切片**放在**调用线程**（`enqueue`）。因为多个业务协程可以并发解析，避免把单核的后台写线程卡在 map 查表上。
- 如果是高频轮询同一组浮点 tag，用 [prepared.go](../../tsdbv2/internal/engine/prepared.go) 的 `PrepareTags` / `PrepareTag` 提前拿到 `SeriesRef`，之后 `WriteBatchRefs` / `WriteRef` 直接塞指针，跳过哈希查表。
  - 注意：`SeriesRef` 只在**当前打开的这张表**有效，关表或重开必须重新准备；只支持浮点表。
  - 托管表提前 `Prepare` 一堆暂时不写的 tag 时，第一个引用更高 ID 的写入块会按 ID 顺序把中间准备好的名字**补写进 WAL 声明区**（[shared_table.go](../../tsdbv2/internal/engine/shared_table.go#L146-L161)），所以不要一次性准备大量空 tag。
- **真正写内存表、构帧、追加 WAL、发布**全都串行落在**每表 1 个 `ingestLoop`** 上，所以不需要每写一个点抢一次内存表写锁。

### 2. 小批次怎么合并成 WAL 帧？

看 [ingest.go](../../tsdbv2/internal/engine/ingest.go#L33-L46) 的 `endBatch()`：
- 常数 `coalescedFrameRows = 256`。
- 连续的几个小批，只要累计行数 `<= 256`，就会合并成同一个 WAL 帧（共用 `frameEnds` 的最后一段），减少帧头开销。
- 大批（> 256 点）保持自己完整的边界，**绝不拆批**。
- 一个 `ingestBlock` 的目标点数默认是 `Opts.IngestBlock = 2048`（若启用 `WriteBufferBytes`，还会被 `budget.maxBatchRows` 封顶）。

### 3. 四种表数据的写入入口差异

| 表类型 | 公开入口 | 校验/打包发生在哪 | 内存表怎么存 |
|---|---|---|---|
| Float | `Write`/`WriteBatch`、`WriteRef`/`WriteBatchRefs` | 校验在调用线程；**小数精度舍入**在写线程 `appendBatch` 的 `roundValue` | `Row{TS, Float64bits}`（16B） |
| Int / Bool | `ValueTable.Write`/`WriteBatch` | 调用线程先调 `valueWord` 整批转 `uint64`（含数字字符串精确解析），一个错整批拒 | `Row{TS, word}`（16B，Bool 存 0/1） |
| String | `ValueTable.Write`/`WriteBatch` | 调用线程转字符串并 `strings.Clone`（防引用业务大 buffer），超 `65,536B` 拒 | `Row{TS, 文本下标}` + 独立追加 `wtexts []string` |
| Unknown / Structure | `ValueTable.Write`/`WriteBatch` | 调用线程拿 `schemaGate.RLock()`（防和 `AddFields` 抢修订号），打包成紧凑 Cell 字节串（结构上限 `131,072B`） | 同 String，存打包后的 Cell 字符串 |

> 浮点精度小陷阱：独立表精度只支持 `0–7`；托管表支持 `0–19`。因为浮点 WAL 的定标字段只支持 `0–7`（`maxScale = 7`），所以精度 `8–19` 时，写线程会先用 `10^precision` 舍入好，再把舍入后的 64 位原样塞进 WAL 的 `raw` 区，重放读回完全一致（[write.go](../../tsdbv2/internal/engine/write.go#L145-L148)）。

### 4. 发布屏障：为什么写完不会“查到一半”？

写线程调用 `ingestBlock` 时会做两件事：
1. 先把整个块的数据都追加进各序列的私有切片 `wrows`（此时读者看到的 `rows` 切片长度没变）。
2. 等整块对应的 WAL **追加成功**，再一次性调 `m.Publish()`，在一把 `memtable.mu.Lock()` 里把本块碰过的序列的 `rows = wrows[:n:n]`（三下标切片，锁住容量上限！）和 `texts` 前缀同时推给读者。

这样有两个好处：
- **WAL 写失败时，这批数据永远不会变成读者可见**。
- **不会出现某条序列看到了新批、同一批里的另一条序列还没更新**。

### 5. 托管表怎么写共享 WAL？（合批写线程）

托管表不直接调 `os.File.Write`，而是把整个块连同：
- 新出现的序列名列表（放在块尾部，最后 4 字节记定义区长度）
- 当前 `schemaRevision`

封装成一条 `wal.Record`，通过无缓冲 channel 扔给 `dbJournal.writeLoop`（[db_journal.go](../../tsdbv2/internal/engine/db_journal.go#L128-L178)）。
`writeLoop` 会顺手把已经在等待的其他表请求也捞进来（最多 **64** 个请求或 **1 MiB** 载荷），分配连续 LSN，一次写盘，然后逐个通过 `req.done` 通知各表写线程继续去 `Publish()`。

### 6. 写入会在哪里阻塞？（三处背压）

排查“写入突然卡住/变慢”，十有八九卡在这三处之一：

| 背压位置 | 适用范围 | 触发条件 | 怎么解除 | 代码 |
|---|---|---|---|---|
| **接入队列满** | 所有表 | `len(in.queue) >= maxQueued`（固定为 `1`） | 写线程取走当前块，马上 `Broadcast` | [ingest.go](../../tsdbv2/internal/engine/ingest.go#L118-L120) |
| **库级 WAL 预算** | 托管表 | 共享日志保留字节 >= `WALBudgetBytes`（默认 256 MiB；软水位 75% 即 192 MiB 就开始让后台刷最老日志段的阻塞表） | 阻塞最老段的那张表完成 `Flush` 并推进检查点、删除旧段 | [db_journal.go](../../tsdbv2/internal/engine/db_journal.go#L82-L99) |
| **表级写内存预算** | 仅独立浮点表（开启 `WriteBufferBytes` >= 64 KiB） | 剩余额度不够装下整批（含行预留、槽位余量、ingest 缓冲） | 标记 `pressure=true` 唤醒写线程提前封表；等刷盘结束且**最后一个旧查询快照释放**归还额度 | [write_budget.go](../../tsdbv2/internal/engine/write_budget.go#L81-L143) |
| **封表队列满（间接）** | 所有表 | 写线程要封表时，发现 `len(flush.queue) >= maxSealedMemtables`（固定为 `2`） | 等后台 `flushLoop` 刷完一张封表 | [flush.go](../../tsdbv2/internal/engine/flush.go#L44-L47) |

> 托管表调用 `waitWALBudget()` 时还没拿任何表锁，所以老批次和负责回收 WAL 的那次刷盘不会被堵死。

## 7. `Sync()` 到底保证了什么？

看 [engine.go](../../tsdbv2/internal/engine/engine.go#L171-L188)：
1. 先 `waitIngest()`，把调用 `Sync()` 之前已接收的批次全写进 WAL 并发布。
2. 再同步：
   - 独立表：`db.wal.SyncAfter(db.cat.sync)`——先 `fsync(SERIES)`，再 `fsync` 这次涉及的 WAL 段。Windows 上对活动段还会用 `ReOpenFile` 开独立句柄做同步（[wal_sync_windows.go](../../tsdbv2/internal/wal/wal_sync_windows.go)），尽量不卡住写句柄。
   - 托管表：`db.shared.owner.journal.sync()`——`SyncThrough(0)` 同步日志和目录项（`dirEpoch` 有变化才 `SyncDir`）。
3. 如果启用了 `Options.Sync == Synced`，后台按 `SyncInterval`（默认 1 秒）自动周期做分组同步（独立表走 `db.syncLoop`，托管表走 `dbJournal.syncPeriodically`）。

注意：写路径只要出现一次持久化错误（WAL 写失败、Sync 失败、刷盘失败），`db.fail(err)` 会把首个致命错误存进 `db.failed` 原子指针，后续写入都会直接返回这个错，防止带着坏状态继续写。

## 8. 锁的顺序（改代码千万别死锁）

记住最常见的几把锁，**别反着拿**：

- `DB.ingest.mu`：只保护接入队列、批号 `seq`/`done` 和独立表预算。等待条件变量时会释放它；绝不要在持有它时去拿 `write.mu` 或 `flush.mu`。
- `DB.write.mu`：串行化 `ingestBlock` 和 `sealLocked`。
- `DB.flush.mu`：只保护 `flush.queue` 和 `running` 状态，**真正的编码和写盘都在这把锁外面执行**。
- `DB.mergeMu`：串行发布 `publishFlush`、`mergeIfNeeded`、`Expire`。
- `DB.view.mu`：只保护 `snapshot` 的切换和 `refs++`，时间极短。
- `DB.filesMu`：查询和 `Sync` 拿读锁，`closeFiles` 拿写锁，保证正在读/同步时文件句柄不会被关掉。
- `wal.Log` 内：永远先拿 `syncMu`，再拿 `mu`（`Append` 只拿 `mu`）。
- `wal.Shared` 内：`retire` / `barrier` 在外，`mu` 在内。
