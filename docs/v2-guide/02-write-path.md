# 02 写入全流程

这篇追着一批数据走完从 `WriteBatch` 进去、到能被查到、再到最终落盘的每一步。代码主线在 [table_write.go](../../tsdbv2/internal/engine/table_write.go)、[table_ingest.go](../../tsdbv2/internal/engine/table_ingest.go) 和 [database_journal.go](../../tsdbv2/internal/engine/database_journal.go)。

## 一张图看懂写入接力

```text
调用线程（用户 goroutine）
  1. 检查 tbl.err() 是否已出错/关闭
  2. 先过库级 WAL 预算准入（waitWALBudget）
  3. 整批校验（过期线、负时间、tag 长度、类型转换/字段校验）
  4. 进 ingest 队列：reserveBatch 拿锁并等队列空位/定长表预算 → needNewIngestBlock 按需换块 → 解析 tag 拿 *series → 复制点到 active 块
  5. acceptBatch(blk, n, textBytes)：批号 seq++ → shouldFreezeIngestBlock 满阈值就冻结入队 → 唤醒后台写线程 → 解锁并返回 nil
                                 │
                                 ▼
后台写线程（每张表 1 个 ingestLoop）
  6. 冻住当前 active 块，一把取走队列里的块（同时唤醒等待的写入者）
  7. 持 write.mu：
     - 把块里每帧写进活动内存表的“未发布区” wrows（读者暂时看不到）
     - 同时把这帧编进 write.walBuf
  8. 写 WAL：
     - 在 walBuf 开头预留 29B 帧头，块尾附上新 tag 名和定义区长度，经 dbJournal.appendFramed 原地填头零拷贝直写 wal.Shared
  9. WAL 写入成功 → 调 memtable.Publish()（这一刻查询才能看见！）
 10. 若活动内存表 Bytes >= MemtableBytes（默认 32 MiB）→ 调 sealLocked() 封表交给刷盘线程
 11. 更新 done += batches，唤醒 waitIngest() 里等待的查询/Flush/Sync
```

## 几个最关键的细节

### 1. 谁干什么活？（为什么分“调用线程”和“后台写线程”）

- **解析 tag 哈希和复制切片**放在**调用线程**（`enqueue`）。因为多个业务协程可以并发解析，避免把单核的后台写线程卡在 map 查表上。
- 如果是高频轮询同一组 tag，用 `db.PrepareTags(tableName, tags)` / `db.PrepareTag(tableName, tag)` 提前拿到不透明 `SeriesRef`，之后通过 `db.WriteFloatRef` / `db.WriteIntRef` / `db.WriteBoolRef` / `db.WriteStringRef` / `db.WriteRef`（及对应 `*BatchRefs`）直接塞指针，跳过哈希查表（底层见 [table_write_prepared.go](../../tsdbv2/internal/engine/table_write_prepared.go)）。
  - 注意：`SeriesRef` 仍须传回所属 `Database` 调用（库层校验归属、关闭状态与表类型），只在**当前打开的库表**有效，关库或重开必须重新准备。
  - 提前 `Prepare` 一堆暂时不写的 tag 时，第一个引用更高 ID 的写入块会按 ID 顺序把中间准备好的名字**补写进 WAL 声明区**（[table_wal.go](../../tsdbv2/internal/engine/table_wal.go)），所以不要一次性准备大量空 tag。
- **真正写内存表、构帧、追加 WAL、发布**全都串行落在**每表 1 个 `ingestLoop`** 上，所以不需要每写一个点抢一次内存表写锁。

### 2. 小批次怎么合并成 WAL 帧？

看 [table_ingest.go](../../tsdbv2/internal/engine/table_ingest.go) 的 `endBatch()`：
- 常数 `coalescedFrameRows = 256`。
- 连续的几个小批，只要累计行数 `<= 256`，就会合并成同一个 WAL 帧（共用 `frameEnds` 的最后一段），减少帧头开销。
- 大批（> 256 点）保持自己完整的边界，**绝不拆批**。
- 一个 `ingestBlock` 的目标点数默认是 `Opts.IngestBlock = 2048`（若启用 `WriteBufferBytes`，还会被 `budget.maxBatchRows` 封顶）。

### 3. 四种表数据的写入入口差异

| 表类型 | 公开入口 | 校验/打包发生在哪 | 内存表怎么存 |
|---|---|---|---|
| Float | `db.WriteFloat`/`WriteFloatBatch`、`WriteFloatRef`/`WriteFloatBatchRefs` | 校验在调用线程；**小数精度舍入**在写线程 `appendBatch` 的 `roundValue` | `Row{TS, Float64bits}`（16B） |
| Int / Bool | `db.WriteInt`/`WriteBool`、`db.Write`/`WriteBatch` | 原生入口零装箱直写；通用入口先调 `valueWord` 整批转 `uint64`（含数字字符串精确解析），一个错整批拒 | `Row{TS, word}`（16B，Bool 存 0/1） |
| String | `db.WriteString`、`db.Write`/`WriteBatch` | 拷贝独立字符串（防引用业务大 buffer），超 `65,536B` 拒 | `Row{TS, 文本下标}` + 独立追加 `wtexts []string` |
| Unknown / Structure | `db.Write`/`WriteBatch`（空表名默认 `"default"` 动态表） | 调用线程拿 `schemaGate.RLock()`（防和 `AddFields` 抢修订号），打包成紧凑 Cell 字节串（结构上限 `131,072B`） | 同 String，存打包后的 Cell 字符串 |

> 浮点精度小陷阱：浮点表支持 `0–19`。因为浮点 WAL 的定标字段只支持 `0–7`（`maxScale = 7`），所以精度 `8–19` 时，写线程会先用 `10^precision` 舍入好，再把舍入后的 64 位原样塞进 WAL 的 `raw` 区，重放读回完全一致（[table_write.go](../../tsdbv2/internal/engine/table_write.go)）。

### 4. 发布屏障：为什么写完不会“查到一半”？

写线程调用 `ingestBlock` 时会做两件事：
1. 先把整个块的数据都追加进各序列的私有切片 `wrows`（此时读者看到的 `rows` 切片长度没变）。
2. 等整块对应的 WAL **追加成功**，再一次性调 `m.Publish()`，在一把 `memtable.mu.Lock()` 里把本块碰过的序列的 `rows = wrows[:n:n]`（三下标切片，锁住容量上限！）和 `texts` 前缀同时推给读者。

这样有两个好处：
- **WAL 写失败时，这批数据永远不会变成读者可见**。
- **不会出现某条序列看到了新批、同一批里的另一条序列还没更新**。

### 5. 怎么写共享 WAL？（零拷贝直写）

表写线程在 `ingestBlock` 开头预先在 `walBuf` 留出 **29B** 共享 WAL 帧头（`wal.SharedFrameHeaderSize`），把各子帧和块尾部的新序列定义紧跟在后面拼好，然后直接调 `dbJournal.appendFramed()`（[database_journal.go](../../tsdbv2/internal/engine/database_journal.go)）：
- 底层 `wal.Shared.AppendFramed()` 在 `wal.Shared.mu` 保护下原地填入 LSN、`tableID`、`schemaRev`、`^n` 与 CRC32C，直接一次 `Write` 落进段文件。
- **省掉了中间 channel 交接、`make(chan error, 1)` 分配和整块 `copy`**，单表写路径与独立 WAL 一样原地完成追加；多表并发则直接由 `wal.Shared.mu` 串行化。

### 6. 写入会在哪里阻塞？（四处背压）

排查“写入突然卡住/变慢”，十有八九卡在这四处之一：

| 背压位置 | 适用范围 | 触发条件 | 怎么解除 | 代码 |
|---|---|---|---|---|
| **接入队列满** | 所有表 | `len(in.queue) >= maxQueued`（固定为 `1`） | 写线程取走当前块，马上 `Broadcast` | [table_ingest.go](../../tsdbv2/internal/engine/table_ingest.go) |
| **库级 WAL 预算** | 所有表 | 共享日志保留字节 >= `WALBudgetBytes`（默认 256 MiB；软水位 75% 即 192 MiB 就开始让后台刷最老日志段的阻塞表） | 阻塞最老段的那张表完成 `Flush` 并推进检查点、删除旧段 | [database_journal.go](../../tsdbv2/internal/engine/database_journal.go) |
| **表级写内存预算** | Float、Int、Bool 表（开启 `WriteBufferBytes` >= 64 KiB） | 剩余额度不够装下整批（含行预留、槽位余量、ingest 缓冲） | 标记 `pressure=true` 唤醒写线程提前封表；等刷盘结束且**最后一个旧查询快照释放**归还额度 | [table_mem_budget.go](../../tsdbv2/internal/engine/table_mem_budget.go) |
| **封表队列满（间接）** | 所有表 | 写线程要封表时，发现 `len(flush.queue) >= maxSealedMemtables`（固定为 `2`） | 等后台 `flushLoop` 刷完一张封表 | [table_flush.go](../../tsdbv2/internal/engine/table_flush.go) |

> 调用 `waitWALBudget()` 时还没拿任何表锁，所以老批次和负责回收 WAL 的那次刷盘不会被堵死。

## 7. `Sync()` 到底保证了什么？

看 [table.go](../../tsdbv2/internal/engine/table.go)：
1. 先 `waitIngest()`，把调用 `Sync()` 之前已接收的批次全写进 WAL 并发布。
2. 再同步：
   - `tbl.owner.journal.sync()`——`SyncThrough(0)` 同步日志和目录项（`dirEpoch` 有变化才 `SyncDir`）。
3. 如果启用了 `Options.Sync == Synced`，后台按 `SyncInterval`（默认 1 秒）自动周期做分组同步（库级任务 `dbJournal.syncPeriodically`）。

注意：写路径只要出现一次持久化错误（WAL 写失败、Sync 失败、刷盘失败），`tbl.fail(err)` 会把首个致命错误存进 `tbl.failed` 原子指针，后续写入都会直接返回这个错，防止带着坏状态继续写。

## 8. 锁的顺序（改代码千万别死锁）

记住最常见的几把锁，**别反着拿**：

- `Table.ingest.mu`：只保护接入队列、批号 `seq`/`done` 和定长表预算。等待条件变量时会释放它；绝不要在持有它时去拿 `write.mu` 或 `flush.mu`。
- `Table.write.mu`：串行化 `ingestBlock` 和 `sealLocked`。
- `Table.flush.mu`：只保护 `flush.queue` 和 `running` 状态，**真正的编码和写盘都在这把锁外面执行**。
- `Table.mergeMu`：串行发布 `publishFlush`、`mergeIfNeeded`、`Expire`。
- `Table.view.mu`：只保护 `snapshot` 的切换和 `refs++`，时间极短。
- `Table.filesMu`：查询和 `Sync` 拿读锁，`closeFiles` 拿写锁，保证正在读/同步时文件句柄不会被关掉。
- `wal.segmentLog` 内：永远先拿 `syncMu`，再拿 `mu`（`Append` 只拿 `mu`）。
- `wal.Shared` 内：`retire` / `barrier` 在外，`mu` 在内。
