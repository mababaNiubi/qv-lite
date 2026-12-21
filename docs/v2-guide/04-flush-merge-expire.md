# 04 刷盘、合并、过期与关闭

这篇讲后台怎么把内存表变成磁盘上的 `.qvp` 文件、怎么原子生效、什么时候触发合并和过期、以及 `Close()` 到底干了什么。主要代码在 [table_flush.go](../../tsdbv2/internal/engine/table_flush.go)、[table_flush_rows.go](../../tsdbv2/internal/engine/table_flush_rows.go)、[table_commit.go](../../tsdbv2/internal/engine/table_commit.go)、[table_merge.go](../../tsdbv2/internal/engine/table_merge.go)、[table_expire.go](../../tsdbv2/internal/engine/table_expire.go) 和 [table_close.go](../../tsdbv2/internal/engine/table_close.go)。

## 1. 什么时候封表（Seal）？

“封表”就是拿 `write.mu`，把当前的活动内存表 `write.active` 换成一个全新的空表，旧表挂进 `snapshot.sealed` 给查询继续读，同时塞进 `flush.queue` 等后台 `flushLoop` 去刷盘。

触发封表有 **5 个入口**，都收敛到 `sealLocked()`：

| 触发条件 | 默认阈值 / 入口 | 代码 |
|---|---|---|
| 活动内存表写满 | `m.Bytes >= MemtableBytes`（默认 32 MiB） | [table_write.go](../../tsdbv2/internal/engine/table_write.go) |
| 活动内存表放太久 | `ageLoop` 每隔 `max(FlushInterval/4, 1ms)` 检查，表龄 `>= FlushInterval`（默认 120s；设负数关闭） | [table_flush.go](../../tsdbv2/internal/engine/table_flush.go) |
| 用户手动调 `Flush()` | 先 `waitIngest()` 等前面批发布，再封表并等 `flush.queue` 排干 | [table_flush.go](../../tsdbv2/internal/engine/table_flush.go) |
| 定长表写预算紧张 | `sealForWritePressure()`：当前没有正在刷/排队的任务时提前封表腾额度 | [table_mem_budget.go](../../tsdbv2/internal/engine/table_mem_budget.go) |
| 库级 WAL 紧张 / 正常关闭 | `dbJournal` 保留字节 `>= 75% WALBudgetBytes` 时刷最老段阻塞表；`close()` 也会封表排干 | [database_journal.go](../../tsdbv2/internal/engine/database_journal.go)、[table_close.go](../../tsdbv2/internal/engine/table_close.go) |

注意两个细节：
- **空表不封**：`m.Rows == 0 && m.maxSeq == 0` 直接跳过。只有过期点但推进了 `maxSeq` 的表仍会封表推进检查点。
- **先挂快照，再进刷出队列**：`sealLocked()` 先 `tbl.swap` 把封表放进 `snapshot.sealed`，再塞进 `flush.queue`，保证查询不会在交换瞬间“把这块数据看丢”。
- **封表队列最多积压 2 张**（`maxSealedMemtables = 2`），满了写线程就会在 `sealLocked()` 里等刷盘腾位。

## 2. 一次刷盘的 6 步原子提交（崩溃窗口一目了然）

`flushLoop` 取出封表后调用 `commitMemtable(m, true)`（[table_commit.go](../../tsdbv2/internal/engine/table_commit.go)）。代码里甚至内置了 `CommitHook(CommitStep)` 用于崩溃测试。

```text
  [1. StepSealed]            内存表已封存，磁盘还没动
          │
          ▼  持久化序列目录
             先 flushPending() + fsync(SERIES)
             ── 保证后面就算删了 WAL，新序列 ID 也一定能从 SERIES 找回名字！
          │
          ▼  writeMemtableParts(m)：
             按分区号拆分 → 每条序列排序去重（最多 8 个有序 run 走多路归并，否则稳定排序）
             → 裁剪掉 < expireBefore 的过期行 → 编成 QVP2 写进暂存镜像 Image
             （<= 4 MiB 放内存，> 4 MiB 溢盘到 data/.qv-extent-*.tmp）
  [2. StepPartsWritten]      暂存 QVP2 镜像已齐
          │
          ▼  pw.seal() → archive.Store.Append()：
             把镜像追加进 data/p<分区号>-<代号>.qvp（超 64 MiB 目标就新开一代）
             提交时 fsync .qvp 文件（新建一代时还 SyncDir）
  [3. StepPartsRenamed]      数据已进 .qvp，但 MANIFEST 还没认领
          │
          ▼  调用 journal.syncThrough(m.maxSeq)
             先把这张表这次要覆盖的共享 WAL 刷盘（确保即使重启也能对齐检查点）
          │
          ▼  publishFlush(m, parts)（拿 mergeMu）：
             重新读一次最新 expireBefore，扔掉 coding 期间整体过期的 part
             调 publishCheckpointLocked()：
               a) 往 MANIFEST 追加一条记录（adds 新 part + watermark=m.maxSeq + expireBefore + seriesBytes）并 fsync
  [4. StepManifestCommitted] ★ 原子提交点！过了这里数据就算正式生效了
               b) tbl.swap()：从 snapshot.sealed 移除 m，加入新 parts，commitGen++
          │
          ▼  m.Detach()（清理 series.cur 写缓存里仍指向旧表的指针）
  [5. StepSnapshotSwapped]   读者已看见新 part，不再看这张旧内存表
          │
          ▼  回收旧 WAL：
             - journal.checkpoint(tableID, m.maxSeq)
               （只有当某个段上所有相关表的水位都覆盖了它，才会推进双槽 HEAD 并删段）
  [6. StepWALTruncated]      可回收的旧 WAL 段已删
          │
          ▼  对本次新增的每个分区调用 mergeIfNeeded(pid)
```

### 在每一步突然断电/崩溃会怎样？

| 崩溃位置 | 重启后会发生什么 | 会不会丢数据 / 多数据？ |
|---|---|---|
| `[1]`～`[3]` 之间 | `MANIFEST` 还没登记新 `part`。重启扫描归档时，未认领的尾部直接 `Truncate` 掉，临时 `.tmp` 删掉；数据从旧检查点之后的 WAL 原样重放回来 | 不丢不重 |
| `[4]` 之后、`[5]` 之前 | `MANIFEST` 已经认领了新 `part` 且水位推进到 `m.maxSeq`。重启直接加载新 `part`，跳过 `<= watermark` 的旧 WAL | 不丢不重 |
| `[5]` 之后、`[6]` 之前 | 新 `part` 已生效，旧 WAL 还没删完。重启同样跳过 `<= watermark` 的旧日志，不影响结果 | 不丢不重 |

> 顺带记住：`publishFlush`、`mergeIfNeededLocked` 和 `Expire` **共用同一个提交函数** `publishCheckpointLocked`（[table_commit.go](../../tsdbv2/internal/engine/table_commit.go)），都是在 `mergeMu` 下“先写 `MANIFEST`，再 `swap` 快照”。

### 刷盘时的并行压缩（`CompressWorkers`）

默认 `CompressWorkers` 为 0 或 1，就在 `flushLoop` 本协程顺序压缩帧。如果设为 `2..32`，[part_compression.go](../../tsdbv2/internal/engine/part_compression.go) 会起一个压缩池并行压帧，但写回顺序仍严格按提交顺序由 `flushLoop` 串行写出（`p.pending` 按先进先出等待 `<-job.done`）。

## 3. 分区合并（异步 `mergeLoop` + `tier-k8-r8`）

代码在 [table_merge.go](../../tsdbv2/internal/engine/table_merge.go)、[part_merge_rows.go](../../tsdbv2/internal/engine/part_merge_rows.go) 和 [part_merge_cursor.go](../../tsdbv2/internal/engine/part_merge_cursor.go)。

刷盘提交完只异步唤醒单协程 `mergeLoop`，**先立刻归还刚刷完内存表的 `WriteBufferBytes` 额度**，只有该分区仍超过 `MaxParts`（默认 32）硬上限时才等待背压：
- **`MaxParts >= 8`（默认 32）**：按 `(seq desc, id desc)` 扫描连续 8 区窗口，若 `w[7] <= 4*w[3]`（抗 1–3 个极小碎区毒化）即合并这 8 区；超过 `MaxParts` 且无均衡窗口时，退化为总行数最小的连续 8 区窗口兜底。合并产物继承 `selected[0].seq`，且不设为 `a.active[pid]`（与 L0 物理分代，防止老字节被长寿文件钉死）。
- **`MaxParts < 8`**：保留整分区折叠为 1 个区的语义（兼容既有小阈值测试）。
- **并发 `Expire` 与可取消关闭**：归并全程在 `mergeMu` 锁外执行并持有旧 `snapshot`；提交前短持 `mergeMu` 复核全部输入仍在 `cur.parts` 中且复查 `expireBefore`；`Close()` 置 `cancel=true` 快速中止并清理未提交 `.qvp`。

> **重要提醒**：`Flush()` 和 `Close()` **都不会**强制合并到每个分区只剩 1 个 `part`。如果你在对比“最终整库大小”，要分清合并有没有全部完成。

合并怎么做到不爆内存又快？
- 每个输入 `part` 开一个 `partCursor`，每次只加载并解码**一个行组**，**绕过查询帧缓存**（免得冲掉热点查询缓存），并按需在现有 `p.f` 上挂接有界顺序预读缓冲 `seqReader`（总新增上限 4 MiB，不新增 OS 句柄）。
- `qvp.MergeScratch` 会复用数值解包缓冲（[merge_reader.go](../../tsdbv2/internal/qvp/merge_reader.go)）。
- 合并输出走 `archive.DirectWriter`（[direct_writer.go](../../tsdbv2/internal/qvp/archive/direct_writer.go)）懒创建直写新代 `.qvp`（`<= 256 KiB` 留内存，`> 256 KiB` 用 `256 KiB` 写缓冲顺序落盘），不再经过 `.qv-extent-*.tmp` 双写；落盘严守 `Flush → 回填头 → fd.Sync → Close → SyncDir → MANIFEST`。
- 当各输入 `part` 时间区间严格互不重叠（`prev.maxTs < next.minTs`）时，走无接口装箱的紧凑 `[]uint64` 小顶堆（且 `rows >= 256` 且未过期裁剪的定长段直接原样搬运 `QVC` 字节）；存在重叠或边界相等时，回退最小堆按 `(sid 升序, ts 升序, seq 降序, part.id 降序)` 归并。同精度浮点表优先走整数刻度直通，跳过浮点往返。
- 如果合并时发现过期线推进导致所有输入行都过期了，直接写一条只包含 `removes` 的 `MANIFEST` 记录退休所有旧区，不生成空 `part`。
- 旧 `part` 在快照切换后标成 `unlinked = true`，**等最后一个持有旧快照的查询退出**、`p.refs` 归零时，才调 `archive.Retire()`。只有当某个 `.qvp` 文件里所有 `part` 都退休了，物理文件才会被删掉。

## 4. 数据过期 `Expire(t)`

代码在 [table_expire.go](../../tsdbv2/internal/engine/table_expire.go)。

- 过期边界 `expireBefore` 是**单调递增**的：`t <= snap.expireBefore` 直接返回 `0, nil`（不能把已经过期的时间再“复活”）。
- 语义是**闭区间保留**：`ts == expireBefore` 仍可见，`ts < expireBefore` 不可见。
- `Expire(t)` 只干两件事：
  1. 找出**整个分区都在 `t` 之前**的 `part`（`pid < partitionOf(t, interval)`），在 `MANIFEST` 里把它们加入 `removes`。
  2. 把新的 `expireBefore = t` 写进 `MANIFEST` 并切换快照（同时 `commitGen++` 刷新末值缓存）。
- **跨过截止线的分区**不会立刻重写，由查询、刷盘和后续合并按 `expireBefore` 过滤，等以后触发合并时才真正清除过期字节。
- 注意：哪怕此刻一个 `part` 都没删，`expireBefore` 也已经落进 `MANIFEST`，重启后依然生效（避免旧日志重放让过期点诈尸）。

## 5. 关闭 `close()` 和模拟崩溃 `abortWorkers()`

代码在 [table_close.go](../../tsdbv2/internal/engine/table_close.go) 和 [store.go](../../tsdbv2/internal/engine/store.go)。

### `Table.close()` 如何关闭单张表
1. 拿 `closeMu`（防止和 `PrepareTag`/`PrepareTags` 撞车）。
2. `stopIngest()`：拒绝新写入，把队列里已经接收的批次全跑完并发布。
3. `sealLocked()`：把最后一张活动内存表封表。
4. `flush.waitLocked()`：等所有已封存内存表刷盘完成；再设 `flush.closing = true` 退出刷盘协程。
5. `close(tbl.quit)` + `tbl.done.Wait()`：等 `ingestLoop`、`flushLoop`、`ageLoop` 全部退出。
6. 若 `opts.Sync != SyncOff`，调用 `syncAll()`（同步 `SERIES`、`MANIFEST`、WAL）。
7. 标记 `tbl.fail(ErrClosed)`。
8. `closeFiles()`：拿 `filesMu.Lock()` 和 `mergeMu.Lock()`（确保没有在途查询或同步），释放预算工作区，关闭 `SERIES`、`MANIFEST`、`partStore` 和目录锁。

### `Store.Close()` / `Database.close()` 顺序
- `Store.Close()` 先标记自己关闭，再逐个调用已打开库的 `db.close()`，最后释放 `CATALOG` 锁。
- `Database.close()` 先停 `dbJournal` 的压力刷出和周期同步 watcher，再逐个关已打开的表（排干已入队批次），最后关 `dbJournal`（关共享 WAL 文件）和释放 `TABLES` 锁。

### `abortWorkers()`（仅测试用）
模拟进程突然挂掉：设 `abort = true` 丢弃 `ingest` 队列里未处理的块，不封表、不刷盘、不 sync，直接停协程关句柄。
