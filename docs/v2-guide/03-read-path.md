# 03 查询全流程

V2 提供**通用范围查询 `Query` / `QueryWithOptions`**、**零装箱分类型查询 `QueryFloat`/`QueryInt`/`QueryBool`/`QueryString`（及 `*WithOptions` / `QueryLatest*`）**、**自然时间桶窗口聚合 `QueryWindow`**、**全区间单次扫描聚合 `Aggregate`** 和 **末值查询 `QueryLatest`**（公开门面统一收口在 [api_database.go](../../tsdbv2/internal/engine/api_database.go)、[api_types.go](../../tsdbv2/internal/engine/api_types.go)、[api_query.go](../../tsdbv2/internal/engine/api_query.go)）。底层实现在 [table_query.go](../../tsdbv2/internal/engine/table_query.go)、[query_merge.go](../../tsdbv2/internal/engine/query_merge.go)、[query_scan.go](../../tsdbv2/internal/engine/query_scan.go)、[query_filter.go](../../tsdbv2/internal/engine/query_filter.go)、[query_aggregate.go](../../tsdbv2/internal/engine/query_aggregate.go)、[table_latest.go](../../tsdbv2/internal/engine/table_latest.go)、[part_reader.go](../../tsdbv2/internal/engine/part_reader.go) 和 [table_snapshot.go](../../tsdbv2/internal/engine/table_snapshot.go)。

## 1. 两类查询共享的开场 4 步

每次进 `Query` 或 `QueryLatest`，不管什么表类型，开场动作完全一样：

1. 拿 `tbl.filesMu.RLock()`，检查没关闭（防止读到一半文件被 `close` 关掉）。
2. 调用 **`tbl.waitIngest()`**：抓下当前的接收批号 `target = in.seq`，等后台写线程把这之前的批全都写完 WAL 并发布出来。这就是为什么**写完立刻查，一定能读到自己的写入**。
3. `tbl.series.resolve(tag)` 找 `*series` 拿 `sid`（无锁直映缓存命中就不用加锁）。找不到返回 `ErrTagNotFound`。
4. `snap := tbl.acquire()` 拿一份**快照引用**，函数退出时 `defer tbl.release(snap)`。

拿到快照之后，整个查询过程**不再碰写入锁**，写线程和刷盘线程照跑不误。

> 为什么快照能安全不加锁读？
> - 活动内存表 `snap.active`：读者在 `memtable.mu.RLock()` 下拿走 `rows`（已经用三下标切片锁死了长度）和 `runs`、`texts` 前缀，解锁后写线程只能往后面追加，**不会改写已发布的老槽位**。
> - 已封存内存表 `snap.sealed`：完全只读。
> - 磁盘数据区 `snap.parts`：不可变，而且引用计数 `p.refs` 被快照占着；就算中途合并或过期把某个 `part` 淘汰了，也会等**最后一个读者调 `release`** 才真正删文件。

## 2. 范围查询 `Query(tag, start, end)` 怎么走

代码里用泛型 `rangeProjection` 让 Float、Int/Bool、String/Compound 共用同一套查询主干（[table_query.go](../../tsdbv2/internal/engine/table_query.go#L45-L155)）。

```text
start = max(start, snap.expireBefore)     // 裁掉过期线以前的数据
if start > end → 直接返回 nil, nil

按“最新 → 最老”的优先级收集每个来源在 [start, end] 内的有序去重结果：
  优先级 0：snap.active（活动内存表）
  优先级 1..k：snap.sealed（已封存内存表，新的在前）
  优先级 k+1..：snap.parts（只看时间分区在 [lo, hi] 之间、且 minTs/maxTs 有重叠的 part）

来源数量：
  0 个 → 返回 nil
  1 个 → 直接返回那个切片（零额外拷贝！）
  多个 → mergeSamples 最小堆归并，同时间戳取优先级数值小的（也就是更新的）
```

### 内存表里怎么快速切片？

不是每次都从头扫到尾！看 [memtable/table.go](../../tsdbv2/internal/memtable/table.go#L55-L85) 和 [table_query.go](../../tsdbv2/internal/engine/table_query.go#L163-L225)：
- 正常写入时间戳是递增的，整个序列只有 1 个 run，直接二分找 `[start, end]`。
- 偶尔来一条乱序/迟到点（时间戳比上一条小），内存表就在 `runs` 数组里记下“从哪个下标开始是新的一段递增 run”。查询对每个 run 各自二分找窗口，**一条迟到点只多一次二分**，不用把整条稠密序列扫一遍。
- 如果乱序太猛，run 数超过 `MaxRuns = 64`，内存表放弃跟踪（`wWild = true`），查询退化为逐行扫描。
- 只有标记了 `unordered` 才做稳定排序，只有 `unordered || dup` 才做同时间“后到者赢”的去重。

### 磁盘 `part` 里怎么定位要读哪些字节？

看 [part_reader.go](../../tsdbv2/internal/engine/part_reader.go#L18-L37) 和 [part_frame.go](../../tsdbv2/internal/engine/part_frame.go#L35-L75)：

1. **按分区筛**：`snap.parts` 按 `(分区号升序, part.id 降序)` 排好序，先二分跳到 `pid >= lo`，遇到 `pid > hi` 就停。
2. **按时间粗筛**：跳过 `part.maxTs < start || part.minTs > end` 的数据区。
3. **在 `part.dir` 稀疏目录里筛行组**：
   - 如果这个 `part` 只含这一条序列（`SingleSeries(sid)`），**直接按行组的 `TsLo`/`TsHi` 二分**（因为单序列数据区的行组时间不重叠且递增）。
   - 否则是多序列混存，按 `SidHi >= sid` 二分，扫到 `SidLo > sid` 就停，逐个核对时间区间是否相交。
4. **读帧（带缓存）**：
   - 先查表的 LRU `frameCache`（[part_frame_cache.go](../../tsdbv2/internal/engine/part_frame_cache.go)，默认原始载荷上限 **4 MiB**、最多 **4096** 项；`FrameCacheBytes < 0` 关闭）。
   - 没命中就按 `foff[i]` 到 `foff[i+1]` 算出压缩帧总长度，**一次 `ReadAt`** 把 13B 帧头 + 压缩载荷全读进来，Zstd 解压并校验 `CRC32C`（不匹配直接报错）。
   - 相邻行组如果在同一个帧里，`partReader` 会留着刚解出来的帧，**不会重复解压**。
5. **只解命中的那个 run**：行组里按 `sid` 排序，遇到 `run.SID < sid` 直接跳过不解，遇到 `run.SID > sid` 马上 `break`。只把命中序列的时间块和 QVC 值列解出来。

### 多源归并怎么做到“更新的赢”且尽量少拷贝？

看 [query_merge.go](../../tsdbv2/internal/engine/query_merge.go#L47-L90)：
- 每个来源自身已经是有序且时间戳唯一的。
- 小顶堆按 `(首个时间戳升序, 来源优先级升序)` 排列。
- 每次取出堆顶来源 `s`，看看第二小来源的起始时间 `next`：**一口气整段复制** `s` 中所有 `< next` 的行（比逐点出堆入堆快得多）。
- 如果时间戳撞上了刚输出给 `out` 的最后一行，就跳过（因为新的来源优先级数字更小，已经在前面先输出过了！）。

## 3. 末值查询 `QueryLatest(tag)` 怎么走

代码在 [table_latest.go](../../tsdbv2/internal/engine/table_latest.go) 和 [latest_cache.go](../../tsdbv2/internal/engine/latest_cache.go)。目标很简单：**能不碰磁盘就不碰磁盘，要碰也只碰可能给出更新值的那个数据区。**

```text
1. 先看内存表（snap.active 和所有 snap.sealed）：
   - 每个递增 run 的最后一行才可能是最大时间戳（如果 wWild 才扫全行）
   - 找出内存里的最新点 best，设下界 after = max(expireBefore - 1, best.Tms)
   （因为同时间戳内存赢磁盘，所以磁盘必须有 > after 的点才有机会赢）

2. 快速判断要不要查磁盘：
   - 如果 len(snap.parts) == 0 或者 snap.maxPartTs <= after → 直接跳过磁盘！
   - 否则调 archive(snap, s, after)

3. 查磁盘前先看每序列的 committedCache（无锁 seq-lock，按 snap.commitGen 校验）：
   - 如果缓存的 commitGen == 当前快照代次：
     * 缓存值时间戳 <= after → 说明归档里肯定没有更新的点，直接返回没找到
     * 缓存的是确切值（!boundOnly）且 > after → 直接返回缓存值，零磁盘 I/O！
   （注意：文本/结构表只缓存“时间上界” boundOnly=true，避免末值缓存钉死大字符串）

4. 真的扫磁盘（latestCommitted）：
   - 从最新的时间分区往前扫
   - 同一分区内，snap.parts 已经按 id 降序（最新的在前），逐个检查 p.maxTs > lower
   - 找到一个更新的值就立刻抬高 lower = r.timestamp()（后续更老的 part 除非严格更新否则跳过）
   - 某个分区只要找到至少一个命中值，更老的分区就全不用看了，直接返回！
   - 单个 part 内部也是按目录从后往前扫，遇到第一个 >= cutoff 的 run 就取最后一行返回。

5. 回填 committedCache，最后如果磁盘没查到更新的，再返回内存里的 best（还要检查 >= expireBefore）。
```

## 4. 什么情况下 `QueryLatest` / `Query` 会感觉慢？

| 现象 | 原因 | 去哪确认 |
|---|---|---|
| 写线程正卡在 WAL 同步/大块写入，查询跟着等 | 查询开场要 `waitIngest()` 等前面批次发布 | [table_query.go](../../tsdbv2/internal/engine/table_query.go#L84) |
| 查 4 个点却读了几十 KiB 数据 | 最小压缩和读取单位是**帧**（16 KiB 或 64 KiB），而且多序列短组混在同一帧里 | [part_writer.go](../../tsdbv2/internal/engine/part_writer.go#L75-L86) |
| 第一次查一千个冷序列末值慢 | `committedCache` 还没热起来，每个序列要倒序扫 `part` 直到找到自己或验证完上界 | [table_latest.go](../../tsdbv2/internal/engine/table_latest.go#L110-L138) |
| 刚刷盘完，原本热的末值缓存全失效 | `publishFlush` 和 `Expire` 会让 `snap.commitGen++`，缓存按代次重新填充 | [table_commit.go](../../tsdbv2/internal/engine/table_commit.go#L117) |
| 同一个冷点查完重复命中还是慢 | 检查是不是 `FrameCacheBytes < 0` 关了缓存，或者工作集远超默认 4 MiB | [part_frame_cache.go](../../tsdbv2/internal/engine/part_frame_cache.go) |
| 内存表乱序写得很散导致查变慢 | 单序列乱序超过 `MaxRuns=64` 退化为全表扫描 | [memtable/table.go](../../tsdbv2/internal/memtable/table.go#L56-L78) |
| 磁盘上有 30 多个未合并的 `part` | 默认 `MaxParts=32`，超过才合并，查询要同时开多个 `part` 归并 | [table_merge.go](../../tsdbv2/internal/engine/table_merge.go#L31) |
