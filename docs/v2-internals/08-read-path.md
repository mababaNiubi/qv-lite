# 08 查询路径：快照、目录与归并

[上一章：值编码](07-value-encoding.md) · [返回索引](README.md) · 下一章：[提交与合并](09-commit-and-merge.md)

查询要同时读活动内存表、封存内存表和多个数据区，并按时间戳去重。本章沿 `Query` 与 `QueryLatest` 两条路径说明：查询等了什么、拿了哪个快照、怎样用目录剪枝、一帧实际读多少、相同时间戳谁赢。

相关源码：`query.go`、`query_merge.go`、`latest.go`、`latest_cache.go`、`snapshot.go`、`part_reader.go`、`part_frame.go`、`frame_cache.go`、`rowgroup_reader.go`。

## 1. 范围查询 `Query`

### 1.1 入口

`Query`（[query.go:60](../../tsdbv2/query.go#L60)）走泛型投影 `rangeProjection.query`（[query.go:68](../../tsdbv2/query.go#L68)）：

```text
filesMu.RLock
errClosed()
waitIngest()                 // 等此前接收的批次全部发布
s := cat.resolve(tag)        // 不存在 → ErrTagNotFound
snap := db.acquire()         // 抓当前快照，refs++
defer db.release(snap)
p.readSnapshot(db, snap, s.id, start, end)
```

`filesMu` 的读锁覆盖整个查询，防止 `Close` 在查询中途关闭文件句柄。`waitIngest` 的坐标是**调用时的 `ingest.seq`**：

- 保证调用之前已接收的批次都已发布；
- 不阻止之后接收的批次在查询读取前发布，因此活动内存表可能包含比调用点更新的行。查询不是跨表的原子快照，也不是严格的 wall-clock 冻结视图；封存内存表和数据区在快照建立后不再变化。

### 1.2 读取快照

`readSnapshot`（[query.go:96](../../tsdbv2/query.go#L96)）：

```go
start = max(start, snap.expireBefore)
if start > end { return nil }

b := borrowReadBuf(db.parts.cache)
srcs := make([][]S, 0, 8)

addMemtable(snap.active, true)
for _, m := range snap.sealed { addMemtable(m, false) }

lo, hi := partitionOf(start), partitionOf(end)
first := sort.Search(parts, pid >= lo)
for _, part := range parts[first:] {
    if part.pid > hi { break }
    if part.maxTs < start || part.minTs > end { continue }
    found := p.disk(part, sid, start, end, nil, b)
    srcs = append(srcs, found)
}
return mergeSamples(srcs)
```

源的顺序就是优先级：

```text
0: 活动内存表
1..: 封存内存表（新到旧）
然后: 数据区（分区升序；同分区新到旧）
```

分区是时间不重叠的，所以跨分区的相同时间戳不会出现；同分区内“新代在前”保证后写覆盖先写。

### 1.3 内存表候选

`appendRows`（[query.go:162](../../tsdbv2/query.go#L162)）处理一个内存表：

- `rows` 为空 → 返回。
- `unordered && len(runs)==0`（run 索引放弃）→ 逐行扫描并过滤 `[start,end]`。
- 否则按 run 遍历：每个 run 内时间递增，`runWindow` 用两次二分找窗口，只拷贝窗口内行。
- `unordered` → 对结果做稳定排序（保持同时间戳的到达顺序）。
- `unordered || dup` → 线性去重，保留每组相同时间戳的最后一行（后到达者）。

因此内存表内部已经满足“唯一、升序、后写赢”；跨源的去重交给 `mergeSamples`。

### 1.4 数据区命中

`part.hits`（[part_reader.go:15](../../tsdbv2/part_reader.go#L15)）先用目录剪枝：

```go
if d.singleSeries(sid) {
    // 整个数据区只有一个序列：按时间二分
    if start > p.minTs { first = Search(tsHi >= start) }
    if end < p.maxTs   { last  = Search(tsLo > end) }
} else {
    // 多序列：按 sidHi 找第一个可能包含 sid 的组
    first = Search(sidHi >= sid)
}
for i := first; i < last && d.sidLo[i] <= sid; i++ {
    if d.tsHi[i] >= start && d.tsLo[i] <= end { 命中 }
}
```

- 单序列数据区可以跳过整段不相关的时间组，适合“一条长序列查一小段”。
- 多序列数据区按 sid 排序，先定位 sid 范围，再逐组检查时间重叠；组内可能仍有其他序列，需要解码后过滤。
- 目录只到行组粒度，不知道组内哪个 run 命中；run 过滤在解码时做。

### 1.5 帧读取与解码

`visitColumns`（[part_reader.go:70](../../tsdbv2/part_reader.go#L70)）：

```text
同一 partReader 保留上一帧 raw，帧号相同直接复用
否则 p.frame(i, b):
    查帧缓存（key = partRef + frame index）
    未命中 → ReadAt 头+压缩载荷（一次读）
             校验 rawLen/compLen/边界
             codec 0 直接拷贝，codec 1 zstd 解压
             校验解压长度和 raw CRC
             放入帧缓存（拷贝一份）
decodeGroupColumns(raw[off:off+rawLen], filter=true, sid)
```

`decodeGroupColumns`（[rowgroup_reader.go:107](../../tsdbv2/rowgroup_reader.go#L107)）：

```text
openRowGroup 解析组头/run 表/向量区/值区
for each run:
    if run.sid < 查询 sid: continue
    if run.sid > 查询 sid: break
    decodeTimeBlock + decodeDenseColumn
    visit(sid, ts, column)
```

`filter=true` 时只解码目标 sid 的 run；但整帧已经解压并校验，所以“查四个点”仍可能付出整帧的 Zstd 成本。缓存命中时只省解压/读盘，不省 run 解码。

### 1.6 多源归并

`mergeSamples`（[query_merge.go:43](../../tsdbv2/query_merge.go#L43)）：

- 每个源已经是有序、唯一的时间戳序列。
- 用小根堆按 `(first timestamp, priority)` 取最早源；priority 越小越新。
- 平局时先消费新源；后一个源的首行若与输出末行时间戳相同，跳过。
- 一次尽量拷贝“到下一个竞争时间戳之前”的整段，减少堆操作。

结果按时间戳升序，相同时间戳保留最新源的值。

## 2. 末值 `QueryLatest`

`latestFor`（[latest.go:22](../../tsdbv2/latest.go#L22)）：

```text
filesMu.RLock
errClosed
waitIngest
s := cat.resolve(tag)
snap := acquire

best, source := latestMemorySource(snap, sid)
after := snap.expireBefore - 1
if source != nil { after = max(after, best.Tms) }

if len(parts) > 0 && maxPartTs > after {
    row, found := archive(snap, s, after)
    if found { return row }
}
if source == nil || best.Tms < expireBefore { return 不存在 }
return best
```

### 2.1 内存表末值

`latestMemorySource`（[latest.go:131](../../tsdbv2/latest.go#L131)）先看活动表，再看封存表（新到旧），每个表用 `lastRow`：

- 正常有序：每个 run 的最后一行是候选，再加上整个数组最后一行；取时间最大者。
- run 索引放弃：逐行扫描取最大。
- 相同时间戳：后到达的行胜出（`>=` 比较）。

内存表的值优先于归档；只有归档中存在比内存末值更新的时间戳时才会读归档。

### 2.2 归档末值

`committedAfter`（[latest.go:55](../../tsdbv2/latest.go#L55)）：

```text
if series.last 缓存命中当前 commitGen:
    若缓存时间 <= after → 不存在
    若不是 boundOnly → 直接返回缓存值
buf := borrowReadBuf
row, found := latestCommitted(...)
缓存：found 时存精确值；否则存 {Tms: after, boundOnly: true}
```

`latestCommitted`（[latest.go:97](../../tsdbv2/latest.go#L97)）：

- 从最新分区开始；同一分区内 `parts` 已是新代在前。
- 对每个数据区，若 `maxTs <= lower` 跳过；否则用 `latestWord(sid, lower+1)` 查“严格大于下界”的末值。
- 找到后把 `lower` 提到该时间戳，继续看同一分区更旧的代（相同时间戳不会重复，因为下界变成 `ts+1`）；一旦本分区找到就返回。
- 若本分区没有，跳到前一个分区。

`latestPartSample`（[part_reader.go:169](../../tsdbv2/part_reader.go#L169)）从目录末尾往前找 `sidLo <= sid` 的组，跳过 `tsHi < cutoff` 的组；解码目标 run 后只看最后一行是否 `>= cutoff`。

### 2.3 末值缓存

`series.last` 是每序列一个 `committedCache`（[latest_cache.go:17](../../tsdbv2/latest_cache.go#L17)）：

- 顺序锁发布 `ts`、`val`、`boundOnly`、`gen`，读者无锁读。
- `commitGen` 在每次提交/过期换快照时递增；缓存条目只在 gen 匹配时有效。
- `boundOnly` 表示“这个序列在 `after` 之后没有已落盘值”，只缓存时间上界，不缓存字符串/帧，避免文本表把大值钉在内存里。
- 并发读者可能重复计算同一个 miss，但不会读到撕裂的条目。

## 3. 帧缓存

`frameCache`（[frame_cache.go:20](../../tsdbv2/frame_cache.go#L20)）：

- 容量默认 `FrameCacheBytes = 4 MiB`；`<=0` 时禁用（`newFrameCache` 返回 nil）。
- 键 `{partID, pid, frameIndex}`；值是不可变的解压后原始帧，`add` 时 `slices.Clone`。
- LRU：按字节淘汰，另外最多 4096 项。
- 合并/刷出的 cursor 使用独立 `readBuf`（`cache == nil`），绕过缓存，避免后台扫描污染前台热点。
- 查询的 `readBuf` 从 `sync.Pool` 借，回收条件：`cap(comp) <= 1 MiB` 且 `cap(raw) <= 256 KiB`。

缓存只保存**已解压并校验 CRC** 的帧，因此命中时不再校验；帧内容不可变，数据区退役后缓存键自然失效（旧条目会在 LRU 中淘汰）。

## 4. 读放大

一次冷查询的实际读取量：

```text
目录命中 g 个行组，分布在 f 个帧：
    读 f 次帧（每次 13 B 头 + compLen）
    解压 f 个完整帧（rawLen 之和，可能 16 KiB/64 KiB/更大）
    只解码命中 sid 的 run
```

- 普通刷出的短行组帧目标 16 KiB，合并后 64 KiB；一个较大行组可能让帧超过目标，但不超过 256 KiB 原始长度。
- 查四个点仍可能读整帧；若这四个点在同一帧且缓存已热，第二次只付 run 解码。
- 长范围顺序读能摊薄解帧成本；大量稀疏点查容易反复解同一帧，命中缓存后可接受。
- 目录本身在打开数据区时全部读入内存；数据区多时目录内存也需计入。

## 5. 过期与可见性

- 查询开始时 `start = max(start, snap.expireBefore)`；过期线之前的点不会返回。
- `Expire` 通过换快照推进 `expireBefore`，并把完全过期的数据区标记 `unlinked`；旧快照仍可读旧数据区，直到最后一个读者释放。
- `commit` 发布数据区时，若 `maxTs < cutoff` 会直接删除该数据区，不加入清单。
- 写入侧另有保留期检查（`Retention`），拒绝过旧点；这与查询过滤是两条独立路径。

## 6. 文本/复合查询

- `textProjection` 的内存投影用 `memtable.textSnapshot()[row.word]` 取值；磁盘投影调用 `part.readText`，返回 `textSample{ts, string}`。
- `ValueTable.Query` 对 String 直接包装；对 Unknown/Structure 调 `unpackTableValue(schema, text)`，把 `QCX1` 规范行还原为 `variant.Variant`（[typed_table.go:141](../../tsdbv2/typed_table.go#L141)）。
- `QCX1` 的 run 解码后每个值是一条规范行字节；字段重组发生在 `decodeCompound` 内，查询层只看到字符串。

## 7. 不变量

1. 每个源内部的输出按时间戳升序、唯一；跨源归并依赖这一点。
2. 源的 priority 顺序固定：活动表 → 封存表新到旧 → 分区升序 → 同分区新代在前。
3. 相同时间戳只保留优先级最高（最新）的源。
4. 查询持有的快照和 `filesMu` 读锁覆盖整个读取；数据区不会在读取中被释放。
5. 目录剪枝只排除“确定不可能命中”的组；保留的组仍可能在解码后被 sid 过滤掉。
6. 帧缓存只存校验过的不可变字节；命中时不重新解压。
7. `expireBefore` 是包含下界：`start < expireBefore` 的行不返回。

下一章看这些快照和数据区是怎样由提交协议产生的，以及提交中途崩溃后恢复如何判定。
