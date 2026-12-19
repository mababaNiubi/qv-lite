# 04 内存表格式与发布协议

[上一章：WAL 格式](03-wal-format.md) · [返回索引](README.md) · 下一章：[WAL 帧编码](05-wal-frame-encoding.md)

内存表是写入路径和查询路径的交汇点：worker 往里追加，查询在 WAL 记录写完后读取已发布前缀。本章说明它的内存布局、run 索引、发布时为什么只改切片长度、封表后如何排序去重，以及文本/复合表如何存值。

相关源码：`memtable.go`、`memtable_series.go`、`flush_rows.go`、`flush.go`、`shared_table.go`。

## 1. 行的布局

```go
type row struct {
    ts   int64   // Unix 纳秒
    word uint64  // Float64 位 / Int64 补码 / Bool 0|1 / 文本表里是 wtexts 下标
}
```

一个 `row` 16 B，没有指针。每个序列的行放在一个连续 `[]row` 里，而不是“时间列 + 值列”两个切片：

- 追加一个点只做一次 append；
- 查询按时间窗口读时，时间和值在同一条缓存行附近；
- 封表时整段交给刷出协程，不需要把两列对齐。

`floatRow`/`floatValue` 只是 `math.Float64bits` 的包装；Int/Bool 直接存 `uint64(int64)` 或 0/1；文本/复合表的 `word` 是 `memtable.wtexts` 的下标。

## 2. seriesBuf：一个序列在一个内存表里的缓冲

[memtable.go:29](../../tsdbv2/memtable.go#L29)

```go
type seriesBuf struct {
    id uint32
    s  *series
    m  *memtable

    // 已发布视图，只在 memtable.mu 下修改
    rows      []row
    runs      []int32   // 第二个 run 起的首行下标
    unordered bool      // 已发布范围里出现过时间回退
    dup       bool      // 已发布范围里出现过相同时间戳

    // worker 私有，受 DB.sealMu 保护
    wrows      []row
    wruns      []int32
    wWild      bool
    wUnordered bool
    wDup       bool
    block      uint32
}
```

### 2.1 run 是什么

一个序列的行按到达顺序追加。时间戳通常递增；一旦新行的时间戳小于上一行，就在新行位置记一个“断点”，从这里开始新的 run：

```text
wrows:  [t0 t1 t2 | t1' t2' | t5]
wruns:            ^3       ^5       // 每个 run 的首行下标（第一个 run 不记）
```

查询时每个 run 内部按时间有序，可以用二分找窗口；一个迟到点只让查询多搜一个 run，而不是扫描它之后追加的所有行。

`noteBreak(n)`：

```go
b.wUnordered = true
if b.wWild { return }
if len(b.wruns) == maxRuns {   // maxRuns = 64
    b.wruns, b.wWild = nil, true
    return
}
b.wruns = append(b.wruns, int32(n))
```

- `maxRuns = 64`：超过 64 个 run 后放弃 run 索引，`wWild=true`，查询退化为逐行扫描。
- `wUnordered` 一旦置位就保持；即使后来时间又恢复递增，查询仍要按“可能乱序”处理。
- 相同时间戳只置 `wDup`，不额外开 run。

### 2.2 已发布与未发布

- `wrows` 是 worker 的完整数组；`rows` 是它的一个前缀，长度等于最近一次 `publishAll` 时的 `len(wrows)`。
- `wrows[:n:n]` 把长度和容量都截到 n，读者看不到后续 append；worker 之后 append 会复用底层数组的剩余容量，但不会修改 `[0,n)`。
- `runs` 同理，用 `wruns[:len:len]` 发布；`wWild` 时发布 `nil`，读者逐行扫描。

### 2.3 缓冲的分配

`memSeries`（[memtable_series.go:11](../../tsdbv2/memtable_series.go#L11)）为连续 ID 做稠密数组，为稀疏 ID 做 map，并用 `chunks`/`spare` 批量分配 `seriesSlot`：

```go
type seriesSlot struct {
    buf  seriesBuf
    seed [4]row   // 短序列的前四行和结构体一起分配
}
```

- `get(id)`：先算 `id - base`，落在 `dense` 里直接索引，否则查 `sparse`。
- `add(b)`：如果 ID 正好接在稠密段尾部就扩展 `dense`，否则进 `sparse`。
- `alloc`：从 `spare` 取一个槽；一批最多 128 个槽，地址稳定，序列增长时只换 `wrows` 底层数组，不移动 `seriesBuf`。
- `sorted()`：没有稀疏项时直接返回 `dense`；有稀疏项时按分配顺序遍历所有槽并排序。

`memtable.buffer` 还利用了 `series.cur`：

```go
if cache {
    if b := s.cur.Load(); b != nil && b.m == m { return b }
}
b := m.bufs.get(s.id)
if b == nil { b = m.bufs.alloc(m, s); ... }
if cache { s.cur.Store(b) }
```

这样 worker 对同一序列连续写点时不需要每次查 map；封表后 `detach` 把 `cur` CAS 成 nil，旧内存表才能被回收。

## 3. memtable 结构

[memtable.go:94](../../tsdbv2/memtable.go#L94)

```go
type memtable struct {
    mu         sync.RWMutex
    bufs       memSeries
    pubTouched []*seriesBuf // 当前块触达的序列，复用
    wtexts     []string     // worker 私有，行里的 word 是下标
    texts      []string     // 与 rows 一起发布的前缀
    rows       int
    bytes      int64
    maxSeq     uint64       // 本表已发布的最高 LSN
    block      uint32
    created    time.Time

    sealedAt  int64         // 成本观测
    sortNanos int64
}
```

### 3.1 锁

- `mu` 保护 `bufs` 的索引、`texts` 以及所有 `seriesBuf` 的已发布字段。
- 活动内存表查询时 `lookup(sid, locked=true)` 取 `RLock`，拿到 `rows/runs` 后立刻释放，后续读行不再持锁。
- 已封存内存表不再变化，`lookup(sid, locked=false)` 不加锁。
- worker 追加 `wrows` 不需要 `mu`；只有注册新缓冲、发布和文本快照需要。
- `pubTouched` 只由 worker 使用；块结束时被清空复用。

### 3.2 字节计量

```text
bytes ≈ 16 * rows + 96 * series 数 + 文本头/文本字节
```

- 新序列首次分配加 96 B。
- 每行加 16 B。
- 文本表把 `[]string` 头（16 B/元素）和值字节计入；`textBytes` 在入队时也用于限制块大小。
- 这个值是**近似**：切片扩容的额外容量、分配器对齐、map 开销没有逐项计入。封表阈值允许被最后一个摄取块超出；`maxFlushSortRows` 为刷出排序设了另一条上限。

## 4. 发布协议

### 4.1 为什么需要“发布”

worker 在 WAL 写成功之前不能把行暴露给查询，否则进程崩溃后查询读到的点无法从日志恢复。发布点选在 `journal.append`/`wal.append` 返回之后。

### 4.2 发布一个块

`publishAll`（[memtable.go:137](../../tsdbv2/memtable.go#L137)）对块内**所有触达序列**一次加锁：

```go
m.mu.Lock()
if m.wtexts != nil {
    m.texts = m.wtexts[:len(m.wtexts):len(m.wtexts)]
}
for _, b := range touched {
    n := len(b.wrows)
    b.rows = b.wrows[:n:n]
    b.runs = b.publishedRuns()
    b.unordered = b.unordered || b.wUnordered
    b.dup = b.dup || b.wDup
}
m.mu.Unlock()
```

读者看到的状态只有两种：

```text
发布前：rows 长度 = 旧 n0，runs 只覆盖到 n0
发布后：rows 长度 = 新 n，runs 覆盖到新 n
```

由于 `[:n:n]` 和 `[:len:len]` 固定了容量，读者手里拿到的旧切片永远不会看到新行；新行通过新切片可见。`unordered`/`dup` 只从 false 变 true，不会回退，因此读者不需要重新校验旧判断。

### 4.3 为什么查询还能读到一致结果

查询在 `waitIngest` 之后抓快照，快照里的 `active` 可能继续被 worker 追加。查询对 `active` 用 `lookup(..., true)` 取一次已发布视图；之后 worker 再发布新行，查询手里的切片长度不变。已封表已经不再追加，直接读。

### 4.4 文本表的发布

文本表用两个切片：

- `wtexts`：worker 追加的值，只增不改；
- `texts`：发布时截成 `wtexts` 的前缀，供读者按下标取。

`textSnapshot` 取 `texts` 的当前前缀；由于字符串不可变、切片容量被截住，读者可以安全持有。

## 5. 封表

`sealLocked`（[flush.go:17](../../tsdbv2/flush.go#L17)）：

```text
若 m 无行且 maxSeq == 0：直接返回
等 sealedQ 长度 < maxSealedMemtables（2），除非已失败
建新 memtable
swap(snapshot): s.active = fresh; s.sealed = append([]*memtable{m}, s.sealed...)
sealedQ = append(sealedQ, m)     // 最旧在前
broadcast
```

顺序很关键：

1. 先把封表放进快照的 `sealed`（新到旧的最前面），查询立刻能看到它；此时它还没有被刷出。
2. `sealedQ` 最旧在前，`flushLoop` 从头部取。
3. 新活动表在快照里替换旧表。

封表不等待刷出；只有 `sealedQ` 已满 2 张时，worker 才在 `sealLocked` 里等待，这个等待会沿摄取队列传回写者。

## 6. 刷出时的排序与去重

封表提交时，`encodeMemtable`（[flush_rows.go:12](../../tsdbv2/flush_rows.go#L12)）按 sid 升序遍历序列：

```go
for _, series := range m.bufs.sorted() {
    rows := m.rowsForFlush(series, cutoff, buf)
    // 按 partitionOf(ts) 切成连续段
    // 每个分区一个 partWriter
    w.addMemRows(series.id, segment, buf, texts)
}
```

### 6.1 rowsForFlush

```go
rows := b.rows
if b.unordered || b.dup {
    rows = buf.orderedRows(rows, b.runs, b.unordered)
}
if rows[0].ts < cutoff { 二分跳过过期前缀 }
```

- 只有出现过时间回退或重复才排序；顺序正常的序列直接使用原切片。
- `orderedRows`：
  - 段数 `len(runs)+1 <= 8` 时，用 `mergeRuns` 做多路归并；
  - 段数超过 8 或 `wWild` 时，`sortedRows` 稳定排序。
- 相同时间戳“后到达者赢”：
  - `mergeRuns` 从后往前选最小头，平局时保留较晚的 run；输出时若当前行与上一行同时间戳，索引更大（更晚到达）的行替换上一行。
  - `sortedRows` 稳定排序后，对每组相同时间戳保留最后一个。
- 排序产生副本，不修改内存表，因为查询可能仍在读。

### 6.2 分区切分

`partitionOf(ts, interval)` 是向下取整除法，负时间戳也归入独立分区。一个序列的行在排序后按分区连续切段；每个分区一个 `partWriter`，同一表的所有分区在同一个提交里完成。

### 6.3 行组写入

`addMemRows` 把 `[]row` 转置成 `ts[]`/`val[]`，交给 `groupBuilder.addWords`：

- 每 512 行关闭一个行组（合并时为 4096）；
- 行组编码大小达到 `defaultGroupRaw = 32 KiB` 时提前关闭；
- 每个序列在行组里是一个 run，值列由 `valueColumnEncoder` 编码（见第 07 章）。

顺序约束：`encodeMemtable` 按 sid 升序、每个 sid 内按时间升序写入，因此行组的 run 表天然按 `(sid, ts)` 有序；`groupBuilder` 只检查 sid 递增和时间在 run 内递增（由上游排序保证）。

## 7. 恢复期的内存表

恢复不经过摄取队列，直接调 `memtable.appendWord`（[memtable.go:197](../../tsdbv2/memtable.go#L197)）：

```go
b := m.bufs.get(s.id)  // 没有就分配
维护 wruns/wUnordered/wDup（与 worker 相同的规则）
b.wrows = append(b.wrows, row{ts, word})
b.rows, b.runs = b.wrows, b.publishedRuns()  // 恢复单线程，立即发布
```

- 恢复在启动 worker 之前完成，没有并发读者，因此可以立即发布。
- 文本表把值追加到 `wtexts`，最后 `m.texts = m.wtexts[:len:len]`。
- 恢复的行同样计入 `m.bytes`，所以重启后第一次封表阈值与正常写入一致。
- `m.maxSeq` 在恢复结束后设为 `w.nextSeq-1`（独立表）或由回放记录逐条推进（共享表），保证“只含过期行的日志”也能推进检查点。

## 8. 不变量

1. `rows` 始终是 `wrows` 的前缀，且 `cap(rows) == len(rows)`。
2. 已发布范围 `[0, len(rows))` 的字节不再被修改；worker 只 append 或换数组。
3. `runs` 中每个值都是某个 run 的首行下标，严格递增且 `< len(rows)`；`wWild` 时 `runs == nil`。
4. `unordered`/`dup` 一旦为 true 不会回 false。
5. 一个摄取块的所有行在同一个 `publishAll` 中可见；不存在“块内一半可见”的状态。
6. 封表后不再追加；`sealedQ` 与快照的 `sealed` 包含同一组内存表，只是顺序相反。
7. `maxSeq` 是该内存表已发布行的最高 LSN；提交清单的 watermark 必须 >= 它。

下一章展开 worker 在发布前写进 `walBuf` 的帧编码：同一条记录里时间、值和新序列声明如何排布。
