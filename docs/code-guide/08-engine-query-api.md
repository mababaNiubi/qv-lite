# 08 · 查询、快照、过滤聚合与数据库门面

[← 封表、刷盘、合并与数据区 part](07-engine-flush-merge-parts.md) · [返回总目录](README.md) · [线协议与证书配置 internal/wire & localapi →](09-wire-and-profile.md)

## 文件清单（12 个 `.go` 文件，共 3,396 行）

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/engine/api_database.go](../../tsdb/engine/api_database.go) | 741 | `Database` 唯一对外门面：DDL、表解析、保活计数、通用/强类型读写与运维入口 | `必精读` |
| [tsdb/engine/api_types.go](../../tsdb/engine/api_types.go) | 441 | `TableKind`、5 套点/样本结构、`SeriesRef`、`valueText`/`valueWord` 写入转换边界 | `顺带看` |
| [tsdb/engine/api_query.go](../../tsdb/engine/api_query.go) | 134 | 过滤与聚合的公开接口、错误常量、`QueryOptions`、`WindowSample`、`AggregateResult` | `查字典` |
| [tsdb/engine/visit.go](../../tsdb/engine/visit.go) | 32 | `Database.VisitRange` 标量表流式回调遍历入口 | `顺带看` |
| [tsdb/engine/table_snapshot.go](../../tsdb/engine/table_snapshot.go) | 136 | 不可变读视图 `snapshot` 的引用计数、`installSnapshot`/`acquire`/`swap`/`release` 与切片拷贝 | `必精读` |
| [tsdb/engine/table_query.go](../../tsdb/engine/table_query.go) | 253 | 无条件范围查询主干 `rangeProjection[S]`、`readMoreFloats` 借缓冲、内存 run 二分窗口 | `必精读` |
| [tsdb/engine/query_merge.go](../../tsdb/engine/query_merge.go) | 94 | 多来源最小堆按段批吐归并 `mergeSamples`（同时间戳新来源赢） | `必精读` |
| [tsdb/engine/query_scan.go](../../tsdb/engine/query_scan.go) | 319 | 按非空分区流式归并 `scanStream`、`streamCursor[S]`、`ctx` 取消与回调中止 | `必精读` |
| [tsdb/engine/query_filter.go](../../tsdb/engine/query_filter.go) | 487 | 过滤条件预编译：标量零装箱闭包、字符串直比、`Variant` 点号路径逐层下钻 | `必精读` |
| [tsdb/engine/query_aggregate.go](../../tsdb/engine/query_aggregate.go) | 504 | 带护栏流式查询、全区间单扫 `aggregateTable`、自然时间桶 `queryWindowTable`/`bucketAgg` | `必精读` |
| [tsdb/engine/table_latest.go](../../tsdb/engine/table_latest.go) | 191 | 末值查询 `latestFor`：内存候选短路、按分区倒查、`committedAfter`/`committedTextAfter` | `必精读` |
| [tsdb/engine/latest_cache.go](../../tsdb/engine/latest_cache.go) | 64 | 序列级无锁 seq-lock 缓存 `committedCache`（按 `commitGen` 惰性失效） | `必精读` |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

这 12 个文件干两件事：对外把所有库表操作焊死在 `*Database` 门面上，不让外部摸到任何 `*Table`；对内在**不卡写线程、不原地改旧切片、不爆内存**的前提下，把内存表和磁盘 `part` 合成一份按时间戳升序、重复时间戳取最新值的读结果。

没有这层会出三个硬问题：

- 外部拿到 `*Table` 后，库关了或表被空闲回收了还能继续调用，文件句柄直接悬空。
- 查数据的时候后台刷盘/合并/过期同时在换 `part`，如果没快照引用计数，旧 `part` 会被当场 `Retire` 删掉。
- `Write` 返回 `nil` 只代表进了接入队列，没进 WAL 也没 `Publish`；如果查询不等发布屏障，刚写完立刻查会漏数据。

拿一个具体例子走一遍：假设测线 `sensor-1` 刚发生这几件事：

1. 旧 `part1`（`pid=0, seq=1, id=1`）里有 `(t=100, v=1.0)` 和 `(t=102, v=2.0)`。
2. 新 `part2`（`pid=0, seq=2, id=2`）里有 `(t=100, v=10.0)`。
3. `active` 内存表已发布 `(t=100, v=99.0)`；刚刚又 `Write` 了一点 `(t=105, v=105.0)`，还在写线程队列里没来得及 `Publish`。

这时调三种查询，发生的事分别是：

- `Database.Query("metrics", "sensor-1", 100, 105)`：先拿 `filesMu.RLock()`，再调 `waitPublication()` 等 `(t=105)` 发布完成；然后 `acquire()` 拿到快照；按“新 → 旧”收集 `active`、各 `sealed`、`part2`、`part1` 四个来源，交给 `mergeSamples` 归并，输出 `[(100, 99.0), (102, 2.0), (105, 105.0)]`——同在 `t=100` 的三个版本只保留 `active` 的 `99.0`。
- `Database.QueryWindow("metrics", "sensor-1", 100, 105, 10*time.Second, AggAvg, opts)`：同样等发布和拿快照，但**不会**先把全区间点全拉进一个切片；它走 `scanStream` 按分区和行组流式吐点，同时喂给 `bucketAgg`，最后吐出 `Tms=100` 这一桶的均值。
- `Database.QueryLatest("metrics", "sensor-1")`：等发布和拿快照后先看 `active` 里每个单调 run 的尾行，拿到候选 `(t=105, v=105.0)`，于是 `after=105`；只要 `snap.maxPartTs <= 105`，**磁盘一个字节都不会读**，直接返回 `(105, 105.0)`。

上下游调用关系如下：

```mermaid
flowchart TD
    Caller["外部调用方 / server / localapi"] --> DB["Database 门面 (api_database.go / visit.go)"]
    DB --> Resolve["resolve* + t.pin() / defer t.unpin()"]
    Resolve --> Gate["filesMu.RLock() + errClosed() + waitPublication()"]
    Gate --> Cat["series.resolve(tag) + tbl.acquire()"]
    Cat --> P1["无条件范围查询 (table_query.go + query_merge.go)"]
    Cat --> P2["流式扫描 (query_scan.go)"]
    Cat --> P3["末值查询 (table_latest.go + latest_cache.go)"]
    P2 --> F["预编译过滤闭包 (query_filter.go)"]
    P2 --> Agg["WithOptions / Aggregate / QueryWindow (query_aggregate.go)"]
    P2 --> Visit["VisitRange 回调 (visit.go)"]
    P1 --> Rel["defer tbl.release(snap)"]
    P2 --> Rel
    P3 --> Rel
    P1 --> Down1["memtable.Lookup / part.read*"]
    P2 --> Down2["memtable.Lookup / partReader.visitRange"]
    P3 --> Down3["memtable.Lookup / part.latest*"]
```

另外有个命名小别扭提前打个预防针：`table_query.go` 管的是无过滤的**整段返回**查询，而 `QueryWithOptions` 并不走 `table_query.go` 的 `rangeProjection.readSnapshot`，它跟 `Aggregate`、`QueryWindow`、`VisitRange` 一样走 `query_scan.go` 的 `scanStream`。读的时候别在 `table_query.go` 里找 `Filter` 或 `Limit`。

---

## 二、先拆最容易看晕的雷

### 雷 1：有 `atomic.Pointer[snapshot]` 了，`acquire()` 为什么还要锁 `view.mu`？

这是最容易被问到的问题。如果 `acquire()` 不锁 `view.mu`，会发生下面这个经典 use-after-free：

1. 读者 A 调 `current.Load()` 读到 `old`（此时 `old.refs == 1`），还没来得及 `old.refs.Add(1)` 就被切走了。
2. 刷盘线程执行 `swap()`：装上 `next`，把 `old.refs` 从 `1` 减到 `0`，当场调 `p.release()`（`archives.Retire` 删文件）和 `releaseWriteMemtable`。
3. 读者 A 恢复执行 `old.refs.Add(1)`，拿到的是一份已经释放的废快照。

加上 `view.mu` 后，`acquire()` 只在锁里做“读指针 + `refs.Add(1)`”这两条指令，而 `release(old)` **特意放在 `view.mu.Unlock()` 之后**。这样既堵死了并发回收竞态，又不把磁盘回收和 `ingest.mu` 锁拖进 `view.mu` 临界区。

```mermaid
sequenceDiagram
    participant R as "查询 goroutine"
    participant V as "tableView (view.mu + current)"
    participant W as "刷盘/合并/过期 (swap)"
    participant P as "旧 part / 受预算 memtable"
    R->>V: "acquire(): view.mu.Lock()"
    V-->>R: "读 current (old) 且 old.refs: 1 -> 2"
    R->>V: "view.mu.Unlock()"
    W->>V: "swap(): view.mu.Lock()"
    W->>V: "复制切片构造 next, installSnapshot(next) (next.refs=1)"
    W->>V: "view.mu.Unlock()"
    W->>V: "release(old): old.refs 2 -> 1 (不回收)"
    R->>R: "全程无锁读取 old.active/sealed/parts"
    R->>P: "release(old): old.refs 1 -> 0, 触发 part.release 与额度归还"
```

顺手再补一刀：`closeFiles()` 关表时，**绝对不会把 `view.current` 置 `nil`**（[table_close.go:130-145](../../tsdb/engine/table_close.go#L130-L145)）。启用写预算时会 `swap` 一个 `active/sealed/parts` 全 `nil` 但本身非空的空快照（保留 `expireBefore` 和 `commitGen`）；没启用写预算时干脆保持原指针不动。原因是写入侧 `writeCutoff()`（[table_write.go:84-90](../../tsdb/engine/table_write.go#L84-L90)）不拿 `filesMu` 就直接执行 `tbl.view.current.Load().expireBefore`，置 `nil` 会直接空指针 panic。

### 雷 2：两套归并代码长得差不多，区别到底在哪？

| 维度 | `table_query.go` + `query_merge.go` | `query_scan.go` |
| --- | --- | --- |
| 服务接口 | `Query` / `QueryFloat` / `QueryInt` / `QueryBool` / `QueryString` | `Query*WithOptions` / `Aggregate` / `QueryWindow` / `VisitRange` |
| 磁盘读取粒度 | 每个相交 `part` 一次读出该 `sid` 在 `[start, end]` 的全部点 | 外层按**非空分区**推进，内层 `newDiskStreamCursor` 每次只解 **1 个行组** |
| 内存表读取粒度 | 一次性取出 `active` + `sealed` 在 `[start, end]` 的切片 | 同样先一次性取出 `memSources`，进分区循环时再二分切片 |
| 是否支持 `ctx` 取消 / 提前停 | 不支持 | 支持（每弹出 1024 个堆顶检查一次 `ctx.Err()`，回调返回 `false` 即停） |
| 归并算法 | `mergeSamples`：看堆顶直接子节点 `h[1]`、`h[2]` 找 `next`，整段前缀批吐 | `streamCursor[S]`：每次弹 1 个点，调 `top.advance()` 下沉堆 |
| 单来源优化 | `len(srcs) == 1` 直接零拷贝返回 `srcs[0]` | 仍建单元素堆走 `visit` 回调 |

为什么 `mergeSamples` 只比较 `h[1].first` 和 `h[2].first` 就能确定下一个竞争时间戳？因为 `h` 是最小堆，`h[0]` 是最小值，那么除 `h[0]` 之外全堆里最小的元素**一定落在 `h[0]` 的直接子节点 `h[1]` 或 `h[2]` 上**（不会跑到孙子节点去）。于是只要 `h[0]` 里这一串点的时间戳都严格小于 `next = min(h[1].first, h[2].first)`，就能一口气整段 `append`，省掉无数次堆下沉。

### 雷 3：写入转换 vs 查询过滤的类型差异（最容易踩坑）

`api_types.go` 的 `valueWord`/`valueText` 管的是**通用 `Variant` 写入**，`query_filter.go` 管的是**查询过滤**，两套规则并不对称。比如 `WriteFloat` 绕过了 `valueWord`，可以把 `NaN`/`Inf` 写进浮点表，而 `Write("", ...)` 会拒收 `NaN`/`Inf`。把过滤条件里的真实行为摊平如下：

| 表类型 | `Field != ""` | `=` / `!=` 遇非匹配类型右值 | `>` / `>=` / `<` / `<=` | 遇 `NaN`（左值或右值） | 整数精度细节 |
| --- | --- | --- | --- | --- | --- |
| `Float64` | 静默编译为恒 `false`（跳过右值检查） | `=` 恒 `false`，`!=` 恒 `true` | 仅接受 `Float64`/`Int64`/`UInt64`，否则报 `ErrInvalidCondition` | Go 原生 IEEE 754：`!=` 为 `true`，其余 5 个为 `false` | 右值 `Int64`/`UInt64` 转 `float64`，超过 `2^53` 会舍入 |
| `Int64` | 静默编译为恒 `false`（跳过右值检查） | `=` 恒 `false`，`!=` 恒 `true` | 接受 `Int64`/`UInt64`/`Float64`，否则报 `ErrInvalidCondition` | 仅右值可能是 `Float64` `NaN`：`!=` 为 `true`，其余 `false` | 右值 `UInt64` **无损**比（负数直接判小于）；右值 `Float64` 会转 `float64(x)` |
| `Bool` | 静默编译为恒 `false`（跳过右值检查） | `=` 恒 `false`，`!=` 恒 `true` | 报 `ErrInvalidCondition` | 同非 `TypeBool` 右值 | 不涉及 |
| `String` | 先拒大小比较，再编译为恒 `false` | `=` 恒 `false`，`!=` 恒 `true` | 报 `ErrInvalidCondition` | 同非 `TypeString` 右值 | 不涉及 |
| `Unknown` / `Structure` | 按 `.` 拆段逐层 `MapGet`，缺键或非 map 返回 `(false, nil)` | 数值 vs 非数值：`=` 为 `false`，`!=` 为 `true`；非数值之间走 `lhs.IsEqual(rhs)` | 左值非数值且右值是数值时**跳过该点**返回 `(false, nil)`；否则报 `ErrInvalidCondition` | 两边都是数值时走 `variant.CompareNumberBySymbol`（浮点走 IEEE 754） | 取决于 `variant@v1.2.3` 实现 |

### 雷 4：`QueryLatest` 为何不会被补写历史数据拉回去 + `committedCache` seq-lock

假设 `sensor-1` 已经在 `part1` 存了 `ts=1000`（`v=10`），随后补写了一条历史点 `ts=500`（`v=5`）：

```text
场景 A：ts=500 还在 active 内存表
  latestMemorySource() -> best=(500, 5), after=500
  snap.maxPartTs (1000) > after (500) -> 查磁盘 strictly > 500 (cutoff=501)
  part1 返回 (1000, 10) -> 胜出！

场景 B：ts=500 刚刷盘成新 part2 (同分区, seq=2 > part1.seq=1)
  snap.parts 同分区顺序：[part2(maxTs=500), part1(maxTs=1000)]
  latestCommitted() 从新 part2 开始查 cutoff = lower+1 = expireBefore：
    1) part2 命中 (500, 5) -> best=(500, 5), found=true, lower=500
    2) part1 的 maxTs(1000) > lower(500) -> 查 cutoff = lower+1 = 501
    3) part1 命中 (1000, 10) -> best=(1000, 10), lower=1000
  最终返回 (1000, 10)！

场景 C：反过来，ts=1000 在新 part2，ts=500 在旧 part1
  1) part2 命中 (1000, 10) -> lower=1000
  2) part1 的 maxTs(500) <= lower(1000) -> 直接跳过！
```

至于序列上的 `s.last`（`committedCache`），它是一个无锁 seq-lock，靠 `seq` 的奇偶性和 `commitGen` 工作：

```mermaid
stateDiagram-v2
    [*] --> Empty: "seq = 0 (初始空)"
    Empty --> Writing: "store(): CAS 0 -> 1 (奇数写中)"
    Writing --> Readable: "写完 TS/val/boundOnly/gen 后 Store(seq+2=2)"
    Readable --> Writing: "store(): CAS 偶数 seq -> seq|1"
    Readable --> Readable: "load(gen): 读前后 seq 未变且为偶数; gen 相等才命中"
    Writing --> Writing: "并发 load()/store() 见奇数 -> Gosched 或自旋重试"
```

---

## 三、逐文件精读（按推荐阅读顺序）

### 1. [tsdb/engine/api_types.go](../../tsdb/engine/api_types.go)（441 行）

先看字典文件，把 5 套值类型和 `Variant` 写入边界摸清。谁调它：`api_database.go`、写入入口 `table_write_scalar.go` 以及测试代码。

- **表类型与映射**（[api_types.go:24-60](../../tsdb/engine/api_types.go#L24-L60)）：`TableKind` 是字符串枚举，经 `codecKind()` 映射到底层字节编码类型：`FloatKind` → `columncodec.Float64`、`IntKind` → `Int64`、`BoolKind` → `Bool`、`StringKind` → `String`、`UnknownKind` → `qvp.Dynamic`、`StructureKind` → `qvp.Structure`。
- **句柄与 5 套值结构**（[api_types.go:66-159](../../tsdb/engine/api_types.go#L66-L159)）：
  - `SeriesRef` 只含未导出字段 `tbl *tableIdentity` 和 `s *series`，调用方拿在手里是个不透明值，没法直接改内部状态。
  - `Float` 沿用历史无前缀命名 `Point` / `Sample` / `RefPoint`；`Int`、`Bool`、`String`、`Value` 都带前缀。
  - **字段命名不一致**：前 4 套的样本值字段都叫 `V`，只有 `ValueSample` 叫 `Value`（[api_types.go:150-153](../../tsdb/engine/api_types.go#L150-L153)）。
- **`*Table` 内部查询解码辅助**（[api_types.go:165-352](../../tsdb/engine/api_types.go#L165-L352)）：
  - `queryFloatSamples` / `queryLatestFloatSample` 直接转调 `tbl.Query` / `tbl.QueryLatest`；其余类型先调 `queryWords*` 或 `queryPayload*`，再转成对应强类型切片。
  - `queryValueSamples`、`queryValueSamplesWithOptions`、`queryLatestValueSample` 靠 `qvp.VariablePayload(tbl.kind)` 分叉变长路径（`String`/`Dynamic`/`Structure`）和定长路径（`Float64`/`Int64`/`Bool`）。
  - `payloadSample`（[api_types.go:344-350](../../tsdb/engine/api_types.go#L344-L350)）：`String` 直接 `variant.NewString(s.V)`；`Dynamic` / `Structure` 调 `unpackTableValue(schema, s.V)`。
- **写入转换边界 `valueText` 与 `valueWord`**（[api_types.go:358-441](../../tsdb/engine/api_types.go#L358-L441)）：
  - `valueText`（[api_types.go:358-380](../../tsdb/engine/api_types.go#L358-L380)）：接受 `String`/`Bool`/`Int64`/`UInt64`/`Float64`（`NaN`/`Inf` 报 `ErrValueType`），拒绝 `Map`/`List`/`Empty` 等复合类型。`len(text) > MaxTextBytes`（64 KiB）是在**转成文本之后**才检查的，比如超长数字字符串也受这个限制。
  - `valueWord`（[api_types.go:383-441](../../tsdb/engine/api_types.go#L383-L441)）：先拒 `TypeEmpty`。
    - `Int64`：`TypeString` 走 `parseIntegerText`（向零截断，超过 `2^53` 不经过 `float64` 所以不丢位）；`TypeUInt64` 超 `math.MaxInt64` 报 `ErrIntegerRange`；`TypeFloat64` 拒 `NaN`/`Inf`，且检查 `f < -0x1p63 || f >= 0x1p63`；其余走 `v.AsInt64()`。
    - `Bool`：先拦截 `TypeFloat64` 的 `NaN`/`Inf`，再调 `v.AsBool()`，返回 `1` 或 `0`。
    - `Float64`：调 `v.AsFloat64()` 并拒 `NaN`/`Inf`。

**读这里最容易问号脸的代码**：
1. 为什么 `Int64` 分支里判断 float64 上界是 `>= 0x1p63` 而不是 `> math.MaxInt64`？因为 `math.MaxInt64` 是 `2^63 - 1`，转成 `float64` 会向上舍入成精确的 `0x1p63`（`2^63`），直接用 `>` 会把 `float64(2^63)` 误放进来导致 `int64(f)` 溢出；下界 `-0x1p63` 正好是精确的 `math.MinInt64`，所以用 `<`。
2. 只有 `queryFloatSamplesWithOptions`（[api_types.go:169-172](../../tsdb/engine/api_types.go#L169-L172)）自己校验了 `tbl.kind != columncodec.Float64`，同文件的 `queryIntSamplesWithOptions`、`queryBoolSamplesWithOptions`、`queryStringSamplesWithOptions` 都不校验，因为它们假设上游 `Database.resolveTypedTable` 已经校验过了。

### 2. [tsdb/engine/api_query.go](../../tsdb/engine/api_query.go)（134 行）

纯类型和常量定义文件，查字典用：

- 3 个哨兵错误（[api_query.go:15-22](../../tsdb/engine/api_query.go#L15-L22)）：`ErrInvalidCondition`、`ErrInvalidWindowSize`、`ErrQueryLimitExceeded`。
- `ConditionOperator`（[api_query.go:25-34](../../tsdb/engine/api_query.go#L25-L34)）：`"="`、`"!="`、`">"`、`">="`、`"<"`、`"<="`。
- `LogicalOperator`（[api_query.go:37-43](../../tsdb/engine/api_query.go#L37-L43)）：`"and"`、`"or"`、`"not"`。
- `Filter` 接口用未导出方法 `isFilter()` 封口，只允许 `Condition` 和 `LogicalCondition` 两种实现（[api_query.go:46-66](../../tsdb/engine/api_query.go#L46-L66)）；配套构造函数 `Cond`/`And`/`Or`/`Not`（[api_query.go:69-86](../../tsdb/engine/api_query.go#L69-L86)）。
- `QueryOptions`（[api_query.go:89-95](../../tsdb/engine/api_query.go#L89-L95)）：`Filter`、`Limit`、`Offset`、`MaxPoints`、`Ctx`。`Limit` 和 `MaxPoints` 都是 `<= 0` 表示不限制。
- `AggregateFunc`（[api_query.go:98-108](../../tsdb/engine/api_query.go#L98-L108)）：`uint8` 从 0 到 6 依次是 `AggAvg`、`AggMin`、`AggMax`、`AggSum`、`AggCount`、`AggFirst`、`AggLast`。
- `WindowSample`（[api_query.go:111-115](../../tsdb/engine/api_query.go#L111-L115)）与 `AggregateResult`（[api_query.go:118-131](../../tsdb/engine/api_query.go#L118-L131)）。注意 `AggregateResult` 里的 `Sum`/`Avg` 是定死的 `float64`，而 `Min`/`Max`/`First`/`Last` 是 `variant.Variant`。
- 第 134 行 `var _ = time.Duration(0)` 只是个无副作用的包引用占位，别以为藏了什么初始化逻辑。

### 3. [tsdb/engine/api_database.go](../../tsdb/engine/api_database.go)（741 行）

整个存储库对外暴露的方法几乎全收口在这里，分成 6 段：DDL → 内部解析 → 通用写与句柄 → 原生强类型写 → 通用/强类型查 → 运维。外部只拿 `*DB` 或 `*Database`（[store.go:46-49](../../tsdb/engine/store.go#L46-L49)），所有 DDL 方法只返回 `error`，不把 `*Table` 交出去。

**关键内部解析函数对比（[api_database.go:158-222](../../tsdb/engine/api_database.go#L158-L222)）**：

| 函数 | 怎么处理 `name == ""` | 表不存在时怎么办 | 怎么校验表类型 | 怎么保活 |
| --- | --- | --- | --- | --- |
| `resolveExistingTable`（L158） | 映射到 `"default"` | 走 `d.lookup`，返回 `ErrCatalogNotFound` | 不校验 | 快路径查 `d.byName` + `t.pin()`，并二次检查 `d.closedFlag`；失败回退 `d.lookup(name, "", true)` |
| `resolveTableForWrite`（L178） | `""` 和 `"default"` 都触发自动建表 | 建 `UnknownKind`（精度 0）动态表；若并发撞上 `ErrCatalogExists` 则继续复用 | 不校验 | 转调 `resolveExistingTable` |
| `resolveTableForQuery`（L190） | `""` 和 `"default"` 找不到不报错 | 返回 `nil, nil`（调用方返回空切片/零值/`false, nil`） | 不校验 | 转调 `resolveExistingTable` |
| `resolveTypedTable`（L198） | 转调 `resolveExistingTable`，**也会映射成 `"default"`**，但不自动建表 | 直接返回 `ErrCatalogNotFound` | `t.kind != wantCodec` 时 `t.unpin()` 并返回 `ErrTableKind` | 转调 `resolveExistingTable` |
| `resolveRefTable`（L210） | 不涉及表名（看 `ref.tbl`） | 若表被空闲回收，回退 `resolveExistingTable(ref.tbl.name)` 自动重开 | 仅查 `ref.tbl == nil \|\| ref.s == nil \|\| ref.tbl.owner != d`（类型校验留在下层） | 先试 `ref.tbl.direct.Load()` + `t.pin()` |

- **DDL 与在线加字段**（[api_database.go:32-153](../../tsdb/engine/api_database.go#L32-L153)）：
  - `CreateTable` 建浮点表时沿用 `d.opts.FloatPrecision`；要显式指定精度必须调 `CreateFloatTable`。
  - `TableNames` 与 `DescribeTable` 直接在 `d.mu` 下读 `d.registry.entries`，**不打开表，也不等待任何写入或刷盘**。`DescribeTable` 用 `publicFields` 复制字段定义，防止外部改内部切片。
  - `AddFields`（[api_database.go:116-153](../../tsdb/engine/api_database.go#L116-L153)）执行顺序非常硬：`d.lookup(name, StructureKind, true)` → `t.schemaGate.Lock()`（挡住新的结构写批，不影响其他表和刷盘）→ 检查 `old.Revision == math.MaxUint32` → `extendFields` 校验并生成新 `tableSchema` → `t.waitIngest()` 等旧版本批次全部写完 WAL 并发布 → `d.mu.Lock()` → 查 `d.closed` → `d.registry.extend` 落盘 `TABLES` → 先更新 `t.parts.schemaRevision.Store(rev)` 再更新 `t.schema.Store(next)`。
- **读写入口**（[api_database.go:228-646](../../tsdb/engine/api_database.go#L228-L646)）：
  - 通用 `Write`/`WriteBatch`/`PrepareTag`/`PrepareTags` 走 `resolveTableForWrite`；通用 `Query`/`QueryWithOptions`/`QueryWindow`/`Aggregate`/`QueryLatest` 走 `resolveTableForQuery`（注意 `QueryWindow` 在 L503 **先**校验 `window <= 0`，即使 `"default"` 表不存在也会返回 `ErrInvalidWindowSize`）。
  - 4 套原生强类型入口（Float/Int/Bool/String）全部走 `resolveTypedTable`，且 `Write*Batch`/`Write*BatchRefs` 碰到空切片直接 `return nil`，不碰锁也不开表。
  - `Write*BatchRefs` 在库层只调 `resolveRefTable(pts[0].Ref)` 拿到并保活第一条点所属的表，批次内其余点是否跨表留给下层 `t.write*BatchRefs` 校验。
- **运维入口**（[api_database.go:651-741](../../tsdb/engine/api_database.go#L651-L741)）：
  - `Expire` 和 `Flush` 用 `defer t.unpin()`（会刷新空闲回收时间戳 `t.use.last`）；`Stats`、`WriteBufferStats`、`PartCount` 和 `Sync` 用 `t.unpinQuiet()`（不刷新 `last`，避免监控和定时 `Sync` 把冷表永远钉在内存里）。
  - `Sync()`（[api_database.go:671-711](../../tsdb/engine/api_database.go#L671-L711)）：在 `d.mu` 下遍历 `d.open`，`t.pin()` 成功的加入 `tables`，失败的说明正在退休，记下 `t.use.done`；解锁后先等所有 `retiring` 的 `<-ch`，再看 `d.journal.failure.Load()`，接着逐表持 `t.filesMu.RLock()` 检查 `t.err()` 并调 `t.waitIngest()`，最后只做一次库级 `d.journal.sync()`。

**读这里最容易问号脸的代码**：
1. 别被文件头注释（L20-22）误导以为“空表名自动映射 `default` 只在通用入口生效”：实际上 `resolveExistingTable`（L162-164）无条件把 `""` 改写成 `"default"`，所以 `WriteFloat("", ...)`、`QueryFloat("", ...)`、`Flush("")`、`Expire("")`、`Stats("")`、`VisitRange(ctx, "", ...)` **全都会查 `"default"`**！真正只在通用入口生效的是两件事：`resolveTableForWrite` 会自动创建 `"default"` 动态表，`resolveTableForQuery` 会把找不到 `"default"` 吞成 `nil, nil`；反过来 `DescribeTable("")`、`CreateFloatTable("")`、`AddFields("")` 不走 `resolveExistingTable`，直接拿 `""` 查注册表。
2. `PrepareTag` 注释（L245）写着“关库或重开后立即失效”，但看 `resolveRefTable`（L210-222）：只要 `Database` 没关，单表空闲回收清掉 `direct` 后，它还是会通过 `ref.tbl.name` 自动重开并继续工作；真正立即失效的是关闭/重开整个 `Database`（因为 `ref.tbl.owner != d`）。
3. `resolveExistingTable` 快路径里 `t.pin()` 之后为什么要**再读一次** `d.closedFlag.Load()`（L168）？防止并发 `Close()` 刚好在 L159 检查之后置了关闭标志。

### 4. [tsdb/engine/visit.go](../../tsdb/engine/visit.go)（32 行）

很短的小文件，逐行看清：

- `VisitRange`（[visit.go:12-32](../../tsdb/engine/visit.go#L12-L32)）：调 `d.resolveExistingTable(table)` 并 `defer t.unpin()`——这意味着 `table == ""` 会查 `"default"`，但表不存在会直接返回 `ErrCatalogNotFound`（不返回 `nil`）。
- 按 `t.kind` 分发：`Int64`、`Float64`、`Bool` 走 `t.scanWords`，把原始 64 位 `bits` 传给 `visit(ts, v, "")`（不做 `float64` 转换，保留 NaN 载荷位）；`String` 走 `t.scanPayload`，传 `visit(ts, 0, v)`；`Dynamic`（`UnknownKind`）和 `Structure` 直接返回 `ErrValueType`。
- 回调返回非 `nil` 的 `err` 时，给 `scanStream` 返回 `(false, err)`，立刻终止扫描并把 `err` 原样透传。

### 5. [tsdb/engine/table_snapshot.go](../../tsdb/engine/table_snapshot.go)（136 行）

整套无锁读的核心就在这 136 行。

**关键结构体字段表**：

| 结构体.字段 | 存什么 | 谁修改 | 哪把锁保护 / 原子性 |
| --- | --- | --- | --- |
| `tableView.mu` | 互斥锁 | — | 保护 `current` 替换与 `acquire` 的 `refs.Add(1)` 原子衔接 |
| `tableView.current` | 当前对外可见 `*snapshot` | `installSnapshot` | `atomic.Pointer[snapshot]`（`writeCutoff` 等无锁直接读） |
| `snapshot.active` | 当前活动内存表 `*tableBuffer` | `swap` 回调 / `installSnapshot` | 发布后不可变；表内行靠 `memtable.Table.mu` 保护已发布前缀 |
| `snapshot.sealed` | 等待/正在刷盘的内存表切片（新 → 旧） | `swap` 回调（新建切片） | 发布后绝不原地改 |
| `snapshot.parts` | 已提交 `part` 切片（`pid` 升序，同分区 `seq` 降序、再 `id` 降序） | `swap` 回调（新建切片） | 发布后绝不原地改 |
| `snapshot.maxPartTs` | `parts` 中最大 `p.maxTs`（无 `part` 时为 0） | `installSnapshot` 重算 | 发布后不可变 |
| `snapshot.expireBefore` | 包含下界，`ts < expireBefore` 不可见 | `Expire` 经 `swap` 更新 | 发布后不可变 |
| `snapshot.commitGen` | 已提交数据代次（仅刷盘提交和过期递增） | `table_commit.go:138`、`table_expire.go:41` | 发布后不可变 |
| `snapshot.refs` | 快照引用计数（表自身占 1，每个活跃查询 +1） | `installSnapshot` / `acquire` / `release` | `atomic.Int32` |

**四个核心函数逐行拆解**：

- `installSnapshot(next)`（[table_snapshot.go:42-58](../../tsdb/engine/table_snapshot.go#L42-L58)）：只在打开恢复阶段或持有 `view.mu` 时调用。置 `refs = 1`，调 `tbl.trackView(next, 1)`（内部锁 `statsMu`，所以锁序是 `view.mu → statsMu`）；若启用表级写预算（`tbl.write.budget != nil`），对 `active` 和每个 `sealed` 调 `Retain()`；对每个 `p` 调 `p.refs.Add(1)`，同时重算 `next.maxPartTs = max(next.maxPartTs, p.maxTs)`；最后 `tbl.view.current.Store(next)`。
- `acquire()`（[table_snapshot.go:60-66](../../tsdb/engine/table_snapshot.go#L60-L66)）：`view.mu.Lock()` → `s := current.Load()` → `s.refs.Add(1)` → `view.mu.Unlock()` → 返回 `s`。
- `swap(update)`（[table_snapshot.go:69-80](../../tsdb/engine/table_snapshot.go#L69-L80)）：锁 `view.mu`，浅拷贝 `active`/`sealed`/`parts`/`expireBefore`/`commitGen` 到 `next`（**故意不拷 `maxPartTs`**，交给 `installSnapshot` 重算，这样 `Expire` 删掉最新分区或 `closeFiles` 清空 `parts` 后 `maxPartTs` 自动回退），调用 `update(next)`，调 `installSnapshot(next)`，**解锁 `view.mu` 后**再调 `tbl.release(old)`。
- `release(s)`（[table_snapshot.go:83-97](../../tsdb/engine/table_snapshot.go#L83-L97)）：`s.refs.Add(-1) != 0` 直接返回；归零后依次调 `tbl.trackView(s, -1)`、对每个 `part` 调 `p.release()`（若已标记 `unlinked`，由最后一个退出的快照触发 `archives.Retire`）、若 `budget != nil` 调 `releaseWriteMemtable` 归还额度并唤醒写入等待者。
- 切片辅助（[table_snapshot.go:103-135](../../tsdb/engine/table_snapshot.go#L103-L135)）：`removeMemtable` 和 `insertParts` 都新建切片，从不修改入参底层数组。`sortParts` 排序键是：`pid` 升序 → `seq` 降序 → `id` 降序。

**读这里最容易问号脸的代码**：
1. 结构体注释（L30）只写了“同分区内 `part.id` 降序”，但真实代码 `sortParts`（[table_snapshot.go:126-135](../../tsdb/engine/table_snapshot.go#L126-L135)）是先比 `seq` 降序、再比 `id` 降序！看合并后新 `part` 与旧 `part` 的优先级时，以 `seq` 为准。
2. 谁在调用 `swap()` 时会推进 `commitGen`？全仓库搜下来只有两处：刷盘提交（[table_commit.go:138](../../tsdb/engine/table_commit.go#L138)）和过期（[table_expire.go:41](../../tsdb/engine/table_expire.go#L41)）。合并（[table_merge.go:282-296](../../tsdb/engine/table_merge.go#L282-L296)）、归档回收（[table_archive.go:79-89](../../tsdb/engine/table_archive.go#L79-L89)）和封表（[table_flush.go:163-166](../../tsdb/engine/table_flush.go#L163-L166)）都**不递增** `commitGen`，因为它们没改变已提交层的逻辑数据集合。

### 6. [tsdb/engine/table_query.go](../../tsdb/engine/table_query.go)（253 行）

无条件范围查询主干，用泛型 `rangeProjection[S timestamped]` 统一 Float、Word（Int/Bool 共享）、Payload（String/Dynamic/Structure 共享）三条路径。

- **三种投影配置**（[table_query.go:45-86](../../tsdb/engine/table_query.go#L45-L86)）：`floatProjection` 多挂了一个 `more: readMoreFloats` 钩子；`wordProjection` 和 `payloadProjection` 不挂 `more`；只有 `payloadProjection` 挂了 `text: (*tableBuffer).Texts`。
- **查询前置步骤 `query()`**（[table_query.go:105-122](../../tsdb/engine/table_query.go#L105-L122)）：
  1. `tbl.filesMu.RLock()` + `defer tbl.filesMu.RUnlock()`：挡住 `closeFiles()` 关文件句柄。
  2. `tbl.errClosed()`：表已开始关闭就返回 `ErrClosed`。
  3. `tbl.waitPublication()`（[table_publication.go:47-65](../../tsdb/engine/table_publication.go#L47-L65)）：调 `publishedThrough()`，一次性捕获当前 `accepted` 计数 `target`，在 `publication.mu` 下等待 `p.done >= target || p.failed`，返回错误。注意它**不追赶**查询开始后新进来的写入批次，且即使查别的测线也会观察到之前的 WAL 错误。
  4. `tbl.series.resolve(tag)`：找不到返回 `ErrTagNotFound`。
  5. `snap := tbl.acquire()` + `defer tbl.release(snap)`，之后全程不再碰 `write.mu` 或 `flush.mu`。
- **`readSnapshot()`**（[table_query.go:129-184](../../tsdb/engine/table_query.go#L129-L184)）：
  - 先裁剪 `start = max(start, snap.expireBefore)`，若 `start > end` 直接返回 `nil, nil`。
  - 从 `sync.Pool` 借 `readBuf`（挂载 `tbl.parts.cache`），`defer b.recycle()`。
  - 栈上准备 `var local [8][]S`，不超过 8 个来源零堆分配。
  - 顺序收集：`snap.active`（`Lookup(sid, true)` 加读锁取已发布前缀）→ `snap.sealed`（`Lookup(sid, false)` 只读免锁）→ 二分 `snap.parts` 定位 `pid >= lo`，遇 `pid > hi` 停止，跳过 `maxTs < start || minTs > end` 的 `part`。
  - `len(srcs)` 为 0 返回 `nil, nil`；为 1 直接返回 `srcs[0]`（零拷贝）；`>= 2` 调 `mergeSamples(srcs)`。
- **`readMoreFloats()`**（[table_query.go:61-75](../../tsdb/engine/table_query.go#L61-L75)）：只有前面已有至少一个非空来源（`len(srcs) > 0`），肯定要走 `mergeSamples` 拷贝出结果切片时，才敢借用 `b.samples` 这份可复用切片。上限 `maxSamples = qvp.FrameLimit / 16`（`262144 / 16 = 16384` 个 `Sample`）；若上次查询留下了 `b.sampleHint`，首次借用按 `sampleHint` 预分配；如果本次累加后 `b.sampleCount` 超过 `len(b.samples)`，`b.samples[startRow:startRow]` 是末尾零容量切片，`p.read` 自动另行分配，绝不覆写前面来源引用的元素。
- **`appendRows()` 与 `runWindow()`**（[table_query.go:194-253](../../tsdb/engine/table_query.go#L194-L253)）：
  - `len(rows) == 0` 直接返回。
  - `unordered && len(runs) == 0`（乱序切换过多不再跟踪 run 边界）：只能逐行扫 `[start, end]`。
  - 否则按 `runs` 切出每段单调递增区间，各调一次 `runWindow`（仅当端点越出 `[start, end]` 才二分，整段命中直接零二分），保留原始到达顺序追加到 `dst[n0:]`。
  - 若 `unordered`：对 `dst[n0:]` 做**稳定排序**（绝不原地动 `rows`！并发读者可能正读同一段切片）。
  - 若 `unordered || dup`：原地线性去重 `dst[n0:]`，遇到等时间戳直接覆盖 `dst[n-1] = dst[i]`，因为稳定排序保留了到达顺序，后面的必是最新值。

**读这里最容易问号脸的代码**：
1. 为什么 `readSnapshot` 里 `lo, hi := partitionOf(start, ...), partitionOf(end, ...)` 直接用 `snap.expireBefore` 裁剪后的 `start`，不怕负时间戳吗？写入路径拒绝了负时间戳（`ErrNegativeTime`），且 `expireBefore >= 0`，不过 `partitionOf` 本身也做了向下取整处理（[table_flush_rows.go:219-226](../../tsdb/engine/table_flush_rows.go#L219-L226)）。
2. `readSnapshot` 里对变长表 `addMemtable` 是先 `m.Lookup(sid, active)` 再 `m.Texts()`（[table_query.go:139-143](../../tsdb/engine/table_query.go#L139-L143)）。这安全吗？安全，因为 `memtable.Publish` 在锁内先切 `texts` 再发 `pubTouched`，后续写入只会追加新下标，不会改动已发布行引用的文本下标（[tsdb/memtable/table.go:235-251](../../tsdb/memtable/table.go#L235-L251)）。

### 7. [tsdb/engine/query_merge.go](../../tsdb/engine/query_merge.go)（94 行）

精悍的多来源批吐归并器：

- `sampleSource[S]`（[query_merge.go:17-21](../../tsdb/engine/query_merge.go#L17-L21)）：`rows`、`first`（缓存 `rows[0].timestamp()` 避免反复调方法）、`priority`（`sources` 下标，越小越新）。
- `compareSource`（[query_merge.go:23-28](../../tsdb/engine/query_merge.go#L23-L28)）：先比 `first` 升序，相等再比 `priority` 升序。
- `mergeSamples`（[query_merge.go:47-94](../../tsdb/engine/query_merge.go#L47-L94)）：
  - 过滤空切片并累计 `total` 一次性预分配 `out := make([]S, 0, total)`。
  - 直接 `slices.SortFunc(h, compareSource[S])`——完全升序数组本身就满足最小堆性质，省掉一次 `heapify`。
  - 主循环每次取 `s := h[0]`：
    - `len(h) > 1` 时取 `next = min(h[1].first, h[2].first)`（若有 `h[2]`）。
    - 若 `rows[n-1].timestamp() >= next`，说明本段会撞上下一个竞争来源：先设 `n = 1`，只有在 `len(rows) > 1 && rows[1].timestamp() < next` 时才调 `slices.BinarySearchFunc` 找第一个 `>= next` 的截点（避免只有 1 个点也要走二分）。
    - 头部去重：若 `out` 尾点时间戳等于 `rows[0].timestamp()`，设 `first = 1` 跳过 `rows[0]`（因为单来源内部已升序去重，所以只可能撞首点）。
    - `out = append(out, rows[first:n]...)`。
    - 本来源耗尽就用 `h[last]` 顶上并缩切片（为空即 `break`）；否则推进 `s.rows = rows[n:]`、`s.first = rows[n].timestamp()`；最后统一调一次 `replaceEarliest(h, s)` 下沉（比 `pop + push` 少一次上浮）。

### 8. [tsdb/engine/query_scan.go](../../tsdb/engine/query_scan.go)（319 行）

支持 `ctx` 取消、逐行组解码和回调中止的流式归并扫描器。

- `partitionBounds(pid, interval)`（[query_scan.go:19-30](../../tsdb/engine/query_scan.go#L19-L30)）：用 `maxPid := uint64(math.MaxInt64 / iv)` 防溢出。若 `pid > maxPid` 返回 `(MaxInt64, MaxInt64)`；若 `pid == maxPid` 或 `MaxInt64 - pStart < iv - 1`，把 `pEnd` 封顶在 `math.MaxInt64`。
- `streamCursor[S]`（[query_scan.go:32-60](../../tsdb/engine/query_scan.go#L32-L60)）：`rows`、`pos`、`priority`、`loadNext func() ([]S, error)`。内存游标的 `loadNext` 为 `nil`；`advance()` 走完当前块后重置 `rows[:0]` 并调 `loadNext()`。
- `newDiskStreamCursor`（[query_scan.go:88-126](../../tsdb/engine/query_scan.go#L88-L126)）：先用 `p.hits(sid, pStart, pEnd, nil)` 拿到相交行组列表；`load()` 每次只取一个行组 `g := hits[idx]` 调 `reader.visitRange(g, sid, pStart, pEnd, false, ...)` 填入复用的 `groupBuf`，跳过空行组；建游标时预先调一次 `load()`，空游标直接返回 `nil, nil` 不塞进堆。
- `scanStream`（[query_scan.go:128-307](../../tsdb/engine/query_scan.go#L128-L307)）：
  - 先查 `ctx.Err()`，再走老规矩：`filesMu.RLock` → `errClosed` → `waitPublication` → `series.resolve` → `acquire` → `defer release`。
  - 裁剪 `start = max(start, snap.expireBefore)`，若 `start > end` 返回 `nil`。
  - 提前捕获 `schema := tbl.schema.Load()`（加字段只追加可选字段，整个扫描期间固定一份不可变 schema）。
  - 收集所有 `memSources`（[query_scan.go:165-186](../../tsdb/engine/query_scan.go#L165-L186)）：注意 `nextPrio` 对**每个**内存表都 `++`（就算没查到该 `sid`）。
  - **收集非空分区号 `pids`**（[query_scan.go:188-218](../../tsdb/engine/query_scan.go#L188-L218)）：同时从相交的 `snap.parts` 和 `memSources` 里采集实际出现过的 `pid`，排序并 `slices.Compact` 去重。这样调用方传 `end = math.MaxInt64` 也不会死循环遍历空分区。
  - 按 `pid` 升序逐分区归并（[query_scan.go:226-305](../../tsdb/engine/query_scan.go#L226-L305)）：
    - `pStart, pEnd` 与 `[start, end]` 求交集。
    - 对每个 `memSource` 二分切出 `[pStart, pEnd]` 建内存游标。
    - 单调推进 `partIdx` 扫完 `pid` 下的所有 `part`，`diskPrio` 从 `nextPrio` 开始递增（保证所有内存来源优先级严格高于所有磁盘 `part`，同分区内 `seq` 大/`id` 大的新 `part` 优先级更高）。
    - 建最小堆（自底向上 `siftDownStream`）。
    - 堆循环里每弹出 1024 次检查一次 `ctx.Err()`（`seen&1023 == 0`）；只有 `!hasLast || ts != lastTs` 时才调 `visit(sample, schema)`（第一次见到的时间戳必是 `priority` 最小即最新来源）；`visit` 报错立即返回错误，返回 `false` 立即返回 `nil`。
    - 推进 `top.advance()` 并下沉或剔除堆顶。
- 底部两个薄包装：`scanWords` 和 `scanPayload`（[query_scan.go:309-319](../../tsdb/engine/query_scan.go#L309-L319)）。

**读这里最容易问号脸的代码**：
1. 别以为 `scanStream` 对内存表也是逐行组流式读——实际上 [query_scan.go:165-186](../../tsdb/engine/query_scan.go#L165-L186) 在进分区循环之前就用 `proj.appendRows` 把 `active` 和 `sealed` 在 `[start, end]` 里的所有行先拷进了 `memSources`！真正“一次只解一个行组”的只有磁盘 `part`。
2. `ctx` 取消检查的 `seen&1023 == 0`（[query_scan.go:271-275](../../tsdb/engine/query_scan.go#L271-L275)）是按**堆弹出次数**计的，重复时间戳丢弃前的弹堆也算在 `seen` 里；如果是查一个大范围但几乎没命中行的稀疏分区，每解完一个空行组 `load()` 会内部循环跳过而不会回到外层 `seen`。

### 9. [tsdb/engine/query_filter.go](../../tsdb/engine/query_filter.go)（487 行）

查询扫描开始前把 `Filter` 树预编译成闭包，核心思路是**标量表绝不装箱成 `Variant`**。

- **定长标量快路径 `compileWordFilter` / `compileWordPredicate`**（[query_filter.go:131-200](../../tsdb/engine/query_filter.go#L131-L200)）：
  - `f == nil` 直接返回 `nil, nil`（调用方省掉函数调用）。
  - 校验 `validCompareOp`；若 `c.Field != ""` 直接返回恒 `false` 闭包。
  - `Float64`：调 `numericTargetFloat`（接受 `Float64`/`Int64`/`UInt64`）并转成 `compareFloat64` 闭包；非数值右值仅放行 `=`（恒 `false`）和 `!=`（恒 `true`），大小比较报 `ErrInvalidCondition`。
  - `Int64`：调 `compareInt64WithVariant`（[query_filter.go:67-129](../../tsdb/engine/query_filter.go#L67-L129)）生成原生 `func(int64) bool`：`TypeInt64` 原生比、`TypeUInt64` 负数直接判 `<`/`<=`/`!=` 且非负转 `uint64` 精确比、`TypeFloat64` 转 `float64(x)` 后调 `compareFloat64`、其他类型仅放行 `=`/`!=`。
  - `Bool`：只允许 `=`/`!=`，非 `TypeBool` 右值恒 `false`/`true`，否则比 `(w != 0)`。
- **逻辑组合 `compileLogicalWord`**（[query_filter.go:202-253](../../tsdb/engine/query_filter.go#L202-L253)）：空 `Conds` 报 `ErrInvalidCondition`；`LogicalNot` 要求 `len(Conds) == 1`；`LogicalAnd` 和 `LogicalOr` 短路求值。
- **变长表分发 `compilePayloadFilter`**（[query_filter.go:255-279](../../tsdb/engine/query_filter.go#L255-L279)）：
  - `String` 走 `compileStringPredicate`（[query_filter.go:281-356](../../tsdb/engine/query_filter.go#L281-L356)）：免解包直接比原生 `string`，只允许 `=`/`!=`；非 `TypeString` 右值恒 `false`/`true`。
  - `Dynamic` / `Structure` 走 `compileVariantPredicate`（[query_filter.go:358-449](../../tsdb/engine/query_filter.go#L358-L449)）：每行调一次 `unpackTableValue(schema, raw)` 再喂给闭包。
    - `c.Field != ""` 时在**编译期**做好 `strings.Split(c.Field, ".")`，运行时逐层查 `cur.Type() == variant.TypeMap` 和 `cur.MapGet(part)`，任一层缺失或非对象直接返回 `(false, nil)`（注意外层套了 `Not(...)` 时会反转为 `true`！）。
- **`compareVariantValue`**（[query_filter.go:451-478](../../tsdb/engine/query_filter.go#L451-L478)）：
  - 左值是 `String`/`Bool`/`List`/`Map`/`Empty`：`=`/`!=` 走 `lhs.IsEqual(rhs)`；大小比较如果右值是数值（`isNumericVariant`），返回 `(false, nil)` 跳过该行，否则报 `ErrInvalidCondition`。
  - 左值是数值但右值非数值：`=` 返回 `false`，`!=` 返回 `true`，大小比较报 `ErrInvalidCondition`。
  - 两边都是数值：调 `lhs.CompareNumberBySymbol(rhs, string(op))`。

**读这里最容易问号脸的代码**：
1. `compareInt64WithVariant(a int64, op ConditionOperator, v variant.Variant)`（[query_filter.go:67](../../tsdb/engine/query_filter.go#L67)）第一个参数 `a int64` 压根没用上，调用方固定传 `0`（L168）。多半是早年直接求值重构为返回闭包时留下的签名尾巴。
2. 对 `Float64`/`Int64`/`Bool` 表，代码先查 `if c.Field != ""` 再查右值类型；而对 `String` 表（[query_filter.go:287-292](../../tsdb/engine/query_filter.go#L287-L292)），代码先查 `!isEqualityOp(c.Operator)` 再查 `c.Field != ""`。结果就是 `Cond("a", ">", "x")` 在浮点/整数/布尔表静默返回空结果，在字符串表却报 `ErrInvalidCondition`。
3. 动态/结构表的 `LogicalAnd`/`LogicalOr` 是运行时短路求值，而 `compareVariantValue` 的非法操作符检查是**逐行惰性触发**的：如果某行被前一个子条件短路掉了，后面的非法类型比较错误可能根本不会暴露，换批数据才突然报错。

### 10. [tsdb/engine/query_aggregate.go](../../tsdb/engine/query_aggregate.go)（504 行）

把 `scanStream` 包成三种上层查询能力：

- **带选项流式查询 `queryWordsWithOptions` / `queryPayloadWithOptions`**（[query_aggregate.go:56-114](../../tsdb/engine/query_aggregate.go#L56-L114)）：
  - 执行顺序严格固定：**预编译过滤 → 扫描 → `pred` 过滤 → 跳过前 `opts.Offset` 个匹配点 → 查 `opts.MaxPoints > 0 && len(out) >= opts.MaxPoints`（超了报 `ErrQueryLimitExceeded`）→ `append` → 查 `opts.Limit > 0 && len(out) >= opts.Limit`（提前返回 `false, nil`）**。
  - 注意边界：如果 `Limit == MaxPoints == 10`，第 10 个点追加后就因 `Limit` 停止了，不会触碰第 11 个点，所以**不会**触发 `ErrQueryLimitExceeded`。
- **全区间单次扫描聚合 `aggregateTable`**（[query_aggregate.go:120-251](../../tsdb/engine/query_aggregate.go#L120-L251)）：
  - 只消费 `opts.Filter`、`opts.MaxPoints`（对比 `res.Count`）和 `opts.Ctx`，**完全忽略 `opts.Offset` 和 `opts.Limit`**。
  - 不拒 `Bool`、`String`、`Structure` 表！这些表也能统计 `Count`、`First`/`FirstTms`、`Last`/`LastTms`，只是 `HasValue` 保持 `false`、`Min`/`Max`/`Sum`/`Avg` 不更新。
  - `Float64` 遇 `NaN` 跳过数值聚合，但 `Count` 依然计入，`First`/`Last` 仍可能拿到 `NaN`。
  - `Int64` 专门用 `minI`/`maxI` 存 `int64`，所以 `res.Min`/`res.Max` 保住完整 64 位整数精度；但 `res.Sum` 和 `res.Avg` 累加进 `float64`，总和超过 `2^53` 会丢低位。
  - 其余类型（如 `Unknown` 动态表）调 `variantNumberFloat(v)`，遇有效数值就更新，且 `res.Min`/`res.Max` 保留原始 `Variant` 值。
  - 没有任何匹配点（`res.Count == 0`）或出错时返回 `(AggregateResult{}, false, err)`；有匹配点但全是 `NaN` 或非数值时返回 `(res, true, nil)` 且 `HasValue == false`、`Avg == 0`。
- **自然时间桶窗口聚合 `bucketAgg` 与 `queryWindowTable`**（[query_aggregate.go:257-504](../../tsdb/engine/query_aggregate.go#L257-L504)）：
  - 入口先查三道关：`window <= 0` → `ErrInvalidWindowSize`；`fn > AggLast` → `ErrInvalidCondition`；算术聚合（`Avg`/`Min`/`Max`/`Sum`）遇 `Bool`/`String`/`Structure` → `ErrValueType`（注意允许 `Unknown` 动态表）。
  - 桶对齐公式：`bucket := (ts / window) * window`（按 Unix 纪元对齐，没有数据落入的空桶直接跳过）。
  - `Offset` 跳过已闭合的**桶**，`MaxPoints` 限制返回的**桶数**，`Limit` 达到指定**桶数**即停。
  - `bucketAgg.emit()`（[query_aggregate.go:380-401](../../tsdb/engine/query_aggregate.go#L380-L401)）的返回值类型规则：

| `AggregateFunc` | 有有效数值时返回类型 | 整桶全是 `NaN` 或非数值（如全字符串动态桶）时返回 |
| --- | --- | --- |
| `AggCount` | `variant.NewInt64(b.count)`（永远是 `int64`，含 `NaN` 点） | `variant.NewInt64(b.count)` |
| `AggSum` | `variant.NewFloat64(b.sum)`（哪怕是 `Int64` 表也返回 `float64`） | 回退 `b.value`（桶内第一个点的原始 `Variant`） |
| `AggAvg` | `variant.NewFloat64(b.sum / float64(b.numCount))` | 回退 `b.value`（桶内第一个点的原始 `Variant`） |
| `AggMin` / `AggMax` | 原始类型（`Int64` 保 `int64`，`Float64` 保 `float64`） | 回退 `b.value`（桶内第一个点的原始 `Variant`） |
| `AggFirst` / `AggLast` | 原始类型（第一个点 / 最后一个点） | 原始类型 |

**读这里最容易问号脸的代码**：
1. 整桶都是 `NaN`（浮点表）或者全是字符串（动态表）时，`AggSum` 和 `AggAvg` **不会**返回 `0` 或 `Empty`，而是原样返回 `b.value`——也就是桶里第一个点的值（`NaN` 或那条字符串）！看 [query_aggregate.go:385-396](../../tsdb/engine/query_aggregate.go#L385-L396) 的 `else { val = b.value }`。
2. `queryWindowTable` 末尾 [query_aggregate.go:498-502](../../tsdb/engine/query_aggregate.go#L498-L502) 有一段 `if agg.open && (opts.Limit <= 0 || len(out) < opts.Limit)` 专门冲刷最后一个还没切换桶的 `bucketAgg`；前面没冲刷是因为 `feed` 只在 `bucket != agg.bucket` 时才调 `flushBucket()`。

### 11. [tsdb/engine/table_latest.go](../../tsdb/engine/table_latest.go)（191 行）

末值查询的短路链条都在这里：

- **通用主干 `latestFor[S]`**（[table_latest.go:30-62](../../tsdb/engine/table_latest.go#L30-L62)）：
  - 前置 5 步和范围查询一模一样：`filesMu.RLock` → `errClosed` → `waitPublication` → `series.resolve` → `acquire` + `defer release`。
  - 先调 `latestMemorySource(snap, s.ID)` 拿到内存候选 `(best, source)`。
  - 计算磁盘严格下界 `after := snap.expireBefore - 1`；若内存有候选，则 `after = max(after, best.Tms)`。因为同时间戳内存赢磁盘，所以磁盘只有存在**严格大于 `after`** 的点才可能推翻内存结果。
  - 若 `len(snap.parts) > 0 && snap.maxPartTs > after`，才调 `archive(snap, s, after)`（定长表传 `committedAfter`，变长表传 `committedTextAfter`）；否则直接短路跳过全部磁盘和缓存逻辑。
  - 磁盘没查到更晚的且 `source == nil || best.Tms < snap.expireBefore`，返回 `(zero, false, nil)`；否则返回内存候选。
- **内存候选 `latestMemorySource` & `lastRow`**（[table_latest.go:148-191](../../tsdb/engine/table_latest.go#L148-L191)）：
  - 先查 `snap.active`（`Lookup(sid, true)`），再按“新 → 旧”扫 `snap.sealed`（`Lookup(sid, false)`），只有 `r.Tms > best.Tms`（严格大于！）才替换候选，保证 `active` 赢 `sealed`、新 `sealed` 赢旧 `sealed`。
  - `lastRow` 只看每个单调 run 的尾行下标 `int(r) - 1` 以及整个切片最后一行 `len(rows) - 1`，用 `rows[i].TS >= rows[best].TS` 比较（同时间戳后到者赢）。只有 `unordered && len(runs) == 0` 才退化全扫。
- **磁盘缓存入口**：
  - `committedAfter`（[table_latest.go:68-89](../../tsdb/engine/table_latest.go#L68-L89)）：先 `s.last.load(snap.commitGen)`。命中且 `entry.row.Tms <= after` 直接返回 `false`（内存候选已不低于磁盘末值，零 I/O）；命中且 `!entry.boundOnly` 直接返回 `entry.row, true, nil`（零 I/O）。未命中时调 `latestCommitted`；**查到了**写 `{row: row, boundOnly: false}`，**没查到**写 `{row: {Tms: after}, boundOnly: true}`（记住负结果上界）。
  - `committedTextAfter`（[table_latest.go:92-105](../../tsdb/engine/table_latest.go#L92-L105)）：变长表**永远只存 `boundOnly: true`**，不把大字符串正文钉在序列缓存里。命中且 `e.row.Tms <= after` 可短路跳过磁盘；若磁盘末值严格大于 `after`，还是得读盘取正文，顺手把新的 `r.Tms` 记为时间上界。
- **分区倒查 `latestCommitted`**（[table_latest.go:110-137](../../tsdb/engine/table_latest.go#L110-L137)）：
  - 从 `end := len(s.parts)` 往回按分区切段（因为 `s.parts` 按 `pid` 升序）。
  - 同分区内正向遍历 `s.parts[begin:end]`（`sortParts` 排成了 `seq` 降序、`id` 降序，所以最新 `part` 在最前）。
  - 跳过 `p.maxTs <= lower`；其余调 `read(p, sid, lower+1, b)`；一旦命中就把 `best, found, lower = r, true, r.timestamp()`，继续看同分区剩余 `part` 是否还有严格更大的时间戳（防补写小时间戳进了新 `part` 而最大时间戳留在旧 `part`）。
  - 该分区只要 `found == true` 就立刻 `return best, true, nil`，不再往更早分区找。

**读这里最容易问号脸的代码**：
1. `lower + 1`（[table_latest.go:123](../../tsdb/engine/table_latest.go#L123)）会不会在 `lower == math.MaxInt64` 时溢出？不会，前两行 `if p.maxTs <= lower { continue }` 已经保证 `lower < p.maxTs <= math.MaxInt64`，而且 `latestFor` 里也有 `snap.maxPartTs > after` 拦门。
2. `latestInMemtables`（[table_latest.go:143-146](../../tsdb/engine/table_latest.go#L143-L146)）是给包内测试或别的文件留的薄包装，主干 `latestFor` 直接调 `latestMemorySource`。

### 12. [tsdb/engine/latest_cache.go](../../tsdb/engine/latest_cache.go)（64 行）

只有两个方法的无锁 seq-lock：

- `committedEntry`（[latest_cache.go:11-14](../../tsdb/engine/latest_cache.go#L11-L14)）：`row wordSample` 和 `boundOnly bool`。
- `committedCache`（[latest_cache.go:19-25](../../tsdb/engine/latest_cache.go#L19-L25)）：5 个原子字段：`seq`（`Uint32`）、`boundOnly`（`Bool`）、`TS`（`Int64`）、`val`（`Uint64`）、`gen`（`Uint64`）。
- `store(gen, entry)`（[latest_cache.go:27-43](../../tsdb/engine/latest_cache.go#L27-L43)）：循环读 `seq`；如果是奇数就 `runtime.Gosched()` 让出时间片；CAS `seq -> seq|1` 抢写权；依次写入 `TS`、`val`、`boundOnly`、`gen`；最后 `c.seq.Store(seq + 2)`（注意 `seq` 是抢锁前的**偶数**旧值，所以状态按 `0 → 1 → 2 → 3 → 4` 走）。
- `load(gen)`（[latest_cache.go:45-64](../../tsdb/engine/latest_cache.go#L45-L64)）：循环读 `seq`；为 `0` 返回未命中；为奇数 `Gosched()` 重试；读齐 4 个数据字段后再读 `c.seq.Load()`，确认等于进门时的 `seq`（中间没有写者插进来）才返回 `(entry, gen == cached)`。

**读这里最容易问号脸的代码**：
1. `store()` **不检查 `gen >= c.gen.Load()`**。并发刷盘或过期时，持有旧快照（如 `commitGen=4`）的慢读者如果晚于新读者（`commitGen=5`）返回，会把 `s.last` 覆写回 `gen=4`。这不会造成脏数据（下一个 `gen=5` 查询看到 `gen != cached` 会当 miss 重查并写回 `gen=5`），只是多一次磁盘读。
2. 缓存从不主动清空，失效完全靠 `snapshot.commitGen` 递增后 `gen == cached` 对不上。记住刚才核实的结论：只有刷盘提交（[table_commit.go:138](../../tsdb/engine/table_commit.go#L138)）和过期（[table_expire.go:41](../../tsdb/engine/table_expire.go#L41)）会推进 `commitGen`。

---

## 四、合上代码自测

1. **在表 `"default"` 还没创建时，依次调用 `d.Query("", "s1", 0, 10)`、`d.QueryFloat("", "s1", 0, 10)`、`d.QueryWindow("", "s1", 0, 10, 0, AggAvg, QueryOptions{})`、`d.DescribeTable("")`、`d.VisitRange(ctx, "", "s1", 0, 10, fn)`，分别返回什么？**
   <details><summary>看答案</summary>
   - `Query` 走 `resolveTableForQuery`，返回 `nil, nil`。<br>
   - `QueryFloat` 走 `resolveTypedTable` → `resolveExistingTable`（把 `""` 映射成 `"default"`），返回 `ErrCatalogNotFound`。<br>
   - `QueryWindow` 在 L503 先检查 `window <= 0`，直接返回 `ErrInvalidWindowSize`（还没查表）。<br>
   - `DescribeTable("")` 不经 `resolveExistingTable`，直接拿 `""` 查注册表，返回 `ErrCatalogNotFound`。<br>
   - `VisitRange` 走 `resolveExistingTable`，把 `""` 映射成 `"default"`，表不存在直接返回 `ErrCatalogNotFound`。
   </details>

2. **假设 `sensor-1` 在某 10 秒窗口里只写了 2 个 `NaN`（通过 `WriteFloat` 写入）。此时 `QueryWindow` 分别用 `AggCount`、`AggSum`、`AggAvg`、`AggMin` 查这一桶，返回的 `WindowSample.Value` 各是什么？**
   <details><summary>看答案</summary>
   - `AggCount`：返回 `int64(2)`（`NaN` 也计入 `b.count`）。<br>
   - `AggSum` / `AggAvg`：因为 `foldNum` 跳过 `NaN`，`b.hasNum` 为 `false`、`b.numCount` 为 `0`，`emit()` 会回退返回 `b.value`，即桶里第一个点的值 `float64(NaN)`！<br>
   - `AggMin`：同样因为 `b.hasNum` 为 `false`，返回 `b.value`（`float64(NaN)`）。
   </details>

3. **`QueryFloatWithOptions` 传入 `Filter: Cond("sub.x", ">", variant.NewString("abc"))`，和 `QueryStringWithOptions` 传入同样条件，行为一致吗？**
   <details><summary>看答案</summary>
   不一致。`compileWordPredicate`（[query_filter.go:150](../../tsdb/engine/query_filter.go#L150)）先判断 `c.Field != ""` 直接返回恒 `false` 闭包，跳过了右值检查，所以 `QueryFloatWithOptions` 不报错只返回空结果；`compileStringPredicate`（[query_filter.go:287-292](../../tsdb/engine/query_filter.go#L287-L292)）先判断 `!isEqualityOp(c.Operator)`，所以 `QueryStringWithOptions` 直接返回 `ErrInvalidCondition`。
   </details>

4. **为什么 `committedCache` 不必在合并（`table_merge.go`）完成时失效？如果发生并发 `Expire` 呢？**
   <details><summary>看答案</summary>
   合并只是把同分区的多个旧 `part` 压成一个逻辑内容相同的新 `part`，不会改变任意序列在已提交层的最新时间戳和值，所以 `table_merge.go` 不递增 `commitGen`。而 `Expire` 会推进 `expireBefore` 并整分区退休旧 `part`，可能让原本缓存在 `s.last` 里的末值变成不可见，所以 `table_expire.go:41` 递增 `commitGen++`，让 `committedCache.load(gen)` 惰性失效。
   </details>

5. **当 `tbl.write.budget == nil` 时关闭表，`table_close.go:closeFiles()` 不会把 `view.current` 置 `nil`；当 `tbl.write.budget != nil` 时会换入一个空快照。为什么要这么费劲保持 `view.current` 非空？**
   <details><summary>看答案</summary>
   因为写入校验路径上的 `tbl.writeCutoff()`（[table_write.go:84-90](../../tsdb/engine/table_write.go#L84-L90)）不持有 `filesMu`，直接执行 `tbl.view.current.Load().expireBefore`。如果 `closeFiles()` 把 `view.current` 置为 `nil`，并发刚进门还没发现表关闭的写入会直接触发空指针解引用 panic。
   </details>
