# qv-lite 架构与内存优化评估

- 日期：2026-11-18
- 范围：`tsdb` 引擎 + `server` 接入层（不含 `plugin`）
- 性质：**只读审阅**，不含任何代码改动；所有结论都可在仓库内定位复现
- 证据分级：`[码]` = 本次逐行读代码确认；`[测]` = 仓库既有审计文档中的实测数据；`[估]` = 基于前两者的容量估算
- 配套文档：[测试与验证方案](../optimization-program-2026-11-18/TEST-PLAN.md) · [开发计划](../optimization-program-2026-11-18/DEV-PLAN.md)

---

## 0. 结论摘要

架构方向是对的：分片 MemTable → 单 WAL worker → 每列自适应编码 → 块文件 + 块索引，与 InfluxDB TSM / Prometheus TSDB 属同一类设计；写入把 tagCode 解析、排序、IO 全部移出调用方，读取已经是流式迭代 + 有上限的 chunk 池。

真正的短板不是"某段代码慢"，而是下面五件事：

1. **内存没有统一预算**：现有限制全是"点数/句柄数"（`MaxBatchSize`、`QueueSize`、`maxOpenReaders=64`、`MaxQueryPoints=0`），没有字节账本。同样 8192 点的缓冲，float 只要 0.3MB，100B 字符串要 0.8MB，JSON 结构体可以是几十 MB。`[码]`
2. **每个点在内存里有 2–3 份副本**：ingest `rawWritePoint` 40B、WAL 解码镜像 44B、乱序 flush 的 `flushEntry` 副本 48B，而磁盘上一条记录只有 ~30B。`[码]`
3. **每 tag 常驻太高**：编码器 ~2.9KB + 值编码器 ~0.8KB + `ssColumn` ~120B + `walTagState` 48B + 字典条目 ~100B。10 万 tag 实测引擎堆 ~520MB，其中 `simple8b.NewEncoder` 225MB + `NewAdaptColumnEncoder` 87MB。`[测]`
4. **块粒度没有上下界**：一次 flush 每个 tag 一个块 —— 稀疏时 2.5 点/块（块头 40B + 索引 40B，索引比数据还大），稠密时单块可达数百万点（内存尖峰 + 块内无法按时间剪枝）。`[码]`
5. **没有合并/压缩，且读写互相卡**：段只增不减、`FileIndex` 全量常驻；查询全程持读锁、flush 全程持写锁；每次查询还先强制 `batcher.Flush()`。`[码]`

收益最大的一步，**代码已经在仓库里、只是没落地**：`docs/performance-audit-2026-09-11` 验证过的第一批（lazy simple8b、adapt schema 惰性、BlockFile 单槽块缓存、扫描判据）和 `simple8b-round` 的共享工作区补丁。我核对了当前分支 HEAD：`TimeEncoder` 仍然 eagerly `simple8b.NewEncoder()`（`tsdb/segment_compression_timestamp.go:79-85`），`AdaptColumnEncoder` 仍然预分配 5 个切片（`tsdb/segment_compression_adapt_column.go:80-86`），`BlockFile` 没有当前块缓存（`tsdb/block_file.go:679-733`）。`[码]`

### 目标 → 手段映射

| 目标 | 主要手段 | 章节 |
|---|---|---|
| 高基数写入 | per-tag 常驻瘦身 + 编码器冷热分层 + 块合并 + 序列上限 | 3.F / 3.C / 4.1 |
| 高速写入 | 共享编码工作区、单 worker 并行化 prepare、WAL 单副本、group commit | 3.B / 4.1 / 4.2 |
| 读取性能 | 解压块命中、mmap/顺序读、列投影 + 谓词下推、稀疏索引、块内时间索引 | 4.5 / 4.6 |
| 内存可控 | 字节预算 + 水位降级 + 可回收缓存 + 硬上限 | 3.A / 5 |
| 内存利用率 | 指针密度归零的列式缓冲、单副本、变长索引编码 | 3.F / 3.G / 5 |

---

## 1. 现状链路与内存账本

### 1.1 写入链路（五段）

```
Write/WriteBatch
  → 分片 MemTable（16 shard，每点 1 次 hash + 1 次 shard 锁 + 1 次原子加）   tsdb/write_batcher.go:207-245
  → freeze（每 5ms 或 4096 点；只交换缓冲，不拷贝点）                        tsdb/write_batcher.go:440-480
  → 有界队列（QueueSize=8）                                                  tsdb/write_batcher.go:132
  → 单 WAL worker：tagCode 解析 → 乱序 run 排序 → Meta fsync → WAL 序列化     tsdb/write_batcher.go:371-434
  → WAL 读缓存追加（同批数据再存一份解码形式）                                tsdb/file_wal.go:573-581
  → WAL 文件满 → flushCache：逐点喂列编码器 → 每 tag glowWrite 出块           tsdb/table.go:182-344
  → 段事务提交（fsync）→ 截断 WAL → 释放解码缓存                              tsdb/table.go:336-342
```

关键设计取舍（都是对的，建议保留）：

- tagCode 解析/排序/IO 不在调用方 goroutine（`write_batcher.go:60-71` 的注释写得很清楚）。
- 新 tag 的 Meta 写入不做 per-tag fsync，改为每批一次（`table_meta.go:122-144`），这是高基数可写的前提。
- 目标类型编码器延迟创建（`column.go:46-67`）。

### 1.2 读取链路

```
Query/QueryAll/QueryIter
  → batcher.Flush()（同步等待写入批提交！）                                  tsdb/table.go:503-507
  → Meta.Load(tag) → tagCode                                             tsdb/table.go:508
  → 持有 queryMute.RLock，直到迭代器 Close()
  → disk 源：文件段二分（RangeFromTime）→ FileIndex 命中块 → BlockFile 解压 → PointDiskPack 解码
  → WAL 源：读缓存（可选惰性 tag 索引）/ CloseBuffer 时重读 WAL 文件
  → 两相顺接（不是 k 路归并）
```

### 1.3 每个点的内存成本

| 环节 | 结构 | 字节/点 | 位置 |
|---|---|---|---|
| server 攒批 | `TagPoint` = string 16 + int64 8 + Variant 32 | **56** | `server/ingest.go:19-23`、`tsdb/point.go:44-48` |
| 引擎 ingest | `rawWritePoint` = int64 8 + Variant 32 | **40** | `tsdb/write_batcher_buffer.go:56-59` |
| WAL 解码镜像 | `tagCode 4 + int64 8 + Variant 32` | **44** | `tsdb/file_wal.go:84-96,110-124` |
| 乱序 flush 副本 | `flushEntry` = tag 4 + pad + ts 8 + Variant 32 | **48** | `tsdb/file_wal.go:51-55`、`tsdb/table.go:214-236` |
| WAL 落盘 | 4B len + 4B key + 8B ts + 值负载 | **~28–35** | `tsdb/file_wal.go:656-666` |
| 段内块 | 32B 头 + 8B len + 压缩值 + 压缩时间，**每 tag 每 flush 一块** | 约 2–12 + 40/块 | `tsdb/column.go:127-211` |
| 块索引（内存） | `BlockIndexEntry` 40B/块 + `tagBlocks` map | **40/块 + ~8/块** | `tsdb/segment_index.go:16-37` |
| 块索引（磁盘） | `.idx` 36B/块 | 36/块 | `tsdb/segment_index.go:11-14` |

> 结论：**在飞点约 85–95B/点（server 侧再加 56B），磁盘只有 ~30B/点**。WAL 文件 64MB 时，单表光解码镜像就是 ~90–185MB。

### 1.4 每个 tag 的内存成本

| 对象 | 字节/tag | 是否已延迟 | 位置 |
|---|---|---|---|
| `TimeEncoder`（含 simple8b 缓冲） | **2896** | 否（随 `ensureCompressors` 一起建） | `tsdb/segment_compression_timestamp.go:79-85` |
| `AdaptColumnEncoder` | **817** | 否（5 个切片预分配） | `tsdb/segment_compression_adapt_column.go:80-86` |
| `ssColumn` 外壳 | ~120 | 是（只在 `BuildColumn` 建壳） | `tsdb/column.go:69-86` |
| `walTagState` | 48 | 否（稠密数组，上限 `1<<20`） | `tsdb/file_wal.go:43-49,363-391` |
| `ingestSeries` + 跨批 `otherBuffers` | ~64 + 最多 10×48 | 部分（首缓冲内联） | `tsdb/write_batcher_buffer.go:12-52` |
| `Meta` 字典条目 | ~80–120 | 否（全量加载） | `tsdb/table_meta.go:56-59,224-291` |

合计：**~4KB/tag（当前）/ ~1.3KB/tag（审计第一批 + 共享工作区之后）**。`[测]`

### 1.5 容量估算（64MB WAL、zstd、全部 tag 活跃）

| 活跃 tag | 引擎常驻（当前） | 引擎常驻（第一批+共享工作区后） | 说明 |
|---:|---:|---:|---|
| 1 万 | 90–140MB | 35–60MB | 编码器 40MB + WAL 镜像 + 索引 |
| 10 万 | **550–700MB** | 260–350MB | 编码器 ~390MB + WAL 镜像 90–185MB；既有实测（8MB WAL）为 522–528MB → 313MB `[测]` |
| 100 万 | **4.5–5.5GB（边缘不可行）** | 1.5–1.8GB | 仅编码器就 1.3GB；必须再叠编码器淘汰或序列上限 |

> 反推：**256MB 预算 + 64MB WAL 默认值 ≈ 5–10 万活跃 tag 是上限**。要上 100 万 tag，必须同时做：编码器冷热分层、索引按需加载、WAL 缓存预算化、序列数硬上限。

---

## 2. 与主流开源时序库的设计对照

| 维度 | qv-lite | Prometheus TSDB | VictoriaMetrics | InfluxDB 1.x TSM | QuestDB / ClickHouse |
|---|---|---|---|---|---|
| 写缓冲 | 分片 MemTable，行式 `Variant` 40B | head：内存 chunk（Gorilla，压缩）+ series 标签驻留 | 内存 part（接收缓冲 → in-memory part） | cache（map[series][]point），按大小刷 TSM | 内存表 + WAL，列式追加 |
| 持久化单元 | 每 tag 每 flush 一块 | 2h block，多级 compaction | part（small/large/big），后台合并 | TSM 文件，4 级 compaction | part/分区，后台 merge |
| 块粒度 | **无上下界**（2.5–数百万点/块） | 固定样本数/chunk（~120），2h/块 | **每 block 最多 8K 点/序列**（官方文档） | block 数百–数千点（压缩/索引权衡） | 分区内 row group |
| 索引 | 每段 `.idx`，36B/块 + 内存 40B/块 + `tagBlocks` map | mmap 索引 + postings，块级 series 列表 | 列式索引 + bloom，按 block 存 TSID 列表 | TSI / in-memory index | 稀疏主键索引 / 分区级 series 目录 |
| 内存上限 | **无统一预算** | `--storage.tsdb.head-chunks-write-queue-size` 等 + 序列上限 | `-memory.allowedBytes/Percent` 全局预算 `[文档]` | `cache-snapshot-memory-size` | 查询内存限制 + 磁盘 spill |
| 高基数对策 | 无淘汰、无合并 | 高基数本身就是痛点，但有 chunk/series 上限与 compaction | 合并 + 列式索引 + 预算 | 高基数是历史痛点（TSI 缓解） | 天然好：不按 series 建块 |
| 过期/保留 | 整段文件删除 | 整 block 删除 | 按天分区落盘，整分区删除 | retention policy 分 shard | 整分区 DROP |

可借用的四个模式：

1. **VM：全局字节预算 + 合并**。`-memory.allowedBytes` 让所有缓存共享一个额度，超出就降级而不是 OOM；part 合并把小块变稠密块。[VM 存储引擎文档](https://www.victoriametrics.com.cn/docs/ops/dbengine/)
2. **Prometheus / InfluxDB：块是"不可变 + 可合并"的一等对象**。写路径只产生小单元，后台 compaction 负责变成大块；读路径永远只依赖不可变块 + 引用计数（InfluxDB 的 file set refcount）。`[文档]`
3. **InfluxDB：cache 是唯一的写缓冲，WAL 只负责崩溃恢复**。不做"WAL 解码镜像"这层常驻副本。
4. **QuestDB / ClickHouse：按时间分区 + 列式**。"series 维度"只体现在分区内的一列，而不是每块一个 series 头。这是高基数场景最彻底的做法，代价是改数据模型。

---

## 3. 架构层优化建议（按 ROI 排序）

### A. 统一字节预算 + 水位降级（**最高优先级，所有后续改造的地基**）

现状：每个组件各自拍一个数（点数、句柄数），互不知情，也没有"总量"概念。建议引入一个 DB 级 `MemoryManager`：

```
MemoryLimit(可配，默认取 GOMEMLIMIT 的 60%~70%)
├─ ingest     25%   活跃/冻结批（按字节计费：数字 40B、字符串 40+len、结构体按字段数估）
├─ walCache   25%   解码镜像（可按文件降级为"重读文件"）
├─ encoders   25%   模型：warmedTag 数 × 实测 616B（第一批后）
├─ indexes    15%   FileIndex / tagBlocks / reader 缓冲
└─ query      10%   结果 chunk 池 + 解码 scratch + 排序回退缓冲
```

三个水位：

| 水位 | 动作 |
|---|---|
| 70% | 最旧 WAL 文件切到 CloseBuffer（丢解码镜像）；冷编码器 flush 成块后释放；冷段 `tagBlocks` 淘汰 |
| 85% | 拒绝新 tag（老 tag 照写）；`QueueSize` 动态减半；大查询返回 `ErrorQueryResultLimitExceeded` |
| 95% | 写入返回明确错误（或阻塞），并发写者数限流 |

价值：把"内存玄学"变成可解释的账本；也为后面所有 cache 改造提供统一淘汰接口。现成的模板就是 `point.go:62-158` 的 `cappedChunkPool`（按字节记账 + 超限丢弃），把它推广成通用 `budgetedPool` 即可。`[码]`

### B. in-flight 数据只留一份（WAL 读缓存重构）

现状：同一批点在 ingest（40B）和 WAL 解码镜像（44B）各存一份，flush 时若乱序再复制第三份（48B）。建议二选一：

- **B1（推荐，改动小）所有权转移**：`WriteRuns` 成功后，把冻结批里的 per-tag run 直接移交 WAL 读缓存（`tagCode` 在 run 上标记），不再逐点 `appendValue`。读缓存结构从"3 个 SoA 切片"变成"run 列表 + 每 run 的点切片"。收益：每点从 84B 降到 40B，少一次全量 memcpy，flush 遍历变成按 tag 连续（更好局部性），且天然去掉 `minIndexedChunkEntries=512` / `maxWALTagIndexBytes=8MB` 这套 per-chunk map 的补丁式设计。
- **B2（更省，但改读路径）序列化页 + 偏移目录**：读缓存只存 WAL 的原始字节页（~30B/点）+ 每点 4B 偏移 + 每 chunk 一张紧凑的 `tagCode→[start,end]` 目录；查询时按需解码。内存再降 ~25%，且索引覆盖率从 48% 提到 100%（这正是 `REVIEW-2026-09-11` §3.2 指出的 5000× 热查询差距根因）。

顺带：WAL 记录可以按 64KiB 页做二次压缩（zstd 一页一次），写入字节和落盘字节都能降 2–4×，复制/备份更快。代价是 flush 时要解压页——正好和 B2 的解码路径合并。

### C. 块粒度治理 + 后台合并（compaction）

这是高基数场景收益最大的一项，也是目前完全缺失的一环。

**C1 给块加"点数量上限"**（小改动、立竿见影）
`ssColumn.Write` 正常路径永远返回 `true`，只有值编码器拒绝（类型变化）时才让调用方 glow（`column.go:88-124`、`table.go:272-282`）。增加"`tmsCompressor.Length() >= maxBlockPoints`（例如 4096）就返回 false"即可：
- 稠密 tag 不再出现"单块数百万点"（现在会让 `TimeEncoder.ts` 涨到几十 MB，读侧还要整块拷贝）；
- 块的 min/max 时间跨度变小，读侧块级剪枝更有效；
- 块内可以再放一个"每 128 点 min/max 时间"的小索引（0.125B/点），窄窗口查询可跳读。

**C2 后台合并（段级 + 块级）**（中等改动，季度级）
按时间分区（日/周）组织段，后台对同一分区内的相邻段做 merge：
- 把同 tag 的多个小逻辑块合并成一个目标块（例如 512–4096 点），重写 `.idx`；
- 合并后块数、索引条目数、每点元数据一起下降；
- 过期变成"整分区删除"（现在 `Remove` 每次 flush 都要 O(段数) 扫一遍，`segment.go:350-383`）。

参照：InfluxDB TSM 的 4 级 compaction、VM 的 small/large/big part 合并、Prometheus 的 2h→6h→18h。注意代价是写放大与 CPU，必须在 WAL worker 空闲时以配额限速运行，并用"段列表版本 + 读者引用计数"保证查询无锁可见（见 E）。

**C3 给稀疏块设下限**
1–2 点/块的块头 40B + 磁盘索引 36B，已经超过数据本身。要么等合并（C2），要么在 flush 时对"本批只有 1 点的 tag"延后出块（把点留在编码器里，WAL 继续保活），直到攒够 N 点或段要轮转。后者的代价是 WAL 保留时间变长，需要和 A 的预算联动。

### D. 索引常驻治理 + 时间分区

现状：`BuildFragmentation` 在打开时对**每个段** `readIndexFile`（`os.ReadFile` 整个 `.idx`），并建 `Blocks []BlockIndexEntry`（40B/块）+ `tagBlocks map[tagCode][]int`（`segment.go:410-418`、`segment_index.go:165-192`）。1000 个段 ≈ 400–600MB 常驻，且永不淘汰。`[估]`

建议：

1. **`tagBlocks` 惰性化**：它只是 `Blocks` 的派生索引，首次查某 tag 时二分/扫描建立，或每段只保留"tag 有序区间表"（`tagCode` 升序 + 起止位置），省掉 map 的 ~48B/条目。
2. **`.idx` 变长编码**：现在是 5 个定长 int64/uint32（36B/块），可压到 ~10–14B（tagCode uvarint + MinTime delta + DataSize varint），磁盘和内存同时降。
3. **冷段索引按需/mmap**：把 `.idx` mmap 成只读字节视图，查询直接二分，内存归内核页缓存管理；或按 A 的预算淘汰冷段 `FileIndex`，下次用时重新加载。
4. **时间分区**：按天/周分区后，热分区索引常驻，冷分区根本不加载；过期直接丢分区。

### E. 读写解耦（可见性水位 + 锁范围）

现状三处互相伤害：

1. `Query/QueryLatest/QueryWindow/QueryIter` 入口都先 `s.batcher.Flush()`（`table.go:503,556,570,604`）。一个每秒轮询 `QueryLatest` 的客户端，会把整条写入管线按查询频率强制 flush（冻结 → Meta fsync → WAL 写 → 可能触发段 flush）。这是**读写干扰的头号来源**。
2. `flushCache` 整个"读 WAL → 编码 → 提交段 → 截断 WAL"全程持 `queryMute.Lock()`（`table.go:186-187`）；查询迭代器从创建到 `Close()` 全程持 `RLock`（`point_iter.go:909-931`）。慢客户端 / 忘记 Close 的迭代器会反压 flush → WAL 涨 → 写路径阻塞。
3. `CreateColumn` 需要 `flushMute`（`table.go:480-481`），而 flush 也持 `flushMute`。异步刷段模式下，新 tag 出现时 WAL worker 会被正在进行的 flush 卡住；`Meta.FlushPending` 又在 `Meta.mu` 下做 fsync（`table_meta.go:126-144`），进一步串行化"建 tag"和"刷 Meta"。

建议：

- **提交序号/水位**：写入批提交后发布 `commitSeq`，查询只等"我接受的最后一个序号可见"，而不是"冻结全表 + 提交 WAL worker + 可能触发刷段"。`QueryLatest` 只需要 WAL 可见（`GetTagMaxTimestamp`，`table.go:579-586`），不需要段可见，因此可以走专用的窄路径：只等 WAL 水位，绝不触发 `maybeFlush` 的段编码。
- **锁范围收缩**：flush 只在"发布新段列表 + 截断 WAL"这一小段持写锁，编码阶段用 WAL 快照（现有 `snapshotTagTime` 的无锁快照思路已经具备）。
- **段列表版本 + 引用计数**：读者持有版本引用，旧版本等最后一个读者释放再删（InfluxDB file set 的做法）。这是"短锁发布 + 慢读者不阻塞写"的前提。
- **`CreateColumn` 与 flush 解耦**：列外壳用可原子替换的追加数组，新建 tag 只追加、不抢 flush 锁；Meta 的 pending 缓冲与 fsync 分离成两把锁。

### F. per-tag 状态瘦身（**确定性收益，建议立刻做**）

| 项 | 现状 | 建议 | 收益 |
|---|---|---|---|
| `TimeEncoder` 的 simple8b | 构造即分配 ~2056B | 惰性创建 + 单 delta 直写 packed 头 | 2896→616B/tag；编码 2–7× 快 `[测]` |
| `AdaptColumnEncoder` schema 三切片 | 预分配 | 按需 append（保留 `writePairs`/`seenColumns` 预分配，否则结构体写入慢 64%） | -133B/tag `[测]` |
| simple8b 工作区 | 每列一份 | 段写 worker 串行复用的租借工作区 | -215MB@10万 tag，吞吐 3–5× `[测]` |
| `ssColumn` 外壳 | 每 tag 一个对象 | slab 数组按需创建（未写过的 tag 不建） | -120B/tag `[估]` |
| `walTagState` | 稠密数组到 `1<<20` | 开放寻址 hash，按实际 tag 数计费 | 稀疏时省 48B/tag `[估]` |
| `Meta` 字典 | `sync.Map` 全量 | 只追加的排序数组 + 二分（tag→code 不可变，可完全免锁）+ 快照格式（免 open 重放） | -40~60B/tag，open 快一个量级 `[估]` |
| 编码器总数 | 无上限 | LRU：冷编码器 flush 成块后释放，总量按预算 | 1M tag 场景唯一可行路径 |

> 注意：前三项在 `docs/performance-audit-2026-09-11` 与 `simple8b-round` 里都已做过 A/B 和互读验证，**当前分支没有合并**。建议先单独合并它们（零语义风险），再谈后面的大改。

### G. 类型特化 / 列式 head（大改，v2 方向）

只要热路径还是 `[]struct{int64; Variant}`，就注定 40B/点 + 每点一个 `any` 指针（GC 必须扫描），内存利用率和 GC 成本都吃亏。两个层次：

- **G1 类型特化缓冲（中等）**：固定类型表（`ColumnTypeFloat/Int/Bool`）的 ingest 与 WAL 缓存改用 `timestamps []int64` + `values []float64/int64` 的 SoA + 4B delta 时间戳。每点 8–16B、零指针。README 说"固定类型表写入性能最高"，这条把优势坐实。
- **G2 列式 v2 存储（大）**：按时间分区，分区内按 `(seriesID, ts)` 排序列存（seriesID uvarint + 压缩时间 + 压缩值），索引退化成"每分区 series 目录"。这是 QuestDB/ClickHouse 的路子，高基数下有数量级优势，但查询规划、合并、旧格式兼容都要重做。

建议：先 G1（不改磁盘格式，只改内存形态），G2 作为 v2 格式的独立项目评估。

---

## 4. 细节层优化清单

### 4.1 写批处理（`tsdb/write_batcher.go`、`tsdb/write_batcher_buffer.go`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 乱序排序用 `sort.SliceStable`（反射交换 40B 结构） | `write_batcher.go:417-419`；flush 侧 `table.go:230-235` | 2% 晚到场景占进程 CPU ~45% `[测]` | 改类型化排序（`slices.SortStableFunc` 按 ts 比较）或"按 run 归并"，只对真乱序的 tag 排序 |
| `needsSort` 是**文件级**，一旦置位整文件全量排序 + 全量副本 | `file_wal.go:231,301-309`、`table.go:214-236` | 64MB WAL 满时 `entries` 可达 2M×48B ≈ 96MB 峰值 `[估]` | 精确到 tag：只记录乱序 tag 集合，flush 时只合并这些 tag 的 run；副本按 run 分片，不整体物化 |
| `otherBuffers` 一次分配 10 个描述符 | `write_batcher_buffer.go:41-46` | 跨批 tag 从 480B 起 | 按实际用到的 buffer ID 增量增长（审计 2.1，已验证） |
| 单 WAL worker 串行做 tagCode 解析 + 排序 | `write_batcher.go:371-385` | 10 万 tag 时 worker 单核饱和 `[测]` | 按 shard 并行 prepare（解析/排序无顺序依赖），只把 WAL 追加与 dedup 状态保持串行 |
| 每点一次全局原子加（单 cache line） | `write_batcher.go:242` | 高核数下热点 | 改为 per-shard 计数 + 批量汇总，或按子批计费 |
| `Write` 每点调 `Now()` | `table.go:113` | 少量 | `WriteBatch` 已经每批一次，单点接口可接受 |

### 4.2 WAL（`tsdb/file_wal.go`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 解码镜像无字节上限（只有 spare 有 12MB 限制） | `file_wal.go:100,167-194` | 64MB WAL → 90–185MB 堆 | 按 A 的预算，超限把最旧文件降级为 CloseBuffer 重读；或做 B1/B2 |
| per-chunk `map[tagCode][]int32` 索引，8MB 预算被吃光后覆盖率掉到 48% | `file_wal.go:140-163`；`REVIEW-2026-09-11` §3.2 | 30 万 tag 热查询 898µs vs 11.8µs（5000×）`[测]` | 换成"写入时按 run 增量维护的排序 tag 目录"，二分定位；预算可以同时下调 |
| WAL 无任何 fsync（只 `bufio.Flush`） | `file_wal.go:564-571` | 进程崩溃不丢、掉电丢；这是有意的取舍但没暴露成配置 | 增加 `SyncMode: none/batch/interval`，batch 模式用 group commit（一次 fsync 合并多个批） |
| 每条记录重复 tagCode + 8B 时间戳，无压缩 | `file_wal.go:656-666` | 落盘 ~30B/点 | 页级 zstd 压缩 + 变长 tagCode/时间 delta |
| `truncate` 删除文件依赖平台行为（Windows 上会失败再改名） | `file_wal.go:893-917` | 残留 `.wal.deleted` | 已有 `removeOrphanedFiles` 兜底，保持即可 |

### 4.3 flush 与表管理（`tsdb/table.go`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 查询入口强制 `batcher.Flush()` | `table.go:503,556,570,604` | 查询 QPS 直接变成写入批次数 | 见 E：可见性水位；`QueryLatest` 干脆不 flush |
| flush 全程持 `queryMute` 写锁 | `table.go:186-187` | 慢查询反压写；flush 期间查询排队 | 见 E：短锁发布 + 引用计数 |
| 每 tag 每 flush 必出块（末尾统一 `glowWrite`） | `table.go:323-330` | 2.5 点/块 | 见 C1/C2/C3 |
| 每表 WAL 大小被"表数"静态切分 | `db.go:215-218,263-266`、`table.go` `updateWalConfig` | 表从 1 增到 10，每表 WAL 从 64MB 掉到 6.4MB → 更频繁 rotate/flush、块更碎 | 改成"全局 WAL 预算 + 每表可覆盖"，而不是按表数除 |
| 内联过期清理每次 flush 扫全部段 | `table.go:354-356`、`segment.go:350-383` | O(段数)/flush | 默认打开 `AsyncCleanup`（server 已默认 true），或维护按时间排序的段队列 O(log n) |
| 打开时对最后一段做全量解码 | `table.go:92` → `segment.go:110-163` → `point.go:223-239` | dense tag 打开峰值可达 80MB `[估]` | flush 时把每 tag 的 lastPoint 持久化到 `.idx` 或段尾 sidecar |

### 4.4 列编码与段写入（`tsdb/column.go`、`tsdb/segment*.go`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 一个逻辑块 4 次 `Write`（头 32B / 长度 8B / 值 / 时间），每次进 `BlockFile.mu` | `column.go:157-182`、`block_file.go:221-259` | 2.5 点/块时锁与调用开销占比高 | 先拼到一个栈上/池化小缓冲，一次 `Write` |
| 段头 32B + 长度 8B 固定开销 | `segment.go:19-43` | 稀疏块 40B/块 | 与 C3 合并考虑；或把长度改成 varint |
| `DataSize`/`Crc` 只覆盖值部分，时间部分无 CRC | `column.go:148-154` | 恢复时的时间损坏无法发现 | 可选：块级 CRC 覆盖整块（BlockFile 物理块已有 CRC，权衡后决定） |
| `maxSegmentSize` 只看 `PhysicalSize`，不看块数/时间密度 | `column.go:206-209` | 一个段可能塞进极多小块 | 增加"段内块数上限"，配合 C2 |

### 4.5 块文件与索引（`tsdb/block_file.go`、`tsdb/segment_index.go`、`tsdb/segment.go`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 没有"当前解压块"缓存：每次 `blockData` 都 Seek+Read+解压+整块 CRC | `block_file.go:679-733` | 同一物理块被解压 m 次（m≈2–12）；审计实测 48 次逻辑读→8:1 放大 `[测]` | 单槽缓存（缓存键用索引项位置，审计 1.3 已验证） |
| `lastPhysicalPos` 缓存永远不命中：`target=CompOff+4` 而记录的是 `CompOff+CompLen` | `block_file.go:686-700` | 每块必发一次 Seek，破坏内核顺序预读 | 把 4B 长度前缀和负载一次读进来，顺序扫描退化成纯 `Read`；或 mmap |
| 跨 64KB 边界的逻辑块整块 `make` 拷贝 | `segment_reader.go:90-112` | 大块查询每块一次 MB 级分配 | 读者持有可增长 `blockBuf`/arena，按档复用 |
| `readSegmentHeader` 与 `readBlockRef` 对同一 offset 各解压一次 | `segment_reader.go:120,125,176,230` | 首块解压 + CRC 两次 | 把已解出的 `data/rawOff` 传下去 |
| `FileIndex` 全量常驻、`tagBlocks` 是 `Blocks` 的冗余派生 | `segment.go:410-418`、`segment_index.go:52-88` | 1000 段 400–600MB `[估]` | 见 D |
| `RangeFromTime` 在 `sort.Search` 比较器里调 `GetIndex()`（可能触发磁盘 I/O），`idx==nil` 时返回 `true` 破坏单调性 | `segment.go:313-348` | 首次查询延迟尖刺；混合 nil 时会多扫 | 用段级 `[MinTime,MaxTime]`（独立元数据）二分；`idx==nil` 用 `GetMinTms()` 兜底 |
| reader 缓存 64 个/表、随机淘汰、按句柄不按字节、在途 reader 不计入 | `reader_cache.go:7,41-60` | 8MB/表缓冲 + 64 fd/表；并发查同段必 miss 并重新读全量索引 | 全局字节预算 + LRU + 共享句柄（引用计数） |

### 4.6 读路径（`tsdb/point_iter.go`、各解码器）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| 结构体每行 `make([]variant.Variant)` + `variant.NewStruct` | `segment_compression_adapt_column.go:483-501` | 8 列时 ~280B/点，**被结果持有** → 1M 点 280MB `[估]` | 解码器持有可复用行缓冲；物化路径改列式结果；`structPairs` 按 schema 顺序取值 |
| `variant.NewValueMap(map[string]Variant)` 每行一个 map | `segment_compression_column.go:201-210` | 同上，更差 | 统一走 `structPairs` |
| 字符串每块 `snappy.Decode(nil, …)` 新分配 + 每值 `string()` 拷贝 + `NewString` 装箱 | `segment_compression_strings.go:161,201-213,192` | 每值 2 次分配 | 解码接受外部 `dst`；`unsafe.String` 零拷贝视图（生命周期与块缓冲绑定） |
| 解码器 `sync.Pool` 会长期持有大 `ts`/`list` 缓冲 | `point.go:161-168` | dense tag 的 `ts` 可达 8–16MB，被池钉住 | `Reset` 时超过阈值（如 1MB）就丢弃；或改预算制池 |
| 条件过滤在解码之后逐点执行；结构体取列是 O(列数) 字符串比较 | `point_iter.go:733-741,860-869`、`condition.go:74` | 命中 1% 也要付 100% 解码成本 | 列投影 + 谓词下推到解码循环；条件预编译成"列索引 + 数值比较函数" |
| 窄时间窗仍解码整块，块内逐点比较 | `point.go:321-352` | dense 块上 1s 窗查要解完 1M 点 | C1 的块点数上限 + 块内每 128 点 min/max 小索引 |
| 物化路径默认无上限 | `db.go:131-134`（`MaxQueryPoints=0`）、`table.go:532-535` | 大结果直接 OOM | 默认值改为非 0（例如 100 万点），`QueryTimeout` 同理 |
| disk→WAL 两相顺接，不是时间归并 | `point_iter.go:802-877` | 晚到数据在交界处局部乱序；`QueryWindow` 依赖单调输入 | 按文件粒度"各自有序 + k 路归并"（k=1–2，内存 O(k)），或文档明确该语义 |
| WAL 快照在 `ws.mutex` 内分配（~45KB/查询） | `point_iter.go:106-138` | 持锁阻塞写入 | 快照只存 `(rb, activeChunks, length)`，切片头在锁外读 |

### 4.7 server 接入层（`server/`）

| 问题 | 证据 | 影响 | 建议 |
|---|---|---|---|
| `flush()` 对**每个出现过的表**都从池拿一块 50k 容量缓冲，条目永不删除 | `server/ingest.go:119-147`（尤其 138-142） | 单请求 1 万表 → 1 万 × 2.8MB ≈ 28GB，**单请求即可 OOM** | 只在需要续写时按需分配（小容量起步）；限制单请求表数（默认 8–32） |
| `internMap` 请求内无界 | `server/ingest.go:46,152-194` | 最坏 ~3–4× body 驻留 | 按条数 + 字节双预算，超限轮换 map |
| `/api/v1/write`、`/api/v1/query`、`/api/v1/tables` 的 body 无上限 | `server/helpers.go:29-31`；对比 LP 用了 `MaxBytesReader`（`handlers_write.go:69`） | 超大 JSON 直接整段驻留 | 所有入口统一 `http.MaxBytesReader` |
| 多字段点每点分配 `map[string]interface{}` + 每字段一个 string | `server/line_protocol.go:539-547` | 1M 点/秒 × 10 字段 ≈ 千万小对象/秒 `[估]` | 字段名按 measurement 驻留（schema 字典）；批量值用可复用 `structPairs` 切片 |
| 池化批固定 50k 容量 | `server/ingest.go:19-23` | 小请求也拿 2.8MB | 按容量档入池（审计 2.4） |
| `WriteBatch` 逐点 hash + 逐点 shard 锁 | `tsdb/write_batcher.go:207-245` | server 已按 tag 成组，却被打散 | 增加 `WriteBatchGrouped`（按 tag 分组入口），复用 server 侧已有的分组信息 |
| `writePointStream` 把截断写成成功 | `server/handlers_query.go`（审计 3.3） | 非性能问题，但优先级高 | 响应显式标记 `partial` |

### 4.8 启动 / 恢复 / 过期

- 打开时逐段读 `.idx` + 逐 tag 建 `tagBlocks`，且 `os.ReadFile` 先整读一份再构造（`segment_index.go:165-192`）——open 峰值双份，段多时启动慢。建议惰性 + mmap。
- `Meta` 打开时重放全部 tag 条目，每条一次 `make([]byte, tagLen)` + `string()`（`table_meta.go:257,287`）——100 万 tag 启动分配风暴。建议快照格式（排序字符串表 + 偏移索引）。
- `InspectBlockIndex` 对最后一段全量解码（见 4.3）。

---

## 5. 内存可控专项设计

### 5.1 账本公式

```
RSS ≈ T × (E + S)               // tag 数 × (编码器 + 外壳/字典)
    + P × K                     // 在飞点数 × 每点字节（数字 40、字符串 40+len）
    + B × 80                    // 块数 × (内存索引 40 + 磁盘索引/头 40)
    + C                          // 查询缓冲 + reader 缓冲 + 解码scratch
    + W                          // WAL 解码镜像（若保留）
```

用当前实测值代入（10 万 tag、64MB WAL、全活跃）：

| 项 | 当前 | 第一批+共享工作区后 | 目标（含 C/D/B1） |
|---|---:|---:|---:|
| 编码器 T×(E+S) | ~390MB | ~130MB | ~60MB（+LRU 淘汰后可控） |
| WAL 镜像 W | ~90–185MB | 同左 | 0（单副本）或 ≤32MB（预算） |
| 块/索引 B×80 | ~20MB | 同左 | ~2MB（合并后块数降 10×） |
| 查询/缓存 C | ~20MB | 同左 | ≤32MB（预算） |
| **合计** | **~600MB**（64MB WAL；8MB WAL 实测 522MB `[测]`） | **~270MB** | **~130MB** |

### 5.2 水位策略（可直接照做）

| 组件 | 70% 水位 | 85% 水位 | 95% 水位 |
|---|---|---|---|
| WAL 镜像 | 最旧文件切 CloseBuffer | 全部切 CloseBuffer（代价：查询走文件重读） | 拒绝新写入批次 |
| 编码器 | 淘汰 LRU 冷编码器（先 glow 出块） | 提高 `denseSeriesEncoderWarmupPoints`，新 tag 不预热 | 拒绝新 tag |
| 索引 | 淘汰冷段 `tagBlocks` | 冷段 `FileIndex` 整体淘汰（下次用时重载） | 查询返回明确的资源错误 |
| 查询 | 结果 chunk 池收缩 | `MaxQueryPoints` 降到默认值一半 | 拒绝 >N 点物化查询 |

### 5.3 必须暴露的指标（做预算的前提）

1. 每类字节数：`ingest_bytes`、`wal_cache_bytes`、`encoder_bytes`、`index_bytes`、`query_bytes`
2. 每 tag 字节：`bytes_per_active_tag`（盯住 1.3KB 这个常数）
3. 结构效率：`points_per_block`、`index_bytes_per_point`、`wal_bytes_per_point`
4. 读放大：`decompress_count_per_query`、`scanned_points / returned_points`
5. 干扰：`flush_pause_p99`、`write_wait_on_flush_total`、`gc_cpu_fraction`

有了这些，"内存利用率"才从口号变成可回归的指标。

---

## 6. 优先级路线图

### P0（1–2 周，低风险，收益已实测）

| # | 动作 | 收益 | 验收 |
|---|---|---|---|
| 1 | 落地审计第一批（lazy simple8b + 单 delta 快路径、adapt schema 惰性、BlockFile 单槽块缓存、扫描判据 `&&`） | **-2.5KB/tag；编码 2–7×；解压 8:1 → 1**；10 万 tag 常驻 -215~260MB `[测]` | 逐字节兼容测试；`B/op`、`allocs/op` 不升；`go test ./... -race` |
| 2 | 落地 `simple8b-round` 共享时间戳工作区 | 10 万 tag 吞吐 3.3–5.5×，常驻再 -215MB `[测]` | 互读矩阵（基线与候选双向）+ 1 万 tag 场景 p95 不退化 |
| 3 | server 三个 OOM 点（每表 50k 缓冲、internMap 预算、body 上限） | 消除单请求 OOM | 单请求万表压测；`retained_MiB` |
| 4 | `blockData` 顺序读修正（4B 前缀合并读）+ 查询入口 `QueryLatest` 不 flush + `MaxQueryPoints`/`QueryTimeout` 默认非 0 | 每块少一次 syscall；消除轮询型查询的写放大 | 解压/读次数计数基准；轮询 QueryLatest 时 WAL 批次数 |
| 5 | `otherBuffers` 增量分配（审计 2.1） | 跨批 tag 内存下降 | `secondary_series` 与 `retained_delta_MiB` |

### P1（1–2 月，中等风险，需要设计）

| # | 动作 | 收益 |
|---|---|---|
| 6 | 字节预算 `MemoryManager` + 水位降级 + 指标 | 内存从"不可控"变为"有预算、可降级" |
| 7 | 块粒度治理：块点数上限（4096）、块内 min/max 小索引、段内块数上限 | 高基数块数/内存/读放大同时下降 |
| 8 | WAL 读缓存单副本（B1）或序列化页 + 偏移目录（B2） | 在飞内存 -50%~70%，去掉 per-chunk map 索引补丁 |
| 9 | 索引：`.idx` 变长编码、`tagBlocks` 惰性/淘汰、reader 缓存全局 LRU+字节预算 | 常驻索引可控；并发查询不再 miss 风暴 |
| 10 | 读路径：块 arena、列投影 + 谓词下推、结构体行缓冲复用、解码器大缓冲裁剪 | 大结果查询峰值降 3–5×，条件查询 CPU 降一个量级 |
| 11 | 锁与可见性：flush 短锁发布 + 段版本引用计数；`CreateColumn` 脱 `flushMute`；Meta pending/fsync 分锁 | 消除"慢查询阻塞写"和"flush 阻塞新建 tag" |

### P2（季度级，架构改造）

| # | 动作 | 收益 | 风险 |
|---|---|---|---|
| 12 | 后台合并（段级 + 块级）+ 时间分区 | 块密度提升，索引与读放大数量级下降；过期变成整分区删除 | 写放大、CPU、崩溃一致性、旧格式兼容 |
| 13 | WAL 页级压缩 + 可配 `SyncMode`（group commit） | 落盘与写放大 2–4× 下降；掉电语义可选 | 恢复路径、压缩 CPU |
| 14 | G1 类型特化缓冲（float/int/bool SoA + delta ts） | 每点 40B → 8–16B，零指针，GC 扫描大降 | 引擎内部改动面大 |
| 15 | G2 列式 v2 存储 / mmap 索引 | 百万级 tag 可行 | 独立项目 |

---

## 7. 不建议做的事

1. **只放大 `maxWALTagIndexBytes`**：实测证明问题不是预算不够，而是 per-chunk map 结构太贵；放大只是把拐点往后推。`[测]`
2. **把所有 `make([]T, 0, n)` 改成 nil**：把 O(1) 分配换成 O(log n) 次扩容拷贝；只对"证明从未使用"的预分配做（如 adapt 的 schema 三切片）。
3. **缩小 `QueueSize` 换内存**：审计已指出样本不足以支撑，且会改变背压语义；先做 per-tag 瘦身。
4. **为了省内存把 WAL 缓存整体关掉（CloseBuffer=true）**：读侧会退化到每查询 10 万次分配、470KB/op 的量级（审计实测），应该做"按文件降级 + 预算"，而不是全局关。
5. **在引入引用计数之前缩短 `queryMute` 范围**：现在的删除路径（`truncate`/`removeOrphanedFiles`）完全靠这把锁保护，先做版本化再做锁优化。
6. **单点写入每点 fsync**：边缘设备的 flash 寿命和写吞吐都受不了；用 group commit + 可配策略。

---

## 8. 验收方法（针对 Windows 噪声）

仓库既有审计已经踩过这个坑：同机同代码单轮 ns/op 波动可达 3×。建议统一门槛：

- **确定性指标优先**：每 tag 常驻字节（GC 后 HeapAlloc 增量）、`B/op`、`allocs/op`、每块解压次数、`points_per_block`、`index_bytes_per_point`。
- **吞吐**：同窗口交替 A/B、每配置 ≥3 对、取中位数；不接受跨窗口单轮比较。
- **正确性**：旧写新读 / 新写旧读双向互读矩阵（含 singleton、RLE、raw、边界 delta 数、跨 Reset）；`-race`；崩溃恢复。
- **回归哨兵**：10 万 tag / 1 万 tag / 单 tag 三档 + 五种值类型 + 规则/抖动时间戳。

---

## 附：本报告的代码证据索引

- 写批处理：`tsdb/write_batcher.go:207-245,371-434,440-510`、`tsdb/write_batcher_buffer.go:32-52,56-70`
- WAL：`tsdb/file_wal.go:43-49,73,84-132,140-194,497-586,656-666,770-816,833-917`
- flush/表：`tsdb/table.go:92,152-344,354-356,462-500,502-566,569-587`
- 列/段：`tsdb/column.go:46-67,88-124,127-211`、`tsdb/segment.go:19-43,90-163,313-383,385-423`
- 索引：`tsdb/segment_index.go:11-37,52-123,165-192`
- 块文件：`tsdb/block_file.go:19,679-733,221-259,331-371`
- 读路径：`tsdb/point_iter.go:106-138,802-877,909-931`、`tsdb/segment_reader.go:90-140,205-237`、`tsdb/point.go:41,62-168,223-239,321-352`
- server：`server/ingest.go:19-23,46,119-204`、`server/line_protocol.go:539-547`、`server/helpers.go:29-31`、`server/handlers_write.go:23-47,69`、`server/writer.go:83-112`

既有审计（本报告引用的实测数据来源）：

- `docs/performance-audit-2026-09-11/REVIEW-2026-09-11.md`（编码器惰性化、块缓存、扫描判据、WAL 索引覆盖率的 A/B 与字节流一致性）
- `docs/write-performance-2026-11-05/BOTTLENECK.md`（高基数写入的阶段计时与 GC 归因）
- `docs/write-performance-2026-11-05/simple8b-round/README.md`（共享时间戳工作区的 176 进程矩阵）

开源参考：

- VictoriaMetrics 存储引擎（in-memory part、每 block 最多 8K 点、合并）：<https://www.victoriametrics.com.cn/docs/ops/dbengine/>
- Prometheus 存储（head/block/compaction/索引）：<https://prometheus.io/docs/prometheus/latest/storage/>
- InfluxDB 存储引擎（WAL/cache/TSM/compaction）：<https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/>
- QuestDB 存储模型（时间分区 + 列式）：<https://questdb.io/docs/concept/storage-model/>
- ClickHouse MergeTree（part/merge/稀疏索引）：<https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree>
