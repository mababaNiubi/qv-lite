# 固定预算写入验证（2026-11-05）

后续对照实测了 GC、逻辑块密度、刷段各阶段和修正后的持续乱序负载。[瓶颈诊断与优化顺序](BOTTLENECK.md)

本轮以 **1 万以上 tag** 为主要负载，验证多 WAL 是否值得引入，同时检查高基数内存和完整写入吞吐。结论：**不能直接把一组 WAL 复制为多组；本轮也没有证据证明某个性能候选在所有场景下都不退化。** 因此生产代码没有接入多 WAL，也没有默认启用下述编码器/缓冲复用候选。

## 已保留的生产修复

`WriteBatch` 原先在追加完整个调用方批次之后才检查背压；存储停滞时，一个巨大批次可以绕过活动缓冲水位。现在每 `MaxBatchSize` 点检查一次，普通小批仍只检查一次。测试在存储完全停滞、1/4 个并发调用方各输入 10 万点时验证活动点数不超过 `2 × MaxBatchSize + writers × MaxBatchSize`。

批次在等待期间遇到关闭或后台错误时，返回准确的已接受前缀数量。该数量是接受到内存的点数，不是已持久化数量；批次不承诺原子提交。输入校验失败仍在追加前返回零。

此修复限制的是引擎活动点数，**不是进程字节上限**：调用方输入、字符串/结构体负载、历史 tag 元数据、每 tag 编码器、冻结队列和 WAL 缓存仍需单独预算。

## 测量口径

- Windows amd64、Go 1.26.5、`GOMAXPROCS=8`，本机约 32 GiB 内存。
- 所有版本使用相同的 WAL 8 MiB/文件、最多 2 文件、16 个 ingest shard、4096 点批阈值、queue=2、5ms 定时触发、异步刷段。
- `GOMEMLIMIT=512MiB` 是运行时软目标，GOGC 使用默认设置；不是硬限制，无法回收仍被引用的 tag 状态。Go 官方也明确区分软内存目标与实际活跃内存：[GC guide](https://go.dev/doc/gc-guide#Memory_limit)。
- 主矩阵每场景 50 万点、同一数据库连续 3 轮；新增 tag 场景每轮 10 万个新 tag，最终累计 30 万 tag。已有 tag 在计时前各写 1 点并刷段；未将它称为完全预热。
- 分别记录接受完成、WAL worker 可见、所有段提交完成时间。测试显式封口最后一个未满 WAL 再排空，不能把普通 `Close` 当作全部段完成。
- WAL 可见只代表写到 OS，不是每批 fsync。不能用本结果与另一数据库的同步持久化吞吐直接比较。
- 10ms 采样 Go heap；常驻指标是 GC 后堆减去输入 fixture 基线。不是 RSS、精确峰值或 OS 页缓存大小。每轮额外执行 GC 的耗时在计时外，各版本一致。
- 并发场景按 tag 分配 writer，保持每 tag 顺序；2% 晚到与单调不等间隔单独测试。字符串约 100B；结构体为固定 float/int/bool 三字段。输入按小批生成，没有预建全部待写点。
- 混合场景只有 12 次查询，足以暴露可见性屏障/刷段交互，但不足以作为生产查询 p95 的统计保证。写批 p95 以调用完成时间计，不表示持久化延迟。

覆盖 12 个场景：单 tag 对照、10k/100k tag、持续新 tag、4/8 writer、90% 写入集中于 1% 热 tag、2% 晚到、间隔抖动、字符串、结构体、混合读写。另有单 tag 占 90% 的 WAL 热点微基准；两种热点口径不同。

## 多 WAL 实验

`BenchmarkWALPartitionExperiment` 使用 10 万个已有 tag、每轮 4 万点，比较 1/2/4/8 个独立 worker。总 WAL generation 预算固定 16 MiB，备用读缓存保留预算合计 12 MiB，队列总槽位 8，仅允许一轮输入在途。

这里的预算不等于实际 heap：解码缓存、批次超量、worker 序列化缓冲和 Go runtime 仍会产生额外占用。实验直接丢弃完整 WAL，**不含 Meta、段编码/提交、查询、恢复或 fsync，绝不能当作数据库端到端吞吐**。

全局 tagCode 状态数组容量是确定性测量：

| WAL 组数 | 全局 tagCode 状态 | 实验性组内编号状态 | 均匀写入，全局编号，百万点/s | 单 tag 90% 热点，全局编号，百万点/s |
|---:|---:|---:|---:|---:|
| 1 | 6 MiB | 6 MiB | 16.02 | 13.03 |
| 2 | 12 MiB | 6 MiB | 22.77 | 10.96 |
| 4 | 24 MiB | 6 MiB | 21.59 | 9.38 |
| 8 | 48 MiB | 6 MiB | 19.59 | 9.34 |

吞吐为 30 轮/次、重复 3 次的中位数。局部编号实验也存在明显波动，甚至 1 组的两个等价编号路径读数不同，因此不能把表内百分比当作稳定加速承诺。可靠结论是数组放大真实存在、组数增加没有持续扩展、热点限制仍在。局部编号只是微基准算术映射，未实现持久化格式迁移。

原始记录：[wal-partitions.txt](evidence/wal-partitions.txt)，结构化结果：[wal-comparison.json](evidence/wal-comparison.json)。

## 内存候选与未通过的性能门槛

`lean` 候选仅在需要 packed 时间戳时创建 simple8b 编码器；singleton 保持原有字节格式；标量 tag 不预建结构体 schema/scratch 数组，第一次 map 时按原容量初始化。`reuse` 在此基础上，让不重叠的稀疏 generation 重用内嵌缓冲，重叠时才分配备用缓冲。二者均通过 overlay 保留，未默认启用。

主矩阵第三轮的 GC 后引擎常驻堆：

| 场景 | 原实现 | lean 候选 | reuse 候选 |
|---|---:|---:|---:|
| 10k tag | 75.8 MiB | 49.3 MiB | 49.0 MiB |
| 100k tag | 522.1 MiB | 252.0 MiB | 215.5 MiB |
| 每轮新增 100k、累计 300k tag | 1317.0 MiB | 497.4 MiB | 497.5 MiB |
| 8 writer、100k tag | 522.4 MiB | 252.0 MiB | 216.6 MiB |
| 字符串、10k tag | 103.4 MiB | 86.6 MiB | 86.3 MiB |

纯 ingest 的确定性稀疏复用实验（100k tag × 8 轮、无重叠 generation）中，备用描述符从 **48,000,000 B 降为 0**，GC 后存活堆增量从 **75,823,232 B 降到 23,023,696 B**。该实验不包含 Meta/WAL/编码器，不能当作整个数据库占用。[基线](evidence/baseline-memory.txt)、[候选](evidence/reuse-memory.txt)。

内存效果清楚，但吞吐门槛尚未通过。主矩阵测到高基数显著加速，也测到部分字符串/结构体/混合场景变慢；随后对六个疑似退化场景执行 100 万点 × 3 轮、基线/lean/lean/基线交替复测，仍存在较大波动。尤其普通乱序运行出现慢轮次，而单独 CPU/阻塞剖析时基线和 lean 的稳定轮段提交时间分别约 332/344ms 与 328/321ms。不能只挑后一组宣称全面提高，也不能从当前测量推断慢轮次的唯一根因。

因此这些候选的生产采用门槛仍是：在可控运行环境下，既有 tag/新 tag、单调/乱序、标量/字符串/结构体、不同并发与混合读取均无稳定退化，并满足目标内存预算。本轮没有把内存下降直接换算为生产吞吐保证。

完整主矩阵：[baseline](evidence/baseline-matrix.txt)、[lean](evidence/lean-matrix.txt)、[reuse](evidence/reuse-matrix.txt)。交替复测保存在 `evidence/*-confirm-*.txt`；`summarize.mjs` 重新计算每个文件的中位数，保留原始轮次。

## 瓶颈判断与下一步边界

1. 高基数首先需要压缩每 tag 的常驻状态；固定 WAL 大小并不能限制这部分。纯 WAL 追加能力远高于本轮完整高基数吞吐，不能把所有退化归因于 WAL 文件数。
2. 当前单表仍有单 WAL worker、共享 Meta 注册/持久化、串行段事务、整表 query/flush 屏障。只拆 WAL 会把瓶颈留在后续阶段。
3. 乱序 CPU 样本中，`appendPoint` 累计约 18%、`WriteRuns` 约 13%、批次准备约 5%，同时存在排序、值编码和 zstd 成本。它是单个乱序负载的采样，不能外推成全系统固定占比。[CPU](evidence/lean-late-cpu-top.txt)、[阻塞](evidence/lean-late-block-top.txt)。
4. 如果后续推进分区，需要统一预算 ingest 活动/冻结数据、WAL 解码缓存、去重状态、flush 临时空间和索引；还要保留每 tag 顺序、Meta 先于引用 WAL 持久化、查询可见性与独立回收水位。
5. 没有执行其他数据库对照、服务端 HTTP 压测、小时级持续负载或故障注入；不能据此宣称比其他数据库生产性能更强。

## 复现

在仓库根目录串行运行，避免同时跑其他性能负载：

```powershell
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant baseline -Mode matrix
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant lean -Mode matrix
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant reuse -Mode matrix
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant current -Mode wal
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant baseline -Mode memory
./docs/write-performance-2026-11-05/run-benchmarks.ps1 -Variant reuse -Mode memory
node ./docs/write-performance-2026-11-05/summarize.mjs
```

可通过 `-Points`、`-Rounds`、`-Scenarios`、`-MemoryLimit` 调整。脚本会重建绝对路径 overlay，缓存和测试二进制放在已忽略的 `.gocache/`、`bin/` 中。脚本的 `baseline` 会覆盖原始内部批次接口及对应测试快照；`current` 是最终生产改动，`lean/reuse` 是性能候选。错误前缀计数修复是在性能矩阵之后补充的，影响错误路径的返回语义；重新执行脚本会包含该修复。

正确性覆盖包含大批次停滞水位、部分接受计数、跨子批所有点/值/顺序、generation 所有权和时间戳 wire compatibility。最终完整回归记录见 [final-tests.txt](evidence/final-tests.txt)，竞态检测记录见 [race.txt](evidence/race.txt)。

## 乱序负载勘误

早期 `late2pct_tags10000` 每写 50 个点就将一个时间戳提前 30 秒。由于轮询周期是 10,000 个 tag，每一圈都选中相同的 200 个 tag，它们各自的后续时间戳仍然单调递增。与预热点比较，首轮全量测试只有前 3 圈共 600 个点落后于同 tag 的最大时间戳，随后各轮为零。因此，原始矩阵、交替复测和原乱序 CPU/阻塞剖析中的该场景描述的是这项固定偏移负载。评估生产持续乱序成本时请使用修正后的数据。

修正后的发生器在每圈轮换被延迟的 tag。测试在计时外按写入顺序重放实际输入，从各 tag 的预热时间戳开始，跨轮保留其已见最大时间戳。新结果包含 `input_late_points` 和 `input_late_fraction`，可与旧记录区分。标准 10,000 tag、每轮 500,000 个点时，每轮须有恰好 10,000 个时间戳落后于本 tag 先前最大值，100 万点的配置须有 20,000 个。上述勘误仅涉及该场景。
