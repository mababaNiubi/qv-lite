# 时间戳 simple8b 工作区复用验证

在 512 MiB Go 内存软目标下，10 万个活跃 tag 的五类负载都减少了约 215–219 MiB 的 GC 后常驻堆。浮点、整数、布尔和结构体的完整写入吞吐提高明显，字符串收益较小且有反向样本。1 万 tag 的吞吐结果和部分场景的进程工作集峰值未达到全面启用的条件。共享工作区保留在实验补丁中。[候选补丁](candidate.patch) · [完整汇总](evidence/summary.json)

## 单变量与正确性

基线保留每列独立的 simple8b 编码器。候选由同一张表的串行段写入任务按需复用一份工作区，完成 packed 编码后，时间戳字节已复制到列自己的输出切片。各列保留各自的时间戳、最小时间和输出字节。独立使用 `NewTimeEncoder` 的调用者仍有自己的编码器。超过 32,768 个 delta 的 packed 块使用一次性工作区，避免大块扩大长期保留的缓冲。值编码器、打包窗口、RLE/raw 选择、WAL、刷段事务和持久化格式均沿用同一实现。

互读测试先发现了基线中与时间戳无关的问题。`PointDiskPack` 会复用布尔解码器，旧 `BooleanDecoder.SetBytes` 会把上一块的读取游标带入下一块。独立回归用例在旧代码中从第二块解出了 0 个值，预期 1 个。修复在装入新块前清空解码器状态。两组二进制共同使用此读侧修复，写入对照仍只有时间戳工作区这一项差异。[修复前的回归记录](evidence/compatibility/before-bool-fix.txt)

显式类型表和自适应表各测了浮点、整数、布尔、字符串和三字段结构体。基线写、候选读，以及候选写、基线读，都逐点核对时间戳和值。每份库含两批已封口的段，以及留在末尾 WAL 中待重开的点。每份 manifest 包含 80 个实际段内时间戳块，覆盖单点、RLE、raw、239/240/241 和 481 个 delta，以及超过工作区保留阈值的大块。两种 schema 和两个写入方向产生的 8 份 manifest 的 SHA-256 均为 `598315E08E02FBD70EB882293B8C3C8941B3BC6AD06ED466626DA61FE0A2B42F`。这覆盖正常关闭后的重开和 WAL 恢复。故障注入属于另一项测试。[互读证据](evidence/verification/fixture-adaptive-shared-read-baseline.txt)

基线和共享候选均通过 `go test ./...`。候选的定向 `-race` 检查覆盖多表同时刷 packed 时间戳、并发写入查询、异步刷段、编码器和批次背压。[基线测试](evidence/verification/baseline-suite.txt) · [候选测试](evidence/verification/Suite.txt) · [竞态检测](evidence/verification/Race.txt)

## 10 万活跃 tag

下表是相同点集按 tag 轮询写入的结果。倍率 1.00× 表示吞吐持平。吞吐计时包含接受、WAL worker 排空、封口尾 WAL 和所有段提交。每个进程连续测两轮，按总点数除以总用时计算该进程吞吐，再对独立 A/B 对的倍率取几何平均。内存两列是规则采样时各进程的均值。

| 写入的值 | 规则采样吞吐倍率 | 抖动采样吞吐倍率 | GC 后引擎堆，基线 → 共享 | 工作集峰值，基线 → 共享 |
|---|---:|---:|---:|---:|
| 浮点 | 3.34× | 4.45× | 528 → 313 MiB | 423 → 469 MiB |
| 整数 | 4.59× | 4.49× | 568 → 350 MiB | 468 → 507 MiB |
| 布尔 | 3.71× | 5.23× | 511 → 292 MiB | 401 → 410 MiB |
| 字符串 | 1.29× | 1.09× | 846 → 628 MiB | 785 → 744 MiB |
| 结构体 | 4.92× | 5.52× | 612 → 395 MiB | 562 → 535 MiB |

在抖动浮点对照中，GC 平均从每轮 15.57 CPU 秒降到 0.04 CPU 秒。GC 时间跨核累计。结构体在本轮轮询布局下抽样的 packed 载荷比例为 0%，仍获得明显收益，这符合减少常驻工作区、缓解 GC 压力的解释。

字符串的限制不同。每轮 80 万个字符串在轮询布局下形成了 80 万个逻辑块，抽样全部为单点块。共享版本仍保留约 629 MiB 引擎堆，抖动字符串 GC 平均由 41.41 降至 38.91 CPU 秒。四次配对的抖动吞吐变化分别为 +7.5%、−14.6%、+11.9%、+39.3%。同一批点改成每个 tag 连写 8 点后，抖动字符串抽样的 packed 载荷为 100%，两个配对的吞吐分别提高 25.7% 和 14.7%。这两种布局应分别评估。[轮询原始记录](evidence/cyclic/measurements.jsonl) · [字符串复测](evidence/confirmString100k/measurements.jsonl) · [每 tag 连写 8 点对照](evidence/bursts/measurements.jsonl)

进程峰值和存活 Go 堆是两项不同的指标。规则浮点的存活堆减少约 215 MiB，进程工作集峰值的均值却上升约 46 MiB。若部署对实际进程内存有上限，需要按实际内存指标验收。

## 1 万 tag 和单 tag 对照

1 万 tag 下各类负载的存活堆也下降，吞吐变化没有一致方向。规则字符串四对分别为 −18.1%、+1.7%、−15.1%、−11.7%，合计几何平均约 −11.1%，批写 p95 的汇总由 0.59 ms 升至 0.64 ms。规则浮点最初两对为 −78.5%、−65.8%，复测为 +1.6%、−4.3%。保留了全部轮次，没有据此推断出确定的单一退化原因。[1 万 tag 复测](evidence/confirm10k/measurements.jsonl)

对规则字符串额外保持 512 MiB 软目标，在两版本都设置 `GOGC=off` 的独立诊断中，计时内均为 0 次 GC。三对吞吐变化为 −24.0%、+0.7%、+1.3%。峰值工作集均值约 306/301 MiB，高于默认 GC 设置的 215/201 MiB。数据尚不足以把规则字符串的耗时差异全部归因于 GC。这一组单列，未混入主要对照。[GC 敏感性实验](evidence/gcSensitivity/measurements.jsonl)

单个密集浮点 tag 在规则时间下两对为 +1.4%、−1.4%，在抖动时间下为 +7.6%、−0.3%。该对照没有观察到与 10 万 tag 相同的加速。[单 tag 对照](evidence/dense/measurements.jsonl)

## 测量口径与验收

- Windows amd64，Go 1.26.5，`GOMAXPROCS=8`，主要对照 `GOGC=100`、`GOMEMLIMIT=512MiB`。每表 WAL 8 MiB/文件、最多 2 文件，ingest 16 shard、队列 2、批阈值 4096 点，异步刷段。
- 主矩阵统一使用自适应表、浮点精度 2。字符串从 4096 个约 100 B 的值中选择，结构体是固定 float/int/bool 三字段。先为每个 tag 写一个点并刷段，随后一个调用方按 256 点批量写入，每轮 80 万点。
- 每个载荷使用固定时间原点。规则时间戳按序号等距生成，抖动时间戳按每个 tag 的轮次交替增加 137 ns，保持单调。轮询与连写 8 点只改变到达顺序，每个 tag 的点、值和时间都相同。末轮在计时外从新增逻辑块中均匀抽查至多 256 个时间戳头，区分 singleton、RLE、真正带 delta 的 packed 和 raw。
- 主试验在 1 万和 10 万 tag 下覆盖五种值、两种时间戳。额外覆盖 10 万 tag 连写、单 tag 对照。主要数据共 32 种配置、176 个独立进程，每进程两轮，共 2.816 亿个计时点。每个配置至少两对 A/B，交错运行顺序，1 万 tag 和 10 万轮询字符串增加到四对。另有 6 个 GC 敏感性进程。小样本和主机负载波动限制了倍率的外推。
- GC 后引擎堆为存活堆扣除 fixture 基线，取进程末轮。工作集为每 40 ms 查询 Windows 进程历史峰值，覆盖预热和运行阶段，可能遗漏最后一次轮询之后的增量。p95 是各轮 `WriteBatch` 接受延迟的分位数，报告汇总取进程内中位数再跨进程平均。
- 这次验证的业务负载为本地引擎、短时间、单个写入调用方。多表并行刷段单独检查正确性和竞态。生产值分布、长时间自然刷段、并发 HTTP 客户端、长查询和设备 I/O 仍需在部署环境复测。

建议保留候选，先以真实工作集上限和批写 p95 复核 1 万 tag 规则字符串，以及 10 万 tag 规则浮点/整数的进程峰值。10 万 tag 长字符串还需要分析逐 tag 字符串状态和每点一个逻辑块的成本。默认实现不应仅依据高基数浮点的倍数做决定。

```powershell
# 在仓库根目录依次运行；新的性能测量请指定新的 RunId。
$probe = './docs/write-performance-2026-11-05/simple8b-round/run.ps1'
& $probe -Mode Verify -RunId recheck
& $probe -Mode Matrix -UseBuilt -RunId rerun-cyclic
& $probe -Mode Matrix -UseBuilt -Cardinalities @(100000) -Layouts @('burst8') -RunId rerun-bursts
& $probe -Mode Suite -UseBuilt -RunId recheck
& $probe -Mode Race -UseBuilt -RunId recheck
node ./docs/write-performance-2026-11-05/simple8b-round/summarize.mjs
```

候选仅通过 `go test -overlay` 编译。复现脚本从当前生产源码复制三个文件到忽略的 `bin/` 目录，再应用补丁。每个性能进程的原始记录保存在 `evidence/<RunId>/measurements.jsonl`。计时版本的 SHA-256 记录在 [performance-binaries.json](evidence/performance-binaries.json)。
