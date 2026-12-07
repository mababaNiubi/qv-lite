# 生产编码优化与复测方案

## 本次改动

- 时间戳大块沿用当前 Simple8b 格式。大于 240 个差值时，编码器在原差值数组上逐个字打包，向 Simple8b 传入与流式编码相同的 240 值观察窗口。小块走现有的共享工作区。重开段文件时使用当前的时间戳解码器。
- 浮点自动精度缓存直接保存 `float64`，达到最大精度后跳过后续小数位探测。XDMI 位写入一次提交同一个字段的剩余位。保留精度、取整、标记和字节序。`CreateTable` 会把表级 `FloatPrecision=0` 转换成 4，`-precision 0` 单独测量编码器的自动精度实现。
- 直接用 `simple8b.EncodeAll` 的方案在长串重复差值上与旧流式输出不同。例如 65,536 行的测试块由 16,913 B 变为 19,169 B。最终代码沿用相同窗口并通过逐字节校验。

## 数据与记录

| 文件 | 内容 |
| --- | --- |
| [workloads-seed42.zip](../../../../cmd/tscompressbench/testdata/workloads-seed42.zip) | 61 份合成单列 CSV，每份 2 × 4,097 行。`manifest.json` 记录各列类型、行数和 CSV SHA-256 |
| [通用场景](BENCHMARK_PROTOTYPE.md) | 时间戳、整数、浮点、稀疏数据和边界值 |
| [应用场景](APPLICATION_RESULTS.md) | 空调、温度、股票、正弦、趋势、电力、报警及复测结果 |
| [时序压缩扩展场景清单](SCENARIO_MATRIX.md) | 按值的变化和采样形态去重，覆盖 IoT 及其他时序，列出反例和留出方式 |
| [生产 A/B 记录](../../../../cmd/tscompressbench/evidence/production-ab.json) | 逐场景的编码体积、编码及解码时间、编码字节与解码值的 SHA-256 |

CSV 每行一个字段。`\N` 表示 NULL，`""` 表示空文本，浮点 `bits:` 记录特殊 IEEE-754 位模式。`-rows 4097` 重放原始分块。应用曲线可用相同种子生成更长序列或按相同前缀重新切块。压缩包中共 499,834 行，61 份 CSV 的 SHA-256 已逐一与清单核对。

```powershell
Expand-Archive -LiteralPath ./cmd/tscompressbench/testdata/workloads-seed42.zip -DestinationPath ./bin/compression-fixtures
go run ./cmd/tscompressbench -csv ./bin/compression-fixtures/app_grid_current_waveform.csv -type float -rows 4097 -precision 3
go run ./cmd/tscompressbench -rows 4097 -blocks 2 -seed 42 -export ./bin/compression-fixtures-regenerated.zip
```

## 验收步骤

### 分层编码矩阵

`TestLayeredBlockFileProbe` 重放全部 24 种应用场景，再加混合精度、稀疏毛刺、白噪声和同一列连续切换工况，共 28 种。默认种子 42，每场景连续生成三个块，分别测 127、4,097 和 16,384 行。同批值及时间戳分别走当前编码和候选，经过生产 Zstd 与 64 KiB `BlockFile` 写入临时 `.tsb`。重开后核对 CRC、时间戳、行数、NULL 和精确值位模式。带 NULL 的温度故障例使用各方案共用的位图和连续有效区间载荷，区间起点重置预测。整数周期固定为合成波形的 64 行，三个正弦样本都用 173 行的 XOR 历史距离作为对照。阈值、子块和历史距离均为实验参数。

| 对照路线 | 关注的共性 |
| --- | --- |
| 当前编码、状态字典单字节 ID、字典游程 | 同一状态持续多久，ID 重复排列是否更易被 Zstd 匹配 |
| 现有整数编码、整数刻度加浮点修正、仅精确刻度 | 刻度命中率，块基值 / 一阶 / 二阶差，孤立宽残差与浮点尾数修正 |
| XDMI 前尾分流、原值逐行和字节位面、局部选路 | 同时比较尾数恢复、字节排列、原样回退和目录的成本 |
| 周期整数残差、周期 XOR、无周期的局部预测 | 首周期种子的摊销、同相位残差宽度、非整周期和噪声的影响 |

```powershell
$env:QV_LAYERED_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestLayeredBlockFileProbe$' -count=1 -v
go test ./cmd/tscompressbench -run '^TestLayered(TickRoundTrip|NullablePeriodAndStates|RouterRoundTrip)$' -count=1 -v
Remove-Item Env:QV_LAYERED_PROBE,Env:GOMAXPROCS
```

可用 `QV_LAYERED_PROBE_SEED=137` 换种子，或用 `QV_LAYERED_PROBE_ROWS=4097,16384` 限定块长。用 `-run 'TestLayeredBlockFileProbe/app_grid_.*waveform/16384'` 只跑电压、电流瞬时波形。每条 `ZSTD_COOP` 记录一阶段值字节数、Zstd 输入与输出字节数、实际 `.tsb` B/行、Zstd 和两阶段的每行成本、物理帧数、匹配序列数和字面量。计时在内存中逐帧重放与落盘相同的输入。[探针代码](../../../../cmd/tscompressbench/layered_probe_test.go) · [完整结果](../../../../cmd/tscompressbench/evidence/layered-blockfile-probe.txt) · [设计与可逆流程](../storage/SEGMENT_FORMAT_DESIGN.md#按数据特征逐层提取共性)

种子 42 的完整矩阵覆盖 84 个场景与块长组合，共 654 组实际文件对照，重开验证全部通过。下表采用 16,384 行逻辑块。CPU 是 Windows amd64、`GOMAXPROCS=1` 的进程 CPU 周期中位数，计时覆盖阶段一、组帧、CRC 和 Zstd。

| 场景和候选 | 当前 → 候选，B/行 | 当前 → 候选，两阶段周期/行 |
| --- | ---: | ---: |
| 空调模式标签，字典游程 | 0.068 → **0.016** | 226.86 → 183.61 |
| 含噪频率，精确整数刻度加现有整数编码 | 1.076 → **0.491** | 223.19 → 92.03 |
| 电压波形，4,096 行周期整数残差 | 1.964 → **0.519** | 323.41 → 206.92 |
| 电流波形，4,096 行周期整数残差 | 2.120 → **1.189** | 251.94 → 189.05 |
| 整周期正弦，周期 XOR | 0.836 → **0.035** | 495.87 → 61.37 |
| 混合精度，整数刻度加本行修正 | 4.155 → **1.005** | 579.18 → 222.76 |
| 连续变工况，512 行子块选路 | 2.994 → **2.335** | 500.77 → 151.88 |

混合精度的 XDMI 前尾分流为 1.091 B/行和 108.59 周期/行，整数刻度加修正继续缩小文件时花了更多编码周期。连续变工况中固定走整数刻度加修正为 2.730 B/行，分块选路利用了工况集中在各时间段的特征。干净温度保留当前编码的 0.010 B/行。白噪声直接逐行用 8.011 B/行和 41.86 周期/行，按原值字节位面排列则用 7.348 B/行和 358.13 周期/行。网关的路线选择需要同时看文件字节和编码预算。[种子 42 完整结果](../../../../cmd/tscompressbench/evidence/layered-blockfile-probe.txt)

种子 137 在表中七个场景重跑了 61 组长块对照，均通过重开校验。电压和电流的 4,096 行周期残差分别为 0.519 和 1.190 B/行，混合精度的刻度加修正为 1.006 B/行。电流周期残差从种子 42 快于当前编码，变为种子 137 的 297.62 对 236.63 周期/行，落盘体积收益在两个种子上均出现。[种子 137 复测](../../../../cmd/tscompressbench/evidence/layered-blockfile-seed137.txt)

### 按数据特征定标与留出块验证

`TestProfiledZstdSelection` 按连续窗口的基数、驻留、刻度回转及残差特征筛选候选。周期由样本搜索获得。种子 42 和 137 各重放 28 个场景，每个场景有三个连续的 16,384 行块。第一个块用于定标，在两阶段 CPU 不超过同块当前编码 110% 的候选中选择 `.tsb` 最小的一条。余下两块用于验证，选路条件锁定后才测留出块。另报告在留出块候选中按同一预算得到的最小体积，作为本次候选范围内的参照。

```powershell
$env:QV_PROFILED_ZSTD_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestProfiledZstdSelection$' -count=1 -v
$env:QV_LAYERED_PROBE_SEED = '137'
go test ./cmd/tscompressbench -run '^TestProfiledZstdSelection$' -count=1 -v
Remove-Item Env:QV_PROFILED_ZSTD_PROBE,Env:QV_LAYERED_PROBE_SEED,Env:GOMAXPROCS
```

`SELECTION` 行依次记录场景、候选数、定标路径、留出块预算内最小路径，之后是当前编码、旧选路、定标路径、留出块预算内最小值的 `.tsb` 字节数，最后是前三条路径的两阶段每行成本和留出块预算。计时口径与分层矩阵相同。定标本身的候选搜索在离线运行。正式运行需以测点或负载为单位缓存定标结果。[定标探针](../../../../cmd/tscompressbench/profiled_zstd_probe_test.go)

| 留出块种子 | 当前编码总字节 | 旧的子块选路总字节 | 定标路径总字节 | 相对旧选路节省 |
| --- | ---: | ---: | ---: | ---: |
| 42 | 1,432,855 | 919,604 | 862,361 | 6.22% |
| 137 | 1,444,872 | 920,212 | 858,226 | 6.74% |

两轮的 56 个场景对照均通过重开验证，52 个场景的选择达到留出块候选在该 CPU 预算内的最小体积。种子 42 的空调标签是一次预算超限，定标选择游程，实际为 205.21 周期/行，留出块预算是 196.85。定标预算应用于配置和场景相近的后续块，真实上线还需要滚动成本校验，在成本持续超过预算时回到更轻的路线。[种子 42](../../../../cmd/tscompressbench/evidence/profiled-zstd-seed42.txt) · [种子 137](../../../../cmd/tscompressbench/evidence/profiled-zstd-seed137.txt)

用种子 42 的留出块比较同一个识别出的电流周期。把“例外存完整残差”改为“低字节留在主流、仅高位进补丁”，一阶段值载荷从 61,168 降至 43,843 B，Zstd 序列从 3,069 降至 405 条，实际文件从 38,852 降至 38,308 B，两阶段从 188.64 降至 104.73 周期/行。该布局改变后字面量增多，序列减少和更小的输入抵消了这项开销。含噪趋势的同类对照里，一阶段从 34,242 降至 33,843 B，但原有 120 条序列变为 0，实际文件从 27,362 升到 34,042 B。这两组对照说明低位保留和补丁宽度属于应由真实帧定标的选项。[高位补丁配对记录](../../../../cmd/tscompressbench/evidence/profiled-zstd-seed42.txt)

### 噪声前置分流对照

`TestNoisePrefilterBlockFileProbe` 使用相同数据比较原选路、预测前刻度与毛刺分流后选路、已有二阶残差 PFOR、预测前毛刺分流后再做同一 PFOR。前置分流用连续窗口内的局部步长估计噪声，改变的每一行保存行距和原始位 XOR 修正。NULL 共用位图并按有效区间重启。输出的 `NOISE_PROFILE` 记录各块最大连续有效区间里的精度修正、毛刺数及分流前后的特征，文件对照使用所有区间。

```powershell
$env:QV_NOISE_PREFILTER_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestNoisePrefilter' -count=1 -v
$env:QV_LAYERED_PROBE_SEED = '137'
go test ./cmd/tscompressbench -run '^TestNoisePrefilter' -count=1 -v
Remove-Item Env:QV_NOISE_PREFILTER_PROBE,Env:QV_LAYERED_PROBE_SEED,Env:GOMAXPROCS
```

两个种子均生成 11 个场景、每场景 3 个 16,384 行块。所有路线写入真实 `.tsb` 并重开核对时间戳、NULL 和每个有效值的位模式。定向测试另外覆盖负零、NaN payload、持续台阶、截断补丁和多余补丁数据。计时包括前置筛选、值编码、组帧、CRC 和 Zstd。[探针代码](../../../../cmd/tscompressbench/noise_prefilter_probe_test.go) · [种子 42](../../../../cmd/tscompressbench/evidence/noise-prefilter-seed42.txt) · [种子 137](../../../../cmd/tscompressbench/evidence/noise-prefilter-seed137.txt)

| 配对 | 种子 42，B/行 | 种子 137，B/行 |
| --- | ---: | ---: |
| 稀疏毛刺，原选路 → 预测前分流再选路 | 0.208 → **0.065** | 0.203 → **0.065** |
| 稀疏毛刺，二阶 PFOR → 前置毛刺分流 + 同一 PFOR | 0.054 → **0.025** | 0.055 → **0.025** |
| 混合精度，原选路 → 前置刻度分流后选路 | 1.009 → **0.987** | 1.010 → **0.988** |
| 含噪温度、缺失和毛刺，原选路 → 前置分流后选路 | 0.233 → 0.236 | 0.234 → 0.238 |
| 白噪声，原选路 → 前置分流后选路 | 8.019 → 8.019 | 8.019 → 8.019 |

稀疏毛刺的 94 个注入点全部被筛出。旧实验的同一二阶预测曾因这 94 个毛刺产生 282 个越界残差。前置分流让主体保留平顺形状，把修正集中到实际异常行。与同一路 PFOR 比较，种子 42 的两阶段 CPU 从 85.23 增到 168.79 周期/行。与旧子块选路比较，前置分流后选路在两个种子上同时缩小文件并降低本轮 CPU。混合精度有 2,587 行进入刻度修正，体积只下降约 2%，筛选成本须与已有整数刻度修正及 XDMI 前尾分流一起比较。含噪频率的噪声已经落在采集刻度上，前置分流没有提取出新结构。[原二阶残差对照](../../../../cmd/tscompressbench/evidence/stage-one-ablation.txt)

### 通用验收

1. **列块互读。** 用旧版和当前版本编译同一个基准入口，运行 `run-production-ab.ps1`。每个有效用例核对编码字节摘要、解码值摘要、编码体积和变值行数。旧版拒绝非有限浮点的用例须得到同样的错误。对有损精度配置，以旧版解码结果为兼容口径。
2. **磁盘读写。** `TestCompressionRoundTripFromReopenedSegments` 写入 4,097 个值，封口并刷段后关闭数据库。重开数据库，跨段查询一个截断首尾的范围，逐行核对时间戳和浮点位模式。`TestTimeEncoderBulkMatchesStreaming` 覆盖 240 窗口边界、重复差值、十进制时间尺度和 65,536 行大块。
3. **体积与耗时。** 分别记录带 Zstd 和直出，比较采样抖动、频率切换、量化时间戳、短序列、含噪波形和小数浮点。将 `current-none` 理解为相同外层 framing 加直出。计时用同一输入和运行环境，性能数字是热身后的内存编解码，真实写入吞吐另用生产写入矩阵验证。
4. **格式变更的后续试验。** 优先对已知量化精度的活跃浮点列做逐瓦片原型对照。短状态量、平稳温度、干净频率、累计电量和股票整数 tick 分别验收。若接入新磁盘标记，验收需覆盖版本升级、支持范围内的双向互读、混合编码块、旧段重开及损坏块的错误返回。

## 2026-12-03 验证结果

以 `73d7b0f` 为基线。206 组可解码对照的编码字节、解码值摘要和体积均相同。非有限浮点在另外两个对照中均由现有接口拒绝。生产段文件测试刷入 4,097 个点并完成重开查询，逐行验证了时间戳与浮点位模式。

| 16,384 行块，外层 Zstd | 优化前 → 优化后编码 ns/行 |
| --- | ---: |
| 不规则时间戳 | 45.4 → 17.7 |
| 毫秒量化抖动时间戳 | 29.8 → 17.4 |
| 纳秒抖动时间戳 | 75.8 → 61.0 |
| 自动精度两位小数 | 260.8 → 220.4 |
| 比特无损含噪正弦 | 172.3 → 112.2 |

以上是 Windows amd64、Go 1.26.5、`GOMAXPROCS=1` 的内存列块中位数。短块和部分浮点用例的耗时波动较大，压缩体积始终逐字节一致。初版尝试合并解包与前缀和时，部分长抖动块的读取耗时上升。最终版本沿用旧时间戳解码路径。

若目标是继续降低存储体积，可先将已知精度配置为量化源的位数，再比较逐瓦片原型。已按源精度复测的电流波形体积从 2.114 降到 1.262 B/行，含噪频率从 1.072 降到 0.852 B/行，干净频率从 0.196 增到 0.228 B/行。优先用前两类做新格式的上线对照。

## 复现生产 A/B

原方案的尾数擦除、二阶差分、字节位面和 PFOR 有独立的 `BlockFile` A/B。试验使用同种子、同采样块，保存一阶段字节数、实际 `.tsb` 大小、一阶段编解码耗时和补丁数。`ERASE_COVERAGE` 记录配置精度、实际擦除行数和总行数。每个 `.tsb` 重开后核验 CRC、时间戳及原始浮点位模式。混合精度、稀疏毛刺和白噪声由探针中的固定种子生成。[算法、场景及结果解释](../columns/ENCODING_METHOD_AND_EVIDENCE.md#原方案-op-5-与二阶段的独立对照) · [复测记录](../../../../cmd/tscompressbench/evidence/stage-one-ablation.txt)

```powershell
$env:QV_STAGE_ONE_ABLATION = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestStageOne(Ablation|MantissaExactRoundTrip)$' -count=1 -v
Remove-Item Env:QV_STAGE_ONE_ABLATION,Env:GOMAXPROCS
```

### Zstd 联合对照

固定生产 Zstd 参数、64 KiB 物理帧和时间编码，比较 127 行、16,384 行块的当前 XDMI、整型 Simple8b、窄字节残差、位面和其他阶段一输入。探针写实际 `.tsb`，重开后逐条比较原始浮点位模式。计时器在内存重放生产物理帧，逐帧核对输入字节。阶段一加 Zstd 的口径包含值编码、复制组帧、CRC 和外层 Zstd，磁盘、WAL 和 fsync 另测。同一输入也单独重放 Zstd 编码，查看净收益来自哪一阶段。Windows 报进程 CPU 周期，其他平台报单调时钟纳秒。

```powershell
$env:QV_ZSTD_COOPERATIVE_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestZstdCooperativeProbe$' -count=1 -v
$env:QV_ZSTD_PROBE_SEED = '137'
go test ./cmd/tscompressbench -run '^TestZstdCooperativeProbe$' -count=1 -v
Remove-Item Env:QV_ZSTD_COOPERATIVE_PROBE,Env:QV_ZSTD_PROBE_SEED,Env:GOMAXPROCS
```

`ZSTD_COOP` 每行依次为场景、每块行数、编码、一阶段值字节、外层输入字节、Zstd 输出字节、实际 `.tsb` 字节、每行 `.tsb` 字节、仅 Zstd 和两阶段累计的每行成本、物理帧数、匹配序列数、字面量展开字节、独立 RLE 块展开字节及成本单位。[探针代码](../../../../cmd/tscompressbench/zstd_cooperative_probe_test.go) · [种子 42 记录](../../../../cmd/tscompressbench/evidence/zstd-cooperative-probe.txt) · [种子 137 记录](../../../../cmd/tscompressbench/evidence/zstd-cooperative-seed137.txt)

### XOR 位面复测

同一批浮点比较相邻 XOR 的逐行、字节位面和位面布局。额外验证先做可逆尾数擦除、只写非零位面和变更瓦片行数。沿用 Zstd 联合探针的实际写盘、重开逐位比较和相同 CPU 计量口径。[算法与结果](../columns/ENCODING_METHOD_AND_EVIDENCE.md#浮点-xor-后按位面排列) · [落盘记录](../../../../cmd/tscompressbench/evidence/xor-bitplane-probe.txt)

```powershell
$env:QV_XOR_BITPLANE_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^TestXORBitPlane(ExactRoundTrip|Probe)$' -count=1 -v
Remove-Item Env:QV_XOR_BITPLANE_PROBE,Env:GOMAXPROCS
```

### XDMI 前段与尾段分流复测

验证 XDMI 现有精度行为、共同前导省略、独立尾部补丁和 512/4,096 行局部路由。用电压、电流、频率、功率、股票、温度、趋势、正弦、混合精度和连续变工况合成列落盘重开。状态量只统计连续重复率。`FRONT_TAIL_PROFILE` 记录相邻点对数、重复数、指数和符号变化、非重复 XOR 前导至少 16 位与尾零至少 8 位的点对数、试验小数位、浮点行数、最近舍入可恢复行数及其候选裁剪总位数、XDMI 可恢复行数及其候选裁剪总位数。`FRONT_TAIL_ROUTE` 记录测试路线、瓦片总数、启用尾数裁剪的瓦片数、尾部补丁数。[设计与结果](../columns/ENCODING_METHOD_AND_EVIDENCE.md#沿用-xdmi-尾数规则的前段与尾段分流) · [原始记录](../../../../cmd/tscompressbench/evidence/float-front-tail-probe.txt)

```powershell
$env:QV_FLOAT_FRONT_TAIL_PROBE = '1'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^Test(FloatFrontTail(ExactRoundTrip|Probe)|XDMIFrontTailConfiguredPrecision)$' -count=1 -v
Remove-Item Env:QV_FLOAT_FRONT_TAIL_PROBE,Env:GOMAXPROCS
```

### 现有生产编码器对照

```powershell
# 用仓库当前基准入口，分别连接优化前和优化后的三个生产源码文件。
$abRoot = Join-Path ([IO.Path]::GetTempPath()) ('qv-codec-ab-' + [guid]::NewGuid())
New-Item -ItemType Directory -Path $abRoot | Out-Null
$changes = @{}
foreach ($path in 'tsdb/bit.go','tsdb/segment_compression_float.go','tsdb/segment_compression_timestamp.go') {
    $old = Join-Path $abRoot (Split-Path $path -Leaf)
    git show "73d7b0f:$path" | Set-Content -Encoding utf8 -LiteralPath $old
    if ($LASTEXITCODE -ne 0) { throw "Cannot read $path at the baseline revision" }
    $changes[(Join-Path (Get-Location).Path $path)] = $old
}
$overlay = Join-Path $abRoot 'overlay.json'
@{ Replace = $changes } | ConvertTo-Json | Set-Content -Encoding utf8 -LiteralPath $overlay
$before = Join-Path $abRoot 'before.exe'
$after = Join-Path $abRoot 'after.exe'
go build -overlay $overlay -o $before ./cmd/tscompressbench
go build -o $after ./cmd/tscompressbench
& ./cmd/tscompressbench/run-production-ab.ps1 -BeforeExe $before -AfterExe $after -OutFile (Join-Path $abRoot 'production-ab.json')
go test ./...
```
