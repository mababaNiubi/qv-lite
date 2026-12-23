# 压缩率差距研究：VM 对照、V2 字节归因与 QVC 自动小数位修复（2026-12-23）

目标：解释 VictoriaMetrics 等时序库为何压缩率更高，并给出/验证可落地的 V2 改进。**不猜收益；先同数据、同口径拆账。**
基线 `2d82f59`（当前 HEAD；既有内存优化不改压缩编码）；本目录 `cross_tsdb_notes.md` 是跨库能力文献分析（task-5）。
原始运行 `bin/audit/vm-compare-20261223/`；本文件只保留关键表、结论、失败项和下一轮；测试代码/输入在 raw 目录。

## 1. 同数据、同口径：VM 实际对比

VM `v1.159.0` Windows 单机（`-precisionBits=64 -dedup.minScrapeInterval=0 -retentionPeriod=100y`），同 PAN1 数据
经 `/api/v1/import` 导入，`/internal/force_flush` + `/internal/force_merge`；统计完整 storage 目录（`data/small|big`、
`indexdb`、`metadata`、`parts.json` 等，不含 lock/运行标记）。V2 为当前代码最终归并后整库（QVP+SERIES+MANIFEST 等，不含 WAL）。

| 输入（同源） | 点数 | V2 基线终态整库 | V2 候选(本轮)终态 | VM 整库 | VM 数据+index.bin | VM indexdb | V2 元数据 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `field-20m`（1,574 序列） | 20,000,000 | 55.11 MB（2.756 B/点） | **36.35 MB（1.818 B/点）** | **43.39 MB（2.170）** | 34.25 MB | 9.14 MB | 0.05 MB |
| `bdg-2017`（1,552 序列） | 13,255,006 | 38.23 MB（2.884 B/点） | **24.49 MB（1.848 B/点）** | **30.95 MB（2.339）** | 23.22 MB | 7.72 MB | 0.05 MB |

- 两库的输入时间**全部毫秒/秒对齐**（field 100% 整秒；bdg 100% 整秒），值 98.8% 可精确到 4 位小数，因此
  VM 的毫秒/12 位十进制口径在这两份实采上几乎不丢信息；**差距主要不是“VM 少存了精度”**（但任意纳秒/乱序 float
  仍要分别核对）。
- **总盘上 VM 原本领先 V2 约 18–21%；数据区 VM 领先约 38%（34.25 vs 55.93MB；23.31 vs 37.69MB）**；
  VM `indexdb` 7.6–9.1MB 远大于 V2 SERIES（约 50KB），抵消了一部分总盘优势。比较时不能只算 VM 的 `values.bin`。
- 本轮候选把 V2 终态压缩显著拉低：field 55.11→**36.35MB（−34.1%）**；bdg 38.23→**24.49MB（−35.9%）**。
  初写（未最终并）时 V2 候选 QVP 为 37.40/25.23MB，最终合并后为 36.30/24.44MB（均略降，见 §4）。
  **在这两份对齐实采上，候选终态总盘已小于 VM 总盘**（36.35 vs 43.39；24.49 vs 30.95）：V2 数据区仍比
  VM `values+timestamps+index.bin` 约大 5–6%（field 36.30 vs 34.25；bdg 24.44 vs 23.22），但 VM 的 indexdb
  7.7–9.1MB 远高于 V2 元数据 0.05MB，总盘 V2 反而领先 16–21%。
- 结论：在这两份**实采对齐**数据上，“VM 默认压缩率高”的主因是 **V2 值编码回退路径（见 §2/§3），不是精度差**；
  修好回退后 V2 总盘反而更低。对任意 float64/纳秒抖动输入，VM 的毫秒+十进制近似仍是额外优势/口径差，必须
  单列；不同索引/元数据统计口径会让“谁是第一”随计入项改变。

## 2. V2 初态/终态字节归因（instrumented readback）

`bin/audit/vm-compare-20261223/attrib_test.go` 读取既有 QVP，解压每个帧/行组并拆：
`groupHeaders/runTab/timeVecs/qvcHeaders/qvcBody/framePayload/directories/envelopes`；解析 QVC 模式（codec.go mode 0..25）。
field-20m 终态（19 parts、3,518 frames、21,825 groups、50,717 runs、20M rows）：

| 项 | 原始字节 | 说明 |
|---|---:|---|
| raw frames | 80,105,571 | 组头 352,756；run 表 367,936；**时间向量 17,219,293（21.5%）**；QVC 头 497,848；**QVC 正文 61,667,738（77.0%）** |
| 帧头+目录+信封 | 约 0.30 MB | frameHeaders45,734 + directories155,694 + envelopes2,736；外层帧正文 54,858,549（Zstd 后） |
| 整库 | 55.11 MB | 元数据仅 0.05 MB |

QVC 值列按 run 模式（mode/字节/行数；`floatTail=8`、`ticks=7`、`tickChanges=14`、`frameTicks=25`、`constant=2`、`rawWords=0`）：

| mode | runs | QVC body 字节 | rows | 原始 B/行 |
|---|---:|---:|---:|---:|
| **25 frameTicks** | 43,166 | 18,406,992 | 10,242,511 | **1.80** |
| 7 ticks | 10,679 | 6,107,396 | 2,507,326 | 2.44 |
| 14 tickChanges | 3,322 | 164,378 | 877,985 | 0.19 |
| 2 constant | 4,479 | 83,227 | 926,519 | 0.09 |
| 0 rawWords | 345 | 148,485 | 18,123 | 8.19 |
| **8 floatTail（失败回退）** | **19,563** | **37,101,465（60.3%）** | **5,427,536（27.1%）** | **6.83** |
| 合计 | 81,554 refs | 61,221,301 | 20,000,000 | 3.06 |

- **主矛盾：27% 的行落到 floatTail，占 60% 的值字节（6.83B/行），而 frameTicks 成功的行只有 1.80B/行**。
  基线初/终态一致（floatTail 约5.43M行/37.10MB）；候选把失败 tile 改走精确修复后，终态 floatTail 只剩
  **696 runs/0.176MB（field）和436 runs/0.123MB（BDG）**（§4）。
- 时间向量原始 17.2MB 是另一大原始项，但外层 Zstd 对它有强压缩；本地 `clock_steps` 已证明常见步长+例外原型
  最终整库收益很小且有外层 fast 档混淆，**本轮不把时间编码当第一优先**；VM timestamps.bin 仅 0.236MB 值得
  作为下一轮单独测的二阶差分方向（需固定 Zstd 档位/完整终态）。

## 3. 为什么 VM 值压缩更好、V2 差在哪

1. **VM 全值域统一十进制整数 + 有损上界**：`raw_row.go` 将 block 内 float64 转成共享 scale 的 int64
   （`decimal.AppendFloatToDecimal`），gauge→nearestDelta，counter→nearestDelta2，再 Zstd（1–5 级）；单个 TSID
   块满 8,192 行由合并补齐。对本轮值（2–4 位小数）几乎无损，VM `values.bin` 1.67B/点（field）。
2. **V2 FrameTicks 要求整组逐位精确**：QVC `FrameTicks` 在 `0–7` 位小数上逐位验证，失败就走 Auto 的
   `floatTail`（高位 XOR + 尾数修正）或 raw。field 约 1.2% 的值不能精确落在 4 位小数（或移动窗口/分组边界使
   整组含一个例外）→ 整组失败，6.83B/行。**不是 V2 没有十进制编码，而是失败后的回退不会利用稀疏例外
   做精确修复**。
3. **现有 `AdaptiveFrameTicks` 也未能接住**：它失败时无提示固定试 **places=3**，且会先试
   `Binary32Rows`；field 大多需要 4 位（`ticks_p4`/`adapt_p4` 45.2/45.5MB，但强制全用 TickRepairs 会伤
   dec2/high-dec2 等其它数据）；旧 `frame_fallback` 还记录过缓慢 ULP ramp 因 Binary32Rows **27× 膨胀**的
   反例（本轮控制仍复现 3.5–5×，已避免）。
4. **Zstd 档位不是主因**：离线对 field 终态 3,518 帧重压：`SpeedDefault` 54.41MB、`SpeedBetter` 54.03
   （−1.5%）、`SpeedBest` 53.26（−2.9%，CPU 约 2×/6×）；不值得作为默认。初写 tile4096 37.164 vs 初版候选37.13MB 基本持平（终态未再测）。
5. **VM 其它能力**（TDengine 二级压缩/TSZ、Prometheus Gorilla、Influx TSM、ClickHouse ALP/SZ3 等）见
   `cross_tsdb_notes.md`：绝大多数收益是 **单序列长块 + 十进制/二阶段 + 有损精度**；V2 的高基数短序列共享行组
   反而是优势，不能照搬。V2 的 QVC 已覆盖十进制/周期/计数器/字典等大量场景。

## 4. 本轮候选：`FrameTicksRepair`（QVC 失败 tile 的自动小数位精确 TickRepairs 回退）

原型（overlay，未改生产）：新增显式策略 `FrameTicksRepair`（保留既有 `AdaptiveFrameTicks` 语义与测试），
生产选择 `valueOptions.Strategy=FrameTicksRepair`，**保留** `Decimal=FloatPrecision>0, Places=FloatPrecision` 提示。
无提示（Decimal=false）且 FrameTicks 失败的**至少 64 行** tile 才尝试回退：先做 2 个位置×0–7 位 cheap 预筛，
再 16 点选最佳 places，调用已有 `appendTickRepairs`（逐位精确修复；失败回原 Auto）。**不选 Binary32Rows**
（旧 ULP-ramp 反例；无提示时 ULP 控制字节与基线完全相同）。**同时加了单块大小保险**：repair 成功时也把旧的
Auto 回退实际编码一遍，只有 repair **严格更短**才采用，否则退回旧 Auto（相同则用旧 Auto）。短 tile 保持旧 Auto；
显式精度提示沿用旧 AdaptiveFrameTicks fallback 并同样经过大小比较。源码：`candidate/{part_store.go,codec.go,float.go,frame_fallback.go}`；
`candidate_autoplaces.patch`（4 文件；`git apply --check` 通过）。**既有 columncodec、engine 全量测试及两者 `-race` 在候选 overlay 下均通过**（`go test -overlay ... ./tsdbv2/internal/columncodec ./tsdbv2/internal/engine -count=1`；`-race` 同包通过）；新增的 `candidate/frame_ticks_repair_test.go`（ULP-ramp 不变、decimal-outliers 选中 TickRepairs、短 tile 不变）通过。
（更早的 `AdaptiveFrameTicks` 直接原型会改变旧 `AdaptiveFrameTicks` 对 Binary32Rows/短 tile 的约定并导致两条既有
单测失败，因此改为新策略；找不到失败根因前不要重开那个做法。）

初写 A/B（3 对交错，原 `baseline` vs `candidate_repair` probe；`GOMEMLIMIT=off, GOGC=100`；全部 checks 通过）：

| 场景 | 初写 QVP 基线 → 候选 | 配对 CPU 中位（3对） | wall 中位 | 备注 |
|---|---:|---:|---:|---|
| `field-20m` | 55.94 → **37.42 MB（−33.1%）** | 0.956 | 0.975 | 20M 全量位校验；guard 已启用 |
| `bdg-2017` | 38.65 → **25.21 MB（−34.7%）** | 1.05 | 1.051 | 13.25M 全量位校验；guard 已启用 |
| `high-noise` | 144.96 → 144.96（含合并247.17） | 0.983 | 0.933 | 噪声帧字节不变 |
| `high-noise-nomerge` | 144.96 → 144.96 | 1.132 | 1.104 | guard 版计时比基线高约13%；模式/字节相同，需复测 |
| `high-dec2`（precision2提示保留） | 2.12 → 2.13 MB | 1.225* | 1.321* | 模式/行数/字节相同（FrameTicks 262644、constant96、rawFrames相同），本轮主机负载异常；前测0.97 |
| `dense-dec2` | 0.38 → 0.38 MB | 0.958 | 0.85 | 模式相同 |
| `ulp-ramp-1s/16s` 控制 | 33,292 / 11,893 B → **完全相同** | — | — | Binary32Rows 不在默认回退 |
| `decimal-outliers` 控制 | 31,392 → **7,356 B（−76.6%）** | — | — | 精确修复按预期选中 |

**终态合并后的实际收益**：初测曾误把候选最初写出的库用**基线编码器**做强制归并，得到终态45.73/31.58MB、
误以为“合并后修复回退失效”。改正 overlay（`overlay-finalize-{field-cr2,bdg-cr2}.json`，让最终合并使用候选
4 个源码）后，真正的候选终态为：

| 输入 | 初写 QVP 基线→候选 | 终态整库 基线→候选 | 终态降幅 | 候选终态 B/点 |
|---|---:|---:|---:|---:|
| `field-20m` | 55.94 → 37.42MB | 55.11 → **36.35MB** | **−34.1%** | 1.818 |
| `bdg-2017` | 38.65 → 25.21MB | 38.23 → **24.49MB** | **−35.9%** | 1.848 |

候选终态 byte 归因（全量 checks 通过）：field `qvcBody`61.67→36.91MB、`rawFrames`80.11→55.52MB、
`framePayload`54.86→36.11MB；`floatTail` 19,563 runs/37.10MB→**696 runs/0.176MB**；`frameTicks`26,351、
`tickRepairs`11,321、`ticks`7,544。BDG `floatTail`9,455/27.31MB→**436/0.123MB**、`qvcBody`42.44→24.59MB、
`framePayload`38.05→24.32MB；`frameTicks`16,356、`tickRepairs`8,456、`ticks`5,201。即候选把 6.8B/行的
floatTail 失败行改为 1.8–2.4B/行的有序刻度/精确修复模式；极少数未修复短/例外 tile 保留原路径。
**反思/坑**：合并路径的 overlay 必须同时注入被改的列编码源码；只注入 finalize 驱动会让最终合并悄悄回到基线
编码器，制造“候选合并后变差”的假象。后续所有终态数字须核对合并时的源码/编码模式分布；同样，旧单测失败已
通过新策略隔离解决，不能把“能跑通字段收益”当全部验证。

## 4b. 独立实采留出与过拟合边界（回答“不要过度拟合”）

**开发/调参数据**只有 `field-20m` 与 `bdg-2017`，二者都来自 BDG2 公开逐小时电表数据（hourly electricity readings，
同一来源族、2017 年时间重叠；field-20m 取自 `electricity.csv` 前 20M 有效点）。field 2016-01-01..2017-07 左右、
1,574 序列、序列长128–13,338；bdg-2017 覆盖 2017 全年、1,552 序列、长49–8,760；两者时间戳100%整秒对齐，
98.8%值可精确表示4位小数。**因此单看这两组不能证明跨来源泛化。**

在用户提出“不要过度拟合”后，用本地既有独立实采面板做**不改任何候选参数**的一次留出验证（PAN1、31d分区、
precision0、512批、MaxParts32；前后各一枚库；每个输入重开全量校验0错；`heldout-real-summary.json`）：

| 留出输入 | 序列/点 | V2基线QVP | 候选QVP | 比值 | 备注 |
|---|---:|---:|---:|---:|---|
| hourly-strict | 1,474 / 247,632 | 590,228 | 453,269 | **0.768** | 同BDG2小时表族 |
| hourly-mixed | 1,522 / 254,658 | 611,836 | 458,699 | **0.750** | 同BDG2小时表族，含缺报 |
| daily-gaps（GHCN日采） | 3,018 / 264,233 | 372,017 | 372,017 | 1.000 | 无变化 |
| room-jitter（室内抖动） | 15 / 151,935 | 82,987 | 82,987 | 1.000 | 无变化 |
| buoy（浮标） | 5 / 219,911 | 138,859 | 138,859 | 1.000 | 无变化 |
| parking（车位变化） | 3,799 / 240,693 | 1,168,581 | 1,168,581 | 1.000 | 无变化 |
| ghcn-2024-01（高基数短序列） | 13,265 / 372,938 | 538,735 | 538,735 | 1.000 | 模式/字节相同；见下 CPU |
| building-all（室内温湿度混合） | 18 / 355,230 | 1,410,586 | 752,943 | **0.534** | 明显收益 |
| all-five（五组现场通道） | 5 / 268,922 | 535,886 | 500,698 | **0.934** | 小幅收益 |

- 留出集**字节无退化**（最大1.000），且多组不同来源获得收益；这说明策略不是只对两个开发输入写死的特例。
  但仍有边界：`hourly-strict/hourly-mixed` 与开发集同属BDG2小时表族；其它来源多数是本来就能稳定编码/没有
  合适十进制修复空间的类型（`daily-gaps/room-jitter/buoy/parking/ghcn`），只能证明“不伤”，不能证明普适增益。
- **未解决的计时信号**：`ghcn-2024-01` 字节/模式与基线完全相同（attrib确认），但单次 wall 134→425ms、CPU125→265ms；
  补5对交错：wall比值[1.04,0.98,1.36,0.99,1.16]中位约1.04，CPU比值[0.82,1.2,1.17,1.6,2.0]中位约1.2。
  因为编码模式/字节相同，尚不能归因为策略；该高基数短序列场景 CPU 成本仍列为**合入前必须复测的未决项**。
- **防过拟合规则**：① 最终参数量/采样点/阈值不再按上述留出结果微调（本轮已冻结；如要调，须另开留出集）；
  ② 不把“BDG2总盘低于VM”外推为所有时序都优于VM，更不外推为“有损精度不需要”；
  ③ 目前只测了浮点、单表、20M内、默认31d分区、precision0（候选显式提示路径沿用旧 Adaptive，高精度提示
    需要单独测）；缺测/NaN/-0/Inf、跨批次、60M/多表、查询读放大、写速/峰值内存未测；
  ④ `TickRepairs` 成功并不等于一定比原 Auto/floatTail 小——本轮所有控制与留出均未出现字节膨胀，但没有统一
    与 Auto 比较长度；若默认启用，建议加“候选必须≤原回退长度”或更广留出验证，以防分布外反例。

## 4c. 修补后反而变大：异常情况、单块保险与整库边界

按用户追问补查了“repair 成功但比原回退更长”的分布，并做了单块级硬保险（`candidate/float.go`）：
`FrameTicksRepair` 在 FrameTicks 失败后，**把 repair 和旧 Auto 都实际编码**；只有 `len(repair) < len(auto)`
才输出 repair，否则输出 auto（相等也保留旧 auto）。这使单块选择不依赖拟合数据，而是每次按真实字节数取小。

- **构造反例已找到**：512 行、只在两个相差1 ULP 的 3 位小数值之间交替（两者都不在精确刻度上）。旧 Auto
  `21B`；未加保险的 repair 为 `1,047B`（约 50 倍，因为每行都记一个位置+修正）；单块保险输出 `21B`，
  与旧 Auto 逐字节相同。随机搜 320 个异常模式，其中 40 个交替模式复现了这种“未保险 repair 更大”，
  加保险后 **0 个单块退化**（`candidate/frame_ticks_repair_test.go` 的 `TestFrameTicksRepairGuard`）。
- **其他异常类型**：
  * 重复/周期/常量数据：旧 Auto 可以利用重复把字节压到极小；repair 可能为了逐位修正付出更大代价——上述反例。
  * 抽样点刚好都便宜、实际大量例外：抽样可能误放行；repair 可能偏大或耗时；保险可保证字节不超旧 Auto，
    但 CPU/耗时仍可能白试（成本由 `costlyTickRepairs` 与预算限制；仍需监控）。
  * 大量整数刻度但彼此无关：整数刻度本身难压；修复表也不便宜；保险选择旧 Auto。
  * 数值超 int64 范围、NaN/Inf/负零、有效值很少或 <64 行：`tickReference` 失败/短块不试，回旧路径；保险兜底。
  * 小数位超过7位或整数部分占满：无合适候选；无变化。
- **单块保证仍不等于整库保证**：V2 的行组/帧边界是按**编码后的字节数**封的（`GroupTarget=32KiB`、
  `FrameTarget=64KiB`），repair 让某些块变短可能改变分组/切帧；更小的原始帧在极端分布下也可能因外层压缩
  或 fast 档切换使**整库**反而多几字节（旧 `clock_steps` 已出现过“时间区缩小但整库变大”的先例）。
  本轮所有测试（field/BDG终态、9份留出、合成/控制）整库都未变大；field 终态相对未加保险候选只多
  0.0008MB（36.35003 vs 36.34923MB），BDG多0.0005MB，仍远低于基线。但要承诺“任意输入整库绝不更大”，
  还需做**帧/分区级比较回退**（同一组数据同时得到新旧帧，存较小者），当前还没实现；不能把单块保险
  冒充整库硬保证。若合入默认前要求硬保证，应加这一层，或保持 opt-in/逐表启用。
- **性能代价**：保险会在 repair 成功的块上多编码一遍旧 Auto。3 对交错：field CPU0.956、BDG1.05、
  high-noise-nomerge1.132（噪声本来就不选 repair，但计时偏高，需复测）、ghcn1.0；9份留出 guard 版字节与
  guard 前相同，全量校验0错。CPU 复测与上面的整库级保险是合入前剩下的两件事。

## 4d. 局部全组码长模型可行性（不做历史画像/抽样/双编码）

按收窄后的方案，只在 **当前小组全量数据** 上尝试码长模型，不存 tag 历史、不做随机抽样、不先编码两遍：

- 离线从 field 终态库解出 50,717 个 run；其中 24,608 个 run 的旧 FrameTicks 结果被重建（12,704 个能缩小、0 个变大，值区合计省24.75MB）。
- 先验证“旧回退码长可算”：对单 tile（n≤512）旧 floatTail 回退，解析式模型 **9,515/9,515 精确等于实际字节**；rawWords 157/157 精确。说明旧路径的字节数可以由格式公式算出，不需要编码。
- 再做 `candidate_model` 原型：FrameTicks 失败后，用全组统计估 `旧回退字节数`，对 0–7 位分别估 `整数刻度 + 修正` 字节数，选预计最小且小于旧回退的 p；只调用一次 `appendTickRepairs`；不编码旧路径、不保存历史。结果：
  * field 初写 QVP **37.17MB**（基线55.94；之前抽样+guard候选37.42）；BDG **25.13MB**（基线38.65；之前25.21），全量校验0错。
  * 配对CPU：field **1.41**、BDG **1.48**（墙钟1.7×），慢于基线也慢于之前抽样候选；因为对每个失败组要做全组8个小数位扫描与旧回退公式计算。
  * 关键短板：修复侧的“整数预测”若按简单 varint 估算，与实际码长的比值中位1.03，但最坏 **24.8×**（数据很适合小步进/字典/位面预测时）；选位数也会偏离真实最优。模型因此**既不能保证不退化，也还不够快**。
- **边写边评估的单遍复测**：把 8 个小数的统计合并为一次值循环（仍全组扫描，不抽样/不存历史/不双编码），保留旧回退公式。field/BDG 字节分别37.18/25.13MB，全量校验通过；配对CPU从多遍的1.41/1.48降到 **1.28/1.41**，但仍比基线慢约三到四成；而且“整数预测码长”误差仍最高24.8倍。于是确认：**单遍统计把模型开销降了一些，但没有把 CPU 或保证问题解决**。
- 结论：**局部模型这条线暂不成熟**。按之前说好的边界（估不准就停、不扩大研究面），不把它包装成新候选，也不往“持久历史画像/更复杂学习模型”扩张；保留旧默认。若还要继续，只有两条窄路可选：把修复布局简化成码长可精确解析的形式重新验证，或接受当前模型CPU过高/无硬保证并搁置。之前“双编码取短”的 guard 也只作离线反例验证，不作为正式方案。

## 4e. 下一代设计的第一轮验证（时间格点、最短十进制）

- **时间格点：原始时间区大省，整库反而变大。** GCD 格点实际编解码0错，field 时间区 16.76→3.31MB（−80.2%）；但接入当前整帧 Zstd/切帧路径后初写 QVP **55,949,030→56,085,260 B（+0.24%）**，BDG **38,646,799→38,714,262 B（+0.17%）**。原因：旧 ns 时间区外层 Zstd 原本压得很好，新格式削弱跨帧重复且改切帧。**单换时间编码不成立，需和外层熵/布局一起设计；当前保留旧时间编码。**
- **最短可往返十进制：field 上负结果。** 20M 值简单规范码比较：固定4位刻度+例外约49.90MB，最短十进制约60.25MB（1.21×）；暂不放进核心方案，只在变精度源上另测。
- 详细设计在 `DESIGN_NEXT_ENCODING.md`；结果 `design_validation_20261223.json`。生产未改。

## 5. 本轮结论与后续方向（按优先级）

1. **已确认可落地的无损候选**：新增 `FrameTicksRepair` 策略 + 自动小数位 TickRepairs 回退（本文件 §4）。
   同数据终态 field/BDG 总盘 −34.1%/−35.9%，初态 −33.2%/−34.7%；高基数/纯噪声/ULP 控制无退化，既有
   既有 columncodec、engine 全量测试及 `-race` 通过；但生产 `FrameTicks` 仍保持原样，**候选 patch 待审（4文件、无格式变化）**。合入前需：
   - 将 `candidate/frame_ticks_repair_test.go` 的 ULP/decimal outliers/短 tile 控制扩展为缺测、NaN/-0/-inf、
     极长 tile、并发回归，并跑其余 `./tsdbv2/...` 包测试；
   - 复核 field/BDG/high-dec2 的 CPU 波动（本轮字段约中性、BDG0.885–1.068；high-dec2模式未变但计时受负载影响）；
     加读路径（查询实读帧/解压行数/P99）与写速/峰值内存验收；
   - 当前 patch 不改值格式、不改磁盘格式；若合入后仍想追 VM 的数据区 5–6% 优势，再走下一方向。
2. **下一轮压缩方向**：候选已消除主要 floatTail 差距；若继续追 VM 的**数据区**优势（V2 仍大 5–6%），再试
   **时间 delta2（无损纳秒，固定 Zstd 档位）**、合并 block/行组更大（初写 QVC tile4096 基本持平、终态未再测）或更精确的
   值预测；Zstd 高档只值 −1.5~−2.9% 字节/2–6× CPU，不作为默认。若产品只比总盘，当前候选已领先 VM。
   查询读放大/读字节（候选把 floatTail 改成更多 ticks/tickRepairs，解压后可能更小、解码更简单）尚未测。
3. **需要产品决策的杠杆**：表精度（`FloatPrecision`）可把 field 初写压到 p1 27.0 / p2 35.1 / p3 38.5 / p4 45.0MB
   （p0 55.95MB），**但会改写入值、非无损**；VM 的毫秒/12位十进制也属此类。默认 V2 仍应无损；可做显式
   “压缩优先”配置单独验收。我们已证明自动修复无损即可在初写达到接近 p4 的字节，无需默认降精度。
4. **不要重做**（本地记录已否决/失败）：`clock_steps` 常见步长+例外（帧切点/外层 fast 档混淆，终态收益小）；
   `zstd_policy` 1/8 全局阈值、skip16；`frame_fallback` 的 Binary32Rows 默认启用（ULP ramp）；大范围字典/宽 XOR/
   位面/分位宽等旧值编码试验；`latest16` 选择策略。
5. **尚未排除/未测**：VM 与本轮候选在 query 延迟/读帧字节/写入CPU 的完整对照；field 以外的现场分布（ETT、
   室内、电表不同时段）、60M/120M 稳态、多表、跨平台；VM 的 ms/12位口径对本轮输入以外的损失。下一轮先
   复测这些，再决定是否把候选写成生产配置/代码。

## 6. 复现入口

- VM 导入：`bin/audit/vm-compare-20261223/import_pan1_to_vm.py`；VM bin与storage data均在 `bin/audit/vm-compare-20261223/`。
- V2 字节/模式拆账：`attrib_test.go`（本目录副本）+ `bin/audit/vm-compare-20261223/overlay-attrib.json`；
  变体重压：`zstd_sweep_test.go`；候选四文件源码与新策略控制测试：`candidate/`，补丁 `candidate_autoplaces.patch`。
- 复现实验的原始目录：`bin/audit/vm-compare-20261223/`（VM storage、V2 probe exe、overlay、逐次结果、controls）。
  终态库：`field-cr2-final`/`bdg-cr2-final`（候选编码器合并）；基线对照 `field-v2-final`/`bdg-base-final`
  （基线编码器合并）。配对 A/B 汇总：`candidate_repair-ab-summary.json`；精确数字以 `results.json` 与原始 result.json 为准。
- 所有验证均为全量行逐位/哈希校验（0 错）；现有 columncodec 单测在候选 overlay 下通过。生产源码未改，候选
  合入前仍需补新策略回归与引擎输出期望。


## 4f. 信息论余量：值域还有空间，但静态码表吃掉大半

- field 全量固定4位刻度+精确例外+每序列一阶差分残差：每序列0阶理想熵约21.24MB（1.04B/点）+例外0.49MB；静态Huffman正文20.93MB但每序列码表约10.26MB，总计31.68MB；当前修补候选终态整库36.35MB。
- BDG：理想13.89MB（1.02B/点）+例外0.33；静态Huffman正文13.71MB+码表8.28MB≈22.3MB；当前候选终态24.49MB。
- 结论：信息论余量确实存在，但**必须用无需每序列完整码表的自适应/上下文算术编码**才能拿到；静态Huffman或简单固定模型不够。这是下一道科研门槛，不是已经验证的方案。


## 4g. H5 自适应熵编码可行性：简单码抓不到理想余量

- field 20M q4 残差：每序列0阶理想熵20.74MB（+例外0.49）；按位独立建模最小38.09MB；每序列静态Huffman正文20.93+码表10.26=31.68MB；全局topK字典+escape K256=32.87MB（逃逸21.44MB）。均未接近理想值。
- 所以下一步必须做符号级在线自适应编码（共享字典/上下文局部概率，避免每序列码表）或先做强预测降低残差熵；不能把“加熵编码”当自动收益。
