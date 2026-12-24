# 压缩率差距研究：VM 对照、V2 字节归因与 QVC 自动小数位修复（2026-12-23）

**当前研究结论/反思（先看）**：[`CONCLUSION_20261224.md`](CONCLUSION_20261224.md)。**全程复盘**：[`SESSION_RESEARCH_SUMMARY_20261224.md`](SESSION_RESEARCH_SUMMARY_20261224.md)。**收获与理解总账**：[`RESEARCH_HARVEST_20261224.md`](RESEARCH_HARVEST_20261224.md)。**接手先读的 Agent 记忆**：[`RESEARCH_MEMORY.md`](RESEARCH_MEMORY.md) + [`research_state.json`](research_state.json)；**研究路线/思路树/决策图**：[`RESEARCH_ROADMAP.md`](RESEARCH_ROADMAP.md)（图 `research_route.png` 仅辅助）；本轮范围已从“旧候选 FrameTicksRepair”扩展到时间/值域/熵编码/多步文本+通用压缩/二维结构等完整决策记录，当前**无新格式入生产**。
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


## 4h. H5 首个正结果：共享残差字典 + 每序列在线 Dirichlet 自适应

- 共享当前数据的 q4 残差符号字典和全局频次先验；每序列从全局先验起在线 Dirichlet 更新，不存每序列码表。alpha=1024。
- field：残差内容25.27MB +字典/频表1.29 +例外0.49 = **27.05MB**（值部分；不含时间/头/随机访问）；当前候选终态整库36.35MB（含时间元数据）。
- BDG：17.09 +1.09 +0.33 = **18.51MB**；当前候选终态24.49MB。
- 这是第一条明显穿透当前值编码的模型，但只有码长估算，无实际算术编码器、无块级字典成本、未做独立留出；下一步必须验证实际位流与CPU，再谈设计成立。


## 4i. H5 实际位流：共享字典+在线自适应算术编码跑通

- 实现32位算术编码器+段树自适应频数（`bin/audit/vm-compare-20261223/h5_arith.go`）；值域（q4残差+共享字典/频表+例外估算）field **27.04MB**、BDG **18.50MB**；解码残差 **field 19,998,426 / BDG 13,253,454 全0错**；位流与码长模型吻合。
- 仅值域原型：未含时间/头/目录/随机访问/例外位流编码；字典用全数据集构建；编码+解码耗时field40.4s/BDG25.8s（未优化）；独立留出与CPU/读写验证未做。


## 4j. H5 全值位流与分块字典代价

- 加入首时刻和全部例外记录后实际位流：field 27,043,639B（10.818bit/值）、BDG18,509,622B（11.173）；残差与例外解码全0错。
- 但全数据集字典换成分区级（31天）字典：field 值估算升至31.50MB（字典2.26+频表2.14+内容26.60+例外0.50），仍低于当前候选整库36.35但余量只剩有限，且未含时间/头/目录。下一步要解决跨块共享字典/表级码本/块级字典成本。


## 4k. 共享增长字典：分区字典开销从4.4MB压到0.88MB

- field 18个31天分区：第一块建字典/频表；后续只存新残差符号的排序差分定义（总0.88MB），用已解码历史计数作全局先验（无每块频表）。值估算28.52MB（字典0.88+内容27.14+例外0.50），独立分区方案31.50，全数据集字典27.04，当前候选整库36.35。
- 这是可流式的字典组织；但仍为码长模型，需实际动态字典算术编码器及整库时间/头/目录验证。


## 4l. 动态共享字典实际算术编码：field 28.73MB、BDG 19.45MB，残差解码0错

- `h5_dynamic.go` 按31天分区实际编码：field 值域28,729,740B（位流27,159,994+side1,569,746），BDG19,451,023B（位流18,247,351+side1,203,672）；残差各19.97M/13.24M全0错。耗时field26.5s、BDG20.9s（含解码；未优化）。
- side流已实现解码验证（field/BDG sideOK=true，消费字节与长度一致）：残差算术流0错+sideOK => 完整值域可重建；无时间/头/目录；独立留出未测。


## 4m. 块级时间骨架与整库估算：约30.2/20.4MB

- 31天分区级去重：field仅1,821个唯一时间向量、BDG1,143个（远少于V2行组级41,233/28,416）；精确GCD时间骨架 field1.16MB、BDG0.74MB。
- 动态值域28.73/19.45MB + 时间骨架 + 按现有规模估算的目录/元数据≈ **30.2/20.4MB（约1.51/1.54B/点）**；当前修补候选终态36.35/24.49，VM43.39/30.95。**估算而非实际容器**；块头/目录/校验/随机访问/独立源/CPU待做。


## 4n. 独立来源留出：固定p4动态编码泛化失败

- room-jitter（0%例外）：值域32,371B，当前QVP82,987B，正。
- building-all：30%例外，值域948,133B > 候选整库752,943B；all-five 41.7%例外，838,209 > 500,698；buoy 80.7%例外，1,067,220 vs 138,859，均负。
- 结论：H5固定q4严重依赖电表类十进制数据；必须先做逐序列/块值域选择（十进制p、二进制位域、原始），否则不能外推。当前仅field/BDG/room-jitter等十进制源可用；生产不动。


## 4o. 对比差分+simple8b与Gorilla：H5在十进制源赢，但选择器不是银弹

- field：S8B固定p4 46.65、按序列选p 33.97、Gorilla117、selector oracle33.73、H5 28.73MB；
- BDG：30.63/22.36/75.35/22.20/19.45MB；room-jitter H5 0.032 vs S8B0.055。
- buoy：Gorilla0.614 vs S8B1.083 vs H5固定p4 1.067，但仍远差当前V2 0.139；all-five selector0.605差于当前0.501。结论：选择器只有在候选强且全时才成立，需H5 per-series p和强位域候选，不能想当然。


## 4p. 新方向：保序值字母表 + 秩轨迹（非十进制/跨领域）

- 不把值变成小数，而是收集块内精确64位值→按数值顺序建有序字典→序列只存名次差。真实低基数面板：building-all唯一值9.7%、all-five5.2%、buoy0.4%、room-jitter0.5%。值+字典+静态Huffman+表估算：building-all0.524MB（当前候选整库0.753、H5固定q40.948）、all-five0.307（候选0.501）、buoy0.115（候选0.139）、room-jitter0.043（H5 0.032）。field/BDG唯一值8–10%，原始值字典失败（52.95/36.37MB）。
- 这是非十进制、精确值/符号字母表方向；尚需实际位流、时间/头、调色板+连续尾部混合与跨源验证。


## 4q. 值字典反思与多维度/共享共性候选

- 值字典本质是“字典+索引”：direct-ID理想熵 building0.413→rank-delta0.280MB、all-five0.322→0.215、buoy0.190→0.104；名次差有效但只限低基数源，field/BDG失败；字典/码表成本真实，不能叫通用颠覆。
- 下一批候选：①时间×序列二维低秩+时序残差（field增量rank50解释62.7%方差、残差0.156 vs0.256；但简单anchor/AR未净赚，需MDL总账）；②波形模板+运动补偿；③表内共享小模型/神经概率预测（长线高成本）；④2D可逆小波/DCT。均未证明净收益，需完整模型成本核算。


## 4r. 浮点位域（指数/尾数）与广义整数化

- 真实非十进制源很多本就是二进制格点：buoy全值精确在2^-28格点（p4例外80.7%→二进制0%）；building/all-five二进制最优s例外8.2%/7.8%（十进制30%/42%）；room-jitter十进制0%更好。q差分理想熵0.285/0.219/0.115MB（未实际位流/未完整side）。
- 新方向：符号/指数/尾数分开建模；块浮点/二进制固定点；仿射格点a+b·k、分段标定曲线、广义radix、ordered-IEEE整数化。需实际码流+全量验证，不宣称结论。


## 4s. 多步变换+通用压缩与综合方案

- 实测值→最短十进制文本→Zstd：field122MB文本→40.46MB；building-all0.620MB、all-five0.484、buoy0.327；token+Zstd building0.601/all-five0.442/buoy0.168。值域口径：building/all-five/room-jitter文本/token值域低于当前候选整库，但差于最佳值字典/二进制格点；field/BDG H5仍最优。
- 综合方案：表示层（十进制/二进制固定点/指数尾数/仿射标定/值字典/原样）+结构层（时序/二维/模板）+后端层（自适应算术或Zstd/LZMA等通用压缩）；按完整总码长和真实容器选，不互斥。


## 4t. 多步文本+BWT/bzip2 实测：简单两步追平复杂码

- 最短十进制文本（series-major）-> bz2：field29.50MB（H528.73、当前候选整库36.35）、BDG20.27（H519.45、候选24.49）、building0.326（候选0.753/H50.948）、all-five0.262（0.501/0.838）、room0.028（0.083/0.032）、buoy0.113（0.139/1.067）；均value-only。
- 相同文本 Zstd最好档: field35.59、building0.484、all-five0.398、room0.045、buoy0.255；bz2明显更强；series-major远好于time-major（除all-five）；token+bz2在buoy0.109最佳，但building/all-five/room不如文本+bz2。
- 新候选：值->最短文本->BWT/bz2->时间/容器；需实际位流、容器、解压CPU、随机访问验证。保留H5、二进制固定点、二维/模板等方向。


## 4u. 文本+BWT实际完整容器（含时间/头/CRC/目录、逐位0错）

- `text_bwt_global.py`：global bz2值流+块级时间骨架：field **30.81MB**、BDG **21.12MB**、building0.326、all-five0.446、room0.038、buoy0.250MB；当前候选整库36.35/24.49/0.753/0.501/0.083/0.139MB。field/BDG/building/room/all-five低，**buoy失败**；20M/13.25M值与时间戳全0错。
- 每块独立bz2（块级访问）：field35.21/BDG23.63，较global多4.4/2.5MB，仅略低于当前候选；全表流压缩最强但随机访问要解压/解析全流。
- CPU Python原型：field压缩28.5s/解压5.1s/构建53s；BDG14.8/3.1/27.9s；写入路径仍太慢，查询/内存/生产路径未测。详见 text_bwt_container_summary.json 与 DESIGN_NEXT 18节。


## 4v. 自适应时间骨架后的文本+BWT完整容器：六面板全部低于当前候选

- 按块选“唯一向量去重”vs“主时间轴+presence位图(bz2)”：field29.64MB(时间0.103)、BDG20.37(0.067)、building0.326、all-five0.446(时间0.182)、room0.038、buoy0.1382(时间0.0246)。当前候选整库36.35/24.49/0.753/0.501/0.083/0.139；全部低于（buoy仅差0.8KB）。
- 所有容器逐值/时间戳0错；CPU Python field压缩25.3s/解压6.2s/构建54.6s，写入仍慢；随机访问/查询/恢复/WAL/FS分配未测。
- 文本+BWT值仍比H5值域大0.8MB，但H5无完整容器；下一步H5容器+生产级CPU/查询对照，以及buoy等时间/值域优化。


## 4w. 二阶段加速与极端边界

- 同一最短文本→bzip2流水线切成8MB独立块、8进程并行：field压缩密集阶段26.6→8.8s、解压3.8→2.6s；BDG15.2→7.2s/3.5→3.2s；块和29.474/20.241MB几乎不变（略小）；文本构建另11.2/4.1s。非选择器，是二阶段并行化。
- 规范最短float文本（repr/Float32/hex/raw）收益混合（building略差3%、allfive/buoy好3%），不采纳额外选择器；保留最短repr。
- 极端控制ULP/decimal-outliers文本bz2=0.001/0.006MB（raw0.524）；均匀随机0.504、随机游走0.519、随机64位0.610(1.16×raw)，NaN payload需raw回退；不灾难但必须加verbatim分支。


## 4x. 每序列独立文本+BWT容器：field27.34/BDG18.75MB，六面板全低于候选

- 每序列最短十进制文本单独bz2+每序列值索引+自适应时间骨架+tags/行/头/CRC/目录：field27.34（值27.187）、BDG18.75（18.630）、building0.340、all-five0.437、room0.0387、buoy0.1357MB；当前候选36.35/24.49/0.753/0.501/0.083/0.139；全值/时间0错。
- 序列级查询只解压目标流：3序列样例 field40.4KB/5.2ms、BDG31.6KB/4.6ms。顺序Python构建仍field35.5s/BDG21.8s；并行、时间查询、范围/内存/生产路径未测。


## 4y. 与V2直接对照 + 并行per-series构建

- 实际文件字节：field V2基线55.114、候选36.349、新容器27.342MB（−50.4%/−24.8%）；BDG 38.231/24.494/18.748（−51.0%/−23.4%）；VM43.39/30.95。独立面板新容器均低于候选（buoy0.1357 vs0.139）。
- per-series并行8worker构建：field35.5→26.9s（+验证17.2s）、BDG21.8→17.0s（+11.5s）；3序列查询5.2/3.3ms（值流）；字节不变。CPU非同一Go实现，不能直接宣称生产胜。


## 4z. 多种形式留出：global文本+BWT全11面板胜V2候选；per-series不能通用

- 新增 hourly-strict/hourly-mixed/daily-gaps/parking/ghcn-2024-01；V2按实际QVP+SERIES+MANIFEST比。
- global自适应容器：field29.637/BDG20.372（候选36.349/24.494）、hourly-strict468,396 vs500,405、hourly-mixed488,083 vs507,403、daily315,897 vs441,688、parking535,596 vs1,229,365、ghcn578,203 vs844,079等，**11面板全低于V2候选**。
- per-series：field/BDG好，但hourly-strict/mixed/daily/ghcn **+7.5/+10.4/+32.7/+81.1%差于候选** → 上一轮per-series当通用是过拟合。下一步按序列长度自动分组（长独立、短共享），同一流水线流粒度参数。


## 4aa. 通用流粒度：按长度分组（长≥2048独立、短共享）

- T2048值流：field27.187/BDG18.631MB（恢复per-series收益；global为29.495/20.267），hourly-strict428,719/hourly-mixed446,693/daily245,913/parking6,259/ghcn350,872（恢复global）；building339,304/room28,147（略高于global，但远低候选）。
- 11面板估算完整容器均低于V2候选整库；这是同一流水线的流粒度参数，不是数据集族选择器。hybrid容器尚未实际写；下一步。


## 4ab. T2048 hybrid实际完整容器：11面板全部低于V2候选

- 实际写/解码0错：field27.339/BDG18.746（V2候选36.349/24.494，−24.8/−23.5%）、building0.340/all-five0.437/room0.0387/buoy0.1357/hourly-strict0.4684/hourly-mixed0.4881/daily0.3159/parking0.5356/ghcn0.5782，全部低于V2候选全库。
- 同一条最短文本→BWT流水线，流粒度按序列长度≥2048分；不按源选codec；值/时间0错。
- CPU Python field45.6s+验证21.9s等，仍非生产；short组查询解压整个共享流（80-92ms）；下一步同机Go+V2查询/范围/P99/WAL。


## 4ac. 短序列64分组hybrid：查询读放大大幅下降

- 短序列64个一组分组流；hourly-strict容器0.4645（查询356B/0.5ms vs全共享428KB/~79ms）、hourly-mixed0.4830（422B）、daily0.3179（6KB）、parking0.5393（173B）、ghcn0.6026（1.9KB）；field27.339/BDG18.746不变。
- 全部11面板实际容器仍低于V2候选整库；值/时间0错；查询未计时间向量解码/范围/CPU；Python非生产。


## 4ad. 查询路径（值+时间）

- 只解目标值流+扫描时间块：12抽样序列全verify_ok。field读~109–126KB/43–57ms（时间块103.6KB占大头）、building~9–32KB/29–32ms、hourly-strict~5–25KB/3.7–6.2ms、ghcn~43KB/11–15ms。
- 未做时间块索引/P99/范围/缓存/Go与V2同机对比；Python原型。


## 4af. Go文本缓存优化 + 同机V2查询对照

- Go per-word token cache：field文本5.50→2.39s、build16.30→15.19s；bytes不变。
- V2同机查询field-cr2-first53.88ms/warm median1.14ms；BDG35.25/0.60ms；新Go无cache查询field16.5–19ms、BDG8–12ms（冷查询快、warm无法比）；需流缓存+时间索引。写入仍15–17s vs V2 2.5–3.4s。


## 4ag. Go第二轮：token缓存/查询cache/range

- field build16.3→13.56s（BDG16.7→8.37s），bytes不变；verify5.92/4.09s。
- 冷查询field16–18ms/BDG10.7–11.2ms比V2首次53.9/35.3ms快；V2 warm cache1.14/0.60ms；新warm是每序列结果cache≈0ms（不能直接比），range缓存0–0.5ms。写CPU仍field~4–5×、BDG~3–5×V2。


## 4ah. 编码逻辑新步骤：整数差分文本→BWT

- field per-series raw value bz2 27.187→delta整数文本25.154+例外side0.499=**25.653MB**（−1.53MB）；BDG18.630→17.076+0.330=**17.406**（−1.22MB）；hourly-strict0.429→0.354；room持平。
- p4-delta在building/all-five/buoy因例外30–81%变差；需每序列尺度/二进制固定点选择后做delta文本。目前值流+side，未入Go容器。


## 4ai. 数据变性普查第一轮

- 十进制p4 vs 二进制格点：building30→8.2%、all-five42→7.8%、buoy81→0%；room反向0→26.5%。field/BDG十进制。
- 十进制整数差分文本+BWT：field值27.187→25.653（−5.6%）、BDG18.630→17.406（−6.6%）、hourly0.429→0.354（−17%）；building/allfive/buoy因例外变差。
- 二进制差分文本buoy0.132>text0.113；building/allfive只保留部分行不能算；指数+尾数朴素估计部分源−6~−27%但buoy/room/parking/ghcn更差。下一步补全尺度/指数分段+总账。


## 4aj. 数据变性普查第二轮：二进制全量差分不赢；条件熵有信号未证明

- 全量二进制固定点+差分文本（不跳过宽指数）：building0.508 vs0.326、all-five0.335 vs0.262、buoy0.132 vs0.113、hourly0.801 vs0.429、ghcn0.829 vs0.351——全输原文本；之前部分行收益被证伪。
- field条件熵（无模型成本）：合并29.11→上两残差桶24.54MB（−15.7%）；每序列20.74→11.59但乐观过拟合。24.54 vs差分文本25.65仅低1.1MB且未计表/模型，不能宣称。
- 当前唯一真值域改进=十进制整数差分文本+BWT（field−5.6%、BDG−6.6%、hourly−17%）；尚未入容器。


## 4ak. 跨域第一轮：PBWT前缀排序/bitshuffle

- PBWT灵感前缀排序：field符号面板bz2 8.541→8.430MB（−1.3%），run−1.7%，排序表36KB；building无改善→只有1%信号，不足。
- bitshuffle+BWT：building0.565→2.230MB、buoy0.207→0.585等，大幅变差；不能生搬。
- 下一步：真正动态PBWT匹配长度熵/逆成本；枚举编码mask/例外组合秩；自适应位轴排列；神经压缩长线。详见 CROSS_DOMAIN_PBWT.md。


## 4al. PBWT适配性修正：绝对符号/无差分/无bzip2→不成立

- runs：building−1.9%、buoy−0.2%、room−7.8%、hourly−11.1%、ghcn−93.8%；但ghcn每列99%行换位，排列side0.82MB+RLE67KB >值基线351KB；parking/all-five无共同时间网格不适用。纯PBWT不成立，停。
- 下一步：simple8b直测、枚举编码组合秩、位面直接编码、上下文模型实测（不以bzip2为裁判）。


## 4am. 枚举编码实测：例外位置组合秩小赢；simple8b直测不成立

- 例外位置枚举：field例外side493,509→399,239B（−19%）、building−11%、buoy−16%、hourly−33%；存在位图枚举field无赢；simple8b按p直测全差于文本基线。
- 下一步：位面直接编码（RLE/bitpack/熵，不套bzip2）、上下文模型实测；PBWT停。


## 4ao. 上下文概率模型成本实测 → 跨域结构线收口

- 静态49桶上下文表：field条件熵26.64+表8.41=35.05MB，BDG17.76+6.82=24.58MB，均远差于文本27.187/18.630；prev2理想24.54只比差分文本25.65低1.1MB但表更大；每序列11.59过拟合。
- 位分解低bit原样field31.24>27.19、BDG20.62>18.63。上下文概率无可落地净收益。
- 收口：PBWT/raw bitshuffle/位面直接/simple8b/上下文全部负；只有十进制整数差分文本+BWT（值域5–17%，未入容器）和枚举例外side（10–33% side）有真实小改进；无≥10%本质提升，生产不改。


## 4ap. 修正：文本+BWT性能不合格，只是压缩率基线；后续候选本质仍是旧族

- 文本+BWT：写约4–5×慢于V2、热查靠结果cache，不能作为生产候选；先前“先合入Go容器”建议撤回（除非离线归档）。
- Lorenzo2D/3D=预测残差；参考复制=共性模板；SEQUITUR=重复字典；BOA=学习预测：本质未跳出旧族。枚举side是真不同但小。
- 结论：无同时满足≥10%本质提升+性能可接受的方案；不进入生产。


## 4aq. 时间相位重排（便宜的轴排列）全负

- 按hour/weekday重排+文本BWT：building0.339→0.427/0.474、room0.028→0.039/0.052、buoy0.110→0.154、hourly0.486→0.489、parking0.191→0.23；全部破坏自然时序局部模式，记负。


## 4ar. 可逆整数Haar小波基变换预检：负

- 4层Haar系数理想熵 vs 一阶差分理想熵：building0.27→0.34、room0.03→0.05、buoy0.09→0.12、hourly0.17→0.32；parking0.03→0.02但文本实际0.0063；不优于差分/文本，不写完整码流。


## 4as. 枚举零/非零支撑：主值域不成立

- field零15.3%，零支撑秩0.829+非零文本24.609=25.438 vs完整差分文本25.148（更差）；buoy小赢0.006，building/room/hourly/allfive持平小波动，parking更差。例外位置枚举仍是唯一稳正收益。


## 4at. 精确线性约束/不变量预检：hourly常数偏移组仅省4.6KB

- building/room满秩、无常数差/和、行和非常数；buoy/allfive无；hourly-strict/mixed有110条同形+常数偏移组，但仅省约4.6KB（这些序列本来就~43B/条）。精确不变量真存在但收益极小，不成立。


## 4au. 参数化几何残差模型实测：全负

- q4残差块1024零膨胀几何+块均值尺度：field38.897MB vs文本27.187、BDG25.596 vs18.630；building1.062 vs0.326、room0.075 vs0.0276、buoy1.246 vs0.113、hourly0.467 vs0.429、parking0.511 vs0.0063、ghcn0.915 vs0.351。参数少但分布错配；primary方向未成立。


## 4av. 12分量几何混合EM仍无改善 → 整数残差参数概率线停

- field模型bits38.371（单几何38.312），总38.917 vs单几何38.897；building/room/hourly均无改善或略差；全部远差于文本27.187/0.326/0.0276/0.429。混合/重尾假设实测不成立；参数概率主方向到此停。


## 4aw. 新思路验证：共享坐标/场浮点低秩全负，XOR基秩预检不支持 → 停

- 值空间低秩：room K1 324KB vs28KB、hourly740 vs425、building1.537MB vs339KB；增量空间：room200 vs29、hourly670 vs406；残差文本远大于原delta文本，低秩量化破坏精确稀疏结构；模型字节已计。
- XOR共享基GF2秩：room30/buoy28/building58/hourly58/field59(64)，无低维稀疏基证据。新思路无收益结论；停，不调K。


## 4ax. XOR共享基+前后导0原型：全负

- field p4/B1024：exp流1.34MB、anchor残差payload45.83+width10=57.22MB（prev64.39、fixed52.8）；文本值27.19/V2候选36.35；room0.227 vs0.028、hourly0.662 vs0.425；未计patch/side。拆sign/exp便宜但尾数payload仍~18bit/值；无收益，停止。


## 4ay. 非IEEE新表示CDVF（规范十进制变精度浮点）可行性：无收益

- 逐位转换0错；field digit-columns理想32.79+exp4.51+L7.2=44.49MB vs文本27.19/V2候选36.35；building0.89 vs0.326（105k值需15位）；room0.17 vs0.028；BCD原始46MB。字段分离打破序列相关；不成立，停。


## 4az. 进制→trie→DAG/分支节点图预检：路径流爆炸

- field decimal trie nodes2.64M、共享79.1%，但叶ID H0 38.99MB、转移图边11.3M→边序H0 51.96MB/边表58MB，文本值27.19；building叶0.50/边0.62 vs0.326；room0.11 vs0.028；buoy0.23 vs0.113。前缀共享真，路径/边流太大；不成立，停。


## 4ba. 时序感知树/图第一测：字符串前缀差负，需高层状态图

- hex/dec上一字符串lcp+后缀粗估：building dec1.13MB vs文本0.326、room0.19 vs0.028、buoy1.14 vs0.113、hourly0.66 vs0.425；简单叶级路径delta不够。下一步才试“前缀状态节点游走+条件后缀”。


## 4bb. 时序高层前缀状态图+条件后缀：仍负，树/图/时序方案停

- building dec最佳0.598MB vs文本0.326；room0.108 vs0.0281；buoy0.233 vs0.113；状态流H0/边图成本高，一阶转移抓不住长时序；条件后缀归零也没用。树/图/时序预检不成立，停。


## 4bc. 方法修正后的条件熵复核：时序条件降熵，但CDVF仍不够

- H(digit | 上一值同位置digit)：field32.79→26.55MB（文本值27.187）、building0.78→0.50（0.326）、room0.09→0.03（0.0281）、buoy0.96→0.65（0.113）。条件降熵真实（之前H0比较不公平），但digit-only已接近/超过文本总值，再加exp/L/模型必超；需要更强条件才可能救。


## 4bd. 强条件CDVF：field打平/未胜，building边际

- field：digit H0 32.79→prev26.55→D_kt23.19；+exp0.56+L3.44=27.19 vs文本值27.187，未计sign/zero/header，实际>；building digit D_kt0.22+L0.08≈0.30 vs0.326（边际潜在）；room0.03 vs0.0281；buoy0.25 vs0.113。条件模型有效，但无通用净收益；不为field/BDG做码器。


## 4be. CDVF强条件算术码原型：building真实小赢(−4.8%)，room输，field估计平/输

- building actual322,932B，decode逐位0错；vs hybrid文本值339,304B（−4.8%）、raw global文本325,641B（−0.8%）；当前文本容器340,326B≈−4.8%；首个非V2/非文本/带时序条件算术码正结果（仅building）。
- room actual46,840B vs文本值28,147B→输；field估计≈27.19MB平/输未实跑。通用性未成立，继续优化/测更多面板，不生产。


## 4bf. CDVF算术码实际扩到10面板：3赢6输1未跑

- 实际赢：building−4.8%(322,932 vs339,304)、hourly-strict−11.1%(377,468 vs424,607)、hourly-mixed−11.0%(392,759 vs441,422)；近似同meta整库约−4.8%/−10.1%/−10.1%。全部decode0错。
- 输：room+66%、buoy2.4x、parking、ghcn+7.3%、all-five+58%、daily+10.6%；field估计平/输未跑，BDG未知。首个非V2多面板真实小赢但非通用。


## 4bg. Go CDVF强条件算术码全11面板实际：6赢5输，field/BDG也赢

- Go `go_cdvf/`全11面板decode0错：field26,530,843 vs文本值27,186,920（−2.41%；同meta总−2.40%）、BDG18,032,113 vs18,631,101（−3.21%；总−3.19%）、building−11.29%、hourly-strict−22.52%、hourly-mixed−22.09%、parking值−51.6%/总−0.9%。
- 输：ghcn+6.7%、all-five+53.8%、daily+10%、room+13.8%、buoy+127%。这是首个非V2/非文本/非XOR方案在大源field/BDG与多面板真实可逆赢；非通用；性能field27.3s/BDG18.8s仍慢；full container未接。


## 4bh. 变基数CDVF(base16/256)验证：decode0错但更差，base10最优

- building base10 301,000 vs base16 845,298/base256 1,131,141；buoy base10 250,691→base16 158,296（改善但仍>文本110,412）；ghcn/allfive/daily/room base16/256全部更差。radix换制无收益，保留base10 CDVF。


## 4bi. CDVF后续待办执行情况

- 已完成：Go 11面板decode0错(6赢5负；field/BDG赢)；radix16/256无收益base10最优；field完整容器尺寸26,672,423B vs27,343,340(−2.45%，复用hybrid metadata前缀，无新value index)；性能已测远慢于生产。
- 未完成：物理完整容器+combined decoder/index/CRC；模型速度/内存优化；负panel救援；同机V2全量性能/生产接入。
