# 研究交接页（2026-12-23 收紧版）

基线 `2d82f59`；**生产代码仅 2026-12-23 内存优化一处改动**（`internal/memtable/table.go`，高基数短序列
48 行容量档）。**压缩候选只做 overlay，尚未应用生产**。先读 [`README.md`](README.md)、[`INDEX.md`](INDEX.md)、
[`OPTIMIZATION_PLAN.md`](OPTIMIZATION_PLAN.md) 与 `tsdbv2/WRITE_PATH_RESEARCH.md`（2026-12-21/22/23 已压缩）。
不要把旧候选/估算当成果。

## 当前结论（已实测/已落地）

- **内存占用优化（2026-12-23，已入代码）**：无预算且活动表已登记序列>64 的高基数表，行切片容量序列插入
  48 档（4→8→16→32→48→64）；`high-dec2-handles` 峰值WS 236.9→223.9MB（−5.5%）、总分配−11%、
  配对CPU 0.863（−13.7%）；`high-noise-nomerge` 峰值480.3→416.4MB（−13.3%）、CPU中性；dense16 门控不触发。
  1.5×小切片增长因 dense/handles CPU +10–13% 已回退；未门控48档因 dense +6% 改为高基数门控。
  `go test ./tsdbv2/internal/memtable ./tsdbv2/internal/engine`、memtable `-race` 通过；详见
  [`memory_layout_20261223`](studies/memory_layout_20261223/README.md) 与 WPR 2026-12-23。
- **压缩差距（2026-12-23，候选待审，未入生产）**：同数据 VM v1.159.0 对照 + V2 字节/模式拆账；field-20m/BDG-2017
  全时间戳对齐、值大多4位小数，差距主因不是精度，而是 V2 `FrameTicks` 失败后 floatTail 占 60%值字节
  （6.8B/行）。自动小数位精确 `TickRepairs` 回退（新策略 `FrameTicksRepair`；保留原 AdaptiveFrameTicks 语义，columncodec/engine 全量测试及 -race 通过）
  后 field/BDG 终态整库 **55.11→36.35MB（−34.1%）**、**38.23→24.49MB（−35.9%）**；高基数/噪声/ULP控制无退化，
  单块硬保险已加（repair与旧Auto实编取短；交替异常反例未保险1047B→保险后21B=旧值）；9份留出字节无退化。全量逐位校验0错。VM indexdb 7.7–9.1MB 致 V2 候选总盘反低于 VM（36.35 vs43.39；24.49 vs30.95MB），但 V2
  数据区仍约大5–6%。Zstd 高档仅 −1.5–2.9%/2–6×CPU、初写 QVC tile4096 基本持平（终态未再测）、表精度有损
  旋钮单列。见 [`compression_gap_20261223`](studies/compression_gap_20261223/README.md)。 其后的时间GCD/H5/二进制固定点/文本+bz2/二维结构等路线、正反结果与下一步优先级见 Agent 记忆 [`RESEARCH_MEMORY.md`](studies/compression_gap_20261223/RESEARCH_MEMORY.md) + [`research_state.json`](studies/compression_gap_20261223/research_state.json)，人读路线 [`RESEARCH_ROADMAP.md`](studies/compression_gap_20261223/RESEARCH_ROADMAP.md)/`research_route.png`；最新结论：当前只是“数值→最短十进制文本→bzip2”的强基线（见 [`CONCLUSION_20261224.md`](studies/compression_gap_20261223/CONCLUSION_20261224.md)），不是新理论；无新格式入生产。收获/负结果/跨域方向与下一步见 [`RESEARCH_HARVEST_20261224.md`](studies/compression_gap_20261223/RESEARCH_HARVEST_20261224.md)；**全程复盘**见 [`SESSION_RESEARCH_SUMMARY_20261224.md`](studies/compression_gap_20261223/SESSION_RESEARCH_SUMMARY_20261224.md)。
- **合并优化（2026-12-21，已落地）**：DirectWriter 合并直写、值列直搬+frameTicks整数刻度直通、
  MANIFEST seq+单协程异步tier-k8-r8+归档物理分代；`commit max` −83–89%、C总写入+29.7%、临时盘峰值减半；
  6区态读字节约−44%（四点）/−93%（首次末值）/全范围2.9×、P99持平。掉电不变量与Linux/弱机未测项见 WPR。
- **高基数默认字符串写**：`catalog.resolve` 占样本33.1%；公开 `PrepareTags`+`WriteFloatBatchRefs` wall −40%、
  CPU −39%——这是**调用方用法**，不是引擎优化。低基数/句柄由单 `ingestLoop` 定界（93–96%），压缩非主瓶颈。
- **1/8 Zstd阈值：不通过全场景门禁，不默认/未应用。** 高熵20M/60M Flush−65–71%、阻塞→0、L0字节+0.22–0.23%、
  60M CPU0.910；但 `mixed` 20M 3/3轮CPU>1.05（1.084）、`field`新2轮约1.17（旧5轮1.019冲突）；多分区与
  读路径0 mismatch。`candidate.patch` 未应用。
- **skip-window（默认关闭）仅opt-in取舍**：skip4高熵CPU比d8 −11–14%、L0+5.5–5.7%、field+5.15%；skip16
  在field+13.15%且mixed无益→否决；mixed/合并/60M读路径未测，不得称可上线。
- **微优化/GC（2026-12-22晚，均未采纳默认）**：7项微改（WAL构帧预扩、appendRow2×、lastTS、roundValue/帧
  内联、resolve8×/自适应）A/B/微基准后回退；appendRow2× CPU−4.8%/分配−36%但峰值+35%，resolve8×直接
  微基准并不更快（4×54.7 vs 8×58.6ns）。GC：512MiB≈off；high-noise峰值~465贴近512，压到256MiB则GC×3、
  CPU+24%、wall+14%；高熵保留≥512MiB。详见 [WPR](../../../tsdbv2/WRITE_PATH_RESEARCH.md) 与 `bin/audit/v2-microopt-20261222/`。
- **否决/不列候选**：1/4、首帧fast、全局noCompress、CompressWorkers=4；普通刷盘直写未实现/未验掉电
  （旧 `687c3af` 只改合并路径，普通仍 Image 溢盘拷贝）。

## 有效数据位置

- 研究：[`studies/write_current/`](studies/write_current/)（20M基线）、
  [`zstd_policy_20261222`](studies/zstd_policy_20261222/)、
  [`memory_layout_20261223`](studies/memory_layout_20261223/)、
  [`compression_gap_20261223`](studies/compression_gap_20261223/)。
- 原始（git忽略）：`bin/audit/v2-write-current-{20261222,final-20261222}`、`v2-zstd-policy-20261222`、
  `v2-zstd-validate-20261222`、`v2-microopt-20261222`、`v2-memoryopt-20261223`。
- 详细逐次值在 study JSON、WPR 旧版与 git 历史；2026-12-21/22/23 长文已按用户要求压缩，只留有效/可参考内容。

## 下一步（仅在有明确场景时）

1. 压缩候选：审阅 `candidate_autoplaces.patch`（4处源码：新策略 `FrameTicksRepair`+单块大小保险）；整库级“不更大”需帧/分区比较回退（未实现，勿把单块保险当整库硬保证）；补该策略单元/控制回归、
   全量 tests/race、引擎输出期望、CPU/写速/查询对照；确认终态后再考虑入生产。其次才是时间 delta2 或更大块（数据区仍差5–6%）。
2. 内存：把高基数48档扩展到 field实采/混合基数/多表/60M，确认收益与门控阈值；高基数更长序列另测。
3. 若限定纯高熵：1/8需先查清 mixed CPU回归与field冲突；skip4只作显式配置，需补 mixed/合并/60M读路径。
4. 合并：Linux目录同步/断电注入、2–4核弱机异步merge争用再评估；多核并行/分桶暂缓。
5. 历史已否决研究见 INDEX，不要重启。

## 协作约定

- 多agent共享任务板，写清输入/验收/推翻条件/write scope；一个study同时一个owner。
- 新研究放 `studies/<topic>_<YYYYMMDD>/`；原始大文件放 `bin/audit/<run-id>/`；候选默认 overlay，成功后
  才改生产并补回归。结束时更新 INDEX/HANDOFF/WPR 并跑 `harness/check_research.py`。
- 环境：Windows amd64、Go1.26.5、i5-1135G7、`GOMAXPROCS=4`、`Synced`、32MiB表；外部负载使绝对wall
  跨时段不可比，用交错中位、逐对CPU、字节与读查询。
