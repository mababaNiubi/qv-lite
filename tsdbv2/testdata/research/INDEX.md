# V2 研究索引

状态：`landed` 已入主线；`partial-landed` 部分落地；`baseline` 基线/诊断；`rejected` 已否决；
`prototype` 仅 opt-in 原型、未上线；`archived` 归档；`harness` 共享旧矩阵。
「WPR」=`tsdbv2/WRITE_PATH_RESEARCH.md`，按日期定位。**当前无默认上线的优化；详见 [`OPTIMIZATION_PLAN.md`](OPTIMIZATION_PLAN.md) 与 [`HANDOFF.md`](HANDOFF.md)。**

## 写入、内存与等待

| 研究 | 状态 | 结论/用途 | 文档与入口 |
|---|---|---|---|
| [`write_current`](studies/write_current/README.md) | baseline（2026-12-22） | 当前 20M 写入/压缩复测：resolve 33.1%、低基数 ingestLoop、高熵默认 Zstd；见 WPR | `README.md`、`run.py`、`probe_test.go.in`、`summary.json` |
| [`zstd_policy_20261222`](studies/zstd_policy_20261222/README.md) | rejected（默认）/ prototype | 1/8 阈值未过全场景门禁；skip4 为 opt-in 取舍原型（field +5.15%）；见 VALIDATION | `README.md`、`RESULTS.md`、`VALIDATION.md`、`candidate.patch`、`summary.json`、`validation-summary.json` |
| [`memory_layout_20261223`](studies/memory_layout_20261223/README.md) | landed（内存优化） | 高基数短序列行切片增加48行容量档：handles 峰值−5.5%/总分配−11%/CPU−13.7%，noise 峰值−13.3%/CPU中性；dense门控不触发 | `README.md`、`cap48-gated-ab-summary.json`、`growth15-ab-summary.json`、`cap48-ungated-ab-summary.json` |
| [`write_matrix`](studies/write_matrix/README.md) | landed（Prepared API）/ baseline | 20M/60M/120M 矩阵；否决 tag 探测布局、强制最快档、WAL 写合并；Prepared API 是用法建议 | `README.md`、`matrix.py`、`summarize.py`、`*-results.json` |
| [`write_budget`](studies/write_budget/README.md) | landed（单表可选） | `WriteBufferBytes`、槽位容量结算；跨分区/多表仍建议 | `README.md`（无独立 JSON；历史脚本 API 已漂移） |
| [`mem_index`](studies/mem_index/) | landed + 原型 | 八槽直接页+升序快路；紧凑页未采用 | WPR 2026-12-08；`compare.py`、`adaptive_compare.py`、`*-results.json` |
| [`write_pprof`](studies/write_pprof/) | landed（`MergeScratch`）+ baseline | 20M pprof/单点瓶颈/归并缓冲；`probe_test.go` 被矩阵研究复用 | WPR 2026-12-08/09；`capture.py`、`single_write.py`、`merge_buffer.py`、`*-results.json` |
| [`ingest_waits`](studies/ingest_waits/) | baseline | BDG 回放写入等待；0 次封存等待 | WPR 2026-12-07；`panel.py`、`replay.py`、`receipt.json`、`trace.json.gz` |
| [`ingest_cpu`](studies/ingest_cpu/) | baseline + candidate rejected | 写入线程 CPU 分解；QVC 解码缓冲复用未过验收 | WPR 2026-12-07/08；`capture.py`、`scenarios.py`、`*-results.json` |
| [`flush_tail`](studies/flush_tail/) | baseline | 写入收尾到 Flush/Sync 分解 | WPR 2026-12-07；`capture.py`、`stages.py`、`trace.json.gz` |
| [`last_timestamp`](studies/last_timestamp/) | rejected | 最近时间戳缓存无稳定收益、单序列退化 | WPR 2026-12-07；`run_study.py`、`candidate.patch`、`measurements.json` |
| [`order_check`](studies/order_check/) | partial-landed | WAL 同时间前缀省写入主线；顺序候选未采用 | WPR 2026-12-07；`compare.py`、`field_frame.py`、`bandwidth.py`、`*.json` |
| [`managed_store`](studies/managed_store/README.md) | landed（共享 WAL 验收） | 单表/共享 WAL 对照；冷热混写退化未定位 | `README.md`、`measure.py`、`results.json`、`cold-reverse.json` |
| [`sealed_pairs`](studies/sealed_pairs/) | prototype/暂缓 | 合刷、提前可见、归还名额、内存表直并原型 | WPR 2026-12-07；`assess.py`、`study.py`、`*-results.json.gz` |

## 编码、归档与归并

| 研究 | 状态 | 结论/用途 | 文档与入口 |
|---|---|---|---|
| [`archive_profile`](studies/archive_profile/README.md) | baseline | 终态整库口径、实采 SERIES/有界抽样 | `README.md`、`run.py`、`field_series.py`、`field_series.json`、`baseline.json` |
| [`compression_gap_20261223`](studies/compression_gap_20261223/README.md) | research（无新生产改动） | 同数据 VM/V2 拆账与 FrameTicksRepair 候选（旧）之外，补时间GCD/H5共享残差字典/二进制固定点/值字典/文本+bz2/二维低秩等路线；当前无格式过整库+CPU+独立留出验收，生产保持旧默认；Agent决策记忆见 `RESEARCH_MEMORY.md`+`research_state.json`；图见 `RESEARCH_ROADMAP.md` | `RESEARCH_MEMORY.md`、`research_state.json`、`RESEARCH_ROADMAP.md`、`research_route.png`、`README.md`、`CONCLUSION_20261224.md`、`RESEARCH_HARVEST_20261224.md`、`SESSION_RESEARCH_SUMMARY_20261224.md`、`design_validation_20261223.json` |
| [`frame_cost`](studies/frame_cost/RESULTS.md) | baseline | 查询解码行数、合并旧点重编与复用率 | `RESULTS.md`、`build_probe.py`、`run_probe.py`、`measurements.json.gz` |
| [`frame_fallback`](studies/frame_fallback/README.md) | partial-landed | 十进制/Float32 回退；提示修复入默认，回退仅显式选项 | `README.md`、`replay.zip` |
| [`clock_steps`](studies/clock_steps/README.md) | rejected | 时间向量步长压缩原型；保留原时间编码 | `README.md`、`RESULTS.md`、`run_study.py`、`*.json.gz` |
| [`value_split`](studies/value_split/README.md) | archived | 值分流原型；补充对照后暂停，无采纳记录 | `README.md`、`reproduce.md`、`build.py`、`driver/`、`evidence.zip` |
| [`merge_schedule`](studies/merge_schedule/RESULTS.md) | rejected（latest16/留大旧区）；后续 tier-k8-r8 已落地于 `4559044` | 多轮重写/读放大；latest16 不适合默认 | `RESULTS.md`、`model.py`、`latest16.py`、`run_pair.py`、`*-results.json` |

## 共享 harness

| 资产 | 状态 | 说明 | 入口 |
|---|---|---|---|
| [`harness/`](harness/README.md) | harness | 旧 V1/V2 矩阵/负载/探针/历史结果；面向历史提交，HEAD 不保证可构建 | `harness/README.md`、`harness/run.py --help`、`harness/check_research.py` |

维护：新增/改名 study 后更新本表、`HANDOFF.md`、`MIGRATION.md`（若改名）、WPR 并跑 `python -B tsdbv2/testdata/research/harness/check_research.py`。历史文档指向旧 `internal/engine/*.go` 的坏链是既有文档债，不在实验任务中批量改写。
