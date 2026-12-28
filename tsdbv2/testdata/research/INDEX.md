# V2 研究索引

<a id="by-problem"></a>

## 按要解决的问题找证据

先读[当前交接](HANDOFF.md#current)和[为什么重构](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#why)，再选对应的一行。下方按日期保存当时的研究记录。架构方案沿用历史性能数据。P0 两处修复与回归均已完成。

| 要决定什么 | 先查哪份原表或代码 | 方案中的判断 |
|---|---|---|
| 查询实际在等谁 | [目标块与线程状态](studies/target_block_20261228/README.md) | 分开块间交接、追加、文件写及通知后调度 |
| 固定到达率查询尾延迟 | [发布与排队](studies/query_schedule_20261228/README.md) | 按块通知，写入与混合场景未过关 |
| 归档残留与搬迁成本 | [归档生命周期](studies/archive_lifetime_20261228/README.md) | 新写先切代，历史空洞按字节预算回收 |
| 封表前集中扩容与封存预算 | [第一阶段及查询、归档反例](studies/seal_growth_20261228/README.md) | 已分配的旧数组继续计费，增长预留可退 |
| 三阶段整体能否验收 | [联合对照与退化归因](studies/joint_accept_20261228/README.md) | 高基数受益，长压与混合等待未过关 |
| 短记录批量持久化与读放大 | [第三阶段已完成](studies/short_batch_20261228/README.md) | [整库与合并 CPU](studies/short_batch_20261228/summary.json) |
| 容量封表和合并负担 | [已完成及边界](studies/capacity_seal_20261228/README.md) | [同预算实测](studies/capacity_seal_20261228/summary.json) |
| 紧凑首点、连续多点和预算落地 | [已完成及反例](studies/compact_live_20261228/README.md) | [容量与写入对照](studies/compact_live_20261228/summary.json) |
| 合并释放整表与生命周期统计 | [实施与复测](studies/merge_ownership_20261228/README.md) | [过期及持有回归](../../internal/engine/merge_ownership_test.go) |
| 扩容、封存与旧快照保留 | [生命周期](studies/lifetime_20261228/README.md) | [逐组数据](studies/lifetime_20261228/summary.json) |
| 查询独立发布通知正式实现 | [性能对照](studies/publication_impl_20261228/README.md) | [并发与恢复回归](../../internal/engine/publication_test.go) |
| 第二或第三行转连续数组与旧引用成本 | [对照](studies/continuous_20261228/README.md) | [旧数组](studies/continuous_20261228/pin.txt) |
| 首点紧凑与分段增长能否兼顾整读 | [容量与聚集](studies/row_layout_20261228/README.md) | [等长读](studies/row_layout_20261228/equal.txt) |
| 首点建槽、索引、扩容及复制 | [追加归因](studies/slot_cost_20261228/README.md) | [交叉结果](studies/slot_cost_20261228/extra.txt) |
| 发布等待、无关测线与内存行和 WAL 子帧成本 | [独立通知与契约检查](studies/publication_20261228/README.md) · [诊断表](studies/publication_20261228/tables.md) | [当前交接](HANDOFF.md#current) |
| 千线退化、持续到达、并发读写和百万换线 | [同工具链复核](studies/ingest_review_20261228/README.md) · [阶段表](studies/ingest_review_20261228/tables.md) | [当前交接](HANDOFF.md#current) |
| 五处审查问题的正式修复与复测 | [修复说明](studies/implementation_audit_20261227/README.md#fixed) · [存储回归](../../internal/engine/storage_contract_test.go) · [大记录校验](../../internal/wal/limited_replay_test.go) | [当前交接](HANDOFF.md#current) |
| P0–P6 的研究落地了多少，哪些边界仍有风险 | [审查和分项结论](studies/implementation_audit_20261227/README.md) · [新增断言](studies/implementation_audit_20261227/audit_test.go) · [文件清单重算与复现](studies/implementation_audit_20261227/audit.py) | [当前交接](HANDOFF.md#current) |
| P5 如何减少解码，P6 如何确定默认策略 | [结论与反例](studies/read_window_20261227/README.md) · [同文件复核](studies/read_window_20261227/run.py) · [可见集](studies/read_window_20261227/verify.py) · [组合复核](studies/read_window_20261227/combined.py) | [当前交接](HANDOFF.md#current) |
| P3 为何保留短段，P4 何时值得开启 | [实测、回退与反例](studies/run_layout_20261227/README.md) · [整库对照](studies/run_layout_20261227/compare.py) · [交替查询](studies/run_layout_20261227/paired.py) | [当前交接](HANDOFF.md#current) |
| P1 首点、P2 压力与提交等待改完效果怎样 | [实现与对照](studies/resident_flush_20261227/README.md) · [驱动](studies/resident_flush_20261227/compare.py) | [验收与下一步](HANDOFF.md#current) |
| P0 交错扫描与合并失败是否真的有错 | [两处均复现](studies/p0_integrity_20261227/README.md) · [原版失败](studies/p0_integrity_20261227/results.txt) · [复现驱动](studies/p0_integrity_20261227/run.py) | [修复验收](studies/p0_integrity_20261227/README.md#fixed) |
| 已有线与新增线分别花在哪，百万线为何全是单点 | [默认基数](studies/cardinality_20261226/tables.md) · [槽与封表核算](studies/sparse_table_20261227/README.md) | [建槽与目录](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#slots) |
| 少封表能否让同线读数相遇 | [累计建槽](studies/origins_20261227/results.txt) · [分区与表切分](studies/origins_20261227/cuts.md) · [驻留上界](studies/residency_bound_20261227/README.md) | [按到达方式判断](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#cuts) |
| 缩槽与单点值头各省多少，原型为何不能直接用 | [阶段计时 b/d/q/dq](studies/stage_cost_20261227/table.txt) · [构造方式](studies/stage_cost_20261227/run.py) | [独立贡献与反例](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#prototype) · [分配与回放约束](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#first-change) |
| Flush 为什么慢，哪些同步可以重叠 | [同步计数](studies/flush_cost_20261227/table.txt) · [确认与恢复条件](studies/flush_cost_20261227/README.md) | [相同语义下的机会](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#durability-proof) |
| 浮点从修补、文本到整数批量编码，哪些能用 | [自动修补](studies/compression_gap_20261223/candidate_autoplaces.patch) · [文本对照](studies/compression_gap_20261223/最终研究总结.md) · [打乱取值](studies/value_structure_20261224/README.md) · [保守布局](studies/layout_cost_20261225/budget.md) | [演进与增量收益](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#float-proof) |
| 能省多少重编码，哪些块能直接搬 | [首编与重编](studies/write_cost_20261226/tables.md) · [可复用比例](studies/coverage_20261227/tables.md) | [合并边界](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#merge-proof) |
| 窗口变快来自压缩还是缓存，为什么热整线慢 | [三方整库与内核](studies/three_way_20261226/tables.md) · [访问局部性](studies/cardinality_20261226/README.md) | [读取代价](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#query-proof) |
| 未上线还要做哪些迁移和回退 | [早期兼容假设](studies/migration_review_20261226/README.md) · [确认未上线后的审查](studies/storage_review_20261226/README.md) | [回退边界](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#rollback) |
| 是否有必要再跑一轮，哪些回归必须保留 | [反例与重开条件](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#reuse) · [上游变化影响](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#recheck) | [风险](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#risks) · [任务](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#tasks) · [验收](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#accept) |

## 2026-12-27 Flush 同步归因

[路径、对照及限制](studies/flush_cost_20261227/README.md) · [实测](studies/flush_cost_20261227/table.txt)。单分区三类文件屏障占主导，并行保留屏障有收益但尾延迟有反例。未改生产。

## 2026-12-27 持久化阶段成本
[对照及反例](studies/stage_cost_20261227/README.md) · [阶段数据](studies/stage_cost_20261227/table.txt)。百万固定组合原型减少分配，但整线读取有风险；小时实采提交路径占主导。未改生产。

## 2026-12-27 首刷短段来源

[假设及结果](studies/origins_20261227/README.md) · [互斥归因](studies/origins_20261227/cuts.md)。五组原始时间与SID核算，快导与准时到达受不同边界限制。未改生产。

## 2026-12-27 持续写入可复用范围

[方法和边界](studies/coverage_20261227/README.md) · [点数与字节](studies/coverage_20261227/tables.md)。默认两实采回放未合并；31天强制合并整帧覆盖极低，逐线有序长列可保留。未改生产。

## 2026-12-27 短测线和整帧复用

[研究与反例](studies/block_reuse_20261227/README.md)。隔离8合1，SID范围分离可保留帧并验CRC，重复测线不适用。降低值直搬门槛出现严重膨胀。无生产改动。

## 2026-12-27 聚集收益界

[聚集上限与合并摊销](studies/residency_bound_20261227/README.md)。固定百万四轮，145万槽下整表最少300万组，理想成对200万，离线极限约161万。未计暂存发布成本，未改生产。

## 2026-12-27 高基数封表

[单表容量与独立重放](studies/sparse_table_20261227/README.md)。百万轮询默认30万点封表，紧凑布局14份降到3份，段数仅降四分之一。150万回访全单点。未接生产或测整库。

## 2026-12-26 默认活跃测线对照

[研究边界](studies/cardinality_20261226/README.md) · [八组结果](studies/cardinality_20261226/tables.md)。固定20万点/s共400万点，百万活跃槽首刷全部单点段，短期目录占比高，查询对访问局部性敏感。未改生产。

## 2026-12-26 未上线 V2 整库架构

[生命周期与布局审查](studies/storage_review_20261226/README.md)。取消历史格式迁移要求。建议保留提交、恢复和分层合并，先统一值列，再评估页与组的物理简化。注意默认 MaxParts=32 与强制1的路径差异。仅文档。

## 2026-12-26 浮点值列迁移静态审查

[迁移方案、格式边界与回滚](studies/migration_review_20261226/README.md)。建议先双读旧写，再独立目录试写。关闭新写不能解锁旧程序，降级需重建验证。仅文档，未改生产。

## 2026-12-26 写入重编码与阶段成本

[分析](studies/write_cost_20261226/README.md) · [阶段表](studies/write_cost_20261226/tables.md)。M 两库每点编码1.112/1.085次，收尾仍有大量首次编码，减半刷盘阈值增加合并和CPU。未改生产。

## 2026-12-26 M、V2、VictoriaMetrics 三方对照

[边界与结论](studies/three_way_20261226/README.md) · [完整表](studies/three_way_20261226/tables.md)。M 较 V2 五库合计小48%，两大库正反序完整写吞吐低约19%，滑窗快，热整线仍有差距。停止缓存细调，优先评估写入收尾与值编解码。未改生产。

## 2026-12-26 常驻命中路径

[归因与边界](studies/hit_cost_20261226/README.md) · [五库](studies/hit_cost_20261226/trial/check/tables.md)。parking 旧降幅未稳定复现。M 在首次真实淘汰前跳过片段查找，保留初载提示，大库滑窗与 J 接近，不能证明普遍提速。未改生产。

## 2026-12-26 按帧复用证据选择缓存粒度

[重放与反例](studies/frame_value_20261226/README.md) · [留出顺序](studies/frame_value_20261226/hold/check/tables.md)。J 恢复 G 整线读量，大库四并发少读约一半，复扫仍落后 I，parking 延长测试确认吞吐下降。未替换生产。

## 2026-12-26 自适应缓存粒度

[实验与反例](studies/adaptive_cache_20261226/README.md) · [同批结果](studies/adaptive_cache_20261226/net/check/tables.md)。I 相对 G 在 field/BDG 滑窗少读61%/54%，跨线复扫接近原始 A。整线复查多读，BDG 四并发两轮吞吐下降，未替换 G，未改生产。

## 2026-12-26 读取放大与 4 MiB 缓存

[记录](studies/read_amp_20261226/README.md) · [同批对照](studies/read_amp_20261226/check/tables.md)。保守研究版读路径 G，两大库滑动请求字节下降约17%，整线分配减少约15%，跨线扫描复查多读约14%到16%。保留候选，未改生产。

## 2026-12-26 读路径与二压边界

[记录](studies/decode_path_20261226/README.md) · [实测](studies/decode_path_20261226/tables.md)。混合帧两大库缩小约1.5%但移动窗变慢，未采用。随机复查受帧缓存影响明显，按返回行数预留可减少整线分配。仅研究目录。

## 2026-12-26 VM 与二次压缩

[记录](studies/vm_secondary_20261226/README.md) · [同机结果](studies/vm_secondary_20261226/tables.md)。v1.150.0 存储库、V2、保守版。VM 长读领先，日索引影响大，浮点并非逐位无损。二压全快档有 18.24% 反例。未改生产。

## 2026-12-26 保守版主体成本与跨测线验证

[记录](studies/headroom_20261226/README.md) · [逐库账本](studies/headroom_20261226/tables.md)。11 库 53072125 B，固定探针信号 0.61%，乐观诊断 2.01%，均非实测整库改进。不进入新算法设计。

## 2026-12-26 数学邻域

[记录](studies/neighborhood_20261226/README.md) · [全量结果](studies/neighborhood_20261226/results.csv)。617333 个旧例外中 359030 个在四步内，独立编号流节省 2157394 B，按值块仍落后 1700649 B，未改生产。

## 2026-12-26 统一整数区间与概率编码

[记录](studies/unified_20261226/README.md) · [首版整库](studies/unified_20261226/tables.md) · [舍入集合与反例](studies/unified_20261226/round.md)。动态规划合并位宽区间，两个舍入路径在受控分母数据上有效。11 实测库仍比上轮保守版大 5.92%，不替换。仅研究目录。

## 2026-12-26 以编码与解码成本选布局

[研究记录](studies/layout_cost_20261225/README.md) · [三方实测](studies/layout_cost_20261225/tables.md) · [保守版](studies/layout_cost_20261225/budget.md) · [短窗交错重测](studies/layout_cost_20261225/budget_replay.md)。保守版只在单段做完整比价，11 库合计 53.07 MB；两组 hourly 固定短窗比融合版快约 28%，仍慢于 V2。研究候选，未改生产。

## 2026-12-25 整数布局与组内共享模型

[记录](studies/fused_20261225/README.md) · [整库实测](studies/fused_20261225/tables.md)。稠密浮点统一编码，不按长度回到 V2。11 库合计较 V2 省 46.7%，较窗口版省 7.0%。写入有波动，hourly 短窗和混合合成仍有退化。仅研究 overlay。

## 2026-12-25 短线选择与窗口解码

[记录](studies/window_20261225/README.md) · [三方实测](studies/window_20261225/tables.md) · [保守版补测](studies/window_20261225/fast.md)。31 天分区、原版 V2 对照，11 库合计省 42.8%，消除 daily 与 GHCN 体积退化，大面板短窗恢复，写入约慢 13–14%。仍有单块短窗、buoy 退化，未改生产。

## 2026-12-25 整数压密整库对照

[研究记录](studies/container_20261225/README.md) · [实测表](studies/container_20261225/tables.md)。独立 overlay 对原版无损 V2，8/11 库缩小，field/BDG 减少 47.9%/49.0%，短窗明显变慢，短线反例增大超过 50%。无通用替换结论，未改生产。


状态：`landed` 已入主线；`partial-landed` 部分落地；`baseline` 基线/诊断；`rejected` 已否决；
`prototype` 仅 opt-in 原型、未上线；`archived` 归档；`harness` 共享旧矩阵。
「WPR」=`tsdbv2/WRITE_PATH_RESEARCH.md`，按日期定位。[12 月 22–23 日的旧候选结论](OPTIMIZATION_PLAN.md)仅作历史对照。[当前交接](HANDOFF.md#current)记录现阶段范围。

## 2026-12-25 固定字长直接排列编号（研究）

[记录](studies/flat_permutation_20261225/README.md) · [实测](studies/flat_permutation_20261225/tables.md)。去掉排列树，A4 样本编码耗时下降 21%/32%，A5 以时间窗配额追回部分字节，全量仍比 A3 大约 4%。未改生产。

## 2026-12-25 批量集合编号（研究）

[记录](studies/batch_sets_20261225/README.md) · [实测](studies/batch_sets_20261225/tables.md)。A3 逐块同码，field/BDG 样本第一版配对加速 2.46/2.51 倍，交替写再省约 14%/8% 耗时。额外两层约束收益很小，未改生产。

## 2026-12-24 两类整块集合约束（研究）

[记录](studies/path_constraints_20261224/README.md) · [实测](studies/path_constraints_20261224/tables.md)。field/BDG 较原集合省约 32%，较旧整数仍大 6.50%/6.78%，成本过高。未改生产。

## 2026-12-24 任意跳变的序列集合（研究）

[记录](studies/set_paths_20261224/README.md) · [实测](studies/set_paths_20261224/tables.md)。整体子集编号容纳突变，field/BDG 较旧双流仍大 58.61%/57.34%，编码耗时也高。未改生产。

## 2026-12-24 驻留与循环的整组生成（研究）

[记录](studies/orbit_rank_20261224/README.md) · [实测](studies/orbit_rank_20261224/tables.md)。模板和切换子集可生成整块，parking 命中 3772/3800，field、BDG 仅 11、10 个非常量循环块，不能通用。未改生产。

## 2026-12-24 整组读数的联合区间表示（研究）

[记录](studies/sequence_object_20261224/README.md) · [实测](studies/sequence_object_20261224/tables.md)。完整读数作为原子，块内联合编码，无数值差分。11 面板仅 parking 胜旧双流，首次原子定价过高。未改生产。

## 2026-12-24 前后档位与余差来源（诊断）

[记录](studies/residual_origin_20261224/README.md) · [分项](studies/residual_origin_20261224/tables.md)。保持差分流，重新拟合步长和相位，field、BDG 可消除的余差毛字节各不足全部值块 0.05%，ETT 65/66 双流块可精确推导。未改生产。

## 2026-12-24 档位与偏差单整数编码（研究）

[记录](studies/joint_levels_20261224/README.md) · [实测](studies/joint_levels_20261224/tables.md)。密集随机档位改善，新增 60 组较双流省 2.42%，收益集中在随机跳档。11 个真实面板零命中，速度未稳定达标，未改生产。

## 2026-12-24 低位与近等距档位（prototype）

[方法、反例与复现](studies/low_bits_20261224/README.md) · [实测表](studies/low_bits_20261224/tables.md)。field/BDG 值块 1.2515/1.2707 B/点，按标签留出省 6.05%/6.49%。全量配对耗时多 2.33%/5.55%，密集档位合成反例慢 59%。非整库，未改生产。

## 2026-12-24 整数尾数与批量概率编码（prototype）

[实现与复现](studies/integer_batch_20261224/README.md) · [11 面板及计时](studies/integer_batch_20261224/tables.md)。field/BDG 全量独立值块 1.333/1.360 B/点，微测中位 39.38 ns/点，逐位一致。未达 1.20/1.25 目标，低位直写约占七成。无生产改动，非整库或真实写入结果。

## 2026-12-24 编码机制与成本（诊断）

[交叉对照与 CPU 采样](studies/codec_mechanism_20261224/README.md)。修补 QVC 与文本在 Zstd、bz2 下排序反转。小块 B 编码约 65% 在概率编码、25% 在十进制转换。暂停远距离引用研究，未改生产。

## 2026-12-24 小块取值与无损原型（prototype）

[记录](studies/block_values_20261224/README.md) · [全量](studies/block_values_20261224/full.md) · [面板](studies/block_values_20261224/tables.md)。field/BDG 1024 点独立值块比同块文本小 10.93%/11.15%，比旧分组文本值流大 5.74%/4.20%。逐位一致，未改生产；远距引用净收益待评估。

## 2026-12-24 乱序值的结构与变化范围（诊断）

[记录与复现](studies/value_structure_20261224/README.md) · [实测表](studies/value_structure_20261224/tables.md)。field/BDG 各 32 个新流，同格式跨线混值比线内乱序多 19.22%/22.94%，近期幅度预测覆盖比错配高 2.99/2.64 个百分点。仅值流，未改生产。

## 2026-12-24 读数与 BWT（诊断）

[研究记录与复现](studies/reading_bwt_20261224/README.md) · [11 面板结果](studies/reading_bwt_20261224/tables.md)。field/BDG 各抽 32 流，单点乱序值流多 12.35%/13.33%，保 8 点多 3.01%/3.36%。变化时等步延续仅约 1%。仅值流诊断，未改生产，短历史预测范围待评估。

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
| [`compression_gap_20261223`](studies/compression_gap_20261223/README.md) | research（无新生产改动） | 同数据 VM/V2 拆账与 FrameTicksRepair 候选（旧）之外，补时间GCD/H5共享残差字典/二进制固定点/值字典/文本+bz2/二维低秩等路线；当前无格式过整库+CPU+独立留出验收，生产保持旧默认；Agent决策记忆见 `RESEARCH_MEMORY.md`+`research_state.json`；图见 `RESEARCH_ROADMAP.md` | `RESEARCH_MEMORY.md`、`research_state.json`、`RESEARCH_ROADMAP.md`、`research_route.png`、`README.md`、`design_validation_20261223.json` |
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
