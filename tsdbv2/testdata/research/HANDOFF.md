# V2 存储研究交接

<a id="current"></a>

## 目标块归因 · 2026-12-28

[写入与查询尾部阶段](studies/target_block_20261228/README.md)。单表共享 WAL 锁等待小，接入交接、追加与唤醒调度均有反例。只做研究。

## 查询发布调度 · 2026-12-28

[固定负载和反例](studies/query_schedule_20261228/README.md)。已按成功块通知。千线端到端尾延迟改善，写入和混合负载仍有退化，未通过全面性能验收。

## 归档生命周期 · 2026-12-28

[空间回收和写放大](studies/archive_lifetime_20261228/README.md)。3600 万点新写零搬迁，消除 40,372,361 B 失效前缀。旧布局重开搬迁 21,310,361 B。小空洞暂留，后续关注固定查询负载下的尾延迟。

## 长线增长与封存结算 · 2026-12-28

[同预算结果与限制](studies/seal_growth_20261228/README.md)。定长预算路径整块预判翻倍，封存退未用增长预留。注意持续写入计时波动、归档失效区和并发压力切代。未改查询发布契约、磁盘或合并规则。

## 三阶段联合验收 · 2026-12-28

[同预算对照、原始结果与边界](studies/joint_accept_20261228/README.md)。旧写路径为重建。保留高基数收益，长压和混合等待尚未过关。

## 当前交接 · 2026-12-28 · 短记录批量持久化已落地

[实测、限制和复现](studies/short_batch_20261228/README.md)。普通组保留 QVP v8，包含短组的数据区写 v9，升级前保留一致备份。连续单点和双点有收益，混合组走原列。保留长线时间波动与四十万线查询反例。

## 2026-12-28 · 容量封表已落地

[同预算对照和反例](studies/capacity_seal_20261228/README.md)。百万线首刷全单点，封表减半，四十万线聚集改善但合并重编码增加。保留合并策略与磁盘格式。下一步先评估剩余短记录成本。

## 2026-12-28 · 紧凑内存表已落地

[第一阶段实测和限制](studies/compact_live_20261228/README.md)。百万线累计分配降约三成，逻辑封表和文件格式保持，写入有反转。后续需单独判断容量封表的价值。旧布局探针不直接适用。

## 2026-12-28 · 合并只持有选中数据区

[正式实现、统计定义与配对](studies/merge_ownership_20261228/README.md)。合并选区后释放快照，查询仍保留原有语义。Stats.Memtables 按代计活动、封存、旧视图保留。万线双写的工作集峰值降低，读尾部有反例，未改变内存布局与文件格式。旧版探针仅适用对应源码。

### 2026-12-28 · 内存生命周期

[在途与旧视图](studies/lifetime_20261228/README.md)。万线双写合并视图额外保留最多 81.75 MiB，普通查询未观察到独立旧数组跨发布。先评估合并只固定输入文件。未改生产。

### 2026-12-28 · 独立发布通知落地

[实现与并发证据](studies/publication_impl_20261228/README.md)。范围、末值及扫描使用独立表级通知，保留前序失败、同步和关闭排干。旧覆盖原型仅作历史资料。双写 P99 两轮降低，千线存在反转，不能承诺固定收益。内存表未换。

### 2026-12-28 · 连续多点与旧数组

[升级与保留压力](studies/continuous_20261228/README.md)。紧凑首点有效，连续整读未稳定追平。十万线保留所有旧数组时聚集优势几乎消失。先查实际引用周期，未改生产。

### 2026-12-28 · 单表布局

[等容量重放与等长读](studies/row_layout_20261228/README.md)。首点紧凑有潜力，反向分段整读退化，稀疏 ID 不减组。仅独立内存实验，未改生产。

### 2026-12-28 · 内存表追加归因

[单表诊断](studies/slot_cost_20261228/README.md)。百万轮询每代重建槽，旧行复制为零。当前槽 104 B。优先评估单点紧凑表示的完整费用，保留长线与乱序反例。

### 2026-12-28 · 发布屏障与写线程成本

[逐请求诊断与独立通知原型](studies/publication_20261228/README.md) · [结果表](studies/publication_20261228/tables.md)。保留表级前序错误与整批可见。原型在构建覆盖中分离读取目标与完成通知，未接生产。重点看换线写尾反例和并发新标签边界。原精度浮点行追加成本高于 WAL 子帧构造，未计日志追加与同步。后续优先验证通知机制的完整生命周期与内存表首次建槽开销。

### 2026-12-28 · 第二阶段写入复核

[千线归因与并发反例](studies/ingest_review_20261228/README.md) · [逐轮数据](studies/ingest_review_20261228/tables.md)。同工具链千线短回放未重现固定退化。600 万点/s 能追回，1200 万点/s 两版都积压。百万换线峰值下降，写批尾部仍有退化。双写双读读 P99 与等待发布的 P99 接近。建议下一步关联整批发布与慢读，并拆清内存追加、WAL 构帧成本。保留默认配置和一致性语义。

### 2026-12-28 · 第一阶段修复

[审查复测与适用范围](studies/implementation_audit_20261227/README.md#fixed)和[正式存储回归](../../internal/engine/storage_contract_test.go)。下方审查中五处问题已修复，原探针六组通过。未改默认配置或码流。带预算的超大声明可能额外同步 SERIES，复杂值列直搬需要更多校验。

### 2026-12-27 · P0–P6 实现复核

先看[落地范围、五处差异和后续顺序](studies/implementation_audit_20261227/README.md)及[可重放断言](studies/implementation_audit_20261227/audit_test.go)。本轮没有改生产。常规 22 项通过，额外 6 组有 5 组触发断言。分别为定长表 WAL 声明工作区越预算、失败提交提前计数、同 SID 跨段倒序、损坏值列直搬及恢复软计量差异。中间两项文件问题仅用内部异常输入复现，正常浮点逐位对照通过。优先处理写入契约和千线接收期退化，保留默认策略。旧研究 M 相对当前可选修补的 21.35% 差额只对应三个历史长分区样本。未决定启用新编码。

### P5、P6 背景

[最终组合、实测和未覆盖项](studies/read_window_20261227/README.md)。工作区包含 P0–P6，基线提交本身不含这些改动。默认从目录取得已知输出行数，规则时间与部分值布局按窗口恢复。完整性检查仍覆盖命中段。缓存未命中仍解整帧。无版本升级，`CompactFloats` 继续默认关闭。下一次只有实际负载显示高冷读或发布等待，才分别按帧请求量及等待路径评估。不要再用编码字节或命中耗时替代物理读取结论。

### P3–P4 背景

[段读取、可选修补、同机实测和回退](studies/run_layout_20261227/README.md)。工作区包含 P0–P4。默认改进段校验和读取，仍用原编码。`Options.CompactFloats` 默认关闭。较密的近网格长段可以节省空间，查询有退化反例。不要把 31 天分区的结果外推到小时采样的一小时分区。没有新增版本、批量概率流、短段模式或扩大直搬。P5 的读取复核见上。

### P0–P2 背景

`codex/v2-float-storage`，代码基线 `02a62dd` 加工作区的 P0、P1、P2。先读[实施、同机对照与验收记录](studies/resident_flush_20261227/README.md)。早期交接快照和仅检出基线均不含这些生产改动。

- P1 首点槽 104 B，第二点使用分块小数组，首次时间回退再建乱序状态。正常发布、有界回放与预算均接通。百万线两次回放累计分配减少约 39%，峰值下降 13%–27%，整线计时方向不一致。未证明稳态吞吐或压缩率提高。
- P2 在 `Stats.Seals` 记录原因和容量，写预算先结算再判断压力，Flush 只等已捕获的表级提交前缀。关闭仍排干。保留默认软阈值和文件同步次序。全包、vet 与定向 race 通过。
- [P0 修复](studies/p0_integrity_20261227/README.md#fixed)仍在，两个失败用例已纳入常规回归。P3 已复用旧 Q 的成本证据。

### 后续架构背景

**目的。** 相同内存与持久化条件下，持续接写、积压能排空、边写边查和恢复可控，尽量减小整库。先读[为什么要改](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#why)及[阶段取舍](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#roadmap)。下面三件事足以决定从哪里接手。

| 已经弄清 | 对本次开发的影响 |
|---|---|
| [默认百万固定线](studies/cardinality_20261226/tables.md)按 20 万点/秒，约 5 秒回访，约 1.5 秒封表，首刷 400 万点全为单点 | 同线能否聚集在首刷编码前已经决定。先降每代建槽开销，不承诺缩槽能聚合、能省磁盘或能提高吞吐。新增名称的长期目录成本另算 |
| [阶段原表](studies/stage_cost_20261227/table.txt)中 `b.s1000000.2 → d.s1000000.2` 仅换内存，累计分配约 1,040 → 472 MiB，工作集峰值约 752 → 593 MiB，写到收尾 2.806 → 3.489 秒。单项只有一轮 | 保留分配量级，未证明提速。`dq` 还换了单点落盘方式，整线抽查变慢，不能把组合的收益或退化分给某个单项。排除关闭时取消合并的 `.p` |
| [大分区五库](studies/three_way_20261226/README.md)中 M 省约 48%，两大库含收尾吞吐却下降。[同样的 field 输入](studies/origins_20261227/cuts.md)按不同到达方式会有完全不同的长段机会 | 保留精确修补与批量整数两种候选。不能把 M 当默认收益，不能直接搬研究补丁。只有实际长段值字节还有分量才进入 4A |

### 接续原则

- **已有答案不重跑。** 先读[反例与重开条件](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#reuse)。要重开先记录哪条前提变化、哪种结果会改变决定。缺研究文件先查交付包和工作区，避免用新结果覆盖旧表。当前方案和部分 12 月 24–27 日材料尚在工作区，单检出基线不含完整交接。
- **下次交接改本节。** 写明已获准范围、已完成到哪个任务、沿用或推翻的证据、仍未解决的一个决定和最小下一步。原始数据与预测留原处，按[交接规则](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#handover)同步研究索引和写入记录。

---

## 历史研究摘要

以下按当时的基线和目标保留。需要决定当前工作时回到[当前交接](#current)。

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


**历史基线提示（12 月 23 日）**

基线 `2d82f59`；**生产代码仅 2026-12-23 内存优化一处改动**（`internal/memtable/table.go`，高基数短序列
48 行容量档）。**压缩候选只做 overlay，尚未应用生产**。先读 [`README.md`](README.md)、[`INDEX.md`](INDEX.md)、
[`OPTIMIZATION_PLAN.md`](OPTIMIZATION_PLAN.md) 与 `tsdbv2/WRITE_PATH_RESEARCH.md`（2026-12-21/22/23 已压缩）。
不要把旧候选/估算当成果。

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

## 2026-12-23 当时的结论（已实测/已落地）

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
  旋钮单列。见 [`compression_gap_20261223`](studies/compression_gap_20261223/README.md)。 其后的时间GCD/H5/二进制固定点/文本+bz2/二维结构等路线、正反结果与下一步优先级见 Agent 记忆 [`RESEARCH_MEMORY.md`](studies/compression_gap_20261223/RESEARCH_MEMORY.md) + [`research_state.json`](studies/compression_gap_20261223/research_state.json)，人读路线 [`RESEARCH_ROADMAP.md`](studies/compression_gap_20261223/RESEARCH_ROADMAP.md)/`research_route.png`；当前无新格式入生产。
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

## 2026-12-23 当时的备选事项（当前安排见页首）

1. 压缩候选：审阅 `candidate_autoplaces.patch`（4处源码：新策略 `FrameTicksRepair`+单块大小保险）；整库级“不更大”需帧/分区比较回退（未实现，勿把单块保险当整库硬保证）；补该策略单元/控制回归、
   全量 tests/race、引擎输出期望、CPU/写速/查询对照；确认终态后再考虑入生产。其次才是时间 delta2 或更大块（数据区仍差5–6%）。
2. 内存：把高基数48档扩展到 field实采/混合基数/多表/60M，确认收益与门控阈值；高基数更长序列另测。
3. 若限定纯高熵：1/8需先查清 mixed CPU回归与field冲突；skip4只作显式配置，需补 mixed/合并/60M读路径。
4. 合并：Linux目录同步/断电注入、2–4核弱机异步merge争用再评估；多核并行/分桶暂缓。
5. 历史已否决研究见 INDEX，不要重启。

## 2026-12-23 当时的协作与环境记录

- 多agent共享任务板，写清输入/验收/推翻条件/write scope；一个study同时一个owner。
- 新研究放 `studies/<topic>_<YYYYMMDD>/`；原始大文件放 `bin/audit/<run-id>/`；候选默认 overlay，成功后
  才改生产并补回归。结束时更新 INDEX/HANDOFF/WPR 并跑 `harness/check_research.py`。
- 环境：Windows amd64、Go1.26.5、i5-1135G7、`GOMAXPROCS=4`、`Synced`、32MiB表；外部负载使绝对wall
  跨时段不可比，用交错中位、逐对CPU、字节与读查询。

[返回当前交接与待评审范围](#current)
