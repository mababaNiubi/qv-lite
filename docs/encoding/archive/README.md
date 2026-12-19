# 编码实验与过程文档归档

这里保留 12 份项目过程文档，以及最初交给项目评审的两阶段压缩提案。各报告中的“当前”“下一步”和“默认”按该轮实验理解。接入代码时，请从维护中的指南查实际入口、格式版本和验证方法。[值列编码接入指南](../README.md)

想从多轮结果追查某种优化为何采用、什么时候会退化，可从经验总结回到原始记录。[时序编码研究与优化经验](../LESSONS_LEARNED.md)

按旧文件名查找时，原 `cmd/tscompressbench/README.md` 的完整实验报告现收为 `baseline/BENCHMARK_PROTOTYPE.md`。其余 11 份过程文档沿用原文件名。

## 按问题查原始记录

| 想查的问题 | 原始记录 | 可以用它核对什么 |
| --- | --- | --- |
| 一开始想验证什么 | [最初的两阶段压缩提案](baseline/two_stage_tsdb_compression_spec.md) · [首轮基准程序和结果](baseline/BENCHMARK_PROTOTYPE.md) | 先整理噪声、再利用二阶段压缩的设想，以及早期 `two-*` 原型使用的列头、模式和基线。 |
| 是否只对某一种 IoT 模型有效 | [场景矩阵与反例](baseline/SCENARIO_MATRIX.md) · [24 个应用场景的结果](baseline/APPLICATION_RESULTS.md) · [生产编码基线和测试方案](baseline/PRODUCTION_TEST_PLAN.md) | 状态驻留、非匀速累计、过零、周期漂移、突变、缺测和随机噪声的区别。可查每轮用的种子、块长和旧编码。 |
| 原始浮点、刻度和例外为什么有时能省、有时变大 | [算法判据与逐轮证据](columns/ENCODING_METHOD_AND_EVIDENCE.md) · [一阶段实现试验记录](columns/COLUMN_CODEC_RESEARCH_NOTES.md) | 从原提案的尾数处理，到 XDMI、完整位 XOR、精度修正和重复浮点的对照。含平稳温度与累计量早期退化的原因及复测。 |
| 时间预测、共享时间和跨列关系试过什么 | [可逆预测与残差设计](columns/TIME_PREDICTION_ENCODING_DESIGN.md) · [预测实验与反例](columns/TIME_PREDICTION_EXPERIMENTS.md) | 模型所需的起点、断档和非匀速采样的代价，以及合成验证和实采证据各自覆盖的范围。 |
| 真实数据具有什么变化特征 | [实采分布与刻度判断](field-data/TIME_SERIES_FEATURE_REVIEW.md) · [真实曲线、留出窗口与落盘结果](field-data/TIME_SERIES_BEHAVIOR_AND_ENCODING.md) | 电力、潮位、住宅表、交易、波形等来源。可追到训练与验证窗口、同一列的反例和最终文件大小。 |
| 帧布局和二阶段究竟省在哪里 | [段文件布局及标量刷段试接](storage/SEGMENT_FORMAT_DESIGN.md) · [独立值包、Zstd 和分流实验](storage/TWO_STAGE_VALUE_PACKETS.md) | `BlockFile` 候选布局、已实现的标量试接、独立记录和含时间帧的不同口径，以及额外 Huffman 与按用途分流的代价。 |

## 测试数据和测量结果

| 要重放的输入或结果 | 仓库位置 |
| --- | --- |
| 61 份固定种子的单列 CSV，含各文件校验和 | [workloads-seed42.zip](../../../cmd/tscompressbench/testdata/workloads-seed42.zip) |
| 公开数据的来源、留出窗口、下载与导出 | [采样与切分](../../../cmd/tscompressbench/feature_review/samples.py) · [公开来源记录](../../../cmd/tscompressbench/feature_review/temporal_sources.json) · [固定窗口导出器](../../../cmd/tscompressbench/feature_review/temporal.py) |
| 旧列编码与 QVC 的逐轮日志、落盘与 CPU 对照 | [实验输出目录](../../../cmd/tscompressbench/evidence/) · [生产基线 A/B](../../../cmd/tscompressbench/evidence/production-ab.json) |
| 39 个窗口的最终记录字节与一阶段摘要 | [编码器重放结果](../../../cmd/tscompressbench/feature_review/encoder_replay_results.json) · [两阶段候选实验结果](../../../cmd/tscompressbench/feature_review/value_packet_results.json) |

源数据、测量输出和可执行脚本保存在测试程序原有目录，包内的格式测试继续直接读取 QVC 文档里的十六进制。最初提案按原文件收录，SHA-256 为 `01e3454eecf4dfc1a24f95b20872918afe137457cee26e28a35e4b8325583956`。[当前复测命令](../../../cmd/tscompressbench/README.md)

## 相关存储与性能专题

存储后端有自己的设计和验收记录。复查值编码之外的提交、索引或网关写入成本时，可直接回到对应专题。

- 单表后端的实际入口、原型测量和架构决策。[tsdbv2 开发指南](../../../tsdbv2/README.md) · [存储研究总结](../../STORAGE_V2_RESEARCH_SUMMARY.md) · [原型验证结果](../../STORAGE_V2_SPIKE_RESULTS.md) · [架构评审](../../STORAGE_V2_DESIGN_REVIEW.md)
- 先前的写入性能审计、热点剖析和 Simple8b 对照。九月性能审计可用 `git show codex/v1-workspace-snapshot:docs/performance-audit-2026-09-11/README.md` 查看。[十一月写入测量](../../write-performance-2026-11-05/README.md) · [Simple8b 专项](../../write-performance-2026-11-05/simple8b-round/README.md)
- 独立维护的架构优化计划、验证步骤及证据。[架构专题](../../architecture-optimization-2026-11-18/README.md) · [优化计划与验收记录](../../optimization-program-2026-11-18/README.md)
