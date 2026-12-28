# V2 研究与实验资产入口

本目录集中存放 qv-lite 时序库的探针、对照驱动、实验脚本、结果快照和研究结论。
生产代码在 `tsdbv2/internal/`，本目录**不参与生产构建**；所有探针通过 `go test -overlay`
注入测试包，默认不修改生产源码。

## 目录

| 路径 | 用途 |
|---|---|
| [`INDEX.md`](INDEX.md) | 全部研究清单：主题、状态、入口文档、脚本、结果、下一步 |
| [`HANDOFF.md`](HANDOFF.md#current) | 接手先看页首，核对范围、进度与下一项决定 |
| [存储架构重构与分阶段实施方案](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#why) | 为什么改、原有研究解决了什么、哪些任务可以跳过与如何验收 |
| [`OPTIMIZATION_PLAN.md`](OPTIMIZATION_PLAN.md) | 12 月 22–23 日历史候选记录，当时的编号和安排仅适用于旧基线 |
| [`MIGRATION.md`](MIGRATION.md) | 旧 `tsdbv2/testdata/batchdiag` 路径到本目录的映射 |
| [`AGENTS.md`](AGENTS.md) | research 子目录内的精简多 agent 协作约定 |
| [`harness/`](harness/README.md) | 旧 V1/V2 批量矩阵共享运行器、负载定义、探针模板和历史结果 |
| [`studies/`](studies/README.md) | 每个研究一个独立目录（探针/驱动、文档、结果快照）；平铺原因与命名约定见其 README |

## 阅读顺序（新 agent / 新成员）

1. 根 [`AGENTS.md`](../../../AGENTS.md) 的研究约定。
2. [当前交接](HANDOFF.md#current)和[已有结论及重开条件](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#reuse)。
3. 按[问题索引](INDEX.md#by-problem)找到原表，再读对应研究的 `README.md` 或 `RESULTS.md`。
4. `tsdbv2/WRITE_PATH_RESEARCH.md` 中对应日期章节（按时间从新到旧；先读日期最新、与本题
   最相关的一节，不要只读摘要就改动）。
5. 相关生产源码：`tsdbv2/internal/engine/`、`qvp/`、`columncodec/`、`archive/`、`wal/`。

## 研究目录使用约定

- **新研究不散落**：在 `studies/` 下建新目录，推荐 `<主题>_<YYYYMMDD>`（如
  `zstd_policy_20261222`）；独立探针、驱动、汇总脚本、结果快照和说明都放其中。只做
  后续对照时复用已有目录，不覆盖历史原始结果。
- **一项研究一套可复现入口**：至少包含 `README.md`（问题/输入/复现命令/口径/适用条件），
  有实测时再写 `RESULTS.md`（结论、数据表、偏差、推翻条件）和机器可读的 `summary.json`。
- **原始数据放忽略目录**：大型运行输出、pprof、临时二进制、`bin/audit/<run-id>/` 被 git
  忽略；仓库内只提交小体积、已核对、可复算的汇总 JSON/CSV 或压缩包。结果路径必须写
  清运行 ID、基线 commit、环境和保留条件。
- **只做 overlay 原型**：候选实现放研究目录（`*.go.in`、`candidate.patch` 或驱动生成的
  临时副本），经 `go test -overlay` 或在拷贝的源码树里构建。验证通过前不改生产源码；
  涉及研究方向选择或落地时先与用户确认。
- **一条断言要有证据层级**：区分「源码/格式推算」「有界抽样」「控制变量实测」；保留
  预测与推翻条件，不把失败或方向相反的结果改写掉，只追加偏差和适用条件。
- **跨研究依赖保持显式**：现有脚本用 `HERE.parent / "<study>"` 和 `sys.path.insert` 互相
  复用（例如 `archive_profile/run.py` 是共享辅助，`write_pprof/probe_test.go` 被矩阵
  研究复用）。改共享文件前先全文搜索引用并通知当前 owner；同名 `run.py`、`compare.py`、
  `capture.py` 依赖插入顺序，复制/新建脚本时留意。
- **写作用域**：每个共享任务只写自己的 study 目录、对应运行目录和记录段落；不要同时改
  别人的 study 或移动共享目录。跨目录改动在任务说明中列 write scope。
- **完成后更新三处**：`tsdbv2/WRITE_PATH_RESEARCH.md`（问题、预测、实测、偏差、适用条件、
  下一项）、[`INDEX.md`](INDEX.md)（状态与入口）和 [`HANDOFF.md`](HANDOFF.md)（在研项与交接）；
  在任务系统中把任务标 completed。

## 新研究的最小落地步骤

```powershell
# 1. 在 studies/ 下建目录与 README/RESULTS/summary.json；
#    原生 V2 写路径可直接从 studies/write_current 复制探针与驱动，或复用其探针。
# 2. 原始输出写到 bin/audit/<前缀>-<日期>/，不要写进 testdata/。
# 3. 机器可读结果放回 study 目录；用 harness/check_research.py 做快速资产检查：
python -B tsdbv2/testdata/research/harness/check_research.py
# 4. 更新 INDEX.md、HANDOFF.md、WRITE_PATH_RESEARCH.md，并把共享任务标 completed。
```

## 环境基线（除非研究明确另有说明）

Windows 11 amd64、Go 1.26.5、i5-1135G7（4 核 8 线程）、`GOMAXPROCS=4`、`GOGC=100`、
`GOMEMLIMIT=off`、`Synced`、`FlushInterval=-1`、`MemtableBytes=32 MiB`、`MaxParts=32`、
`IngestBlock=2048`、512 点/批。

**主机争用**：2026-12-22 的测量窗口存在外部 CPU 负载（负载采样 24%–100%），墙钟只能作为
同轮交错比较的参考，不能拿历史绝对秒数比较；归因以进程 CPU、线程忙时、pprof on-CPU
样本和落盘字节为准。每次研究应在 `RESULTS.md` 写明当时的争用情况与中位数/范围。

## 快速查看

```powershell
# 当前 V2 写/压缩基线的聚合结果
Get-Content tsdbv2/testdata/research/studies/write_current/summary.json -TotalCount 60
# 复现（已有二进制/运行目录时可 --no-build；建议写新运行 ID，避免覆盖）
python -B tsdbv2/testdata/research/studies/write_current/run.py bin/audit/v2-write-current-20261222 --suite online --points 20000000 --online-reps 3
python -B tsdbv2/testdata/research/studies/write_current/summarize.py
```
