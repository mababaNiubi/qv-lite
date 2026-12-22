# 共享 V1/V2 批量矩阵与历史 harness

本目录是原 `tsdbv2/testdata/batchdiag/` 根目录文件迁移后的共享 harness，供历史 V1/V2
矩阵、负载定义和系统测试复现使用。它**不是**当前 V2 写路径的唯一探针：最新写入/压缩
实验见 `../studies/write_current/`（以及后续 `zstd_policy_*` 研究）。

## 文件

- `run.py`, `run.go`：V1/V2 批量矩阵入口，套件 capacity/writers4/mixed/edge/wind/exact/field；
  `--compare-ref` 做版本轮换；overlay 注入 `v1_probe.go.in`、`v2_probe.go.in`、
  `wal_counts.go.in`。`ROOT` 由脚本位置推导到仓库根。
- `load.go`, `fixture.go`, `field.go`, `backend.go`, `metrics.go`：负载、预期值、实采 CSV、
  V1/V2 后端适配和结果指标。
- `e2e_probe.py`、`mixed_ab.py`、`frame_levels.py`、`wal_value_bytes.py`、`test_run.py`：
  历史单点/版本对照、Zstd 档位、WAL 字节估算和轮换顺序自测。
- `diagnosis.json`、`measurements.jsonl`、`system_runs.jsonl.gz`、`optimization_runs.jsonl.gz`、
  `mixed_latency_runs.jsonl.gz`、`query_tail_runs.jsonl.gz`、`wind_partitions.jsonl`：
  历史原始/汇总记录；解释入口见 `tsdbv2/PERFORMANCE.md`、`SYSTEM_TESTS.md`、
  `QUERY_LATENCY.md` 与 `tsdbv2/WRITE_PATH_RESEARCH.md`。

## 使用与边界

```powershell
python -B tsdbv2/testdata/research/harness/run.py --help
# 历史对照通常依赖已忽略的输入缓存或历史 Git 对象，按对应文档准备后再跑。
```

这些入口面向历史提交（如 `d3e50fe`、`3923a13`、`919f0cf`、`a363558`、`771ac72`）和当时的
V2 API/overlay 锚点；当前 `2d82f59` 已统一为 `DB`/`Database` 门面并重组了 engine 文件，
历史脚本不保证在 HEAD 直接可构建。不要为了修旧脚本而改生产代码；新实验优先使用
`studies/write_current` 的当前探针模板。只有复现旧记录时才按记录中指定的 commit 和输入
准备环境。

若历史矩阵脚本确实需要在 HEAD 复现，先补一个当前分支的兼容移植研究，记录哪些 API/
overlay 锚点已变化，再运行；不要把“能 `--help`”当作“能复现历史数字”。
