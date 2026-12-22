# Zstd 回退策略与省压缩窗口评估（zstd_policy_20261222）

基线 `2d82f59`，生产源码未改；全部为 `go test -overlay` 原型。结论见
[`RESULTS.md`](RESULTS.md)（首轮 20M）与 [`VALIDATION.md`](VALIDATION.md)（60M/混合/多分区/读路径
复核与 skip-window 原型）；逐次值在 [`summary.json`](summary.json) 与
[`validation-summary.json`](validation-summary.json)。**当前结论：1/8 不通过全场景安全门禁，
不默认采用；skip4 只是 opt-in 的 CPU↔磁盘取舍；生产未改。**

## 文件

| 文件 | 用途 |
|---|---|
| `probe_test.go.in`, `run.py`, `frames.py`, `summarize.py` | 首轮 20M 阈值实验：overlay 注入 `researchFastSaveDenom`（16/8/4）与 `d8-first`；帧解析、聚合 |
| `validate_probe_test.go.in`, `validate_run.py`, `validate_summarize.py` | 复核：60M、mixed、多分区、skip_window 原型（默认 0=关闭） |
| `validate_read_test.go.in` | 读路径实测：同进程交替查询 d16/d8/skip4/skip16，校验返回点与延迟 |
| `candidate.patch` | 仅 `part_writer.go` 1/16→1/8 与两处注释的最小 diff；**未应用** |
| `RESULTS.md`, `VALIDATION.md` | 收紧后的结论与关键表；预注册、逐次值保留在 JSON/git 历史 |
| `summary.json`, `validation-summary.json` | 机器可读逐次值、门禁与帧统计 |

原始运行（git 忽略）：`bin/audit/v2-zstd-policy-20261222/`（首轮 85 计时+10 profile）与
`bin/audit/v2-zstd-validate-20261222/`（复核 70 次写入 + 读测试）。

## 注入与校验

- 首轮：overlay 副本在 `partWriter.writeFrame` 用 `researchFastSaveDenom` 替代常数 16
  （16/8/4），并记录 default/fast 帧数；`d8-first` 仅首帧强制 fast（H4 对照）。标准 `d16`
  与生产行为一致（除计数变量）。默认 `fastFrame` 语义：上一帧 raw≥4 KiB 且节省
  `< raw/分母` 才用快速档；压缩不比原样小仍存 PlainFrame。
- 复核：`skip_window=W`（默认 0）在 fast 帧节省 `<1/8` 后跳过接下来 W 帧的外层 Zstd（QVC
  照常、`PlainFrame`、帧头/CRC/目录不变），窗口后用一帧 fast 复探；≥1/8 时回 default。
- 每轮独立进程、新库；合成场景重开后全量逐行按 `uint64` 位校验；field（PAN1 1,574 序列/
  20M 行）按每序列多重集哈希全量核对；另用公开 `QueryFloat` 抽查。错误会使该轮失败。

## 复现

```powershell
# 首轮 95 次（85 timing + 10 profile，约 20–25 分钟）
python -B tsdbv2/testdata/research/studies/zstd_policy_20261222/run.py bin/audit/v2-zstd-policy-20261222 --reps 5
python -B tsdbv2/testdata/research/studies/zstd_policy_20261222/summarize.py bin/audit/v2-zstd-policy-20261222
# 复核（60M/mixed/多分区/skip/读路径；命令见 validate_run.py --help）
python -B tsdbv2/testdata/research/studies/zstd_policy_20261222/validate_run.py --help
```

## 口径与边界

Windows amd64、Go 1.26.5、i5-1135G7、`GOMAXPROCS=4`、`GOGC=100`、`GOMEMLIMIT=off`、
`Synced`、`FlushInterval=-1`、32 MiB 内存表、512 点/批、单表。主机有外部负载，绝对墙钟/CPU
跨时段不可比；结论以交错中位、逐轮配对 CPU、Stats/帧字节与读查询为准。未测：60M dec2/field、
mixed 读路径、skip 的 mixed/合并/60M 读路径与 profile、跨平台、生产全量回归。历史旧长文已压缩。
