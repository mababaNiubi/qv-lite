# 研究目录迁移记录（2026-12-22）

原位置 `tsdbv2/testdata/batchdiag/` 已整理为 `tsdbv2/testdata/research/`：
根目录的 23 个共享 harness 文件移入 `harness/`；`studies/` 下现有 19 个研究目录 =
迁移前已跟踪的 17 个旧子目录 + 迁移前新建且未跟踪的 `write_current` + 本次新增的
`zstd_policy_20261222`。并新增 `README.md`、`AGENTS.md`、`INDEX.md`、`HANDOFF.md`、
`OPTIMIZATION_PLAN.md`、`studies/README.md`、`harness/README.md`、`harness/check_research.py` 和本文件。

## 路径映射

| 旧路径 | 新路径 |
|---|---|
| `tsdbv2/testdata/batchdiag/run.py`, `run.go`, `*.go`, `*.go.in`, 根结果文件 | `tsdbv2/testdata/research/harness/<文件名>` |
| `tsdbv2/testdata/batchdiag/<study>/...` | `tsdbv2/testdata/research/studies/<study>/...` |

`<study>` 为以下 18 个迁移前已存在的目录名（其中 17 个在 git HEAD 的旧 `batchdiag` 下已跟踪；`write_current` 是迁移前新建、尚未跟踪的目录），另本次新增 `zstd_policy_20261222`：
`archive_profile`、`clock_steps`、`flush_tail`、`frame_cost`、`frame_fallback`、
`ingest_cpu`、`ingest_waits`、`last_timestamp`、`managed_store`、`mem_index`、
`merge_schedule`、`order_check`、`sealed_pairs`、`value_split`、`write_budget`、
`write_current`、`write_matrix`、`write_pprof`。

## 已完成同步

- 仓库文档内全部 `testdata/batchdiag` 路径引用改为新路径（包括 `docs/v2`、`docs/encoding`、
  `tsdbv2/*.md`、`AGENTS.md` 入口链接以及研究 README）。
- 所有研究 Python 脚本的 `HERE.parents[N]` 统一加一（目录整体加深一层）；兄弟研究导入
  `HERE.parent/"<study>"` 保持不变。根 harness 的 `run.py` 构建目标改为
  `./tsdbv2/testdata/research/harness`，可执行名改为 `research-harness[.exe]`。
- 研究 Markdown 的相对链接按新层级重算（跳出 study 的链接补一级 `../`）。
- `value_split/go.mod` 模块路径更新为 `.../tsdbv2/testdata/research/studies/value_split`。

## 未迁移内容

- `bin/audit/` 下的历史运行目录、pprof、二进制和忽略数据不移动；文档中的运行目录名保持
  原样（如 `bin/audit/v2-write-current-20261222`），它们与迁移前相同。
- 历史记录中引用已不存在生产源码文件名的坏链未在此次迁移中改写；这些是文档随代码重构
  产生的过期链接，与目录迁移无关，见 `HANDOFF.md` 待办。
- 旧 `batchdiag` 路径在当前仓库不存在；需要访问旧记录时用本映射，或查 git 历史。
