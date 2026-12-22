# 研究资产协作约定（research 子目录）

本目录的完整约定见 [`README.md`](README.md)、[`INDEX.md`](INDEX.md)、[`HANDOFF.md`](HANDOFF.md)；
根 [`AGENTS.md`](../../../AGENTS.md) 仍然适用。接手研究任务时：

1. 先读 `HANDOFF.md` 的当前在研项、已否决项和待办，不要重跑有明确否决理由的实验。
2. 一个 study 同时只由一名 owner 写；共享任务写明输入、验收标准、推翻条件和 write scope。
   只改自己 study 目录、对应 `bin/audit/<run-id>/` 与记录段落；不要覆盖他人原始数据。
3. 新研究放 `studies/<topic>_<YYYYMMDD>/`；默认只读其他 study。跨 study 导入目前依赖
   `HERE.parent/"<sibling>"` 与 `sys.path.insert`，移动/改名会断，先全文搜索并跑
   `python -B harness/check_research.py`。
4. 原始 pprof/大文件/临时二进制只放 `bin/audit/`（git 忽略）；仓库内保存可复算的紧凑
   `summary.json`、文档和必要的小输入。结果要写清基线 commit、环境、输入指纹和口径。
5. 候选实现默认用 `go test -overlay` 或在研究目录的副本树中构建，不改生产源码。研究
   方向调整或准备落地生产前先向用户说明影响并等待确认。
6. 结束前更新 `WRITE_PATH_RESEARCH.md`（保留原预测，补实测/偏差/适用条件/下一项）、
   `INDEX.md` 与 `HANDOFF.md`，运行 `harness/check_research.py`，再把任务标 completed。

历史研究文档里指向 `internal/engine/*.go` 旧文件名的坏链是既有文档债（见 `HANDOFF.md`），
不要在实验任务中顺手批量改写；新增文档链接当前存在的文件。
