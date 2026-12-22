# Studies

每个子目录是一次独立研究，入口与状态见 [`../INDEX.md`](../INDEX.md)。

- 现有 21 个目录（18 个迁移前已存在 + 后续新增 `zstd_policy_20261222`、`memory_layout_20261223`、`compression_gap_20261223`）保持平铺：脚本大量使用 `HERE.parent / "<sibling>"` 与 `sys.path.insert`
  做兄弟目录导入/读取（见 `bin/audit/research_inventory.md`），物理上再分组会破坏历史
  脚本。主题分组由 `INDEX.md` 表达。
- 新研究目录命名 `<topic>_<YYYYMMDD>`（例如 `zstd_policy_20261222`），自带
  `README.md`、可复现入口、`RESULTS.md`（有实测时）与 `summary.json`。
- 默认只读其它 study；共享辅助以显式 import/读取为准，改共享文件前先检查引用。
- 原始运行产物写到仓库根 `bin/audit/<run-id>/`（git 忽略），不要写进本目录。
