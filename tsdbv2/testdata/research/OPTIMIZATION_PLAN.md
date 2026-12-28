# 历史结论与候选实测（2026-12-22 晚，含 12 月 23 日补充）

> 本文保留当时的版本、结论和候选优先级。接手开发请先读[当前交接](HANDOFF.md#current)及[架构评审稿](../../../docs/STORAGE_V2_REFACTOR_PLAN.md#why)。新旧任务编号各自独立。

基线 `2d82f59`，**生产代码仅 2026-12-23 内存优化一处改动**（`internal/memtable/table.go` 高基数48行容量档；见 `memory_layout_20261223`）；**压缩候选只做 overlay，未入生产**。本文件只保留经实际测试的结论；完整证据见
`studies/zstd_policy_20261222/{RESULTS,VALIDATION}.md`、对应 `summary.json` /
`validation-summary.json`、`compression_gap_20261223/README.md` 以及 `WRITE_PATH_RESEARCH.md` 2026-12-23 节。

## 结论

**默认写入/压缩路径已出现一个高收益无损候选（2026-12-23：field/BDG 终态整库−34.1%/−35.9%），但仍待审评/补回归，未入生产；已落地的是 2026-12-23 内存占用优化（高基数短序列48行容量档）。**

## 已实际测试

| 候选/动作 | 实际测试结果 | 状态 |
|---|---|---|
| **高基数短序列 48 行容量档（2026-12-23）** | 无预算且序列>64表：handles 峰值236.9→223.9MB（−5.5%）、总分配−11%、配对CPU0.863；noise峰值480.3→416.4MB（−13.3%）、CPU中性；dense门控不触发；全量测试+memtable race通过 | **已采纳（内存优化，生产代码）** |
| **QVC `FrameTicksRepair` 自动小数位 TickRepairs 回退（2026-12-23 overlay，待审）** | field-20m/BDG-2017 同数据 VM对照；V2 baseline floatTail 占约60%值字节(6.83B/行)→候选<0.2MB；终态整库 55.11→36.35MB（−34.1%）、38.23→24.49MB（−35.9%）；单块保险：repair与旧Auto实编取短（交替异常反例1047B→21B）；9留出字节无退化；全量逐位0错；既有 columncodec/engine 全量测试及 -race 通过；高基数/噪声/ULP控制无退化（CPU波动待扩大样本）；VM总盘43.39/30.95MB，V2候选已低于但数据区仍大5–6% | **有前景的无损候选，overlay 未合入；见 `compression_gap_20261223/`** |
| `PrepareTags` + `WriteFloatBatchRefs` | 50k 序列、20M 点：wall 5.41→3.25 s、CPU 9.27→5.69 s；文件和逻辑不变 | **调用方用法建议，不是引擎优化** |
| Zstd 阈值 1/8（overlay `candidate.patch`） | 20M/60M 高熵：Flush −65–71%、sealWait/阻塞→0、L0 字节 +0.22–0.23%；60M 4 次 merge 下 CPU 0.910、L0 +0.23%（通过）。但 `mixed` 20M：字节 +0.04%、Flush −12.4%、**CPU 配对 1.084，3/3 轮 >1.05（逐轮 1.058–1.102）**；`field` 新 2 轮 CPU 约 1.17、Flush +4.6%（旧 5 轮 1.019，冲突）。多分区和旧 DB 读路径无回归（0 mismatch） | **不通过全场景安全门禁，不默认采用；未应用生产** |
| skip-window（opt-in 原型，默认 `skip_window=0`） | 高熵 no-merge：d16 CPU 12.52/写出 144.96 MB → skip4 **8.95 / 153.23 MB（L0 +5.71%）**、skip16 8.44/154.64；merge：skip4 10.03/255.44（+3.35%）；`field`：skip4 **+5.15%**、skip16 **+13.15%**；`mixed`：skip4 +0.98%、CPU 11.67 vs d16 12.11；`dense-dec2` skip=0、无变化。skip 高熵读路径通过（0 mismatch），mixed/合并/60M 读路径未测 | **仅 CPU↔磁盘取舍的 opt-in 原型；skip16 否决；不默认开启，不可称可上线** |
| 1/4 阈值、首帧 fast、全局 `noCompress`、`CompressWorkers=4` | 1/4 与 1/8 同字节/Flush、CPU 无优且 field 更差；首帧仅 0.14% 帧、无收益；全局不压使 dec2 文件膨胀 8–10 倍；w4 单分区小帧无收益、高熵更慢 | **否决** |
| 普通刷盘直写 `.qvp` | 历史 `687c3af` 只改了**合并路径** `DirectWriter`；普通刷盘仍走 `Image`，>4 MiB 溢盘拷贝。本轮未实现普通刷盘候选，掉电/恢复窗口未验证 | **不列为候选** |

## 若还要继续（仅在用户明确限定后）

- **压缩候选**：先审 `compression_gap_20261223/candidate_autoplaces.patch`（4处源码：新策略 `FrameTicksRepair`，无格式变化）；补 QVC 单元/控制回归、全量 tests/race、BDG CPU复测、查询读帧/写速和跨批次/60M；确认后入生产。若继续追 VM 数据区5–6%，再试时间delta2/更大块（初写 tile4096 基本持平、终态未再测；Zstd高档只−1.5–2.9%）。
- **限定纯高熵、能接受磁盘增长**：可继续评估 `skip4`（配置默认关闭）；需先定字节上限、读路径、混合/合并/60M 与恢复回归。`field` 已实测 +5.15%，不能当作“无代价”。
- **想应用 1/8**：先查清 `mixed` 的 CPU 回归与 `field` 冲突根因，补独立轮次与读路径；在此之前不得作为默认改动。
- **其它方向**（普通刷盘直写、`ingestLoop` 固定成本）没有完成候选实现/掉电验证，不在当前方案内。
- 历史已否决研究（时间编码、last-timestamp、latest16、QVC 解码缓冲复用等）见 `INDEX.md`，不重启。
