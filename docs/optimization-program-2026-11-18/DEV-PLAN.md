# qv-lite 优化工程 · 开发计划

- 版本：v1.0（2026-11-18）
- 配套：[架构与内存优化评估](../architecture-optimization-2026-11-18/README.md)、[测试与验证方案](./TEST-PLAN.md)
- 基线：`codex/tsdb-write-memory-validation` @ `961ccea`，`go test ./...` 全绿 **82.6s**（tsdb 62.5s / server 8.0s / client 6.5s），`go test -race ./tsdb ./server ./container` 全绿 **468s**（tsdb 309s / server 6.3s），Go 1.26.5 / Windows amd64 / GOMAXPROCS=8
- 规模假设：**2 名 Go 工程师 + 1 名评审**（单人事排期见 §3.2）

---

## 0. 约束与政策

| 项 | 决策 | 理由 |
|---|---|---|
| 磁盘格式 | **P0/P1 不改格式**；`.idx` 若升级必须带版本号且旧版本可读；段格式变更只允许在 v2 大版本 | 边端设备没有在线迁移窗口，回退必须可行 |
| 配置 | 所有新行为默认"关闭/保持现状"（`MemoryLimit=0`、`Compaction.Enabled=false`），验收后下一个版本再改默认 | 保证任何里程碑可单独回滚 |
| 单变量 | 每个 PR 只做一件事，附 A/B 证据 | 既有审计已证明多变量混测无法归因 |
| 可回滚 | 每个 PR 必须能 `git revert` 且无数据损坏；格式变更需配套回滚工具 | |
| 依赖 | 不引入新的三方依赖（除已有 zstd/lz4/snappy/xxhash 类） | 边端体积与供应链 |
| 语言 | Go 1.24 兼容（`go.mod`），不使用 1.25+ 特性 | 用户构建环境 |

---

## 1. 总体策略

```
先测量 → 再瘦身 → 再管控 → 再重构 → 最后合并/换格式
 M0      M1/M2     M3        M5/M6     M7/M8
```

五条原则：

1. **先有账本再省内存**：没有 `Stats()` 和预算，任何"省内存"都是盲改。
2. **确定性指标优先于吞吐**：每 tag 字节、每点字节、块/点比、解压次数先达标，吞吐再看。
3. **零语义变更优先**：M1/M2 全是"行为不变、只改时机/结构"，先吃掉这部分确定性收益。
4. **风险递增**：锁与引用计数（M6）是合并（M7）的硬前提，不允许并行跳过。
5. **每个里程碑独立可发布**：M1+M2 → v1.3.2，M3+M4+M5 → v1.4.0，M6 → v1.5.0，M7 → v1.6.0，格式/分区 → v2.0.0。

---

## 2. 工作分解（Epic → 任务）

| Epic | 任务 ID | 内容 | 人日 | 依赖 |
|---|---|---|---:|---|
| **E0 测试基建** | M0-1 | 持久化契约测试（T-CONTRACT-01..04） | 2 | — |
| | M0-2 | `internal/testkit`：gen / oracle / metric | 4 | — |
| | M0-3 | 崩溃注入框架（子进程 + 事后截断/翻转） | 3 | M0-2 |
| | M0-4 | 脚本：run-fast / run-race / run-ab / run-crash / summarize | 3 | M0-2,3 |
| | M0-5 | 基线采集 + v1.3.1 夹具存档 + 二进制 SHA 固化 | 3 | M0-2,3,4 |
| | M0-6 | L0–L3 接入 CI（本地 runner） | 2 | M0-4 |
| **E1 编码器瘦身** | P0-1a | `TimeEncoder` 惰性 simple8b + 单 delta 直写 packed 头 | 2 | M0 |
| | P0-1b | `AdaptColumnEncoder` 只惰性化 schema 三切片（保留 `writePairs`/`seenColumns`） | 1 | — |
| | P0-1c | 字节流一致性 12 形态 + 每 tag 常驻测试 | 2 | P0-1a,b |
| | P0-2a | `BlockFile` 单槽物理块缓存（键=索引项位置，全失效点覆盖） | 2 | M0 |
| | P0-2b | `bindSegment` 扫描判据 `\|\|`→`&&` | 0.5 | — |
| | P0-2c | 缓存失效矩阵回归（死循环/陈旧读/别名 3 坑） | 1 | P0-2a |
| | P0-3a | simple8b 工作区租借（表级串行段写 worker 独占 + 容量上限） | 3 | P0-1a |
| | P0-3b | 超 32768 delta 走一次性工作区 | 1 | P0-3a |
| | P0-3c | 互读矩阵（baseline↔candidate 双写双读）+ `-race` | 3 | P0-3a,b |
| **E2 接入与读块** | P0-4a | `StreamIngestor.flush` 按需分配（去掉每表 50k 缓冲） | 1 | M0 |
| | P0-4b | `internMap` 条数+字节双预算 + 轮换 | 1.5 | P0-4a |
| | P0-4c | 所有端点统一 `http.MaxBytesReader` | 0.5 | — |
| | P0-4d | 单请求表数上限（默认 32）+ 明确错误 | 0.5 | P0-4a |
| | P0-5 | `blockData` 顺序读：4B 前缀与负载一次读，修掉 `lastPhysicalPos` 永不命中 | 1.5 | P0-2a |
| | P0-6a | `MaxQueryPoints`/`QueryTimeout` 默认非 0 | 0.5 | — |
| | P0-6b | `QueryLatest` 窄路径（只等 WAL 水位，不触发段编码） | 1.5 | M0-1 |
| **E3 内存预算** | P1-1a | `Stats()` 五分类记账（ingest/wal/encoder/index/query） | 3 | M0-2 |
| | P1-1b | `MemoryLimit` 配置 + 水位动作注册 | 3 | P1-1a |
| | P1-1c | WAL 读缓存按文件降级 CloseBuffer + 恢复 | 2 | P1-1b |
| | P1-1d | 编码器 LRU 淘汰（先 glow 出块再释放） | 2.5 | P1-1b |
| | P1-1e | 索引冷段淘汰/重载 | 1.5 | P1-1b |
| | P1-1f | 拒绝语义（85%/95%）+ 错误类型 + 指标 | 1 | P1-1b |
| | P1-1g | 记账对拍/水位边界/降级死锁测试 | 3 | P1-1a..f |
| **E4 块与索引** | P1-2a | 块点数上限（默认 4096）+ `glowWrite` 触发 | 1.5 | P0-1a |
| | P1-2b | 块内每 128 点 min/max 小索引（可选段头版本位） | 3 | P1-2a, 格式评审 |
| | P1-4a | `.idx` v2 变长编码（版本号 + 旧读兼容 + 降级工具） | 3 | 格式评审 |
| | P1-4b | `tagBlocks` 惰性构建 | 2 | P1-4a |
| | P1-4c | reader 缓存全局字节预算 + LRU + 共享句柄 | 2 | P1-1a |
| | P1-4d | 索引一致性/重建/淘汰测试 | 3 | P1-4a..c |
| **E5 WAL 单副本** | P1-3a | run 列表结构 + 池化缓冲所有权模型 | 4 | P1-1a |
| | P1-3b | 写入路径：冻结批移交 WAL（去 `appendValue` 二次拷贝） | 3 | P1-3a |
| | P1-3c | 查询/flush 遍历改为 run 粒度 | 3 | P1-3b |
| | P1-3d | 截断释放 + 混合模式 + 崩溃恢复 | 2 | P1-3c |
| | P1-3e | 所有权/串写哨兵/互读/恢复测试 | 4 | P1-3b,c,d |
| **E6 锁与可见性** | P1-6a | `commitSeq` + 可见性水位 API | 3 | M0-1 |
| | P1-6b | 段列表版本 + 读者引用计数 | 3 | P1-6a |
| | P1-6c | flush 短锁发布（编码阶段用 WAL 快照） | 3 | P1-6b |
| | P1-6d | `CreateColumn` 脱 `flushMute`；Meta pending/fsync 分锁 | 2 | P1-6b |
| | P1-6e | 慢读者/死锁/引用泄漏测试 | 4 | P1-6b,c,d |
| **E7 合并与分区** | P2-1a | 段内块重打包（格式兼容，先不做目录分区） | 5 | P1-6c, P1-2a |
| | P2-1b | 合并选择策略 + 限速 + 与 WAL worker 协作 | 3 | P2-1a |
| | P2-1c | 事务化发布 + 崩溃恢复 + 临时文件清理 | 3 | P2-1a |
| | P2-1d | 时间分区布局（v2，目录/命名/迁移工具） | 4 | P2-1c |
| | P2-1e | 过期改为整分区删除 | 2 | P2-1d |
| | P2-1f | 等价性/崩溃/并发/长稳测试 | 6 | P2-1a..e |
| **E8 类型特化** | P2-3a | 固定类型表 SoA 缓冲（ts + float64/int64） | 4 | P1-3a |
| | P2-3b | 编码器接口适配 + 零指针校验 | 3 | P2-3a |
| | P2-3c | 4B delta 时间戳 | 2 | P2-3a |
| | P2-3d | 声明式精度/类型混淆/还原测试 | 4 | P2-3a..c |
| **E9 评估** | P2-2 | WAL 页级压缩 + `SyncMode`（可选，独立开关） | 8 | P1-3d |
| | P2-4 | 列式 v2 存储 spike（时间盒，只出报告/原型） | 10 | P2-1d |

合计：**P0+P1 ≈ 103 人日**，**P2 ≈ 54 人日**。

---

## 3. 排期

### 3.1 两人并行（M0–M7 + P2-2，19 周 ≈ 4.5 个月；v2.0 另需约 10 周）

| 周 | 工程师 A（存储/写路径） | 工程师 B（读路径/接入/基建） | 里程碑/发布 |
|---|---|---|---|
| W1–W2 | M0-1/M0-5 基线采集 | M0-2/M0-3/M0-4/M0-6 测试基建 | **M0 完成**（D1 决策） |
| W3–W4 | P0-1a/b/c、P0-3a | P0-2a/b/c、P0-4a–d | |
| W5–W6 | P0-3b/c、P0-5 | P0-6a/b、M0-5 夹具 | **M1+M2 完成 → v1.3.2**（D2） |
| W7–W8 | P1-1a/b | P1-1c/d、P1-4c | |
| W9–W10 | P1-1e/f/g | P1-2a/b、P1-4a/b | **M3 完成**（D3） |
| W11–W12 | P1-3a/b | P1-4d、P1-1g 回归 | |
| W13–W14 | P1-3c/d | P1-6a/b | **M4 完成** |
| W15–W16 | P1-3e、P1-6d | P1-6c/e | **M5 完成 → v1.4.0**（D4） |
| W17–W18 | P2-1a/b/c（格式兼容合并） | P2-2（页压缩+SyncMode） | **M6 完成 → v1.5.0** |
| W19 | P2-1 合并验收 | P2-4 spike | **M7a 完成 → v1.6.0**（D5） |
| W20+ | P2-3、P2-1d/e/f（分区） | P2-4 报告 | v2.0.0 规划（另约 10 周） |

> 说明：M1 与 M2 无依赖，可完全并行；M3 必须在 M1 之后（要用到 per-tag 指标）；M5 依赖 M3 的记账；M6 依赖 M3/M5；M7 依赖 M6 的引用计数（硬前提）。

### 3.2 单人串行（约 30 周 ≈ 7 个月）

`M0(3w) → M1(3w) → M2(2w) → M3(3w) → M4(3w) → M5(4w) → M6(4w) → M7(5w) → M8(3w)`，每个里程碑后 0.5 周缓冲。**不建议**在 M6 完成前启动 M7。

### 3.3 关键路径

```
M0 → P1-1a(记账) → P1-1b(预算) → P1-6a(水位) → P1-6b(引用计数) → P2-1a(合并)
```

任何一环延期都会顺延 v2.0.0；M1/M2/M4/M5 均可与关键路径并行。

---

## 4. 任务规格（含 DoD 与回滚）

> 说明：E7 拆成 **M7a（格式兼容的块重打包，v1.6）** 与 **M7b（时间分区，v2.0）**。M7a 不改变段文件布局，只重写块与 `.idx`，因此可以独立发布；M7b 涉及目录与迁移工具，必须跟随大版本。

> 每个任务统一要求：**代码 + 测试（对应 TEST-PLAN 的 T-xxx）+ 证据（evidence/<milestone>/）+ 文档/CHANGELOG + 评审签署**。

### M0-1 持久化契约测试

- 产出：`tsdb/contract_test.go`（T-CONTRACT-01..04），`docs/optimization-program-2026-11-18/DURABILITY.md`
- DoD：三种屏障语义在 6 种配置组合下都有断言；文档写明"返回值≠持久化"
- 回滚：纯测试，无回滚需求

### P0-1a `TimeEncoder` 惰性化 + 单 delta 快路径

- 改动：`tsdb/segment_compression_timestamp.go`（3 处：`NewTimeEncoder`、`Reset`、`packed` 编码入口）
- 参考实现：`bin/simple8b-round/candidate/tsdb/segment_compression_timestamp.go`（已验证，勿重写）
- 风险：`Bytes()` 在 `enc==nil` 时的输出路径；`Reset` 后旧字节残留
- DoD：T-ENC-01/02/03/07 通过；`BenchmarkEncodePacked/*` 2–7×；每 tag ≤ 640B
- 回滚：单文件 revert，无格式影响

### P0-1b `AdaptColumnEncoder` schema 惰性

- 改动：`tsdb/segment_compression_adapt_column.go:80-86`，**只改 `columnOrder`/`columnEncoders`/`columnTypes`**
- 禁止：惰性化 `writePairs`/`seenColumns`（审计实测会让结构体写入慢 64%）
- DoD：T-ENC-06 通过；`AdaptScalarWrite` 与 `AdaptStructWrite` 中位数不劣于基线

### P0-2a `BlockFile` 单槽块缓存

- 改动：`tsdb/block_file.go`（新增 `cacheValid/cacheBlockIdx/cacheLen`；`writeHeader`/`flushBlock`/`Truncate`/`Rebind`/`loadAndRecover` 全部失效缓存）
- 已知三个坑（审计 §6.4）：① 键用索引项位置而非物理偏移；② 只缓存完整块；③ 命中时不要改 `decodeBuf` 的 len
- DoD：T-BF-01/02/03/04/06；解压次数 ≤ 物理块数；`go test ./tsdb -run TestBlockFile` 全绿

### P0-3a/b 共享 simple8b 工作区

- 改动：`tsdb/segment_compression_timestamp.go`、`tsdb/column.go`、`tsdb/segment.go`（所有权归"表级串行段写 worker"）
- 规则：工作区按需租借、容量上限（超 32768 delta 用一次性）；输出必须先复制到列自己的结果切片再归还
- DoD：T-ENC-04/05 + T-COMPAT-01/02；互读 8 份 manifest SHA256 一致；`-race` 通过
- 回滚：配置开关 `EncoderSharedScratch=false` 立即回到每列独立

### P0-4a–d server 内存放大

- 改动：`server/ingest.go`（`flush` 只在实际续写时取缓冲；`internMap` 双预算；表数上限）、`server/helpers.go`（统一 body 限制）
- DoD：T-SRV-01/02/07；单请求万表峰值堆 ≤ 64MB；所有端点超限返回 413

### P0-6b `QueryLatest` 窄路径

- 改动：`tsdb/table.go`（新增 `FlushVisible()`：冻结 + 等 WAL 提交，不触发 `maybeFlush`）；`QueryLatest` 改走该路径
- DoD：T-LOCK-01 + T-CONTRACT-01；轮询 `QueryLatest` 时 WAL 批次数与段数不随查询增长

### P1-1a–g 内存预算

- 改动：新增 `tsdb/memory.go`（分类账本 + 水位 + 动作接口）、`tsdb/stats.go`（`Stats()`）；各组件接入记账
- 设计要点：
  - 计费按字节（数字 40、字符串 40+len、结构体按字段数估算），不用点数
  - 引擎预算上限必须 ≤ `GOMEMLIMIT × 0.9`（避免双限冲突）
  - 降级动作必须幂等、可逆、可观测
- DoD：T-MEM-01..05、T-BUDGET-01..04；记账误差 ≤ ±10%；512MiB 下 10 万 tag 无 OOM
- 回滚：`MemoryLimit=0` 恢复全部旧行为（默认即关闭）

### P1-2a/b 块粒度

- 改动：`tsdb/column.go:88-124`（点数达上限返回 false 触发 glow）；段头可选版本位 + 块尾小索引
- 格式政策：小索引放在**段头保留位 + 块尾**，旧版本读到 `DataSize` 之外的字节不受影响；必须用旧二进制验证可读
- DoD：T-QUERY-03/04；10 万 tag `points_per_block ≥ 512`；旧版本可读新段

### P1-4a–c 索引

- 改动：`tsdb/segment_index.go`（`.idx` v2 + 兼容读 v1）、`tsdb/segment.go`（`tagBlocks` 惰性）、`tsdb/reader_cache.go`（全局预算 + LRU + 共享）
- DoD：T-IDX-01..06；`.idx` ≤ 16B/条；淘汰后查询正确
- 回滚：`.idx` 可被任意版本从 `.tsb` 重建（兜底）

### P1-3a–e WAL 单副本

- 改动：`tsdb/file_wal.go`（读缓存结构改为 run 列表）、`tsdb/write_batcher*.go`（所有权移交）、`tsdb/point_iter.go`（run 遍历）、`tsdb/table.go`（flush 遍历）
- 设计要点：
  - run 是"不可变 + 引用计数"的对象；WAL 截断时统一释放
  - 与 `CloseBuffer` 混合模式：按文件降级
  - 去重/最小间隔/末值状态不变
- DoD：T-WAL-01..05；在飞字节 ≤ 60B/点；10 万 tag 常驻 ≤ 200MB；互读 + 崩溃恢复
- 回滚：配置开关 `WalReadCacheMode=decoded|runs`（默认 runs，验收后设默认）

### P1-6a–e 锁与可见性

- 改动：`tsdb/table.go`（`commitSeq`、短锁发布、`CreateColumn` 脱锁）、`tsdb/segment.go`（段版本 + refcount）、`tsdb/table_meta.go`（pending/fsync 分锁）
- 硬性要求：删除路径（`truncate`/`removeOrphanedFiles`/`Remove`）必须走引用计数；**不允许**只缩短锁不加 refcount
- DoD：T-LOCK-01..06；慢读者下写 p99 ≤ 1.2× 基线；flush 写锁持有 ≤ 5ms；72h soak 无泄漏
- 回滚：`QuerySnapshotMode=lock|refcount`（默认 refcount，异常可退回 lock）

### P2-1a–f 合并（先格式兼容，再分区）

- 第一步（v1.6）：**段内块重打包**——同 tag 多个小逻辑块合并为 1 个目标块，重写 `.tsb`/`.idx`，段列表原子替换。格式不变，旧版本可读。
- 第二步（v2.0）：时间分区目录 + 整分区删除。
- 设计要点：临时文件 + 原子 rename；合并事务记录（崩溃后续跑或回滚）；限速（IO 配额）与 WAL worker 错峰；读者引用计数不归零不删旧段
- DoD：T-COMP-01..07；合并后块数 ≤ 1/10；查询 p99 不升；崩溃恢复正确

### P2-3a–d 类型特化缓冲

- 改动：`tsdb/write_batcher_buffer.go`（SoA 变体）、`tsdb/file_wal.go`（run 值编码）、`tsdb/column.go`
- 边界：只对 `ColumnTypeFloat/Int/Bool` 的固定类型表启用；自适应/字符串/JSON 走原路径
- DoD：T-ORACLE 全量对比；每点 ≤ 16B；零指针（`runtime/metrics` 确认无 heap pointers 增长）；写吞吐 ≥ +30%

---

## 5. 分支、提交与发布

### 5.1 分支模型

```
main
 └─ feat/p0-1-lazy-simple8b        （单任务，≤ 400 行 diff）
 └─ feat/p0-3-shared-scratch
 └─ ...
release/v1.3.2      ← 仅 cherry-pick P0
release/v1.4.0      ← M3+M4+M5
release/v1.5.0      ← M6
release/v1.6.0      ← M7（格式兼容合并）
release/v2.0.0      ← 分区 + 类型特化 + 可选 .idx v2 默认
```

- 每条分支的 CI 必须跑 L0+L1+L3（实测 82.6s）+ L2（race，实测 468s），合计约 10 分钟。
- 合并前必须 rebase 到最新 main，并重跑一次 L4 核心矩阵（24 格）。
- 每个里程碑打 tag（`m1-encoders`、`m2-ingest`…），供后续 A/B 构建基线。

### 5.2 提交规范

```
<type>(<scope>): <subject>

- 变更点（对应任务 ID）
- 测试门：G1/G2/G4/G6 通过
- 证据：docs/optimization-program-2026-11-18/evidence/<milestone>/<runid>/
- 回滚：revert / 配置开关
```

`type`：`perf` / `fix` / `test` / `docs` / `refactor`。**禁止**把"优化 + 修复 + 格式变更"混在一个提交。

### 5.3 发布门

| 版本 | 内容 | 格式 | 门 | 回滚方式 |
|---|---|---|---|---|
| v1.3.2 | M1 + M2 | 不变 | G0–G6 | 直接降级二进制 |
| v1.4.0 | M3 + M4 + M5 | `.idx` v2（可选写）、段头保留位 | G0–G8 | `MemoryLimit=0`、`IndexFormat=v1`、`WalReadCacheMode=decoded` |
| v1.5.0 | M6 | 不变 | G0–G8 | `QuerySnapshotMode=lock` |
| v1.6.0 | M7 合并（格式兼容） | 不变 | G0–G8 + 合并等价性 | `Compaction.Enabled=false` |
| v2.0.0 | 分区 + 类型特化 + `.idx` v2 默认 | **变更** | 全部 + 迁移演练 | 提供 `qvlite-migrate --to v1` 回退工具 |

### 5.4 回滚演练（每个发布门必做）

1. 用新版本写 10 万点 → 关闭 → 用旧版本打开 → 查询逐点一致。
2. 用旧版本写 → 新版本打开 → 追加写 → 旧版本再读。
3. 配置降级开关后，行为与基线一致（对比同一负载的指标）。

---

## 6. 代码评审清单（本工程专用）

- [ ] 是否改变落盘字节？→ 是否有 T-COMPAT-01/02 双向互读证据？
- [ ] 是否新增每点/每 tag 分配？→ 是否附 `B/op`、`allocs/op` 对比？
- [ ] 是否新增锁？→ 是否写明锁序、是否压测、是否会与 `flushMute`/`queryMute` 交叉？
- [ ] 是否有池化/复用对象？→ 是否 `clear` 引用、是否在释放路径归还、是否可能被并发复用？
- [ ] 错误路径是否释放资源（文件句柄、工作区、段引用）？
- [ ] 是否有配置开关可回滚？
- [ ] 是否更新 `Stats()` 口径与文档？
- [ ] 是否在 6 种配置组合（AsyncFlush×AsyncCleanup×CloseBuffer）下都验证过？
- [ ] 是否覆盖 ts=0、负 ts、晚到、类型变化、空值五类边界？
- [ ] 新增测试是否 deterministic（无 `time.Sleep` 依赖、无随机未固定种子）？

---

## 7. 资源与人力

| 角色 | 人数 | 职责 |
|---|---:|---|
| 存储/写路径工程师 | 1 | M0/M1/M3/M5/M7/P2-3 |
| 读路径/接入工程师 | 1 | M0/M2/M4/M6/P2-2 |
| 评审（兼性能把关） | 0.5 | 每 PR 评审、G6 签署、Go/No-Go |
| 测试工程支持 | 0.2 | 脚本/CI/证据归档 |

机器：

- 1 台 Windows 性能机（现有，i5-1135G7）：L1–L6。
- **建议新增 1 台 Linux 性能机**（8C/32G/NVMe）：L6/L7，避免 Windows 噪声与 `-race` 工具链限制（Windows 的 race 需要 cgo 工具链；Linux 更可靠）。
- 1 套边缘模拟（2C/2G/SD 卡或容器限内存）：T-MEM/T-BUDGET。

---

## 8. 风险与决策点

### 8.1 Go/No-Go 决策点

| 决策点 | 时间 | 问题 | No-Go 时的动作 |
|---|---|---|---|
| D1 | W2 末 | 测试基建是否可用（契约/崩溃/互读/脚本）？ | 补齐后再进 M1，不并行开工 |
| D2 | W6 末 | M1+M2 是否达到 G1/G2/G4/G5/G6？ | 只发布已达标部分（如仅 P0-1），M2 顺延 |
| D3 | W10 末 | 记账误差 ≤10%、水位动作可复现？ | 预算推迟，先做 M4（不依赖预算） |
| D4 | W16 末 | 引用计数稳定、慢读者不阻塞写？ | **禁止启动 M7**，先解决 refcount 泄漏 |
| D5 | W19 末 | 格式变更是否可接受（客户/部署）？ | v1.6 停在"格式兼容合并"，v2 另立项目 |
| D6 | 任意 | 任一里程碑性能回归 > 5% 且无解释 | 回滚该 PR，重新设计 |

### 8.2 风险登记（开发侧）

| ID | 风险 | 概率 | 影响 | 缓解 |
|---|---|---|---|---|
| R1 | 共享工作区所有权 bug | 中 | 数据错误 | 配置开关 + 互读 + 哨兵值 + race |
| R2 | 块缓存陈旧读 | 中 | 数据错误 | 失效矩阵 + "只缓存完整块" |
| R3 | WAL 单副本改动面大，进度超期 | 高 | 里程碑延期 | 拆成 4 个子任务，每步可独立回滚；先做"只读不改写"的结构迁移 |
| R4 | 引用计数泄漏 | 中 | 磁盘膨胀 | 72h soak 断言段数；泄漏即回退 lock 模式 |
| R5 | 合并与崩溃 | 中 | 数据错误 | 临时文件 + 原子 rename + 三点注入 |
| R6 | `.idx` v2 兼容问题 | 中 | 旧版本不可读 | 默认写 v1，v2 需要显式开启；提供重建工具 |
| R7 | 预算降级导致尾延迟 | 中 | 体验下降 | 水位动作只做"可逆降级"，禁止在 95% 前拒绝老 tag |
| R8 | 测试噪声误判 | 高 | 决策错误 | TEST-PLAN §6.3 统计纪律 |
| R9 | 两人并行产生合并冲突 | 中 | 效率下降 | 按文件域划分（A: column/segment/wal；B: point_iter/server/index） |

---

## 9. 交付物清单

每个里程碑：

1. 代码 PR（含测试）
2. `docs/optimization-program-2026-11-18/evidence/<milestone>/`：
   - `meta.json`（机器、SHA、env、参数、种子）
   - `GATES.md`（G0–G9 逐项结论 + 评审签字）
   - 原始 JSONL/基准输出/pprof
3. 文档更新：`README.md` 配置项、`CHANGELOG.md`、迁移指南（若涉及格式）
4. 发布物：二进制/库、回滚演练记录

全工程结束额外产出：

- `docs/optimization-program-2026-11-18/FINAL-REPORT.md`：每项改造的实际收益 vs 预估、未达标项与原因
- 指标看板模板（`bytes_per_active_tag`、`points_per_block`、`index_bytes_per_point`、`flush_pause_p99`）

---

## 10. 执行节奏

| 节奏 | 内容 |
|---|---|
| 每日 | 早会 10 分钟：昨天证据、今天任务、阻塞项 |
| 每周三 | 中期评审：看本周 PR 的 G1–G6 证据，不合规当周返工 |
| 每周五 | 证据归档 + 本地跑一次 L1+L3（90s）+ 核心矩阵抽 4 格 |
| 每里程碑末 | 完整 G0–G8 + Go/No-Go 决策会 + 打 tag |
| 发布前 | G9：全量回归 + 回滚演练 + CHANGELOG |

---

## 11. 立刻可做的 72 小时

1. **D0**：建 `internal/testkit` 骨架（gen/oracle/metric），把 `go test ./...` 的 82.6s 基线写进 CI。
2. **D0**：写 `docs/.../DURABILITY.md` + `TestContract*` 三例（不依赖任何优化）。
3. **D1**：从 tag `v1.3.1` 用 `git worktree` 构建旧版测试二进制，生成 3 份夹具并存 SHA256。
4. **D1**：搭崩溃注入框架骨架（子进程 + journal + 截断），先跑通 `T-CRASH-01`。
5. **D2**：合并 `P0-1a`（惰性 simple8b）——它是仓库里唯一"已经验证过、只差合入"的改动，先拿一血，验证整条门禁链路。
6. **D3**：跑 G1/G2/G4/G6，出第一份 `evidence/m1/GATES.md`，开 D1 决策会。

> 这 72 小时的目标不是性能，而是**证明"测试门 + 证据 + 回滚"这套流程能跑通**。流程跑通后，后面的任务只是填充。

---

## 附录 A：重构后的文件路径映射（2026-12）

引擎仍是一个 `tsdb` 包，但超大文件已按流水线阶段拆分，先拆包方案已回退。本计划
上文引用的旧路径按下表对照；未列出的文件（`block_file.go`、`column.go`、
`segment_compression_*.go`、`segment_index.go`、`reader_cache.go`、
`table_meta.go`、`write_batcher_buffer.go`、`contract_test.go`）名称未变。

| 旧路径 | 新路径 |
|---|---|
| `tsdb/file_wal.go` | `tsdb/wal.go`（类型/接口/生命周期）、`wal_write.go`（追加、去重、轮转）、`wal_readbuffer.go`（读缓存与快照）、`wal_record.go`（记录编解码与文件扫描）、`wal_recover.go`（已消费文件清理与截断） |
| `tsdb/point_iter.go` | `tsdb/point_iter.go`（合并、walk、两相驱动）、`point_iter_wal.go`、`point_iter_disk.go` |
| `tsdb/table.go` | `tsdb/table.go`（生命周期与写入入口）、`table_flush.go`、`table_cleanup.go`、`table_query.go` |
| `tsdb/db.go` | `tsdb/db.go`（DB 门面）、`config.go`（Config 与默认值）、`db_catalog.go`（table.json 与建表） |
| `tsdb/point.go` | `tsdb/point.go`（数据模型与迭代器接口）、`point_pool.go`、`point_disk_pack.go` |
| `tsdb/segment.go` | `tsdb/segment.go`（段类型与接口）、`segment_header.go`、`segment_list.go` |
| — | `tsdb/layout.go`（磁盘布局常量，原在 `segment_compression.go`） |

另外：`mewSSTable` 已改名 `newSSTable` 并改为接收 `tableOptions`；`DB.Query` 的
聚合参数名为 `fusion`（原 `polymerization`）；`segment_compression_unknow.go`
改名为 `segment_compression_unknown.go`。`tsdb/memory.go`、`tsdb/stats.go` 仍为
计划中的新文件，尚未创建。
