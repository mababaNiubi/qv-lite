# qv-lite 优化工程 · 测试与验证方案

- 版本：v1.0（2026-11-18）
- 配套：[架构与内存优化评估](../architecture-optimization-2026-11-18/README.md)、[开发计划](./DEV-PLAN.md)
- 适用范围：`tsdb` 引擎、`server` 接入层、存储格式兼容性
- 原则：**每个改造都必须能用"确定性指标 + 可复现夹具"证明，而不是"测试跑绿了"**

---

## 0. 先决条件：先把"持久化契约"钉死

现状的 API 语义是"接受即返回"，文档与代码都明确 `Write` 的返回值**不代表持久化**（`tsdb/db.go:347-357`）。所有崩溃/恢复测试都依赖这个契约，所以第一件事是把它写成可执行的测试，而不是口口相传：

| 操作 | 现状语义 | 可测试的断言 |
|---|---|---|
| `Write`/`WriteBatch` 返回 `(true,nil)` | 已进入内存 ingest 缓冲 | 进程崩溃后**不保证**存活；同进程内立即可被 `Flush` 后的查询看到 |
| `Query`/`QueryAll`/`QueryIter`/`QueryLatest` 返回成功 | 调用前已执行 `batcher.Flush()`：接受的批已写入 WAL（`write()`+`Flush()`，**无 fsync**），新 tag 的 Meta 已 fsync | 返回后进程崩溃，这些点应能在重启后恢复（进程崩溃 = OS 页缓存仍在） |
| `Close()` 返回 | 所有已接受点已写入 WAL（`bufio.Flush`，**仍未 fsync**）+ 已触发过的段已 fsync + Meta 已 fsync | 返回后进程崩溃可恢复；**掉电仍可能丢最后一批 WAL 点**（这是当前设计的已知缺口，`SyncMode` 落地前不要写成"掉电安全"） |
| 段提交（`BlockFile.Commit`） | `file.Sync()`，块与索引落盘 | 掉电后段可读、`TxState=TxDone` |
| 掉电（无 `Close` 或无段提交） | WAL 无 fsync；Meta 每批 fsync；段每 flush fsync | 只能保证"已提交段" + "已 fsync 的 Meta"；WAL 中未落盘的部分不可恢复 |

**必须先有的四份契约测试**（`T-CONTRACT-*`）：

1. `T-CONTRACT-01`：`Write` 后立刻 `QueryLatest` 必须可见（所有 AsyncFlush/AsyncCleanup/CloseBuffer 组合）。
2. `T-CONTRACT-02`：查询屏障后 kill 进程，重启后数据点集合 = 查询时看到的集合（进程崩溃级）。
3. `T-CONTRACT-03`：写入足够数据触发一次 flush（WAL 轮转 → 段提交 → WAL 截断），确认旧 WAL 文件已被删除；再手工删除残余 WAL 文件，重启后数据完整（证明"已提交段"自洽，不依赖 WAL 回放）。
4. `T-CONTRACT-04`：不触发 flush 直接 `Close()`，重启后靠 WAL 回放恢复全部点（证明 WAL 关闭路径完整）。

> 任何改变持久化行为的改造（WAL 单副本、页压缩、`SyncMode`、compaction）都必须先更新这张表，再更新测试断言。**不允许"顺便改语义"**。

---

## 1. 验证目标与风险映射

| 改造（来自评估报告） | 主要风险 | 必须通过的测试组 |
|---|---|---|
| P0-1 编码器懒初始化 + 单 delta 快路径 | 落盘字节流变化 → 新旧互读失败 | T-ENC、T-COMPAT、T-CRASH |
| P0-2 BlockFile 单槽块缓存 | 缓存陈旧读 / 死循环 / 缓冲别名 | T-BF、T-RACE、T-COMPAT |
| P0-3 共享 simple8b 工作区 | 跨表并发串写、超 32768 delta 边界 | T-ENC、T-RACE、T-COMPAT、T-SOAK |
| P0-4 server 内存放大 | 单请求 OOM、表数爆炸 | T-SRV、T-MEM |
| P0-5 blockData 顺序读修正 | 物理偏移错位 → 读错块 | T-BF、T-COMPAT |
| P1-1 字节预算 + 水位 | 记账失真、降级死锁、拒绝语义 | T-MEM、T-BUDGET、T-RACE |
| P1-2 块点数上限 + 块内索引 | 块边界结果错、窗口聚合错 | T-QUERY、T-COMPAT、T-PERF |
| P1-3 WAL 单副本 | 所有权 bug → 静默错数据 | T-WAL、T-RACE、T-CRASH、T-MEM |
| P1-4 索引变长编码/惰性/淘汰 | 索引与数据不一致 → 漏读 | T-IDX、T-COMPAT、T-CRASH |
| P1-5 列投影 + 谓词下推 | 过滤结果错、投影漏列 | T-QUERY、T-ORACLE |
| P1-6 锁/可见性/引用计数 | 段被提前删除、死锁、读脏 | T-LOCK、T-RACE、T-CRASH、T-SOAK |
| P2-1 compaction + 分区 | 合并错数据、崩溃半合并、引用泄漏 | T-COMP、T-CRASH、T-SOAK |
| P2-2 WAL 页压缩 + SyncMode | 恢复错、掉电语义变化 | T-WAL、T-CRASH、T-COMPAT |
| P2-3 类型特化缓冲 | 类型混淆、精度丢失 | T-ENC、T-ORACLE、T-PERF |

---

## 2. 测试分层与执行频率

| 层 | 内容 | 单次时长 | 触发时机 |
|---|---|---|---|
| L0 编译/静态 | `go build ./...`、`go vet ./...`、`gofmt -l` | <1min | 每次提交 |
| L1 单元 | 编码器、块文件、索引、解析器（现有 + 新增） | ~60s（实测 tsdb 全包 62.5s） | 每次提交 |
| L2 竞态 | `go test -race`（tsdb/server/container） | **~8min**（实测 468s：tsdb 309s、server 6.3s） | 每次提交（CI）/ 每日本地 |
| L3 集成 | DB 端到端：写→查→重启→查、多表、异步、背压 | ~15s（server 8.0s + client 6.5s） | 每次提交 |
| L4 专项矩阵 | 基数×类型×乱序×配置（opt-in，环境变量驱动） | 30–120min | 每日 / 里程碑 |
| L5 故障与恢复 | 崩溃点注入、文件截断/腐蚀、互读 | 20–40min | 每日 / 里程碑 |
| L6 性能 | 微基准 + 组件基准 + E2E，A/B 匹配对 | 60–180min | 里程碑 / 发布候选 |
| L7 长稳 | 24h/72h soak | 1–3 天 | 里程碑 / 发布前 |

CI 门（无网络依赖、可在 30 分钟内跑完）：L0 + L1 + L3 + `-short` 下的 L2 子集。L4–L7 由脚本在专用机器上跑，产物入库 `evidence/`。

---

## 3. 场景矩阵

### 3.1 维度定义

| 维度 | 取值 | 说明 |
|---|---|---|
| D1 基数 | 1、100、1k、10k、100k、1M | 1M 只在高内存机型跑 |
| D2 值类型 | int、float、bool、string(短/1KB 长)、json、struct 固定 3 列、struct 自适应（列增减） | 每种都要有"类型中途变化"变体 |
| D3 时间形态 | 规则、抖动（±137ns 单调）、单调不连续、乱序 1%/10%/50%/100%、重复时间戳、ts=0、负 ts、远未来、时钟回拨 | 乱序必须跨"批/文件/段"三种边界各测一次 |
| D4 批大小 | 单点、2、8、256、4096、50k、>1M（流式） | 单点与 4096 是两大热路径 |
| D5 并发 | 单写、8 写、64 写、读写混合、慢读者、多表并发 | 慢读者 = 每点 sleep 1ms 的 `QueryIter` |
| D6 配置 | AsyncFlush on/off、AsyncCleanup on/off、CloseBuffer on/off、5 种压缩、MaxFileNumber 0/1/2、MaxSegmentSize 1M/8M/64M、QueueSize 1/2/8、Shards 1/16/128、Dedup/MinInterval on/off | 用 pairwise 降组合 |
| D7 内存上限 | 256/512/1024/2048 MiB（`GOMEMLIMIT` + 引擎预算）、GOGC 100/off | 每档都必须跑"高基数 + 乱序" |
| D8 表数 | 1、2、10、100（混合基数） | 验证 WAL 预算按表分配 |
| D9 平台 | Windows（开发）、Linux（CI/容器）、ARM64（边缘，可选）、NVMe/SATA/SD 卡 | SD 卡只跑写入与恢复，不跑性能 |
| D10 生命周期 | 首写、长期运行、重启、升级、过期、合并、降级 | 与 D6 联动 |

### 3.2 组合策略（避免 10^n 爆炸）

1. **冒烟集 S**：D1{1,10k} × D2{float,string,自适应} × D3{规则,乱序 10%} × D6{默认} = 12 格。
2. **核心矩阵 C（24 格）**：D1{1k,10k,100k} × D2{int,float,string,struct} × D3{规则,乱序 10%} = 24 格，固定 D4=256、D5=单写、D6=默认、D7=512MiB。
3. **开关矩阵 K**：在 C 的 3 个代表格（10k float、100k float、10k string）上，对 D6 的 9 个开关做"单变量开关"（一次只翻一个），共 27 格。
4. **专项矩阵 P**：每个改造自带单变量矩阵（见 §5 各测试组）。
5. **其余组合**交给属性测试/模糊测试（§4.2、§4.3）覆盖。

### 3.3 每格必须记录的固定信息

`runid / git-sha / 二进制 SHA256 / go version / GOMAXPROCS / GOGC / GOMEMLIMIT / OS build / CPU 型号 / 磁盘类型 / 测试参数 / 随机种子`。

---

## 4. 正确性验证（T-COR）

### 4.1 参考模型差分（T-ORACLE）

**目的**：不依赖"旧代码是对的"，用独立实现判定。

- 实现 `internal/testkit/oracle`：`map[tag][]point` + 稳定排序 + 去重窗口 + 最小间隔 + 窗口聚合（avg/min/max）+ 条件过滤 + limit/offset，全部暴力实现。
- 随机生成 1k–200k 点（固定种子，覆盖 D2/D3 全部取值），写入引擎；对每个 tag 用 `Query/QueryIter/QueryWindow/QueryLatest` 与 oracle 逐点比较（时间戳、值、类型、顺序、条数）。
- 覆盖：跨 WAL/段边界（先写一半→`Flush`→再写一半→`Close`→重开）、晚到数据、重复时间戳、ts=0、负 ts。

**判据**：100% 逐点相等；不一致时输出前 20 条差异 + 种子 + 参数，可单独重放。

### 4.2 属性测试（T-PROP）

`testing/quick` 风格，随机化"操作序列"而非数据：
- 操作集：`Write`、`WriteBatch`、`Flush`(隐式)、`Query`、`QueryWindow`、`Close`/`Reopen`、`CreateTable`、过期触发。
- 不变量：
  1. 读到的点集 ⊆ 已写入点集（无幻觉点）；
  2. 同一 tag 内时间戳非降序（除文档声明的"晚到局部乱序"语义，需显式白名单）；
  3. `Close`→`Open` 后点集不变（对已刷盘点）；
  4. 窗口聚合结果 = oracle 结果；
  5. 任意时刻 `QueryLatest` = 已见最大时间戳（含晚到的更大值）。
- 每次 500 步 × 200 种子，失败时落盘操作日志（`evidence/<runid>/prop-<seed>.log`）。

### 4.3 模糊测试（T-FUZZ）

| 目标 | 入口 | 语料 |
|---|---|---|
| Line Protocol | `parseLine`（`server/line_protocol.go:159`） | 手工种子 + 随机字节（转义、缺字段、超长行、非法 tag） |
| JSON batch | `newJSONBatchParser` + 迭代（`server/json_batch.go:37`） | 截断 JSON、错类型、超深嵌套、超长字符串、数字溢出 |
| 二进制 batch | `handleBatchBinary`（`server/batch_binary.go:64`，用 httptest 注入 body）或先抽出纯解码循环后直接 fuzz | 魔数错、长度溢出、CRC 错、点数与长度不符 |
| WAL 记录 | `readWalRecord`（`tsdb/point_iter.go:472`） | 长度 0/1/12/13、超大长度、半记录、随机字节 |
| `.idx` | `readIndexFile`（`tsdb/segment_index.go:165`） | 截断、magic 错、blockCount 巨大、单条半记录 |
| `.tsb` | `OpenBlockFile`（`tsdb/block_file.go:70`） | 头部截断、CRC 错、index offset 越界、块长溢出 |

**判据**：不得 panic、不得死循环（`-timeout` 内必须返回）、不得越界读；错误必须是已定义的错误类型；fuzz 语料沉淀进 `testdata/fuzz` 并纳入 L1。

---

## 5. 按改造分组的专项测试（T-ENC / T-BF / T-WAL / T-IDX / T-MEM / T-BUDGET / T-QUERY / T-LOCK / T-COMP / T-SRV / T-CRASH / T-COMPAT / T-PERF / T-SOAK）

### 5.1 T-ENC：编码器与工作区

| ID | 用例 | 断言 |
|---|---|---|
| T-ENC-01 | 单 tag 形态矩阵：1 点、2 点、3 点、RLE、抖动、64/257 点、>1<<60 走 raw、超 32768 delta、跨 divisor | 编码类型、divisor、长度**逐字节**与基线一致（沿用审计 `TestProtoPackedBitIdentical` 扩展 12 种形态） |
| T-ENC-02 | `Reset` 后复用不同形态（RLE→packed→raw→RLE） | 每次 `Bytes()` 无残留旧字节；解码结果 = 输入 |
| T-ENC-03 | 惰性 simple8b：从未 packed 的编码器 `Bytes()` | 不创建 simple8b 也不 panic；输出与基线一致 |
| T-ENC-04 | 共享工作区跨表并发刷段（8 表 × 混合类型 × 各 10 轮） | `-race` 通过；每表解码结果逐点等于写入值（用哨兵值区分串写） |
| T-ENC-05 | 工作区租借：超过容量阈值的大块走一次性缓冲 | 大块编解码正确；工作区归还后下一轮仍正确 |
| T-ENC-06 | 类型中途变化（int→string、标量→结构体、结构体列增/删） | glow 触发次数与基线一致；落盘字节一致 |
| T-ENC-07 | 每 tag 常驻内存（`TestRetainedPerTag`） | TimeEncoder ≤ 640B、AdaptColumnEncoder ≤ 700B、合计 ≤ 1.35KB（M1 门槛） |

### 5.2 T-BF：BlockFile 与段读取

| ID | 用例 | 断言 |
|---|---|---|
| T-BF-01 | 单槽块缓存命中率：顺序扫 6 个物理块 / 相邻索引访问 | 解压次数 ≤ 物理块数（计数型包装器）；结果逐点一致 |
| T-BF-02 | 缓存失效矩阵：写入增长、`Commit`、`Truncate`、`Rebind`、`loadAndRecover`、关闭重开 | 每次失效后读到最新数据；无陈旧读 |
| T-BF-03 | 缓存键使用"索引项位置"而非物理偏移（回归审计踩过的 3 个坑） | 重叠物理区间不死循环；不混合新旧字节 |
| T-BF-04 | `NoCompressor` 下 `decodeBuf`/`readBuf` 别名 | 命中路径不破坏解压目标容量；无越界 |
| T-BF-05 | 顺序读：修正后不再每块 `Seek` | 每块 syscall ≤ 1 次（计数器）；顺序扫描 1 万块耗时下降且结果一致 |
| T-BF-06 | CRC：注入坏块 | 命中路径不跳过校验（首次读取校验）；错误类型正确 |

### 5.3 T-WAL：WAL 单副本与压缩（P1-3/P2-2）

| ID | 用例 | 断言 |
|---|---|---|
| T-WAL-01 | 所有权：冻结批移交后 ingest 不得复用 | 用递增值写入，读回值必须与时间戳匹配（串写会被抓到） |
| T-WAL-02 | 截断释放：`truncate` 后旧 run 不再可达 | `runtime.GC()` 后存活堆回落到基线；查询不再返回旧点 |
| T-WAL-03 | 混合模式：文件 A 保留缓存、文件 B 降级 CloseBuffer | 两条路径结果一致；降级/恢复切换无错 |
| T-WAL-04 | 去重/最小间隔在单副本下语义不变 | 与 `TestDedupRunPath` 等既有用例结果一致 |
| T-WAL-05 | 崩溃恢复：WAL 重放后 run 结构与写时一致 | 逐 tag 点数、时间戳、值一致 |
| T-WAL-06 | 页压缩往返（若做 P2-2） | 解压后字节与未压缩完全一致；页边界/半页/空页 |
| T-WAL-07 | `SyncMode` 三档行为 | `none`：进程崩溃可恢复、掉电不可恢复（夹具模拟）；`batch`：进程崩溃+模拟掉电可恢复；`interval`：≤ 间隔内可丢 |

### 5.4 T-IDX：索引

| ID | 用例 | 断言 |
|---|---|---|
| T-IDX-01 | 变长编码往返 | 编解码后每个字段（tag/min/max/offset/size）与原值一致；随机 10 万条 |
| T-IDX-02 | 惰性 `tagBlocks` | 首次查询某 tag 后索引可用；并发首次查询 `-race` 通过 |
| T-IDX-03 | 淘汰后重载 | 淘汰冷段索引 → 查询结果一致；重载次数可观测 |
| T-IDX-04 | 索引与数据一致性 | 遍历段内所有块，索引条目覆盖全部逻辑块，无重叠/空洞；删除 `.idx` 后可从 `.tsb` 重建 |
| T-IDX-05 | 陈旧/截断索引 | 返回重建而非漏读；日志告警 |
| T-IDX-06 | `RangeFromTime` 单调性 | `idx==nil` 混合场景选段正确（修复后用例：段 0 无索引、段 5 有索引、查询命中段 3） |

### 5.5 T-MEM / T-BUDGET：内存与预算

| ID | 用例 | 断言 |
|---|---|---|
| T-MEM-01 | 每点在飞字节（写后 GC，读 `Stats().InflightBytes/Points`） | ≤ 60B/点（M5 后 ≤ 45B） |
| T-MEM-02 | 每活跃 tag 字节 | ≤ 1.35KB（M1 后）、≤ 1.0KB（M4 后） |
| T-MEM-03 | 每块索引字节 | `.idx` 每条 ≤ 16B（M4 后）；内存索引 ≤ 24B/块 |
| T-MEM-04 | 峰值堆 vs `GOMEMLIMIT` | 512MiB 限制下不 OOM；峰值 ≤ 1.15× 限制 |
| T-MEM-05 | 记账对拍 | `Stats()` 各分类之和 vs `runtime/metrics /gc/heap/live:bytes`，误差 ≤ ±10% |
| T-BUDGET-01 | 水位边界 | 69%/70%/71% 三档触发行为精确；多表同时触发只降级一次（幂等） |
| T-BUDGET-02 | 降级不死锁 | WAL 降级 → 查询走文件重读 → 同时写入；10 分钟无 deadlock（看门狗） |
| T-BUDGET-03 | 拒绝语义 | 85% 拒新 tag 时老 tag 可写；95% 返回明确错误而非 panic/OOM |
| T-BUDGET-04 | 预算归还 | 写入/查询完成后分类字节回落，24h 无单调增长（与 T-SOAK-01 联动） |

### 5.6 T-QUERY：查询正确性与性能

| ID | 用例 | 断言 |
|---|---|---|
| T-QUERY-01 | 点/范围/窗口/条件/latest/limit/offset 的 6×3 组合 | 与 oracle 一致 |
| T-QUERY-02 | 跨 WAL/段边界 + 晚到数据 | 窗口聚合与 oracle 一致；显式记录"disk→WAL 两相"语义 |
| T-QUERY-03 | 块点数上限边界（4095/4096/4097） | 结果一致；块内 min/max 小索引与全量解码一致 |
| T-QUERY-04 | 窄窗口（1s）在 dense 块上 | 解码点数 ≤ 命中窗口点数 × 2（依赖块内索引；M4 后） |
| T-QUERY-05 | 条件过滤 1% 命中 | 解码点数/返回点数 ≤ 5（谓词下推后；M5 后） |
| T-QUERY-06 | 大结果 | `MaxQueryPoints` 默认生效；超限返回既定错误；`QueryIter` 内存恒定 |
| T-QUERY-07 | 慢读者 / 不 Close 的迭代器 | 引用计数版本：写入不被阻塞；无引用计数版本：保持现状并有超时兜底 |
| T-QUERY-08 | 超时/取消 | `QueryTimeout`、ctx cancel 在 4096 点粒度内响应 |

### 5.7 T-LOCK：并发与锁

| ID | 用例 | 断言 |
|---|---|---|
| T-LOCK-01 | 写后读一致性 | 所有 Async/CloseBuffer 组合下 `QueryLatest` 立刻可见 |
| T-LOCK-02 | 慢读者 + 持续写 | 写 p99 不受读者影响（引用计数后）；WAL 水位不持续上涨 |
| T-LOCK-03 | flush 与查询并发 | 结果一致；无 `-race`；无 `send on closed channel` |
| T-LOCK-04 | 迭代器泄漏 | 未 Close 的迭代器在 GC 后被回收且释放锁（或文档声明必须 Close + 测试兜底） |
| T-LOCK-05 | 多表并发刷段 | 8 表同时 flush，段隔离正确、无交叉污染 |
| T-LOCK-06 | 死锁看门狗 | 所有并发用例带 2× 预期时长超时，超时即失败并落盘 goroutine dump |

### 5.8 T-COMP：合并与分区（P2-1）

| ID | 用例 | 断言 |
|---|---|---|
| T-COMP-01 | 合并前后逐点一致（含重复时间戳、晚到、去重后数据） | oracle 对比 100% 相等 |
| T-COMP-02 | 块密度 | 合并后 `points_per_block` ≥ 目标值；块数单调下降 |
| T-COMP-03 | 合并中途崩溃（在"写新段/改段列表/删旧段"三点各注入） | 重启后数据不丢不重；临时文件被清理 |
| T-COMP-04 | 合并与并发读写 | `-race`；查询结果前后一致；引用计数归零后旧段才删除 |
| T-COMP-05 | 合并与过期并发 | 过期删除不误删被合并引用的段；无文件句柄泄漏 |
| T-COMP-06 | 磁盘满 / 合并失败 | 回滚干净、旧段可读、错误可观测、后续重试成功 |
| T-COMP-07 | 分区边界 | 跨分区查询正确；过期按分区整删；跨分区晚到数据路由正确 |

### 5.9 T-SRV：接入层

| ID | 用例 | 断言 |
|---|---|---|
| T-SRV-01 | 单请求 1 万表、每表 5 点 | 峰值堆 ≤ 预算；无 OOM（现状会 28GB） |
| T-SRV-02 | body 边界 | `MaxBodyBytes-1/=/+1` 三种；超限返回 413 且不吞内存；所有端点一致 |
| T-SRV-03 | 多字段 schema | 字段名驻留正确（同内容不同字节序列去重）；字段顺序/缺失/类型变化 |
| T-SRV-04 | 慢客户端断连（LP/JSON/二进制） | 无 goroutine 泄漏；已解析批正确处理；错误可见 |
| T-SRV-05 | 并发 100/1000 连接 | 吞吐线性度；p99；无 fd 泄漏 |
| T-SRV-06 | 解析错误后连接可用 | 4xx 后同连接可继续（或明确关闭） |
| T-SRV-07 | `internMap` 预算 | 超限轮换后功能正确；驻留字节 ≤ 预算 |
| T-SRV-08 | 查询流式截断 | 迭代错误时响应显式 `partial:true`，不是 200 成功 |

### 5.10 T-CRASH：崩溃与腐蚀（**用"事后截断"而不是真掉电，跨平台可复现**）

**方法**：子进程（`-test.run=TestCrashChild`）按 `QV_CRASH_POINT` 在指定位置写一条"进度 journal"（记录本次操作涉及的文件与字节偏移），然后 `os.Exit(9)`；父进程读取 journal，对目标文件执行 **截断/字节翻转**，再重开 DB 断言。

| ID | 注入点 | 断言 |
|---|---|---|
| T-CRASH-01 | WAL 写一半（截断在记录中间） | 重开成功；坏记录被丢弃；之前的点可读；后续写入正常 |
| T-CRASH-02 | WAL 长度字段被打坏（0/1/12/13/超大） | 不 panic、不越界；按"最短前缀"截断 |
| T-CRASH-03 | Meta 半条目 / CRC 错 | 截断到上一条；tag 字典与 WAL 引用一致 |
| T-CRASH-04 | 段事务：`TxActive` 未提交 | 重开回滚到事务前；段可读；不出现"半块" |
| T-CRASH-05 | 段提交后、WAL 截断前崩溃 | 重开不重复计数（幂等）；查询点数正确 |
| T-CRASH-06 | `.idx` 缺失 / 截断 / magic 错 | 从 `.tsb` 重建；查询结果不变（可慢） |
| T-CRASH-07 | `table.json` 空/半/重复表名 | 明确错误或恢复默认；不丢已有表 |
| T-CRASH-08 | 合并中途崩溃（P2-1） | 见 T-COMP-03 |
| T-CRASH-09 | 恢复时间 | 与数据量近线性；100 万点 ≤ 30s（基线待测） |
| T-CRASH-10 | 恢复后立即写入 + 查询 | 无残留状态污染（去重/末值/编码器） |

> 说明：Windows 无法做真实掉电测试。"截断/翻转字节"能覆盖**所有解析边界与恢复路径**，但不能证明 fsync 语义；fsync 语义靠 T-WAL-07 的"文件系统桩"（可选：用 `FUSE`/Linux `dm-flakey` 在 CI 上做一次真实验证）。

### 5.11 T-COMPAT：兼容性与升级

**夹具来源**：从 git tag `v1.3.1`、`v1.3.0`、`v1.2.2` 用 `git worktree` 构建三个旧版测试二进制（仓库已有这些 tag），生成库 → 存档为 `testdata/fixtures/v1.3.1-<schema>.tar` + manifest（SHA256 固化）。

| ID | 用例 | 断言 |
|---|---|---|
| T-COMPAT-01 | 旧写 → 新读 | 逐点一致（值类型、时间戳、顺序） |
| T-COMPAT-02 | 新写 → 旧读（若格式未变） | 旧版本能打开并读出全部新点；格式变更时必须提供"降级工具"并单独验收 |
| T-COMPAT-03 | 旧库 → 新版本追加写 → 旧版本再读 | 追加部分旧版本可读（格式兼容） |
| T-COMPAT-04 | 跨版本 WAL 回放 | 旧 WAL 半消费状态（有 `complete` 文件 + 活动文件）可恢复 |
| T-COMPAT-05 | `.idx` 版本/缺失 | 见 T-CRASH-06 |
| T-COMPAT-06 | 配置项兼容 | 旧 JSON 配置（多余/缺失字段）可加载；新字段有默认值 |
| T-COMPAT-07 | 插件 ABI（若涉及） | `qv_version` 与库版本一致 |

### 5.12 T-PERF：性能回归

**方法**（与既有审计一致）：

- 两进制：`baseline.test.exe`（改造前 commit）+ `candidate.test.exe`（改造后），同一 `-test.run/-test.bench/-benchtime/-count`。
- 同窗口交替运行，每格 ≥3 对，取中位数；`benchstat` 出置信区间。
- 优先看**确定性指标**：`B/op`、`allocs/op`、解压次数、扫描/返回比、块/点比、每 tag 字节。
- 吞吐门槛：中位数不劣于基线 **-5%**（改造目标为提升的格子，要求 ≥ +20% 或达到评估报告的目标值）。
- 任何 `B/op` 或 `allocs/op` 上升即视为回归（除非该格子的其他指标显著改善且经评审记录）。

**矩阵**：

| 组 | 格子 |
|---|---|
| 写入微基准 | `BenchmarkWritePoint`、`BenchmarkWriteBatch`、`BenchmarkWriteParallel`、`BenchmarkWriteStructure` |
| 写入 E2E | 1k/10k/100k tag × float/string/struct × 规则/乱序 10% |
| 查询 | `BenchmarkQueryRaw/Window/Iter/Condition/Range/HighCardWAL/Concurrent` × 冷/热 × CloseBuffer on/off |
| server | LP/JSON/binary × 单/并发 × pipeline on/off |
| 资源 | `BenchmarkWriteResourceUsage`（heap alloc/point、peak） |
| 专用计数 | 解压次数/查询、扫描点/返回点、块/点、索引字节/点 |

### 5.13 T-SOAK：长稳

| ID | 时长 | 负载 | 断言 |
|---|---|---|---|
| T-SOAK-01 | 24h | 10 万 tag 持续写入（≈50 万点/分钟）+ 每 10s 一次点查 + 每小时全量校验 | RSS 斜率 ≤ 10MB/h；goroutine 数稳定；fd 稳定；GC CPU ≤ 20%；无错误 |
| T-SOAK-02 | 72h | T-SOAK-01 + compaction + 过期 + 每 6h 时钟回拨 | 段数有界；合并吞吐稳定；内存不随时间增长；查询 p99 稳定 |
| T-SOAK-03 | 24h | 慢读者（每秒 1 点、永不 Close）+ 写入 | 写入不被阻塞（引用计数后）；WAL 水位不失控 |
| T-SOAK-04 | 12h | 乱序 10% + 去重开 + 最小间隔开 | 吞吐稳定；磁盘增长符合模型；恢复一次后一致 |

---

## 6. 度量体系与验收口径

### 6.1 指标定义

| 指标 | 定义 | 采集方式 |
|---|---|---|
| `bytes_per_active_tag` | GC 后存活堆增量 / 已预热 tag 数 | `TestRetainedPerTag`（GC + `ReadMemStats`） |
| `bytes_per_inflight_point` | 引擎分类记账 / 在飞点数 | `Stats().InflightBytes / InflightPoints` |
| `points_per_block` | 段内逻辑块平均点数 | 解析 `.idx` |
| `index_bytes_per_point` | (`.idx` 字节 + 内存索引字节) / 点数 | 文件大小 + `Stats()` |
| `decompress_per_query` | 物理块解压次数 / 查询 | 计数型 compressor 包装 |
| `scanned_per_returned` | 解码点数 / 返回点数 | 迭代器计数 |
| `allocs_per_op` / `B_per_op` | Go 基准 | `go test -benchmem` |
| `peak_ws` | 进程峰值工作集 | 40ms 采样 `PeakWorkingSet64`（Windows）/ `/proc/<pid>/status VmHWM`（Linux） |
| `gc_cpu_fraction` | `/cpu/classes/gc/total:seconds` / 总 CPU | `runtime/metrics` |
| `flush_pause_p99` | `flushCache` 墙钟时间 p99 | 埋点（`Stats().FlushHistogram`） |

### 6.2 判据（每个里程碑的量化门槛）

| 里程碑 | 门槛 |
|---|---|
| M1 | `bytes_per_active_tag` ≤ 1.35KB（-65%）；编码 `allocs/op` ≤ 基线 1/3；解压次数 ≤ 物理块数 |
| M2 | 单请求万表峰值堆 ≤ 64MB；`blockData` syscall/块 ≤ 1 |
| M3 | 512MiB 下 10 万 tag 无 OOM；记账误差 ≤ 10%；水位动作 100% 可复现 |
| M4 | `points_per_block` ≥ 512（10 万 tag 场景）；`index_bytes_per_point` ≤ 8B；窄窗口解码点 ≤ 2× |
| M5 | 在飞字节 ≤ 60B/点；10 万 tag 常驻 ≤ 200MB；写吞吐不低于基线 |
| M6 | 慢读者下写 p99 ≤ 基线 1.2×；flush 写锁持有时间 ≤ 5ms |
| M7 | 合并后块数 ≤ 1/10；查询 p99 不升；崩溃恢复正确 |

### 6.3 统计纪律（Windows 噪声）

- 同一台机器、同一电源计划、同一 `GOMAXPROCS`；跑前 5 分钟静置；记录 CPU 温度/占用。
- 只接受**同窗口匹配对**；跨窗口单轮数字一律不作为判据（审计已证实同代码方差可达 100%）。
- 决策性指标（计数、字节、分配次数）优先；`ns/op` 仅作参考，除非 `benchstat` 给出显著区间。
- 每份证据写 `evidence/<runid>/meta.json`（机器、二进制 SHA、env、参数、种子）。

---

## 7. 环境矩阵

| 环境 | 用途 | 配置 |
|---|---|---|
| 开发机（Windows 11, i5-1135G7, NVMe） | L1–L6，现有审计的基准机 | `GOMAXPROCS=8`、`GOGC=100`、`GOMEMLIMIT=512MiB/1536MiB` |
| CI（Linux, 容器, 4C8G） | L0–L3 + `-race` | 仅正确性，不跑性能门 |
| 性能机（Linux, 8C32G, NVMe） | L6 + L7 | 独占，无其他负载 |
| 边缘模拟（ARM64, 2C2G, SD 卡） | L3/L5 + 写入吞吐 | 只跑正确性、恢复、长稳，不做基准比较 |
| 内存受限（容器 `--memory=256m/512m`） | T-MEM/T-BUDGET | 验证 OOM 边界 |

---

## 8. 工具链与夹具

### 8.1 新增测试支撑包（仅测试代码）

```
internal/testkit/
  gen/       数据生成：基数/类型/时间形态/载荷/种子
  oracle/    参考实现（暴力查询）
  fixture/   建库→manifest→校验（SHA256）
  crash/     子进程崩溃注入 + 事后截断/翻转
  metric/    runtime/metrics、PeakWS、pprof 封装
  budget/    预算模拟与水位驱动
```

### 8.2 脚本（沿用现有 RunId/evidence 约定）

```
docs/optimization-program-2026-11-18/run/
  run-fast.ps1          L0+L1+L3 冒烟
  run-race.ps1          L2
  run-matrix.ps1        L4（卡片数×类型×乱序×开关）
  run-crash.ps1         L5（崩溃/腐蚀/互读）
  run-ab.ps1            L6（构建 baseline/candidate 两进制，交替跑）
  run-soak.ps1          L7
  summarize.mjs         汇总 jsonl → markdown 表 + 门禁判定
```

约定（沿用仓库既有实践）：
- `RunId` 只允许 `^[a-zA-Z0-9_-]+$`；产物写 `evidence/<RunId>/`；每个进程一次一行 JSONL。
- 基线二进制必须从**改造前的 commit** 构建并记录 SHA256；候选二进制同参数构建。
- overlay 诊断代码一律放 `bin/` 或通过 `-overlay` 注入，不污染 `go test ./...`。
- PowerShell 脚本以 **UTF-8 with BOM** 保存（既有教训：无 BOM 的中文脚本在 PS 5.1 下会解析错乱）。

### 8.3 命令速查

```powershell
# L0-L1
go build ./...; go vet ./...; go test ./... -count=1 -short
# L2
go test -race ./tsdb ./server ./container -count=1 -timeout=30m
# L3 指定用例
go test ./tsdb -run 'TestContract|TestCrash|TestCompat' -v -count=1
# L4 矩阵
$env:QV_WRITE_MATRIX=1; $env:QV_MATRIX_SCENARIOS='tags100000'; $env:QV_MATRIX_ROUNDS=2
go test ./tsdb -run '^TestProductionWriteMatrix$' -v -timeout=30m
# L6 A/B
go test -c -o bin/base.test.exe ./tsdb; go test -c -o bin/cand.test.exe ./tsdb
benchstat base.txt cand.txt
# 模糊（Fuzz* 为新增目标，落地后启用）
go test ./server -run '^$' -fuzz '^FuzzParseLine$' -fuzztime=5m
```

---

## 9. 里程碑测试门（G0–G9）

| 门 | 内容 | 通过标准 |
|---|---|---|
| G0 | 编译 + vet + gofmt + 单测 | 全绿，无新增 skip |
| G1 | 字节流一致（T-ENC-01/02/03/06） | 所有形态与基线逐字节相同 |
| G2 | 互读兼容（T-COMPAT-01/02 + 8 份 manifest SHA256） | 双向可读，manifest 哈希一致 |
| G3 | 崩溃恢复（T-CRASH-01..10） | 全部恢复正确，无 panic/死循环 |
| G4 | 并发正确（T-RACE + T-LOCK） | `-race` 无告警，看门狗无超时 |
| G5 | 资源断言（T-MEM / T-BUDGET） | 达到 §6.2 对应里程碑门槛 |
| G6 | 性能回归（T-PERF） | 无 `B/op`/`allocs/op` 回归；吞吐中位数 ≥ -5% |
| G7 | 长稳（T-SOAK-01/03） | 内存斜率、fd、goroutine 稳定 |
| G8 | 全量回归（L1+L3+L5） | 全绿，含旧版本夹具 |
| G9 | 发布候选 | G0–G8 + 文档/CHANGELOG + 回滚演练 |

---

## 10. 缺陷分级、放行与 flaky

| 级别 | 定义 | 处理 |
|---|---|---|
| P0 | 数据错误/丢失、panic、死锁、不可恢复 | 阻塞发布，修复 + 新增回归用例 |
| P1 | 语义偏离契约、资源越界、性能回归 > 10% | 阻塞里程碑，可带条件放行到下一里程碑 |
| P2 | 可观测性缺失、非核心路径性能、文档 | 记录到 backlog，不阻塞 |

- **flaky**：同一用例连续 3 次失败且有 1 次通过即判定 flaky；立即隔离（`t.Skip` + issue 编号），不得通过放宽断言来"修复"。
- **性能 flaky**：只认匹配对 + 中位数；单轮离群丢弃需记录中位数与 CI 区间。
- **放行签字**：每个门由非作者评审签署，产物写入 `evidence/<milestone>/GATES.md`。

---

## 11. 风险登记（测试侧）

| ID | 风险 | 影响 | 缓解 |
|---|---|---|---|
| R1 | 共享工作区所有权 bug 导致静默串写 | 数据错误 | T-ENC-04 哨兵值 + 互读 + `-race` |
| R2 | 块缓存陈旧读 | 数据错误 | T-BF-02 失效矩阵 + 坏 CRC 注入 |
| R3 | 预算降级引发吞吐崩塌 | 性能不可用 | T-BUDGET-02 + T-PERF 降级场景基准 |
| R4 | 引用计数泄漏 → 段永不删 | 磁盘/内存膨胀 | T-LOCK-04 + T-SOAK 断言段数 |
| R5 | compaction 半合并 | 数据错误 | T-COMP-03 三点注入 + 原子重命名 |
| R6 | 格式变更不可回退 | 升级事故 | T-COMPAT-02 + 降级工具演练 |
| R7 | Windows 噪声误判回归 | 决策错误 | §6.3 统计纪律 + 决策性指标 |
| R8 | `GOMEMLIMIT` 与引擎预算冲突 | OOM/抖动 | T-MEM-04 明确优先级（引擎预算 < GOMEMLIMIT × 0.9） |
| R9 | 多表 WAL 预算饥饿 | 单表不可用 | T-BUDGET-01 多表触发 + D8 表数矩阵 |
| R10 | 测试夹具与代码漂移 | 假绿 | fixture 带 SHA256 + 每次 CI 校验 |

---

## 12. 附录

### 12.1 新增/扩展用例清单（预估）

| 组 | 新增用例 | 扩展既有用例 |
|---|---:|---:|
| T-ENC | 7 | 12（编码器测试） |
| T-BF | 6 | 5（block_file_test） |
| T-WAL | 7 | 6（file_wal_test/dedup） |
| T-IDX | 6 | 2 |
| T-MEM/T-BUDGET | 9 | 1 |
| T-QUERY | 8 | 8（point_iter/query） |
| T-LOCK | 6 | 3（concurrent_stress） |
| T-COMP | 7 | 0 |
| T-SRV | 8 | 7（server_test） |
| T-CRASH | 10 | 1 |
| T-COMPAT | 7 | 0 |
| 契约/属性/模糊 | 3 + 1 + 6 | 0 |
| **合计** | **~91** | **~45** |

### 12.2 现有可复用资产

- `tsdb/production_write_bench_test.go`：`TestProductionWriteMatrix`（环境变量驱动，`QV_WRITE_MATRIX`）。
- `tsdb/write_batcher_memory_test.go`、`tsdb/resource_bench_test.go`：资源基准。
- `tsdb/time_scratch_experiment_test.go`：共享工作区实验 + 互读 manifest。
- `server/bench_test.go`：LP/JSON/binary/pipeline 基准。
- `docs/performance-audit-2026-09-11/run-audit.ps1`、`docs/write-performance-2026-11-05/{run-bottleneck,run-stage-probe}.ps1`、`simple8b-round/run.ps1`：overlay/两进制/RunId 的成熟范式。
- `tsdb/block_file_test.go`（24 个用例）、`segment_compression_*_test.go`（60+ 用例）：编码与块文件的既有覆盖。

### 12.3 测试数据生成参数（固定种子清单）

| 名称 | 参数 | 用途 |
|---|---|---|
| `smoke` | 2k 点、10 tag、float、规则 | L1/L3 |
| `card10k` | 50 万点、10k tag、float/string/struct、抖动 | 核心矩阵 |
| `card100k` | 50 万点、100k tag、float/string/struct、规则/乱序 10% | 核心矩阵 + 性能 |
| `late10pct` | 50 万点、10k tag、10% 晚到 | 晚到专项 |
| `dense1m` | 100 万点、1 tag | 稠密块/块上限 |
| `mixedTables` | 10 表 × 不同基数/类型 | 多表 |
| `crashBase` | 2 万点、100 tag、每 100 点一个可注入点 | 崩溃矩阵 |
| `compatV131` | 由 v1.3.1 二进制生成 | 兼容性 |

---

## 13. 一页纸执行顺序

```
M0 契约与夹具  →  T-CONTRACT-01..04 + 参考模型 + 崩溃框架 + 基线采集
M1 编码器      →  G1 → G2 → G4 → G6
M2 server/读块 →  G0 → G3 → G5 → G6
M3 预算        →  G5 → G4 → G7
M4 块/索引     →  G2 → G5 → G6
M5 WAL 单副本  →  G2 → G3 → G4 → G5 → G6
M6 锁/引用计数 →  G4 → G7 → G6
M7 合并        →  G3 → G2 → G8 → G7
M8 类型特化    →  G1 → G2 → G6
M9 v2 评估     →  仅原型，不设门
```
