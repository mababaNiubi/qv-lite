# 持久化契约（v1.3.x 现状）

本文档是崩溃/恢复测试的断言基础。**任何改变 WAL、段写入、同步策略的改动，必须先改本文档，再改 `tsdb/contract_test.go`。**

## 1. API 返回值的含义

| 操作 | 返回值含义 | 持久化保证 |
|---|---|---|
| `Write` / `WriteBatch` | 点已进入内存 ingest 缓冲（或返回被拒原因） | **无**。同进程内 `Flush/Query/Close` 之后才可能落到 WAL |
| `Query` / `QueryAll` / `QueryWindow` / `QueryLatest` / `QueryIter` 首次返回 | 调用前已执行 `batcher.Flush()`，之前的已接受批已写入 WAL（`write(2)` + `bufio.Flush`，**无 fsync**），新 tag 的 Meta 已 `fsync` | **进程崩溃级**：进程崩溃/`kill -9` 后重启可恢复；**掉电不保证** |
| `Close()` 返回 | 已接受点全部写入 WAL 文件并关闭；已提交段完成 `fsync`；Meta 已 `fsync` | **进程崩溃级**：可恢复；**掉电仍可能丢最后一个 WAL 文件中的点** |
| 段事务提交（`BlockFile.Commit`） | 块的压缩数据、物理块索引、文件头（`TxState=TxDone`）已 `fsync` | **掉电级**：已提交段可读 |

## 2. 崩溃级别定义

| 级别 | 模拟方式 | 保证范围 |
|---|---|---|
| 进程崩溃 | 子进程 `os.Exit(9)`（不执行 defer/Close） | WAL 中 `write` 过的字节 + 已提交段 + 已 fsync 的 Meta |
| 掉电/硬复位 | 文件截断/字节翻转（事后注入），Linux 上可用 `dm-flakey` 真实验证 | 仅已提交段 + 已 fsync 的 Meta |
| 磁盘满/IO 错误 | 注入写入错误 | 事务回滚；旧数据可读；错误可观测 |

> 当前实现 **WAL 没有任何 fsync**，因此"掉电不丢"只覆盖段与 Meta。这是已知设计缺口，`SyncMode`（`none`/`batch`/`interval`）落地后需要重写第 1 节的表格与对应测试。

## 3. 恢复语义

1. **WAL 回放**：打开表时读取 `wal/*.wal`，按记录帧 `[4B len][4B key][8B ts][value]` 解析；遇到半记录或非法长度时截断到最后一个完整记录。
2. **段自包含**：`.tsb` 有物理块索引与 CRC；`.idx` 缺失/损坏时从 `.tsb` 重建。
3. **前缀性质**：从段恢复出的点按写入顺序构成**连续前缀**；未刷入段的尾批要么在 WAL 中完整恢复，要么整体丢失，不会出现"中间空洞"。
4. **幂等性**：段提交后、WAL 截断前崩溃，重启后不重复计数（段与 WAL 的重叠由 flush 事务边界处理）。
5. **Meta 一致性**：Meta 条目带 CRC32，半条目被截断；WAL 中引用的 `tagCode` 一定能在 Meta 中找到（`FlushPending` 先于 WAL 写入）。

## 4. 对应测试

| 测试 | 覆盖契约 |
|---|---|
| `TestContractVisibility` | 第 1 节第 2 行：8 种配置组合下 `Write` 后立即查询可见（物化 + 流式 + latest） |
| `TestContractCrashAfterQueryBarrier` | 查询屏障后进程崩溃，全部点可恢复 |
| `TestContractCrashAfterClose` | `Close` 后进程崩溃，全部点从 WAL 回放恢复 |
| `TestContractSegmentsSurviveWALDeletion` | 段自包含 + 前缀性质 + 删除 WAL 后仍可写 |

## 5. 变更流程

1. 修改本文档第 1/3 节，明确新的保证范围与代价。
2. 修改 `tsdb/contract_test.go` 中对应断言（不允许只改实现不改断言）。
3. 在 PR 描述中写明：影响哪些崩溃级别、回退方式、是否改变磁盘格式。
