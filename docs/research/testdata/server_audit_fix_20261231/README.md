# 阶段六 · 持续写入 6 组独立复核修复与统一终止拒绝模型

基线为上一阶段未提交的工作区（第一、第二阶段改动），本轮开始前已完整快照到独立临时目录作为 A/B 对照。所有改动仅在 Server、SDK、wire、测试与文档，未改 `tsdb/`。

## 六个问题的根因与最终模型

独立审查的 6 组用例在工作区修复前 0/6 通过（已在 `-race` 下复现）。共同根因是流上并存了**非终止单批拒绝（`StreamReject`）**与**流终止错误（`StreamError`）**两套语义，再叠加发送端在写管道前就推进 `s.seq`、响应循环把 `readDone` 置 nil、以及若干 `streamOff` 无锁读取：

- **P0-1 配额重试乱序**：非终止 `StreamReject(429)` 只拒第 S 帧，但服务端流 reader 继续追加同流后续帧 `>S`，客户端随后重发 S 时旧值覆盖了后续已写入的新值。改成**所有准入前拒绝统一为流级终止 `StreamError(seq=S)`**：服务端保证先持久确认并发出 `StreamAck(S-1)`，然后发出 `StreamError(S)` 并立即关闭流释放名额；`S` 与 `>S` 从未进入引擎。客户端 lane 将 `stUnwritten` 批次按**原 `outstanding` 顺序**重新排队，重试队列未排空前不发后续新批，从引擎追加层面保证同 lane 永不跨被拒点乱序；其他表的 lane 独立继续。
- **P0-2 正文未发完即确认**：`sendLoop` 在写 pipe 前登记 `s.seq` 和 `infl`，`recvLoop` 只看 `seq<=s.seq`。现在每个 `inflightBatch` 显式记录 `sendDone`（pipe 正文完整写完）与 `acked`（收到累计 ACK）。只有**两者同时满足**才结算 `stDurable`；提前到达的合法 ACK 先暂存（`ib.acked`），`sendDone` 置位后再结算；若 pipe 写失败或连接关闭时 `sendDone` 仍为 false，一律 `stUnknown` 绝不重发。
- **P0-3 矛盾终止回执误重放**：原实现只判断 `f.seq > s.acks` 便认定 `>=f.seq` 未执行。现在要求同时满足：严格 JSON 字段与 `request_id` 一致且为白名单拒绝码 `outcome=rejected`；`f.seq == s.acks + 1`（无空洞紧接已确认前缀，杜绝越过空洞或已确认批）；`f.seq` 在 `s.infl` 中且 `sendDone == true`；`(f.seq, s.seq]` 内每个序号都在 `s.infl` 中且 `sendDone == true`。任一不满足即整流未确认批按 `ErrUnknown` 处理、绝不重发，已合法确认的历史前缀不动。
- **P0-4 `streamOff` 数据竞争**：所有 `streamOff` / `streamRetryAt` 访问统一经 `streamMu` 下的 `streamPolicyState()` 读取或写入。开流网络握手在 `streamOpenMu` 下进行且不持 `streamMu`。
- **P1-1 拒绝后流不空闲释放与 3 秒延迟**：单批拒绝走终止路径后立即关闭流（`defer` 立即释放 `streamSlots` 与 `streamActive`），不再占槽；响应循环每次循环顶部即调用 `drainReady`，通过 `faultCh`/`doneCh`/`newSubs` 通道事件即时唤醒发出 `StreamError`（平均 3–10 ms 级返回 403，不再等 3 s ticker）。同时修复了 `readDone` 被赋 nil 后 `defer` 白等 2 秒的问题。
- **P1-2 拒绝后会话过期卡死**：删除非终止拒绝后，`ackSeq` 始终无空洞连续，服务端等待条件 `len(pending) <seq 为空且 ackSeq >= S-1` 必定在排干前序批后满足并立即发出 `StreamError(401)`，SDK 共享刷新后续期重发成功。

### 删除或简化的旧实现

- 删除 `wire.StreamReject`（类型 5）及客户端 `StreamReject` 分支；QVS1 帧类型收敛为 1 数据、2 累计确认、3 流终止错误、4 Ping 四种。
- 删除响应端独立的 `rejectCh` 与槽位 `reject` 指针分支（现在单一批次队列，逻辑减半）。
- 删除误导性的 `stream_submit_rows`、`stream_sync_wait_upper_ns`、`sync_cohort_requests` 指标；`stream_inflight_batches` / `stream_inflight_points` 改为每条流用增量 `Add(+n)/Add(-n)` 维护的全局总占用（绝不用 `.Store(本流局部值)` 覆盖其他流），通过测试验证归零无漂移。

## 验证结果

- **18 组关键回归（上轮 12 组 + 本轮 6 组）**：修复前分别为 12/12（旧 12 组）与 0/6（新 6 组）；本轮修复后 **18/18 在 `-race` 下全部通过**。所有审查测试已正式迁入仓库：`internal/server/audit_quota_regression_test.go`、`audit_expire_regression_test.go`、`audit_fallback_regression_test.go`、`client/audit_header_regression_test.go`。
- **新增关联回归**：连续 8 轮配额占用/释放引发反复 429 下同一测线同时间戳连续覆盖 1..30 最终值为 30（`TestStreamRepeatedQuotaRejectOrder`）；多 Writer 共享 lane 配额压力（`TestStreamMultiWriterSharedLaneUnderQuota`）；提前到达 ACK 暂存直到 `sendDone`、部分正文未写完收到拒绝边界必须判 `ErrUnknown`（`client/stream_interleaving_test.go`）；多流全局 `stream_inflight` 增量指标归零无泄漏（`TestStreamInflightGaugeSumsAcrossStreams`）。线级拒绝测试 `TestStreamAckNeverPrecedesEarlierRefusal` 已更新为断言流终止拒绝后绝不追加后续序列。
- **全量测试**：`go test ./...`、`go test -race ./internal/... ./client ./cmd/...`、`go vet ./...`、`git diff --check` 全部通过；原生 `soak/run.py 6 30 20` 强杀核对 **26,250,240** 点逐位通过。

## 同机性能对照（修复前工作区快照 vs 修复后，ABBA 交替）

驱动 `driver.go`（`ab.py` 调用）修正了上一轮分母与延迟统计口径：多库吞吐以 45s 实际供给时间计，单独报告排空耗时和空闲观察时间；查询 Latest 与 Range 分别统计**仅成功请求**从计划时刻到完成的 P50/P95/P99 以及 429/超时/其他错误数。

所有 16 场（12 场强杀 + 4 场干净排空重启）共 **928,071,168** 个确认点逐位核对时间戳与 Float64 位模式全部通过，且所有场次 `fail_writes=0`。

### 单表持续写入与同步写（每 5s 采样窗口差指标）

|负载（ABBA 顺序）|确认吞吐基线 / 当前（万点/s，均值）|变化|Latest 成功 / 计划（P50/P95/P99 ms 中位）|Range(64) 成功 / 计划（P50/P95/P99 ms 中位）|服务端 CPU s|客户端累计分配 GB（均值）/ GC 次数|
|---|---|---:|---|---|---|---|
|12 独立 Client Writer|153.37、153.24（**153.30**）/ 143.49、162.40（**152.95**）|**-0.2%**|2150/2150（26/—/475）/ 2150/2150（26/—/412）|2150/2150（62/—/900）/ 2150/2150（58/—/612）|66.91 / 69.23|5.24 GB / 232 vs 5.24 GB / 229|
|1 Client 12 Writer|153.77、146.20（**149.99**）/ 144.40、152.83（**148.62**）|**-0.9%**|2150/2150（18/—/312）/ 2150/2150（18/—/212）|2150/2150（36/—/800）/ 2150/2150（32/—/325）|65.48 / 65.88|5.13 GB / 321 vs 5.08 GB / 315|
|同步 `Client.Write`|52.24、49.92（**51.08**）/ 50.68、46.79（**48.73**）|**-4.6%**|1400/1400（10/—/162）/ 1400/1400（11/—/162）|1400/1400（17/—/188）/ 1400/1400（19/—/200）|28.14 / 26.35|1.60 GB / 1134 vs 1.53 GB / 1075|

说明：这里 Latest/Range 的 P95/P99 受 Windows 定时器粒度和主机争用影响，字段中 P50/P99 为两段中位数（完整分位数序列保存在 `results_summary.json` 的 `latest_q`/`range_q`）。两种场景所有计划查询均 100% 成功、429 为 0、超时为 0。同步 `Client.Write` 当前偏低 4.6%，区间重叠（50.68/46.79 vs 52.24/49.92）且 CPU 与分配均更低，属于 30s 短窗口文件同步波动范围，未见状态机开销导致的分配或 CPU 退化。

### 4 库 12 表 45s 持续供给 + 并行 Close 排空 + 38s 空闲观察（干净重启核对）

|指标|基线（2 场均值）|当前（2 场均值）|
|---|---:|---:|
|确认吞吐（按 45s 供给时间分母）|**183.79 万点/s**（177.02、190.55）|**177.20 万点/s**（179.01、175.40），约 -3.6%|
|平均排空耗时 `drain_s`|0.024 s|0.055 s（绝对量都在几十毫秒）|
|含排空的确认吞吐 `confirmed_e2e_pps`|183.69 万点/s|177.05 万点/s|
|Latest 计划完成率|2150 / 2150（100%）|2150 / 2150（100%）|
|Range(64) 计划完成率|2150 / 2150（100%）|2150 / 2150（100%）|
|空闲结束时服务端 `stream_active` / goroutine|0 / 62（基线流在 Writer 关闭后已关闭）|0 / 62|
|RSS 峰值 / 空闲结束时 RSS|885.3 MiB / 609.5 MiB|893.5 MiB / 587.4 MiB|
|服务端 CPU 时间|70.68 s|68.73 s|
|客户端分配总量 / GC 次数|7.07 GB / 268|6.85 GB / 270|

多库计划查询也全部 100% 完成（无 429、无超时），但高并发多表写入+后台合并争用时 Latest/Range 的 P99 仍偏高（约 1.5–2 s），这是此前已识别的多表写入+查询争用问题，留给下一阶段专门优化。

## 强杀与恢复核对汇总

- 12 场强杀重启核对（writer 2.75 亿、singlec 2.69 亿、sync 0.60 亿点）共 **603,182,080** 个已确认点逐位核对通过（同步 `Write` 另允许每写者至多一个已提交未回执在途请求在库，所有确认点全部核对）。
- 4 场干净排空重启核对共 **324,889,088** 点逐位核对通过；再加原生 soak 强杀 **26,250,240** 点，总核对超过 **9.54 亿** 个确认点零差异。

## 复现与脚本

```powershell
# 18 组关键回归（12 组原 runner + 6 组包内新测试）
python -B docs/research/testdata/server_stream_handoff_20261231/run.py
go test -race ./internal/server ./client -run '^TestAudit'

# 独立进程 ABBA（需传入工作区快照目录；基线快照路径仅在本地存在）
python -B -X utf8 docs/research/testdata/server_audit_fix_20261231/ab.py <baseline_dir> writer,singlec,sync,multi
```
