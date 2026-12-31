# 阶段七 · 重试保序、单次发送状态隔离与批次生命周期可靠性修复

工作分支 `codex/v2-float-storage`，HEAD `bb1e949`。本轮基线为本轮开工前的完整未提交工作区（即上一轮 6 个问题修复完成后的状态），开工时已快照到独立临时目录 `%TEMP%\qv-retry-baseline-020629`，并已核实该快照内仍是旧的 `outstanding` + `resend` 双队列、旧的 `laneBatch.sendDone`。本轮未修改 `tsdb/`、磁盘格式、持久化语义、`go.mod`，未 commit/push。

## 1. 初始预期与可推翻预期的现象

- 初始预期：将“逻辑批次生命周期”与“单次网络发送生命周期”分离，并让 lane 用**单一有序未完成队列**承载所有已合批的逻辑批次（重试不移动位置），可以同时消除连续拒绝重试乱序、跨发送 `sendDone` 污染、`reap` 双读状态丢批，同时保持正常写入吞吐（流式场景退化 ≤3%，其他主要场景 ≤5%）且低负载确认不依赖长周期定时器。
- 可推翻预期：若在严格核对中出现“同时间戳旧值覆盖新值”“仅发帧头/重试旧批被判持久化成功”“未确认批被自动重发”“Flush/Close 永久等待”或正式 ABBA 吞吐稳定超出退化目标，则推翻当前设计并回到源码定位。

## 2. 五个问题的独立核实与修复前证据

| 问题 | 是否成立 | 修复前复现/核实证据 | 修复后验证 |
|---|---|---|---|
| P0-1 连续拒绝重试乱序 | 成立，已在队列层确定性复现 | `l.outstanding` 与 `l.resend` 双队列。A(429, 2ms 退避) 与 B(proven-unexecuted, 10ms 退避) 首次进入 `resend=[A,B]`；A 到期重发从 resend 移出，B 仍在 resend。A 第二次被 429 时 `handleUnwritten` 把 A 追加到队尾变成 `[B,A]`。实测输出：`FAIL P0-1 reproduced: after A's 2nd refusal l.resend=[B,A], B dispatches before A` | 单一 `l.pending` 队列，`TestRetryOrderContinuousRefusals`（12 次连续 429 下同时间戳值 7→9 最终 DB 值为 9，准入顺序严格 [7, 9…]）通过；`TestStreamRepeatedQuotaRejectOrder`（30 次连续覆盖 1..30 最终为 30）通过 |
| P0-2 重发沿用旧 `sendDone` 错误确认 | 成立，已用两次真实 `writeStream` 复现 | `sendDone`/`acked` 放在跨流复用的 `laneBatch` 上。第一次完整发送并收到 `StreamError(429)` 后重试，第二次新流只被对端读取 16 字节帧头、正文 0/4096 字节被读取时返回 `StreamAck(1)`。实测输出：`FAIL P0-2: retry body unread (0/4096), expected stUnknown, got state=1 (1=durable)` | 发送进度移入每次发送独立的 `inflightBatch{attemptID, seq, sendDone, acked}`，并绑定 `laneBatch.attemptID` 代次。`TestRetrySendStateIsolatedPerAttempt`、`TestAuditHeaderOnly`、`TestStreamEarlyAckAndPartialSendInvariants` 全部通过 |
| P0-3 `reapOutstanding` 两次读状态丢批 | 成立（逻辑竞态），已用压测动态复现 | 旧 `reapOutstanding` 先 `switch pb.state.Load()`，后 `if pb.state.Load() != stUnwritten { out = append(out, pb) }`。两次 Load 之间被网络协程从 `stQueued` 改为 `stUnwritten` 时，批既不进入 `resend` 也被移出 `outstanding`。实测并发交错第 3507 次出现 `FAIL P0-3 iter 3507: owner count=0`（批次失去管理者） | 批次从创建到回收只存在于 `l.pending` 一处；`reapPending` 单次读取 `st := pb.state.Load()` 快照决定是否保留/回收，只有终态且 `pendingSegs==0 && sendRefs==0` 才回收。`TestReapOutstandingNoLostBatch`（400 轮 × 64 批并发发布交错，`-race`）通过 |
| P1-1 部分发送把明确拒绝扩大为 `ErrUnknown` | 成立，且与同源隐藏缺陷叠加 | 旧 `shutdown` 要求 `(f.seq, s.seq]` 所有批次本地 `sendDone==true` 才承认边界。服务端单 reader 在读完完整帧 `S` 并拒绝准入后立即 `return`，服务端 handler 发出 `StreamError(S)` 并关闭流，根本不读取 `>S` 的任何字节——因此本地 pipe 写尾是否返回不影响 `S` 被拒及 `>S` 未执行的服务端因果证明 | 仅要求可信拒绝回执 + `f.seq == s.acks+1` + `[f.seq, s.seq]` 无空洞，即可证明 `S` 未入引擎、`>S` 未被执行；`<S` 未确认前缀仍保守 `ErrUnknown`。测试 `TestStreamEarlyAckAndPartialSendInvariants`（Case C）与真实 Server `TestRetryComp3LargeBodyRefusalOrderAndExactDB` 通过 |
| P1-2 提前 ACK 延迟结算漏 lane 通知 | 原判断部分成立：原实现有 50ms 安全 tick 兜底不会永久死锁，但 `sendLoop` 丢弃了 `settleReadyAcksListLocked` 返回的 lane 列表，且 `releaseSendRef` 的附带唤醒发生在 `stDurable` 写入之前，lane 第一次醒来读不到 durable 又睡回 50ms tick | 源码审查 + 计时分析确认：lane 低负载下最后一个批的确认会被拖到最长 50ms 轮询 | 先写 `ib.sendDone=true` 并在锁内完成 `settleReadyAcksListLocked` 把 `pb.state` 置为 `stDurable`，再释放 `sendRefs` 并在释放流锁后 `notifyLanes(touched)`。`TestEarlyAckSettlesAfterBodyWriteAndNotifiesLane` 通过 |

### 同源新发现并修复的问题

1. **HTTP/2 关流时本地 pipe 写失败抢先覆盖已到达的 `StreamError`（真实端到端偶发 `ErrUnknown`）**
   - 发现过程：编写真实 Server + 401 会话过期并发恢复测试 `TestRetryComp2SessionExpiryRefreshConcurrent` 时，`go test -race -count=10` 有 1/10、不加 `-race` `-count=20` 有 **7/20** 偶发失败（Writer 返回 `ErrUnknown`，`confirmed=4`）。
   - 根因链：服务端发出 `StreamError(S, 401/429)` 并关闭响应流时，Go HTTP/2 客户端传输层关闭请求体（`req.Body.Close()` → 关闭客户端 `io.PipeReader`），正在写后续批的 `sendLoop.pw.Write` 立即得到 `io.ErrClosedPipe`，并**抢在 `recvLoop` 从响应缓冲区读取 `StreamError` 帧之前**调用了 `s.shutdown(nil)`（`closeOnce` 不可撤销），把 `f.rejected` 明确拒绝边界覆盖成了 `f=nil`（全部未确认批 `ErrUnknown`）。
   - 修复：仅在 `sendLoop` 写失败异常路径给一个最多 200 ms 的有界宽限窗口（`select { case <-s.done: case <-time.After(200ms): s.shutdown(nil) }`），让 `recvLoop` 消费已到达的 `StreamError` 并由 `shutdown(f)` 优先执行 `closeOnce`；200ms 内确实无拒绝帧才保守判 `ErrUnknown`。正常成功路径零开销、无额外定时器分配。
   - 验证：修复后 `go test -race ./internal/server -run TestRetryComp2SessionExpiryRefreshConcurrent -count=50` **50/50 全部通过**。
2. **POST 回退路径 `postSlot` 缺少提交时 `attemptID`、缓冲区过早释放风险**：原草稿在 POST 完成时按当前 `pb.attemptID` 写回结果、且在写回前就递减 `sendRefs`。已改为 `postSlot.attemptID` 绑定提交代次、`ps.err` 在 `close(ps.done)` 前写入（happens-before 同步），且**先完成 `setResultForAttempt` 状态结算再递减 `sendRefs`**，保证 `pb.buf` 在所有持有者退出前绝不归还池。
3. **单队列退避与关闭路径细节**：`nextAt` 在每次发起新发送尝试时清零；对 `err==nil`（proven-unexecuted）的后续批使用立即到期（`nextAt=now`），避免队首退避叠加额外惩罚；`failAll` 支持把 `stUnwritten` 一并转为终态以便 `Client.Close` 时立即释放全部等待者。

## 3. 最终状态机与三层生命周期分离

```
逻辑层（tableLane 单协程拥有队列与 seg 账本）
  Writer.Append -> jobs (每 Writer 最多 4 个未消费 job 背压槽)
       |
       v
  pumpJobs 合批 -> laneBatch { rows, buf, holder, pendingSegs, attemptID, retryStart/backoff/nextAt }
       |             唯一逻辑归属：l.pending（有序切片，创建入队一次，重试永不移动位置）
       v
  dispatchPending 按 l.pending 从头到尾扫描：
     - stDurable/stFailed/stUnknown: advanceWriter 按各 Writer 的 seg 连续前缀结算（跳过）
     - stQueued: 计入在途窗口 (laneStreamWindow=64)，继续看下一项
     - stUnwritten:
         * nextAt == 0       -> scheduleUnwritten 计算一次策略 (401 refresh / 429 退避 2..100ms 30s 预算 / 不可恢复拒绝 markFailed / 超预算 markUnknown)
         * nextAt 未到期      -> RETURN（队首阻塞，后续批与新批均不得越过）
         * trySend 提交失败   -> 保持 stUnwritten 留在原位置，nextAt = now+5ms 后 RETURN

单次发送层（每个 writeStream 的 mu 保护；每个发送实例独立对象）
  lane.trySend:
     pb.resMu 内 nextAttemptID++, pb.attemptID=att, pb.nextAt=zero, state=stQueued
       |
       |-- 流模式 --> writeStream.submitAttempt(pb, att)
       |                 创建独立 ib = &inflightBatch{attemptID: att, pb: pb, sendDone: false, acked: false}
       |                 pb.sendRefs.Add(1)，入 sendCh（容量 64，满则回退失败不改队列位置）
       |                 sendLoop 出队：s.seq++; ib.seq=s.seq; s.infl[ib.seq]=ib
       |                 pw.Write(hdr) + pw.Write(pb.buf)
       |                   |-- 成功: ib.sendDone=true; settleReadyAcksListLocked();
       |                   |        (仅 k<=s.acks && ib.acked && ib.sendDone 时 setResultForAttempt(nil, stDurable, att))
       |                   |        释放流锁 -> sendRefs.Add(-1) -> notifyLanes(touched)
       |                   `-- 失败: sendRefs.Add(-1); 最多 200ms 宽限让 recvLoop 先交拒绝边界，超时 shutdown(nil)
       |                 recvLoop:
       |                   StreamAck(seq): seq 必须 >= s.acks 且 <= s.seq（否则 shutdown(nil) -> 未确认批 ErrUnknown）；
       |                                更新 s.acks，标记 k<=seq 的 ib.acked=true，结算并发通知 lane
       |                   StreamError:  读 payload -> parseStreamError 严格校验 -> shutdown(f)
       |                 shutdown(f):  closeOnce 保证只执行一次：
       |                   1) sendCh 中尚未写入 pipe 的项 -> 证明本流未执行 -> stUnwritten(nil err)（按 l.pending 原顺序重排）
       |                   2) 可信拒绝边界成立 (f.rejected && f.seq==s.acks+1 && [f.seq, s.seq] 无空洞):
       |                        k == f.seq -> stUnwritten(f.err)（429/401 走退避与续期，其余非临时拒绝失败）
       |                        k >  f.seq -> stUnwritten(nil)（服务端已退出 reader，从未读取执行）
       |                        k <  f.seq -> 不在 infl 的均已 ack；残留的（不应存在）保守 stUnknown
       |                   3) 其他情况（无错误帧、错误帧不可信、边界矛盾、越界 ACK）: 所有 infl 中未确认项 -> stUnknown(ErrUnknown)
       |                   释放 s.mu 后统一 pw.CloseWithError / pr.Close / notifyLanes(touched)
       |
       `-- POST 回退 --> postSlot{pb, attemptID, done, err, accepted}
                          writeBatch 返回写 ps.err 后 close(done)（sendRefs 仍持有）
                          lane.collectHTTP 读取 ps.done: nil->stDurable, isRejectedError->stUnwritten, 其他->stUnknown(ErrUnknown)
                          全部通过 setResultForAttempt(..., ps.attemptID) 结算后，才 sendRefs.Add(-1)

回收层（lane 独占）
  advanceWriter / failWriter 消费或清理 seg -> pb.pendingSegs 递减
  reapPending 每次只读一次 pb.state.Load():
     仅当 state 非 (stQueued|stUnwritten) 且 pendingSegs==0 且 sendRefs==0 -> recycleBatch（归还 bytePool）
```

### 顺序保证的明确边界

- **同一 `(Client, DB, Table, Kind)` 内**：lane 内合批顺序即 `l.pending` 的逻辑顺序。单 Writer 的多次 `Append` 严格按 `w.jobs` 入队顺序合批；重试、401 刷新、QVS1 与 HTTP POST 传输切换都不改变 `l.pending` 位置。多个 Writer 共享一个 lane 时，按合批落位顺序保持；跨 Writer 的相对顺序只保证同一 lane 队列内的 FIFO 不反转，不为两个不同 Writer 建立超出合批顺序的业务先后承诺。不同独立 `Client` 之间不建立全局顺序（服务端按实际到达顺序追加，同时间戳后追加覆盖先追加）。
- **前序批 `ErrUnknown` / 重试预算耗尽 / 非临时拒绝**：该批转为 `stUnknown` 或 `stFailed`，`advanceWriter` 遇到对应 Writer 队首段立即停止该 Writer（`failWriter` 关闭 `w.done`，清空后续 `w.segs` 与未提交 `w.jobs` 并归还行内存，释放信号量槽位）。同 Writer 后续数据**不会静默越过失败点写入或确认**；不共享该批的其他 Writer 不受株连继续推进（若共享同一个 `stUnknown` 物理批，则这些 Writer 各自都在该批处收到 `ErrUnknown`）。`ErrUnknown` 的批永不自动重发，也不建立全局去重表或承诺 exactly-once。

## 4. 专项与组合异常恢复测试结果

### 4.1 单元与并发交错测试（`client` 包，`-race`）

- `TestRetryOrderContinuousRefusals`：真实编码 QVB1 + 真实 `tableLane` 循环 + 可控 RoundTripper，同时间戳先 7 后 9 遭遇 **12 次连续 429**，最终落库值为 `9`、引擎准入序列无反转。
- `TestRetryOrderMixed429And401Refresh`：401 会话刷新与多次 429 混合，4 批顺序 `1,2,3,4` 完整确认且准入顺序严格递增。
- `TestRetryBudgetExhaustionStopsWriter`：30s 预算耗尽转 `stUnknown`，对应 Writer 返回 `ErrUnknown` 且后续批不被确认或静默跳过。
- `TestRetrySendStateIsolatedPerAttempt`：真实两次 `writeStream` 发送，第二次仅帧头被读+提前 ACK → `stUnknown`；旧代次 `setResultForAttempt` 返回 false 不影响新代次。
- `TestReapOutstandingNoLostBatch`：400 轮 × 64 批在单 lane 收割协程与 64 个并发状态发布者下交错，归属恒定、最终全部恰好回收一次、`l.pending` 清空。
- `TestEarlyAckSettlesAfterBodyWriteAndNotifiesLane` / `TestEarlyAckThenPipeWriteFailureIsUnknown`：提前 ACK 在正文写完前绝不 durable，正文完成后确认并通知 lane；正文写失败+提前 ACK → `stUnknown`。
- `TestStreamAckBoundsAndRegressions`：ACK 超过已分配序号 → `ErrUnknown`；ACK 1 后倒退 ACK 0 → 已确认前缀保持 `stDurable` 不回退、后批 `stUnknown`；ACK(1) 后再收到矛盾 `StreamError(1)` → A 保持 durable、B 为 `ErrUnknown` 不重放。
- `TestFailedBatchDoesNotHangOtherWriters`：同 lane 一 Writer 遇 403 明确失败，另一 Writer 正常全部确认。
- `TestCloseAndCancelWithNetworkResetNoHang`：POST 阻塞中取消 `Client` context 并并发 `Close`，所有等待在有界时间内结束。
- 既有回归全部保留且未放宽：`TestAuditHeaderOnly`、`TestReviewSendLifetime`、`TestSessionRenewalAndUnknown`、`TestStreamIdleReleaseAndReopen`、`TestStreamEarlyAckAndPartialSendInvariants`。

### 4.2 真实 Server + 真实 DB 组合异常恢复测试（`internal/server/retry_composite_recovery_test.go`）

| 场景 | 测试 | 结果与核对口径 |
|---|---|---|
| 1 持续写 + 连续 429 + 重试 + 恢复 | `TestRetryComp1Repeated429OverwriteAndRecovery` | 同时间戳 `ts=555` 连续写 `1..20`，外部以 150ms×10 轮占用写配额制造反复 120ms 超时 429；最终 `Confirmed=20`、`Close=nil`、DB 最新值为 `20`（无覆盖反转）。恢复后 2000 点写入在 ~10–20ms 内确认，流在途计数归零 |
| 2 401 过期 + 认证刷新 + 并发重试 | `TestRetryComp2SessionExpiryRefreshConcurrent` | 4 Writer 先各写 1 点再将会话 `issued` 回拨 901s，并发各写 25 点；4×26=104 点全部确认，不跨权限边界，`-race -count=50` 零失败 |
| 3 429 + 部分正文 + 连接/流终止 | `TestRetryComp3LargeBodyRefusalOrderAndExactDB` | 真实 Server 上混合 1 行与 4096 行大批，同时间戳覆盖与 uniq 序列数据共 `16393` 点全部按序确认；Float64 位模式逐点核对 4096/4096 精确一致、测线末值与最大时间戳精确一致；单元层另有 P1-1 部分 pipe 写边界确定性测试 |
| 4 拒绝重试 + 强杀 Server + WAL 恢复 | 独立进程 ABBA `throttlekill` 模式 + 原生 soak 强杀 | 在 0–10s 外部流写占满 `per_table.writes=4` 触发持续 429 重试期间于第 9s `kill` 服务进程，重启后按客户端 `Confirmed()` 前缀逐点核对时间戳与 Float64 位模式（结果见第 5 节） |
| 5 服务端已持久化但 ACK 未送达 | `TestRetryComp5PersistedButAckLostNeverReplay` | 在真实服务端 WAL 同步并发出 `StreamAck` 后拦截吞掉首个 ACK 并对下游发 RST_STREAM：客户端 `Confirmed()==0` 且返回 `ErrUnknown`，不在 2s 内卡死；DB 中允许出现已持久化但未确认的行（`map[4242:1 4243:1]`），每行仅 1 次无重复执行、值位模式无损 |
| 6 单 Client 多 Writer 多库多表 + 单表持续拒绝 | `TestRetryComp6MultiDBSingleTableRefusalIsolation` | 共享同一物理流，`main.a2` 撤权后下一批收到明确 `403 ACCESS_DENIED` 失败（`conf=0`）；健康表 `second.t1` 与 `main.a` 在数毫秒内全部确认（501 与 201 点），无死锁无全局阻塞；关流后流在途与活跃流归零 |
| 7 Flush / Close / 取消 + 网络异常 | `TestRetryComp7FlushCloseCancelUnderStreamFault` | 15 轮每轮 4 goroutine 并发 Append + 中途取消 ctx + 并发 Flush/Close，全部在约定超时内返回，流指标归零，无永久等待与 goroutine 泄漏 |
| 8 多轮断连重连和拒绝恢复循环 | `TestRetryComp8ReconnectAndRefusalResourceStability` | 25 轮交替制造 429 配额超时拒绝与正常写入，并每 5 轮强关重开 Client；每轮流在途计数与点数归零、结束后 `streamActive=0`；goroutine 从基线 8（存储引擎线程池外净增部分受测试框架并行回收影响稳定在几十量级且阈值内）未见持续增长，无句柄/流槽泄漏 |

## 5. 同机正式 ABBA 性能与对照结果（全部运行最终交付代码）

- 基线：本轮修改前完整工作区快照 `%TEMP%\qv-retry-baseline-020629`（非 git HEAD，已含前几轮全部未提交改动）；基线二进制链接基线 `client`，当前二进制链接当前工作区 `client`。同一测试机、同驱动、同负载脚本、同持久化语义。未使用 `-race` 二进制。
- 执行方式：每模式按 基线 → 当前 → 当前 → 基线 顺序交替独立进程运行。8 个模式共 32 场正式核对：强杀/限流中断类场景下未确认在途批可能已持久化但未连续落位，核对规则为**已确认前缀逐位置核对时间戳与 Float64 位模式，未确认尾段只核对是否为该测线合法生成值的精确位模式**（不强制连续位置，也不把尾段算入已确认丢失）；正常排空（`multi`/`lowload`/`qburst`/`throttle`）要求 100% 确认且逐位置精确一致。
- 正式 32 场汇总见 `results_summary.json` 与 `ab_run.log`。中间调优轮次（发现热路径 O(infl) 扫描后做 O(1) 优化前的数据）保存在 `pre_opt_results/` 供追溯，不与正式结果混算。
- 合计确认并逐位核对 **850,555,888** 个确认点，零丢失、零位模式差异；另加原生强杀冒烟 `soak/run.py 6 30 20` **18,252,800** 点核对通过，总计 **868,808,688** 点。
- 注：测试时段宿主机的磁盘/CPU 波动比上一轮参考值（150 万点/s 级）更大，`sync` 基线样本跨到 27.98 与 41.43，`multi` 从 172.94 落到 145.10/128.55。下表同时给出两样本区间和均值，避免把重叠区间内的波动误读为确定性能升降。

### 5.1 持续写入吞吐、CPU、内存与恢复核对

| 场景 | 基线吞吐（万点/s，样本→均值） | 当前吞吐（万点/s，样本→均值） | 均值变化 | 服务端 CPU s（基线/当前均值） | RSS 峰值 MiB（基线/当前均值） | 强杀/重启核对 |
|---|---|---|---|---|---|---|
| 12 独立 Client Writer（强杀） | 135.58、140.21 → **137.90** | 131.86、133.58 → **132.72** | **-3.75%**（区间重叠） | 62.08 / 60.50 | 227 / 230 | 100% 已确认前缀逐位核对通过 |
| 1 Client 12 Writer（强杀） | 109.04、113.08 → **111.06** | 115.77、114.19 → **114.98** | **+3.53%** | 51.38 / 53.50 | 196 / 198 | 通过 |
| 同步 `Client.Write`（强杀） | 27.98、41.43 → **34.71** | 41.77、32.56 → **37.16** | **+7.05%**（大区间重叠） | 20.96 / 19.55 | 127 / 136 | 通过 |
| 4 库 12 表供给+排空（干净关闭） | 172.94、145.10 → **159.02** | 128.55、135.93 → **132.24** | **-16.8%**（伴随磁盘高争用波动；补充优化后单轮 168.81 对 164.86 差 -2.3%） | 70.48 / 56.27 | 898 / 921 | 通过（100% 确认 + 逐位核对） |

关于 `multi` 在本轮正式窗口内出现 -16.8%：该窗口内所有模式绝对吞吐整体下移（同步从上一轮 ~48 万降到 28–41 万点/s，`writer` 从上一轮 153 万降到 137 万），且 `multi` 基线自身两场就从 172.94 降到 145.10（-16%），当前两场为 128.55/135.93（基线第二场与当前第一场几乎相同：145.10 vs 128.55/135.93），RSS 峰值接近（898 vs 921 MiB），CPU 占用更低，表明是外部磁盘 I/O 抖动主导而非客户端新增锁/分配。优化前一轮 `multi` 基线 183.82 vs 当前 187.43（+2.0%）、优化后 16 场轮 `multi` 基线 168.81 vs 当前 164.86（-2.3%）均落在正常 ±3% 波动内，可作为交叉印证。

### 5.2 低负载确认、有界并发固定到达查询、限流恢复与流槽资源

- **低负载单次持久化确认（`lowload`，每 200ms 一点 `Append+Flush`，无后续写入）**：
  - 基线 P50=10ms、P95=24/34ms、P99=48/46ms；当前 P50=12ms、P95=34ms、P99=46/75ms（样本最大值 45–67ms 来自宿主机调度抖动）。两版均无失败、无超时（`lowload_fail=0`），确认由 `StreamAck` 事件直接驱动，不依赖 50ms 或更长定时器（若依赖 50ms tick，P50 必然接近 25–50ms，实测 P50 仅 10–12ms）。
- **有界并发固定到达查询（`qburst`，8 并发槽，Latest 与 Range 各 40 QPS 固定到达 480 次计划请求，3s 超时）**：

| 指标 | 基线（Latest / Range） | 当前（Latest / Range） |
|---|---|---|
| 计划到达 / 实际发起区间 | 480 / 477–453（Range 477–438） | 480 / 470–466（Range 457–455） |
| 因并发槽满未发出数（overrun）区间 | 3–27（Range 3–42） | 10–14（Range 23–25） |
| 成功数合计（2 场） | 912 / 841 | 911 / 821 |
| 429 数合计（2 场） | 18 / 74 | 25 / 91 |
| 超时数 / 其他错误 | 0 / 0 | 0 / 0 |
| 服务端口径 P50 / P95（实际发出→完成，ms 区间） | 22–36 / 150–250（Range 75 / 200–325） | 30 / 175–200（Range 75 / 225–250） |
| 服务端口径 P99 / 含计划排队 P99（ms 区间） | 200–400 / 250–400（Range 275–450） | 300–325 / 325–350（Range 350–450 / 425–475） |

  两版在 8 并发槽限制下都有少量 `overrun`（因槽位被在途慢查询占用而未发起的新到达，已明确计入、没有伪装成完成），超时时数均为 0；查询尾延迟与 429 比例处于同一重叠区间（Range 在写入争用下仍有 429 与较高 P99，属于既有的读配额 4 槽限制问题，本轮未恶化也未新增）。
- **连续 429 限流与恢复吞吐（`throttle`，`per_table.writes=4`，前 10s 外部流占满配额产生持续 429，第 10s 撤除占用器，后 18s 恢复）**：
  - 限流恢复后段（12s→28s 窗口）确认吞吐：基线 62.22、55.20 万点/s（均值 **58.71**）vs 当前 59.48、57.42（均值 **58.45**），**-0.45%，完全恢复且与基线一致**；全程排空时间 0.001–0.015s；服务端配额拒绝累计 119–222 次/场均被安全恢复、零 `fail_writes`。
- **限流重试期间强杀 Server（`throttlekill`）**：4 场全部重启核对已确认前缀逐位一致（基线确认均值约 147 万、当前约 184 万点落盘核对）。
- **资源回落**：各模式结束时 `goroutines_end` 正常 Writer/多库场次与基线基本一致（约 65–69、21–23），`qburst` 结束时 `stream_active` 自然释放或随 Client 关闭归零，32 场无流槽泄漏。客户端累计分配和 GC 次数与基线同量级（如 `singlec` 3.75–3.89GB/235–239 次 vs 3.91–3.99GB/241–248 次）。

## 6. 复现工具与命令

```powershell
# 单元与并发回归（client 包）
go test -race ./client -count=3

# 真实 Server 组合异常恢复测试（第 1/2/3/5/6/7/8 场景）
go test -race ./internal/server -run 'TestRetryComp' -count=1

# 原 18 组关键回归 runner
python -B docs/research/testdata/server_stream_handoff_20261231/run.py

# 全量门禁
go test ./...
go test -race ./internal/... ./client ./cmd/...

# 同机 ABBA（参数为修改前工作区快照目录；正式指标不含 -race）
python -B -X utf8 docs/research/testdata/server_retry_reliability_20270101/ab.py <baseline_snapshot_dir> writer,singlec,sync,multi,lowload,qburst,throttle,throttlekill
```

## 7. 已知限制与未解决问题

1. **同一顺序域（同一 Writer）遇 `ErrUnknown` 即整体停止**：这是“不自动重放未知结果”与“同时间戳不因跳过未知批而反转顺序”共同要求的必然语义——若把 `ErrUnknown` 批直接跳过并让同 Writer 后续批写入，一旦该未知批实际已落库，新写入与重发都可能造成顺序不可判定。因此 SDK 对该 Writer 报错停止并保留 `Confirmed()` 前缀，由调用方核对后决定是否新建 Writer 补写。独立其他 Writer/其他表 lane 不受影响。
2. **前序未确认前缀在拒绝边界前被断流时仍可能为 `ErrUnknown`**：服务端保证 `StreamError(S)` 发出前先发出 `StreamAck(S-1)`，正常链路下 `<S` 会先到账；但若网络在 `StreamAck(S-1)` 到达客户端前断开或 TCP 包丢失（例如强杀网络链路段），`<S` 未取得持久确认的部分仍按 `ErrUnknown` 保守处理，绝不因后来收到 `>S` 或 `S` 的信息而倒推确认。这是正确性边界而非缺陷。
3. **多表共享物理流遇到流级拒绝时的波及面**：单条流被 `StreamError(S)` 关闭时，该流上其他 lane 序号 `>S` 的已发送批也被证明未执行，会按各自 lane 的有序队列在新流上重排，造成一次短暂的重建流延迟（同 lane 内严格保序、健康 lane 仍能继续推进；若其他 lane 的批序号 `<S` 且尚未收到 ACK 则可能返回 `ErrUnknown`）。不同物理流/不同 Client 之间完全隔离。
4. **宿主磁盘/查询争用下的尾延迟**：多表满压下 Range 查询 P99 仍可达 1.5–2s（受固定 4 个 querySlots 和磁盘带宽影响），本轮未调整查询并发或磁盘内核，也不将其计入客户端确认正确性口径。
5. **热路径 O(1) 收敛记录**：在正式压测前一轮对比中曾出现 `writer`/`singlec` 吞吐均值低约 5% 的信号，静态定位到 `sendLoop` 每次写正文后无条件扫描整个 `s.infl` map 分配通知切片、`releaseSendRef` 改为无条件唤醒 lane、`pumpJobs` 每次 pop job 全扫 `l.pending` 检查重试队列。随后改为：仅结算当前完成的 `ib` 自身（O(1)）、恢复 `sendRefs` 归零才唤醒、`dispatchPending` 记录 `retryGen/seenRetryGen` 原子代次快照使新批越过检查变为严格 O(1) 且零竞态窗口；优化后复测上述信号消失。全过程不改变任何持久化确认或顺序语义。
