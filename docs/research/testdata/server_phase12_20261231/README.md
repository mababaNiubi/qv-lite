# 阶段五 · 持续写入可靠性修复与第二阶段架构收口验收

基线为 `bb1e949`（前一阶段 QVS1 持续流、共享 lane 初版，本地提交未推送）与当前修复后的工作区。只改 Server、SDK、wire 与测试/文档，未改 `tsdb/` 生产代码。

## 开跑前判断（保留原预测）

1. **正确性优先，不退化正常流水**。上一阶段 12 组定向审查在工作区为 1/12 通过，修复后预期 12/12 通过，且全部在 `-race` 下通过。稳态流路径保持无 102 顺序流水（服务端 reader 入引擎后才读下一帧，客户端窗口最多 64 批在途），正常路径吞吐不应因修复异常路径而明显下降（阈值参考：相对 `bb1e949` 下降不应超过 15%）。
2. **多库多表隔离与资源稳定性**。一张表配额受限或撤权时，同一 Client 其他表继续确认（服务端单批 120 ms 配额等待上限超时后仅该批非终止 `StreamReject(429)` 返回 lane 退避重排）。16 个只建 Writer 不写入的 Client 占用 0 个流名额；写过数据后全部 Writer 关闭且 Client 空闲 30 秒时自动半关闭流并释放服务端流槽位，后续再写自动重开。
3. **持久化与故障保护一致**。POST、JSON、QVS1 共享 `finalWriteCheck` 最终准入复核与 `recordWriteError` 失败登记；断开连接后才完成的 `EIO` 同步失败也须标记对应库 `recoveryRequired`。强杀重启后按各 Writer `Confirmed()` 前缀逐点核对时间戳与浮点位模式。

## 计量口径修正与脚本排错记录（保留偏差与反例）

- 计划读数严格等于 `readRate × 计划秒数` 并一次性记入分母；查询失败区分 429（准入限流）、5xx 和其他错误。写入若在计划结束/强杀窗口前失败直接判整场失败。CPU 用 100 ns 精度浮点秒，预热 `warm-sep-*` 与正式核对 `live-*` 测线分离。`sync_wait_ns` 在 `syncGroup` 的同步等待和异步确认回调中均真实累计。
- 新独立进程驱动初版排错过程中发现并纠正了多个纯驱动/脚本错误（这些失败运行均未计入结论）：最初读计划等待写在了写协程启动之前（导致前 9 秒没有写入，产生 `confirmed=0` 样本，已全部作废重跑）；`writerTagList` 在写端和校验端用了两套生成规则（导致校验查询从未写入的 tag 返回 404，WAL 和数据文件完整）；Python `urllib` 默认走系统代理且 `POST /users` 严格 JSON 不接受 `revision` 字段；`multi` 模式用了重启后失效的密码会话 token 做校验（重启后改为重新登录拿新会话）；Windows Defender 瞬时锁目录导致深层路径 `-init` rename 偶发失败（加有限重试后未再发生）。
- 所有最终计入的结果（见 [results_summary.json](results_summary.json)）都满足 `verified == confirm_sum == final.confirmed` 且 `fail_writes == 0`。
- 12 组定向回归的前/后对比与原始审查数据见 [交接目录](../server_stream_handoff_20261231/README.md)。修复后 `python -B docs/research/testdata/server_stream_handoff_20261231/run.py` 直接在工作区以 `-race` 运行已转入生产包的测试，12/12 通过。

## 实测结果

环境：Windows amd64（i5-1135G7，8 逻辑核），Go 1.26.5。测试期间主机存在约 1.5–3 核外部负载（Windows 安全与桌面进程），同机按基线/当前/当前/基线（ABBA）交替执行，使用同一测试驱动源码分别链接基线与当前 `client` 包。

### 1. 12 组定向检查（`-race`）

|测试|修复前（bb1e949）|修复后（当前工作区）|
|---|---|---|
|ProtocolSwitch（POST/流切换保序）|确认 2 点，末值错为 7|通过（末值 9）|
|ImpossibleAck（ACK 越界）|接受 ACK 11|通过（零确认，`ErrUnknown`）|
|BadRejectionID（错 request_id 拒绝）|触发重发成功|通过（不重发，`ErrUnknown`）|
|RevokeDuringQuota / RevokeAtSlot|两处撤权后均入库|均拒绝，零确认，库中无点，配额释放|
|SyncFault（post / stream）|POST 登记恢复，流不登记|两者均返回 `ErrUnknown` 且登记对应库恢复|
|EmptyWriters|空 Writer 占满 16/16 流名额|0/16 占用，下一位写者正常用流|
|PipelineControl|通过|通过|
|SendLifetime（发送与回收竞争）|race 报错|通过（无 race）|
|CrossTable（A 表 403 传给 B）|B 也失败|A 失败 403，B 正常确认 1 点|
|LiveStreamExpiration（会话过期）|Writer 401 停止|自动共享续期并安全重排，确认 2 点且同步写正常|
|Count（bool/string/int 窗口）|bool 解析失败、string Bits=0|三者均 `Count=2, Bits=2, Kind=int`|

### 2. 独立进程 Writer 满压与同步 `Client.Write`（45s / 30s，50 次/s 计划读，强杀重启）

4 场 Writer 强杀恢复共 **282,316,800** 个确认点逐位核对通过；4 场同步写强杀恢复共 **65,667,072** 个确认点（含允许已落盘未回执的一个请求余量，所有确认点全部逐点验证）逐位核对通过。加上原生 `soak/run.py 6 30 20` 强杀 **27,548,672** 点，强杀核对共 **375,532,544** 点零差异。

|负载|场次顺序|确认吞吐（万点/s）|计划读成功 / 计划（其中 429）|同步轮数（采样窗差）|服务端 CPU s（累计）|RSS 峰值 MiB|
|---|---|---:|---|---|---|---:|
|Writer|基线 1|157.22|2138 / 2150（12）|2023|70.61|247.6|
|Writer|当前 1|148.00|2126 / 2150（24）|1971|67.05|254.3|
|Writer|当前 2|161.63|2136 / 2150（14）|2053|69.45|203.1|
|Writer|基线 2|160.52|2139 / 2150（11）|2032|69.02|205.9|
|同步 Write|基线 1|52.86|1398 / 1400（2）|3094|27.55|122.6|
|同步 Write|当前 1|57.13|1392 / 1400（8）|3233|30.11|135.7|
|同步 Write|当前 2|54.06|1400 / 1400（0）|3074|28.69|149.8|
|同步 Write|基线 2|54.83|1400 / 1400（0）|3459|28.52|129.1|

- **预测 1 成立**：Writer 基线均值 158.87 万点/s、当前均值 154.82 万点/s（差约 -2.6%，在 Windows 文件 Sync 与外部负载波动内），同步 `Client.Write` 基线均值 53.85 万点/s、当前 55.60 万点/s（未退化）。正常流水没有被修复拖慢。
- 观测修正得到证实：`bb1e949` 流路径 `sync_wait_ns` 在 45 秒采样窗内增量为 **0 ms**（假零），当前为 **480,939 ms 和 478,715 ms** 的真实累计确认等待；`write_append_ns` 与确认轮耗时在两版相近（同步轮平均约 19 ms/轮）。计划读里的少量 429 是 `querySlots=4` 满时的准入拒绝（本驱动每条范围查询打到 0..4×10^18 全区间），两版占比均 <1.2%。

### 3. 多库多表 45s 写入 + 排空 + 空闲稳定性（4 库 12 表、16 Writer、50 次/s 查询，干净 Close 后重启核对）

4 场干净排空后重启核对共 **310,811,136** 点逐位核对通过；另有当前单场景延长空闲到 43 秒的 90 秒测试核对 **71,699,456** 点逐位核对通过（合计干净重启核对 **382,510,592** 点）。

- 吞吐波动大（基线 112.30–162.43 万/s，当前同口径 106.77–136.52 万/s；受多库后台提交合并与主机负载影响，不作方向性吞吐结论）。
- **跨表隔离**：单测 `TestStreamCrossTableQuotaIsolation` 验证同一 Client 下 A 表占满表级写配额等待时，B 表 200 点在 3 s 内全部确认（120 ms 单批配额等待上限生效，reader 不会被一张表长期卡死）；另有 `TestStreamAckNeverPrecedesEarlierRefusal` 线级帧序断言和 `TestStreamQuotaBackpressureAndCleanup` 验证配额票和 DB pin 零泄漏。
- **流名额与 goroutine 回落**：客户端空闲超过约 30 秒阈值后，`stream_active` 从 **16 → 0**，服务端 goroutine 从负载峰值约 142 回落到 **62**，文件句柄从约 604 回落到 **583**（剩余为常驻表资源），RSS 峰值约 1,036 MB、空闲期稳定约 720 MB，Go 堆在约 441 MB 保持平稳无持续增长。空 Writer（从未写入）实测占用 0 个流名额。

## 修复中新发现并已修复的隐藏缺陷（交接清单之外）

1. **累计 ACK 跨过尚未到达的拒绝帧**：若先发 `StreamAck(2)` 再发 `StreamReject(1)`，客户端会把 seq=1 误标为已确认。修复为单批拒绝也进入按序槽位队列，先发送 `< seq` 的累计 `StreamAck` 再发对应 `StreamReject`，线级测试验证严格升序。
2. **`pb.err` 并发写竞争**：`Client.Close` 触发 `writeStream.shutdown` 与 `lane.failAll` 会并发写同一批次 `pb.err`。改为 `pb.resMu` 保护 `stQueued → 终态` 的原子转换与 `err` 发布，竞争测试 `-race` 通过。
3. **流开流锁持有网络 I/O**：初版 `getStream` 在持 `streamMu` 时做最长 8 秒握手，阻塞 `Client.Close`。改为独立 `streamOpenMu` 串行开流，`streamMu` 只做快查快换，并修复了重构中一度出现的同锁二次加锁。
4. **配额票所有权转移遗漏**：流内 `StreamReject` 重构时一度漏把局部 `quotaTicket` 写回 `ring` 槽位导致配额泄漏，被原有 `TestStreamQuotaBackpressureAndCleanup` 立即捕获并修复，补充了线级帧序测试防回归。

## 采用与否决的设计

- **采用**：`sendRefs` 原子引用计数将业务结果（`st*`）与传输缓冲引用解耦；单 lane 单传输 epoch 且只在在途清零后切换；按需开流 + Client 空闲定时器半关闭流；服务端 `finalWriteCheck` 统一最终准入与回调式 `recordWriteError`；`StreamReject` 非终止单批拒绝 + `StreamError` 流级终止（`>seq` 未执行批按序安全重排，`seq` 本批承担具体错误）；窗口值按 `variant.Type()` 编码并附带 `Kind` 字段。
- **否决**：`candidate.patch` 只判 `len(l.postIn) != 0` 阻止 POST→流切换（持续 POST 下永远切不回，且没解决缓冲引用生命周期）；把 102 提前通知扩展到流路径（不必要）；靠扩大 `streamSlots` 上限掩盖空闲泄漏；给 `Write*Batch` 引入 `SeriesRef` 缓存（上一阶段微基准已证更慢）。

## 仍然存在的限制与风险

1. 同表 Writer 共享物理批时，I/O 级 `WRITE_UNKNOWN` 会让落在同一批内的来源各自停在自身连续前缀（不跨回执缺口），不完全在批内的来源不受影响。
2. 服务端流内 `pending` 按 seq 严格按序推进响应，若某早期批次 WAL 同步异常缓慢，后续已确认批的 durable ACK 也会等待其前序完成（按序确认的固有语义，流控窗口有界）。
3. 查询在写入满压下的尾延迟仍受 `querySlots=4` 准入 429 和磁盘/CPU 争用影响，本轮未专门优化读尾延迟。
4. 密码登录会话在服务端重启后失效（既有设计），采集端需按 `ErrUnknown` 与重新登录流程处理重启恢复。
