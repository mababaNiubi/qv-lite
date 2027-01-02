# 12. 客户端 SDK 与命令行工具（client/ & cmd/qvctl/）

[← 服务端数据路径、QVS1 流与 SQL](11-server-data-and-sql.md) · [返回总目录](README.md) · [返回总目录 →](README.md)

| 文件 | 总行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [client/client.go](../../client/client.go) | 410 | TLS 1.3 + HTTP/2 客户端初始化、认证续登、单批 `Write` 与有界 `Scan` | 必精读 |
| [client/query.go](../../client/query.go) | 317 | `Query` / `SQL` 分页查询，以及 `Latest` / `LatestValues` / `Range` / `Windows` 二进制查询 | 顺带看 |
| [client/writer.go](../../client/writer.go) | 270 | 面向业务方的有序写入句柄：`slots` 背压、切片池、tag 去重驻留、`Confirmed` / `Flush` / `Close` | 必精读 |
| [client/stream.go](../../client/stream.go) | 649 | `laneBatch` 状态常量、QVS1 全双工 HTTP/2 流（`sendLoop`/`recvLoop`/200ms 宽限/可重放边界判定） | 必精读 |
| [client/lane.go](../../client/lane.go) | 1047 | 按 `(Client, Table)` 聚合的协调器：单有序队列 `l.pending`、重试退避、QVS1↔POST/102 epoch 切换 | 必精读 |
| [cmd/qvctl/main.go](../../cmd/qvctl/main.go) | 151 | 命令行 HTTP 单发请求封装 `exchange`、`write`/`batch`/`latest` 与结果不确定错误提示 | 顺带看 |
| [cmd/qvctl/control.go](../../cmd/qvctl/control.go) | 570 | 全部数据/管理子命令路由、凭据绑定文件读写、自动拉 `revision` 与 `insert` 行数校验 | 查字典 |
| [cmd/qvctl/watch.go](../../cmd/qvctl/watch.go) | 96 | 定时拉取 `/admin/v2/metrics`、按重启检测和 2 的幂分桶差分打印吞吐与 `p99_us` | 顺带看 |

> 说明：这 8 个文件合计 **3510 行**。第三节按 `client.go` → `query.go` → `writer.go` → `stream.go` → `lane.go` → `main.go` → `control.go` → `watch.go` 排序，先看懂 `stream.go` 里的状态常量和 `writeStream`，再扎进 `lane.go` 会轻松很多。

---

## 一、先建立直觉

服务端暴露了两个回环 HTTPS 监听端口：数据端口（`/api/v2/*`）和管理端口（`/admin/v2/*`）。本层就是直接和这两个端口对话的客户端，分两套互不依赖的入口：

- **`client/` 包**：长驻 Go SDK。只连数据端口，固定走 TLS 1.3 + HTTP/2，内部维护一个可复用的连接池、一条跨表共享的全双工 QVS1 写入流（必要时降级到带 `102 Processing` 的 HTTP/2 POST 管线），以及每张表一个 `tableLane` 协调 goroutine。
- **`cmd/qvctl/`**：一次性命令行工具。同时支持数据端口和管理端口，不复用连接，不自动重试任何写入，遇到网络中断或回执残缺直接报 `"write outcome unknown, do not retry blindly"` 叫人工介入。

拿一个具体写入场景串起来：假设两个业务 goroutine 同时向同一张 `float` 表 `db1.sensor` 写点，各自持有独立的 `Writer`（`w1`、`w2`）。如果每次 `Append` 都发一次 HTTP 请求，往返延迟会把吞吐压死；如果失败重试把旧批次挪到队尾，同一 tag 同时间戳的覆盖顺序又会乱掉。所以 SDK 把活拆成了三层：

```mermaid
flowchart LR
    W1["Writer w1 (slots=4)"] --> L["tableLane (db1.sensor)"]
    W2["Writer w2 (slots=4)"] --> L
    L -->|"首选"| S["writeStream (QVS1 全双工 HTTP/2)"]
    L -->|"降级/探测"| P["POST /api/v2/batches (102 管线)"]
    S --> SRV["服务端 /api/v2/stream"]
    P --> SRV2["服务端 /api/v2/batches"]
    C["Client.Write / Scan / Query / SQL / Latest / Range / Windows"] --> SRV3["服务端 /api/v2/*"]
    CLI["qvctl (main + control + watch)"] -->|"TLS 1.3 单次请求"| SRV4["服务端 /api/v2/* 与 /admin/v2/*"]
```

- `w1` 和 `w2` 在 `l.stageRows` 里攒成同一个物理 `laneBatch`（上限 4096 行或 `1 MiB - 16 KiB`），省掉大量帧头和 fsync 次数。
- 对业务方来说，提交顺序、确认前缀 `Confirmed()`、刷新屏障 `Flush()`、报错停止和 `Close()` 依然各自独立，互不牵连（除非共用的物理批本身失败或变成未知）。

---

## 二、先拆最容易看晕的雷

直接打开 `client/lane.go` 很容易被一堆 `stUnwritten`、`attemptID`、`retryGen`、`sendRefs` 绕晕。先把 4 个难点摊平在桌上。

### 雷区 1：`laneBatch` 五态状态机（全仓真实 `st*` 常量）

状态常量定义在 [client/stream.go:20-26](../../client/stream.go#L20-L26)。注意数字编号不是按顺序排的：`stQueued=0`、`stDurable=1`、`stUnwritten=2`、`stUnknown=3`、`stFailed=4`。

```mermaid
stateDiagram-v2
    [*] --> stUnwritten: "flushStage() 创建新批次"
    stUnwritten --> stQueued: "trySend() 分配新 attemptID"
    stQueued --> stDurable: "ACK 且 sendDone (或 POST 200)"
    stQueued --> stUnwritten: "trySend 失败 / sendCh 未发出 / 可信 StreamError / pre-102 rejected POST"
    stQueued --> stUnknown: "断流无边界 / 非法 ACK / POST 超时或 102 后出错 / failAll()"
    stUnwritten --> stUnknown: "429 或未发出重试超过 30s / failAll()"
    stUnwritten --> stFailed: "401 刷新失败 / 不可重试拒绝 (403, 422, 507 等)"
    stDurable --> [*]: "pendingSegs==0 且 sendRefs==0 -> recycleBatch()"
    stUnknown --> [*]: "pendingSegs==0 且 sendRefs==0 -> recycleBatch()"
    stFailed --> [*]: "pendingSegs==0 且 sendRefs==0 -> recycleBatch()"
```

读图记住三件事：

1. **物理批次从出生到回收，只待在 `l.pending` 这一个切片里**。没有任何“重试队列”。
2. **403/422/507 这类不可重试的明确拒绝，并不会从 `stQueued` 直接跳到 `stFailed`**！在流和 POST 收集路径里，它们先被标成 `stUnwritten`，下一轮 `dispatchPending()` → `scheduleUnwritten()` 再把它们推进到 `stFailed`。
3. **到达终态（`stDurable`/`stUnknown`/`stFailed`）还不算能复用内存**。`reapPending()`（[client/lane.go:347-370](../../client/lane.go#L347-L370)）必须同时看到 `pendingSegs == 0`（所有关联 `Writer` 都已经消费掉这段账）且 `sendRefs.Load() == 0`（`sendLoop` 或 POST goroutine 不再摸 `pb.buf`），才会把 `pb.holder` 放回 `bytePool`。

### 雷区 2：单有序队列 `l.pending` —— 为什么重试绝不挪到队尾

假设 `w1` 连续提交了两个批：

- `B1`：把设备 `t1` 在 `ts=100` 的值写成 `10`
- `B2`：把设备 `t1` 在 `ts=100` 的值写成 `20`

如果 `B1` 遇到 `429 BUSY` 被移到 `l.pending` 队尾，`B2` 就会先落盘，`B1` 后落盘，最终读到的值是 `10` 而不是 `20`。所以 `lane.go` 死守两条规矩：

1. **`B1` 原地留守**：`B1` 转回 `stUnwritten` 时不动下标，`l.pending` 依然是 `[B1, B2]`。
2. **队首阻塞扫描**：`dispatchPending()`（[client/lane.go:490-532](../../client/lane.go#L490-L532)）从下标 0 往后扫。一旦遇到 `stUnwritten` 的 `B1` 还在退避期（`now.Before(pb.nextAt)`），或者 `inFlightQueued >= 64`，或者 `trySend(B1)` 返回 `false`，立刻 `return`，后面的 `B2` 一步也不能往前迈。

配合 `dispatchPending()`，还有一个 O(1) 的闸门叫 `retryGen` / `seenRetryGen`（[client/lane.go:95-96](../../client/lane.go#L95-L96)、[client/lane.go:755-761](../../client/lane.go#L755-L761)）：

- 每次有任何批转成 `stUnwritten`（不管是 `setResultForAttempt` 还是 `trySend` 回退），都把 `l.retryGen` 加 1。
- 只有当 `dispatchPending()` 把进入时看到的 `stUnwritten` 全部派发完、完整走出循环，才会把 `l.seenRetryGen` 更新成入场快照 `seenGen`。
- 只要 `l.seenRetryGen != l.retryGen.Load()`，`canSendNewPastRetries()` 就返回 `false`，`flushStage()` 和 `pumpJobs()` 里的 `Flush`/`Close` 屏障全部原地等着，防止新批或屏障越过旧重试抢跑。

### 雷区 3：`attemptID`、`inflightBatch` 与 `epoch` 隔离

一条旧连接断开后，它的 `recvLoop` 或 `sendLoop` 可能比新连接晚几毫秒才把回调送回来。如果把 `sendDone`、`acked` 直接挂在 `laneBatch` 上，旧连接的迟到失败或 ACK 就会把新重试的结果写坏。

代码用两层隔离把旧事件锁死在旧对象里：

- **每次尝试独立对象**：`writeStream` 维护 `inflightBatch{attemptID, seq, pb, sendDone, acked}`（[client/stream.go:66-72](../../client/stream.go#L66-L72)），只由这条流自己的 `s.mu` 保护。
- **单调递增世代号**：`trySend` 在 `pb.resMu` 下自增 `l.nextAttemptID`，写进 `pb.attemptID`（[client/lane.go:576-588](../../client/lane.go#L576-L588)）。所有异步结果都通过 `pb.setResultForAttempt(err, st, attID)`（[client/stream.go:77-89](../../client/stream.go#L77-L89)）写回——只要 `pb.state != stQueued` 或 `pb.attemptID != attID`，直接忽略返回 `false`。
- **禁止 QVS1 与 POST/102 混发**：切换流（`st != l.lastStream`）或从流切到 POST 时，必须通过 `canStartEpoch(pb)`（[client/lane.go:561-574](../../client/lane.go#L561-L574)）——扫描整个 `l.pending`，确保没有任何**其他**批次处于 `stQueued`，并且 `pb` 前面没有任何 `stUnwritten` 批次。注意它连 `pb` 后面的 `stQueued` 也一并拦住：防止旧流上还没完成注册的队尾批次被新通道超车。`updateTransportEpoch()`（[client/lane.go:324-345](../../client/lane.go#L324-L345)）同样只在 `countActiveBatches() == 0 && len(l.postIn) == 0` 时才改 `l.usePOST`。

### 雷区 4：QVS1 帧布局、200ms 宽限与可重放边界判定

QVS1 每帧固定 16 字节小端头（定义在 [internal/wire/stream.go:16-24](../../internal/wire/stream.go#L16-L24)）：

```text
+----------+----------+----------+--------------------+--------------------+
|  type(1) |  ver(1)  |  rsv(2)  |      seq (8, LE)   |    size (4, LE)    |
+----------+----------+----------+--------------------+--------------------+
  1=Data     固定 1      固定 0     Data从1递增;         Data: 1..1 MiB
  2=Ack                            Ack=累计持久化seq     Ack:  必须为 0
  3=Error                          Error=被拒帧seq       Error: JSON 错误体
  4=Ping                           Ping=0               Ping: 0
```

`sendLoop` 往 `io.PipeWriter` 写帧时，最容易踩的坑是：**服务端拒绝了第 `S` 帧，先发并刷出 `Ack(S-1)` 和 `Error(S)`，然后直接关掉 HTTP/2 请求体**。客户端这边 `sendLoop` 正在写第 `S+1` 帧，`PipeWriter.Write` 会先一步报管道错误！如果这时马上调 `s.shutdown(nil)`，就会抢赢 `s.closeOnce`，把本来确定没执行过的第 `S..S+k` 帧全标成 `ErrUnknown`（业务写入永久卡死）。

所以 `sendLoop` 在写出错分支上故意等最多 **200ms**（[client/stream.go:432-438](../../client/stream.go#L432-L438)）：让 `recvLoop` 把已经在 HTTP/2 响应流里的 `StreamError` 读完并先调用 `s.shutdown(f)`。超过 200ms `s.done` 还没关，才兜底 `s.shutdown(nil)`。

即使等到了 `StreamError(seq=S)`，`shutdown(f)`（[client/stream.go:571-596](../../client/stream.go#L571-L596)）也必须同时满足全部严格校验才敢把它当成可重放边界：

| 校验层 | 必须同时满足的条件 | 代码位置 |
| --- | --- | --- |
| 错误体可信（`parseStreamError`） | 合法 JSON；`expectedID`（优先响应头 `X-Request-ID`，否则 `s.reqID`）非空且等于 `p.ID`；若 `s.reqID` 非空则必须等于 `hdrReqID` | [client/stream.go:512-518](../../client/stream.go#L512-L518) |
| 错误语义明确 | `400 <= p.Status <= 599`；`p.Code` 非空且不是 `WRITE_UNKNOWN` / `COMMIT_UNKNOWN`；`p.Outcome == "rejected"`；若 429 则 code 必须是 `QUOTA` 或 `BUSY`；若 401 则 code 必须是 `UNAUTHORIZED` | [client/stream.go:519-523](../../client/stream.go#L519-L523) |
| 序号严格衔接 | `f.seq > 0 && f.seq <= s.seq && f.seq == s.acks + 1`（紧跟已确认前缀） | [client/stream.go:572](../../client/stream.go#L572) |
| 窗口无空洞 | 对于 `f.seq <= k <= s.seq` 的每一个整数 `k`，`s.infl[k]` 都必须存在 | [client/stream.go:574-579](../../client/stream.go#L574-L579) |

全部通过后：`k == f.seq` 标为 `stUnwritten` 并挂 `f.err`；`k > f.seq` 标为 `stUnwritten` 且 `err = nil`（哪怕本地 `sendDone` 还是 `false`，因为服务端单 goroutine 顺序读流，拒绝 `S` 后不会再读 `>S`）。任何一条不满足，窗口内所有剩余帧全部保守标成 `ErrUnknown` / `stUnknown`。

---

## 三、逐文件精读

### 1. [client/client.go](../../client/client.go)（410 行）

谁调它：业务代码直接调用 `Open` / `SetToken` / `Close` / `Write` / `Scan`；`query.go`、`writer.go`、`lane.go`、`stream.go` 复用它的 `post`、`refresh`、`writeBatch`、`http`/`streamHTTP` 和 `root` context。

关键字段表（`Client`，[client/client.go:49-71](../../client/client.go#L49-L71)）：

| 字段 | 存什么 | 谁修改 | 哪把锁保护 |
| --- | --- | --- | --- |
| `login` | 是否为账号密码会话模式（创建后不变） | `Open` | 只读，无需锁 |
| `token` / `password` | 当前 Bearer token 或密码（`Close` 会清空 `password`） | `Open` / `SetToken` / `refresh` / `Close` | `auth` (`sync.RWMutex`) |
| `refreshing` | 正在进行的密码登录合并 channel | `refresh` | `auth` |
| `retryAt` / `lastAuthErr` | 登录失败后的 1s 冷却截止时间与上次错误 | `refresh` | `auth` |
| `http` / `streamHTTP` | 共用同一 `http.Transport` 的两个客户端（前者 35s 超时，后者无超时） | `Open` | 只读 |
| `lanes` | `map[Table]*tableLane` | `tableLane` / `lane.run` defer | `lanesMu` |
| `stream` / `streamOff` / `streamRetryAt` | 当前共享 QVS1 流、永久降级开关、流建连 1s 退避截止时间 | `getStream` / `Close` | `streamMu`（`streamOpenMu` 串行化建流） |
| `streamIdleTimer` | 空闲 30s 关流定时器 | `armStreamIdleTimer` / `Close` | `streamIdleMu` |

核心函数拆解：

- **`Open(ctx, o)`**（[client/client.go:96-135](../../client/client.go#L96-L135)）：
  - `o.Profile` 为空时读环境变量 `QV_PROFILE`，通过 `localapi.Load` 载入信任配置和服务端自签证书 PEM，装进 `x509.NewCertPool()`。
  - `Token` 与 `Username`/`Password` 必须二选一，同时填或都不填直接报错。
  - 构造共享 `http.Transport`：`MinVersion: tls.VersionTLS13`、`ForceAttemptHTTP2: true`、`MaxConnsPerHost: 8`、`MaxIdleConnsPerHost: 8`、`IdleConnTimeout: 25s`、`DisableCompression: true`、`MaxResponseHeaderBytes: 16384`。两个 `*http.Client` 都禁用了重定向（返回 `http.ErrUseLastResponse`）。
  - 密码模式立刻调一次 `c.refresh(ctx, "")`，失败则 `c.Close()` 清理后返回。
- **`SetToken(token)`**（[client/client.go:141-152](../../client/client.go#L141-L152)）：拒绝密码模式客户端、空串或含空白符的 token；`root` 已取消时返回 `ErrClosed`；只替换后续请求的 `c.token`，不重放在途写入。
- **`Close()`**（[client/client.go:155-185](../../client/client.go#L155-L185)）：`sync.Once` 保护。取消 `c.root` → `c.stream.shutdown(nil)` → 停空闲定时器 → 拷贝 `token` 并把 `c.password` 置空 → 密码模式下用独立 2s context 发 `POST logout` → `CloseIdleConnections()`。
- **`post()` & `refresh()`**（[client/client.go:198-271](../../client/client.go#L198-L271)）：
  - `post` 用 `started` 标记响应是否已进入 `200` 读体阶段。只有在 `!started && c.login && 401 && Code == "UNAUTHORIZED" && remote.rejected && !errors.Is(err, ErrUnknown)` 时，才调 `refresh(ctx, token)` 并重试**一次**。
  - `refresh` 是单飞（single-flight）：后来者看到 `c.refreshing != nil`，解锁后等 `<-ch`、`<-ctx.Done()` 或 `<-c.root.Done()`，被唤醒后 `continue` 回到循环顶部重新检查 `old != c.token`。若上一次登录失败且调用方 `ctx` 没取消，设 1s 冷却窗口（`retryAt`）并复用 `lastAuthErr`。
- **`request()`**（[client/client.go:272-326](../../client/client.go#L272-L326)）：
  - `req.GetBody = nil`，禁止标准库暗中重发 POST 请求体。
  - `path == "batches"` 时从 `ctx` 取出 `*admission`（若有），调 `ticket.trace(req)` 加上 `X-QV-Pipeline: 1` 和 `Got1xxResponse` 钩子。
  - 非 200 响应：JSON 体上限 64 KiB（`decode`，[client/client.go:187-195](../../client/client.go#L187-L195)），校验 `Code`、`ID` 非空且 `ID == X-Request-ID`。只有 `p.Outcome == "rejected" && r.StatusCode >= 400 && (ticket == nil || !ticket.seen.Load())` 才原样返回 `*Error`；其余 `batches` 错误一律用 `fmt.Errorf("%w: %w", ErrUnknown, e)` 包裹。
- **`Write()` / `writeBatch()`**（[client/client.go:329-351](../../client/client.go#L329-L351)）：`wire.Encode` 编成 QVB1 发 `POST /api/v2/batches`（`application/vnd.qv.batch`），校验 `Written == n`、`Outcome == "durable"`、`request_id == X-Request-ID`。
- **`Scan()`**（[client/client.go:355-409](../../client/client.go#L355-L409)）：
  - 发 JSON 到 `POST /api/v2/scan`（`start`/`end` 转十进制字符串），校验响应 `Content-Type == wire.Media`。
  - 循环读 12 字节小端帧头 `[n: uint32][offset: uint64]`：校验 `n <= 1 MiB` 且 `offset == total`；`n == 0` 必须是流尾（再读 1 字节必须返回 `io.EOF`）。
  - 解码后逐点校验 `row.Tag == tag`、`row.Time > last`（严格递增）、`start <= row.Time < end`。**只有最终返回 `nil` 才代表结果完整**，前面回调全成功也不算。

**读这里最容易问号脸的代码**：
1. **为什么 `Scan` 的回调里绝不能直接保存 `rows` 切片？** 看 [client/client.go:367-395](../../client/client.go#L367-L395)：`buf` 和 `rows` 都在循环外声明，每帧通过 `v.DecodeInto(rows)` 复用底层数组。下一帧到来时上帧数据会被覆盖，想跨帧留存必须自己拷贝。
2. **为什么已经收到 `102 Processing` 后，哪怕服务端再回 `4xx` 且写着 `outcome=rejected`，客户端也要当成 `ErrUnknown`？** 看 [client/client.go:315](../../client/client.go#L315) 的 `!ticket.seen.Load()`：`102` 已经说明请求进了引擎流水线，客户端不能再盲信拒绝标记去自动重放。

---

### 2. [client/query.go](../../client/query.go)（317 行）

谁调它：业务代码查区间、聚合、窗口、SQL 或最新值。所有接口底层都走 `c.post`，自动享有密码模式 `401` 单次续登。

| 方法 | 接口与协议 | 请求/响应上限 | 关键校验与返回特点 |
| --- | --- | --- | --- |
| `Query`（[query.go:39-48](../../client/query.go#L39-L48)） | `POST query` JSON | 请求 `64 KiB` / 响应 `8 MiB` | `start >= 0 && end > start`，`end` 开区间；返回 `Page` |
| `SQL`（[query.go:51-57](../../client/query.go#L51-L57)） | `POST sql` JSON | 请求 `64 KiB` / 响应 `8 MiB` | 只读 `SELECT`；支持 `params` 和 `Paging` |
| `Latest`（[query.go:105-144](../../client/query.go#L105-L144)） | `POST latest` `QVL1` 二进制 | `1..256` tag / 响应 `MaxLatestBytes`（1,056,800 B） | 保留请求顺序和重复 tag；值经 `json.Marshal` 转 `json.RawMessage` |
| `LatestValues`（[query.go:158-192](../../client/query.go#L158-L192)） | `POST latest` `QVL1` 二进制 | 同上 | 跳过 JSON 转换，直接返回 `Time int64` / `Bits uint64` / `Text string`，无损保留 `NaN`/`Inf`/`-0` |
| `Range`（[query.go:204-247](../../client/query.go#L204-L247)） | `POST query` `QWQ1`/`QWR1` 二进制 | `limit` `1..16384` / 响应 `4 MiB` | 一次查多条 tag；未知 tag 的 `Found == false` |
| `Windows`（[query.go:273-317](../../client/query.go#L273-L317)） | `POST query` `QWQ1`/`QWR1` 二进制 | 同上，且 `every > 0` | 返回 `WindowPoint`，注意其 `Kind` 是聚合结果类型（如 `count` 恒为 `"int"`，未必等于表类型） |

**读这里最容易问号脸的代码**：
1. **`Latest` 和 `LatestValues` 协议完全一样，为啥拆两个函数？** 看 [client/query.go:128-136](../../client/query.go#L128-L136) vs [client/query.go:183-185](../../client/query.go#L183-L185)：`Latest` 把二进制值重新 `json.Marshal` 了一遍给需要 JSON 视图的调用方；`LatestValues` 直接透出 `Bits`，高频调用少一次编码分配。
2. **`Range` / `Windows` 入口没查 `len(tags) == 0`**：靠下层 `wire.EncodeQuery` 拦截并统一返回 `ErrInvalid`。另外 `Latest` 没像 `LatestValues` 那样显式写 `if len(body) > wire.MaxLatestBytes`，而是交给 `wire.ReadLatest` 处理（`LimitReader` 多读 1 字节）。

---

### 3. [client/writer.go](../../client/writer.go)（270 行）

谁调它：业务代码通过 `c.NewWriter(table, opt)` 创建，调 `Append` / `Confirmed` / `Flush` / `Close`。内部把请求丢进 `w.jobs`，再敲 `w.lane.notifyTransport()`。

关键字段表（`Writer`，[client/writer.go:35-52](../../client/writer.go#L35-L52)）：

| 字段 | 存什么 | 谁修改 | 哪把锁/所有权 |
| --- | --- | --- | --- |
| `slots` | `chan struct{}`（容量 **4**），限制单个来源未提交进 `lane` 的 job 数 | `enqueue` 塞，`pumpJobs`/`failWriter` 取 | channel 并发安全 |
| `jobs` / `jhead` | 按接收顺序排列的 `job` 队列（带队首游标，避免每次 shift） | `enqueue`、`popJob`、`pushFrontJob`、`failWriter` | `qmu` |
| `closed` / `err` | 是否已提交 `stop`、`Writer` 的终态错误 | `enqueue`、`failWriter` | `qmu`（`err` 随 `close(w.done)` 发布） |
| `done` | 结束通知 channel（只关一次） | `failWriter` | `doneClosed`（lane 单 goroutine） |
| `inflightRows` | 已拷进 `stageRows` + 在途未确认的点数（上限 `4 * max(1, BatchRows)`） | `pumpJobs`、`advanceWriter`、`failWriter` | lane 单 goroutine |
| `confirmed` | 连续已持久化前缀点数（`atomic.Uint64`） | `advanceWriter` | 原子读/写 |
| `segs` | 该 `Writer` 在各物理 `laneBatch` 里分到的段、屏障或停止标记 | `flushStage`、`pumpJobs`、`advanceWriter`、`failWriter` | lane 单 goroutine |

核心函数拆解：

- **`NewWriter(t, o)`**（[client/writer.go:65-86](../../client/writer.go#L65-L86)）：`BatchRows` 默认 `wire.MaxRows`（4096），`FlushInterval` 默认 `10ms`。拿到或启动该表的 `tableLane`，调用 `l.addWriter(w)` 注册进去。
- **`Append(ctx, rows)`**（[client/writer.go:169-184](../../client/writer.go#L169-L184)）：校验 `1..4096` 行、每行 `wire.ValidRow`，并按 `len(p.Tag) + len(p.Text) + 22` 估算字节数不超过 `wire.MaxBytes`（1 MiB）。
- **`enqueue(ctx, j)`**（[client/writer.go:99-167](../../client/writer.go#L99-L167)）：
  - 先抢 `w.slots`（最多 4 个），抢不到就阻塞在 `ctx.Done()` 或 `w.done` 上，形成每来源背压。
  - 拷贝进 `borrowRows(len(j.rows))` 借出的池化切片：清空 `p.Kind`（表类型在物理批头里），`p.Text` 用 `strings.Clone` 深拷贝；`p.Tag` 做批内驻留——超过 16 行建临时 `map[string]string` 去重，不超过 16 行则仅和上一行 `rows[i-1].Tag` 比较复用。这样 `Append` 返回后调用方就能安全改写原切片。
  - 拷贝完再查一次 `ctx.Err()`，取消了就立刻 `returnRows` 归还切片；通过 `defer` 归还 `slot`。
  - 持 `w.qmu` 检查 `closed`/`err`，如果是 `j.stop` 就把 `w.closed = true`，入队后把 `release` 置 `false`（槽位转交给 `lane` 释放），唤醒 `lane`。
- **`Confirmed()`**（[client/writer.go:187](../../client/writer.go#L187)）：`w.confirmed.Load()`。推进规则在 `lane.go:advanceWriter` 里：只要前面有一段还在 `stQueued`/`stUnwritten` 就停下；遇到 `stFailed`/`stUnknown` 就直接调 `failWriter` 关闭 `w.done`，绝不越过缺口把后面的成功段加进 `Confirmed`。
- **`Flush(ctx)`**（[client/writer.go:189-208](../../client/writer.go#L189-L208)）：往 `jobs` 里塞一个带 `bar` channel 的空 job，等 `<-b` / `<-ctx.Done()` / `<-w.done`。注意在 `<-w.done` 分支里多做了一次非阻塞 `select { case <-b: return nil }`——防止 `bar` 刚在 `Close` 结束前一瞬间被关掉时误报失败。
- **`Close(ctx)`**（[client/writer.go:213-228](../../client/writer.go#L213-L228)）：塞入 `job{stop: true}`。如果返回 `ErrClosed`（比如上次 `Close` 超时重试，或已有并发 `Close`），依然继续等 `<-w.done` 并返回 `w.closeResult()`；超时后可用新 `ctx` 再调一次。
- **行切片池 `rowPools`**（[client/writer.go:238-270](../../client/writer.go#L238-L270)）：4 档 `sync.Pool`（容量 `64` / `512` / `2048` / `4096`）。池里存的是 `*[]Point` 指针而不是 `[]Point`，避免 `Put` 时对切片头做接口装箱分配；`returnRows` 先 `clear(*holder)` 抹掉字符串指针再归还，防止钉住已消费的 string 内存。

**读这里最容易问号脸的代码**：
1. **`slots` 是 4，为什么 `lane.go` 里还有个 `inflightRows >= 4*BatchRows`？** 两个挡板管不同位置：`w.slots`（4 个 job）限制还没被 `lane` 取走的 `Append`/`Flush`/`Close` 排队量；`w.inflightRows`（[client/lane.go:813](../../client/lane.go#L813)）限制已经被 `lane` 吸走但还没确认落盘的总点数，防止小批并发写入把内存撑爆。
2. **`Close` 报错不是 `ErrClosed` 时，为什么还要再 `select` 一次 `w.done`？** 看 [client/writer.go:214-220](../../client/writer.go#L214-L220)：可能刚好在 `enqueue` 抢锁前 `Writer` 就已经自然排空结束（`w.done` 已关闭），直接返回 `w.closeResult()` 能把真实的 `w.err`（或 `nil`）交代清楚。

---

### 4. [client/stream.go](../../client/stream.go)（649 行）

谁调它：`tableLane` 通过 `c.peekStream()`、`c.getStream()`、`st.submitAttempt(pb, attID)` 调用；`Client.Close()` 调 `c.stream.shutdown(nil)`。

关键结构体（`writeStream`，[client/stream.go:128-147](../../client/stream.go#L128-L147)）：

| 字段 | 存什么 | 谁修改 | 哪把锁保护 |
| --- | --- | --- | --- |
| `token` / `reqID` | 建流时的 token 和服务端返回的 `X-Request-ID` | `openStream` | 只读 |
| `closed` | 流是否已进入关闭流程 | `shutdown` | `mu` |
| `seq` / `acks` | `sendLoop` 分配的最高序号 / 对端累计确认序号 | `sendLoop` / `recvLoop` | `mu` |
| `infl` | `map[uint64]*inflightBatch`，记录已分配序号但未结清的尝试 | `sendLoop` / `recvLoop` / `shutdown` | `mu` |
| `sendCh` | 容量 64 的待写通道（`submitAttempt` 投递，`sendLoop` / `shutdown` 消费） | 多 goroutine | channel |
| `idleStop` / `lastUsed` | 空闲关流标记与最近使用时间戳（纳秒） | `closeIfIdle` / `touch` | 原子变量 |

核心函数拆解：

- **`getStream()` & `openStream()`**（[client/stream.go:172-319](../../client/stream.go#L172-L319)）：
  - `c.streamOpenMu` 保证同一时刻只有一个 goroutine 在建流。
  - `openStream` 用 `io.Pipe()` 作为请求体、`req.ContentLength = -1`、`Content-Type: application/vnd.qv.stream` 发 `POST /api/v2/stream`（走没有全局超时的 `c.streamHTTP`），等响应头最多 **8s**。
  - 遇到 `401` 且密码模式：严格校验 JSON 体（`UNAUTHORIZED` + `rejected` + `request_id` 匹配）后，用 10s 超时调 `c.refresh`，成功后递归重开流。
  - 若最终状态码是 `404` / `405` / `415` / `426`，或者 `200` 但 `Content-Type` 不对（[client/stream.go:306](../../client/stream.go#L306)），返回 `unsupported = true`，把 `c.streamOff` 永久置 `true`（本 `Client` 以后全部走 `POST /api/v2/batches`）。
  - 其他建流失败返回 `nil, false`，把 `c.streamRetryAt` 设为 `now + 1s`。
  - 成功且 `X-Request-ID` 非空后，拉起 `sendLoop()` 和 `recvLoop(resp)`，并调用 `armStreamIdleTimer()`。
- **空闲 30s 关流**（[client/stream.go:213-230](../../client/stream.go#L213-L230)、[client/stream.go:612-630](../../client/stream.go#L612-L630)）：默认 `streamIdleAfter = 30s`。定时器触发时调 `closeIfIdle(wait - min(wait/10, 2s))`（即 30s 时按 28s 判空闲）。只有 `!closed && len(infl) == 0 && len(sendCh) == 0` 且空闲够久才置 `idleStop = true` 并关闭 `s.pw`（不强杀，让服务端优雅收尾）；否则重新挂定时器。
- **`submitAttempt(pb, attID)`**（[client/stream.go:339-355](../../client/stream.go#L339-L355)）：在 `s.mu` 下检查 `!s.closed && !s.idleStop.Load()`，先 `pb.sendRefs.Add(1)`，非阻塞往 `s.sendCh` 塞入新 `inflightBatch`；队列满（64）则减回 `sendRefs` 并返回 `false`。
- **`sendLoop()`**（[client/stream.go:363-443](../../client/stream.go#L363-L443)）：
  - `12s` 定时器发 `StreamPing`（`seq=0`，空体）保活；写失败直接 `shutdown(nil)`。
  - 从 `sendCh` 取出 `ib` 后：加 `s.mu` 检查 `s.closed`，若已关则说明一字节都没进管道，直接标 `stUnwritten`（`err=nil`）并释放 `sendRef`。
  - 否则分配 `s.seq++`、挂入 `s.infl[ib.seq]`、解锁后分两次 `s.pw.Write`：先写 16 字节帧头，再直接写 `pb.buf`（零拷贝拼接）。
  - 写成功：加 `s.mu` 置 `ib.sendDone = true`，**只检查自己这一条** `if ib.acked && s.acks >= ib.seq`（省掉遍历 `infl` map），符合则置 `stDurable` 并删出 `s.infl`；解锁后再调 `releaseSendRef(pb)` 并唤醒 `pb.lane`。
  - 写失败：释放 `sendRef` 后启动 **200ms** 定时器等待 `<-s.done`，让 `recvLoop` 的 `shutdown(f)` 有机会先赢 `closeOnce`，超时才调 `shutdown(nil)`。
- **`recvLoop(resp)`**（[client/stream.go:445-489](../../client/stream.go#L445-L489)）：`defer resp.Body.Close(); defer s.shutdown(nil)`。
  - `StreamAck`：若 `seq < s.acks || seq > s.seq` 视为协议矛盾，直接 return 触发 `shutdown(nil)`（标 `ErrUnknown`）。否则推进 `s.acks = seq`，给所有 `k <= s.acks` 的 `ib` 标 `acked = true`，再把同时满足 `acked && sendDone` 的条目置 `stDurable`、删出 `s.infl` 并唤醒对应 lane。
  - `StreamPing`：要求 `n == 0`。
  - `StreamError`：读出 `n` 字节 JSON（帧头解析已限制 `n <= 1 MiB`），交 `parseStreamError` 后调 `shutdown(f)` 并退出。
- **`shutdown(f)`**（[client/stream.go:536-610](../../client/stream.go#L536-L610)）：`closeOnce` 保护。先锁 `s.mu` 置 `closed = true`、关 `s.done`、调 `s.cancel()`。再排空 `sendCh`（全都未写进管道 → `stUnwritten`, `err=nil`，同时释放 `sendRef`）。接着按雷区 4 的 4 层校验算 `validBoundary`，处理 `s.infl`（注意：**这里不减 `s.infl` 项的 `sendRef`**，因为 `sendLoop` 自己会减）。解锁后关 `pw`/`pr` 解除阻塞，最后去重唤醒涉及的所有 `tableLane`。

**读这里最容易问号脸的代码**：
1. **`openStream` 的 `401` 重试是无上限递归吗？** 看 [client/stream.go:295-300](../../client/stream.go#L295-L300)：`return c.openStream()` 没带递归计数。只要服务端持续返回可信 `401 UNAUTHORIZED` 且每次 `refresh` 都成功（例如权限被撤但登录本身成功），它就会反复登录建流，这是源码里真实存在的边界隐患。
2. **`getStream` 里 `time.Since(c.streamRetryAt) >= time.Second-50*time.Millisecond` 怎么理解？** 看 [client/stream.go:199-201](../../client/stream.go#L199-L201)：因为前面只拦 `time.Now().Before(c.streamRetryAt)`，如果冷却刚过 10ms 就又建流失败，`streamRetryAt` 不会立刻再推后 1s，而是在接下来 ~940ms 内允许继续尝试，直到距离上次截止时间超过 950ms 才重新推后 1s。
3. **为什么 `stDurable` 要等 `ib.acked && ib.sendDone` 两个标志都为真？** 防止 `sendLoop` 还没完全退出 `s.pw.Write(pb.buf)` 时，lane 就看到 `stDurable` 误以为可以提前结清（虽然 `sendRefs` 还兜住了内存回收，但业务语义要求完整发送且匹配同一 `attemptID` 才确认）。

---

### 5. [client/lane.go](../../client/lane.go)（1047 行）

谁调它：`NewWriter` 通过 `c.tableLane(t)` 拉起每表唯一的 `go l.run()`；`Writer.enqueue`、`writeStream`、`admission`、POST goroutine 只通过 `l.wake` 唤醒它。除 `mu`/`dead`/`joinCh`/`wake`/`retryGen` 外，**所有字段都只归 `l.run()` 单 goroutine 读写**。

核心常量（[client/lane.go:16-22](../../client/lane.go#L16-L22)）：
- `laneStreamWindow = 64`（流模式在途批上限）
- `laneHTTPWindow = 4`（POST 管线并发上限）
- `laneByteBudget = wire.MaxBytes - 16384`（1,032,192 B，留 16 KiB 给 QVB1 头部与 tag 字典）
- `retryBudgetWindow = 30 * time.Second`（429 与未发出批次的总重试预算）
- `streamIdleAfter = 30 * time.Second`

关键字段表（`tableLane`，[client/lane.go:72-97](../../client/lane.go#L72-L97)）：

| 字段 | 存什么 | 说明 |
| --- | --- | --- |
| `active` | 未结束的 `*Writer` 列表 | `step()` 开头从 `joinCh`（cap 64）收编 |
| `stageRows` / `stageSegs` / `stageBytes` / `stageOldest` | 尚未编码成 QVB1 的合并暂存区 | 来自同一表多个 `Writer`，记录每段属于谁和行数 |
| `targetRows` / `flushInterval` | 当前活跃 `Writer` 里的最小 `BatchRows` 与最小非零 `FlushInterval` | `recomputeLimits()` 每轮重算 |
| `pending` | 唯一有序物理批列表（在途 + 待重试 + 未回收） | 绝不重排，只有 `reapPending()` 剔除已终态且无引用的批 |
| `postIn` | 当前在途的 `*postSlot`（POST/102 管线） | `len(postIn) < 4` 且前面全部 `accepted` 才许再发 |
| `usePOST` / `lastStream` | 当前传输 epoch 标记 | 只在安全边界切换 |
| `retryGen` / `seenRetryGen` | 每次进 `stUnwritten` 递增 / `dispatchPending` 完整走完后的快照 | O(1) 判定是否允许发新批或屏障 |

核心执行流程——`step()` 的 10 步顺序（[client/lane.go:300-317](../../client/lane.go#L300-L317)）：

1. 非阻塞排空 `joinCh` 加入 `l.active`。
2. `recomputeLimits()` 重算本表最小批大小和攒批间隔。
3. `collectHTTP()`（[client/lane.go:658-693](../../client/lane.go#L658-L693)）：非阻塞检查 `ps.a.ready` / `ps.done` 更新 `ps.accepted`；对已完成的 `ps`，按 `ps.err == nil → stDurable`、`isRejectedError → stUnwritten`、其余 `→ stUnknown(ErrUnknown)` 调用 `setResultForAttempt`，**之后**才 `ps.pb.sendRefs.Add(-1)`（保证 `pb.buf` 在写回结果前绝不被回收）。
4. `advanceWriters()`：按顺序推进每个 `Writer` 的 `w.segs`。
5. `reapPending()`：单次快照判定，剔除既非 `stQueued`/`stUnwritten` 又满足 `pendingSegs == 0 && sendRefs == 0` 的批次，回收 `pb.holder`（容量 `<= 2 MiB` 才放回 `bytePool`）。`pending` 清空时把 `l.lastStream` 置 `nil`；`cap > 128` 直接释放底层数组。
6. `updateTransportEpoch()`（[client/lane.go:324-345](../../client/lane.go#L324-L345)）：算出 `clean := l.countActiveBatches() == 0 && len(l.postIn) == 0`。POST 模式下若 `!off && clean && time.Now().After(retryAt)`，切回流模式探测；流模式下若 `off && clean`（或 `peekStream() == nil && now < retryAt && clean`），切到 POST 模式。
7. `dispatchPending()`（[client/lane.go:490-532](../../client/lane.go#L490-L532)）：顺序扫 `l.pending`，碰到 `stQueued` 计数跳过；碰到 `stUnwritten`：
   - 先查是否因为 `trySend` 反复失败导致总时长超过 `30s`，超了直接 `markUnknown(pb, ErrUnknown)` 并 `continue`。
   - 若 `nextAt` 在未来，**立刻 `return`**（阻挡后面所有批）。
   - 若 `nextAt.IsZero()`，调 `scheduleUnwritten(pb, now)`（[client/lane.go:395-456](../../client/lane.go#L395-L456)）：
     - `401`：密码模式且 `authRetries < 3` → 15s 超时调 `l.c.refresh(ctx, pb.token)`，成功则立刻重试，失败则 `markFailed`；token 模式若外部已调 `SetToken` 换了新 token 且 `authRetries < 3`，也立刻重试。
     - `err == nil` 或 `429`：在 `30s` 预算内，`err == nil` 立刻重试（`nextAt = now`），`429` 走 `2ms → 4ms → 8ms → ... → 100ms` 指数退避；超 30s 则 `markUnknown(pb, ErrUnknown)`。
     - 其他拒绝（`403`/`422`/`507` 等）：`markFailed(pb, err)`。
     - 若 `scheduleUnwritten` 返回 `false`（该批已变终态），`continue` 让后面的健康批次继续跑。
   - 若 `inFlightQueued >= 64` 或 `!canTransportNow()`，立刻 `return`。
   - 调 `trySend(pb)`（[client/lane.go:576-624](../../client/lane.go#L576-L624)）：失败则设 `pb.nextAt = now + 5ms` 并立刻 `return`。
   - 全部走完才更新 `l.seenRetryGen = seenGen`。
8. `pumpJobs()`（[client/lane.go:806-895](../../client/lane.go#L806-L895)）：最多跑 64 轮遍历 `l.active`。遇到 `bar`/`stop` 控制 job，必须等 `canSendNewPastRetries()` 为真且把当前 `stageRows` 刷出去，否则 `pushFrontJob` 塞回队头直接 `return`；数据 job 攒满 `targetRows` 或 `laneByteBudget` 就 `flushStage()`，拷贝进 `stageRows` 后立刻 `returnRows(j.holder)` 并释放 `<-w.slots`。循环尾若 `time.Since(l.stageOldest) >= l.flushInterval` 也刷一次。
9. 再跑一次 `advanceWriters()`。
10. 再跑一次 `reapPending()`。

`run()` 退出与唤醒（[client/lane.go:165-248](../../client/lane.go#L165-L248)）：当 `active`、`stageRows`、`pending`、`postIn`、`joinCh` 全空时置 `l.dead = true` 自动退出，下次来新 `Writer` 再按需重拉。定时器会取以下最短截止时间：`stageOldest + flushInterval`、第一个 `stUnwritten` 的 `nextAt`、POST→流探测间隔（25ms 或 `retryAt + 5ms`）、以及兜底心跳（有活批 50ms，空转 5s）。

**读这里最容易问号脸的代码**：
1. **`401` 刷新时，`scheduleUnwritten` 直接在 `lane` goroutine 里同步调 `l.c.refresh(ctx, pb.token)`（最长 15s）**：期间这张表的所有 `Writer` 的 `pumpJobs`、`collectHTTP`、`advanceWriters` 都会暂停在 `step()` 里，直到登录返回或超时。读性能剖析时别以为是死锁。
2. **为什么 `scheduleUnwritten` 在 429 超 30s 后标的是 `ErrUnknown` 而不是 `429`？** 看 [client/lane.go:447-450](../../client/lane.go#L447-L450)：它调的是 `l.markUnknown(pb, ErrUnknown)`。因为同一张表的物理批超时后，代码统一走“无法继续保证业务序列结果、宁可停写也不悄悄跳过覆盖”的 `ErrUnknown` 路径。
3. **`canTransportNow()` 里写了 `_ = retryAt`**：看 [client/lane.go:546-550](../../client/lane.go#L546-L550)。流挂掉后的 1s 冷却期内，如果 `clean == false`，它仍返回 `true`，随后 `trySend` 里 `getStream()` 返回 `nil`，再用 `canStartEpoch` 检查能不能安全切去 POST。另外 `flushStage()` 的 [client/lane.go:733](../../client/lane.go#L733) 在 `trySend` 失败后又做了一次 `l.retryGen.Add(1)`，其实 `trySend` 回退时已经加过一次了——多加一次不影响 `seenRetryGen != retryGen` 判断。
4. **`postIn` 的 `keep := l.postIn[:0]` 没清尾指针**：[client/lane.go:670-692](../../client/lane.go#L670-L692) 只有 `len(keep) == 0` 才置 `nil`；不过 `postIn` 最多只有 4 个元素，影响极小。
5. **`dispatchPending` 里如果 `B1` 失败（`stFailed`/`stUnknown`），`continue` 会放行后面的 `B2`**：看 [client/lane.go:512-515](../../client/lane.go#L512-L515)。这对**其他** `Writer` 是好事（不被拖死）；对牵涉进 `B1` 的那个 `Writer`，下一轮 `advanceWriter` 扫到 `B1` 时会直接 `failWriter` 停掉自己，不会漏过 `B1` 去确认 `B2`。

---

### 6. [cmd/qvctl/main.go](../../cmd/qvctl/main.go)（151 行）

命令行入口与一次性 HTTPS 交换层。`main()` 调 `execute()`（定义在 `control.go`），出错打 stderr 并 `os.Exit(1)`。

- **`call(addr, p, args, in, out)`**（[cmd/qvctl/main.go:31-104](../../cmd/qvctl/main.go#L31-L104)）：只处理 `write` / `batch` / `latest` 三个数据操作：
  - `latest`：`1..256` 个 tag（`localapi.MaxTags`）。
  - `write`：3 个参数 `tag time value`。**容易看懵的点**：只有 `p.Kind == "float" || p.Kind == "bool"` 才把 `value` 包成 `json.RawMessage(args[3])`（当 JSON 数字或布尔传）；`int` 和 `string` 都按 JSON 字符串发，避免 64 位整数经 JSON 解析丢精度。
  - `batch`：从 `stdin` 读最多 `1 MiB`（`localapi.MaxBody`）的 JSON 数组（`1..4096` 点），然后把 `action` 改写成 `"write"` 复用 `/api/v2/write`。
  - **不确定结果保护**（`uncertain`，[cmd/qvctl/main.go:106-111](../../cmd/qvctl/main.go#L106-L111)）：只要 `count > 0`（写操作），以下任一情况都报 `"write outcome unknown, do not retry blindly: ..."`：网络/TLS 错误、响应 JSON 无效或无 `request_id`、非 200 且不是 `outcome == "rejected" && status >= 400`、200 但 `outcome != "durable"` 或 `written != count`。
- **`exchange(addr, p, method, path, body)`**（[cmd/qvctl/main.go:113-151](../../cmd/qvctl/main.go#L113-L151)）：
  - 每次新建 `http.Transport`（`defer CloseIdleConnections()`），TLS 1.3 校验证书，超时 **30s**，禁用重定向。注意它**没有**设 `ForceAttemptHTTP2: true`，一次性命令走 HTTP/1.1 + TLS 1.3。
  - 响应体上限 `8 MiB`。非 `204` 响应必须带合法 JSON `request_id`，且严格等于响应头 `X-Request-ID`。

---

### 7. [cmd/qvctl/control.go](../../cmd/qvctl/control.go)（570 行）

全部 CLI 参数解析、凭据文件管理与子命令路由。

#### 凭据与实例绑定机制
- `binding = fmt.Sprintf("qv1:%x:", sha256(p.Certificate + addr)[:12])`（[cmd/qvctl/control.go:114-115](../../cmd/qvctl/control.go#L114-L115)）。注意 `addr` 包含端口，所以**同一台机器的数据口和管理口默认用不同的 `.session` 文件**（`<UserConfigDir>/qvctl/<sum[:12]>.session`）。
- `-key` 传入服务密钥文件时，禁止用于 `-admin`、`bootstrap`/`activate`/`login`、`logout`、`password`，且跳过 `binding` 前缀检查。
- 三个文件辅助函数（[cmd/qvctl/control.go:494-532](../../cmd/qvctl/control.go#L494-L532)）：
  - `readSecret`：去首尾空白，校验长度 `16..128` 且不含 `\r`/`\n`。
  - `createSecret`（用于 `-out` 写激活码/密钥）：`O_WRONLY|O_CREATE|O_EXCL`、`0600`，`Sync()` 后关闭，拒绝覆盖已有文件。
  - `saveSession`：若目标文件已存在，必须能通过 `readSecret` 且匹配同一个 `binding` 才准替换；写同目录临时文件 `.session-*` 再原子 `os.Rename`。
- 拿到 `access_token`（`login`）或 `activation_code`/密钥（`user-add` 非 `service`、`reset`、`key-add`）后，写完文件会先 `delete(res, field)` 再把其余 JSON 打到 stdout，不让明文凭据漏进屏幕或日志。若服务端已提交但本地落盘失败，明确报 `"server committed but credential was not saved"`。
- `password` / `logout` 成功后删 `.session` 前，会再读一次核对内容仍等于 `binding + p.token`，防止并发登录切走了会话。

#### 子命令路由速查表

| 子命令 | 监听口 | HTTP 方法与路径 | 关键行为 |
| --- | --- | --- | --- |
| `health` / `ready` / `cert-info` | 管理口 / 本地 | `GET /livez` / `GET /readyz` / 无网络 | 免凭据；`cert-info` 本地解析证书指纹与有效期 |
| `bootstrap` / `activate` / `login` | 管理口（bootstrap 强制）/ 当前口 | `POST bootstrap` / `activate` / `login` | 免会话；终端走 `term.ReadPassword`，非终端按行读 stdin |
| `logout` / `password` / `me` | 当前口 | `POST logout` / `POST password` / `GET me` | 前两者成功后删会话文件 |
| `write` / `batch` / `latest` | 数据口 | `POST /api/v2/write` / `latest` | 转交 `main.go:call()`；禁止 `-admin` |
| `range` / `aggregate` / `window` | 数据口 | `POST query` | 带 `db`/`table`/`op`/`tag`/`start`/`end`（可选 `fn`/`every`） |
| `sql` / `insert` | 当前口（`insert` 仅数据口） | `POST sql` | 无参数时读 stdin（上限 `32768` B）；`insert` 带 `mode:"write"` 并校验回执 |
| `databases` / `tables` / `describe` | 当前口 | `GET databases` / `POST list-tables` / `POST describe` | 注意 `tables` 映射的是 `POST list-tables` |
| `metrics` / `disk` / `status` / `audit` / `users` / `keys` | 管理口 | `GET <cmd>` | `metrics`/`disk` 显式校验 `-admin` |
| `watch` | 管理口 | 周期 `GET metrics` | 转交 `watch.go:watch()`，每轮重读 session |
| `stats` / `cancel` / `permissions` | 管理口 | `POST stats` / `POST cancel` / `POST permissions` | 查表统计、取消请求、查用户权限 |
| `db-create` / `table-create` / `fields-add` | 管理口 | `POST databases` / `POST tables` / `POST fields` | `table-create` 第 4 参数在 `float` 表是精度整数，否则是 fields JSON 文件 |
| `user-add` / `enable` / `disable` / `reset` / `user-delete` | 管理口 | `POST`/`PATCH`/`DELETE users` 或 `POST reset` | 后四项触发 `needRevision`；`user-add`(非 service) 与 `reset` 需 `-out` |
| `grant` / `revoke` / `grant-db` / `revoke-db` | 管理口 | `POST`/`DELETE grants` | 均触发 `needRevision`；`-db` 带 `scope:"database"` |
| `key-add` / `key-delete` | 管理口 | `POST`/`DELETE keys` | 均触发 `needRevision`；`key-add` 需 `-out` |

**读这里最容易问号脸的代码**：
1. **`needRevision` 自动乐观锁**（[cmd/qvctl/control.go:414-428](../../cmd/qvctl/control.go#L414-L428)）：凡是改权限/用户/密钥的命令，没传 `-revision` 时会先发一次 `GET status` 拿当前 `Revision` 再提交，省得人工查版本号。
2. **`insertRows(sql)` 怎么数行数？**（[cmd/qvctl/control.go:536-570](../../cmd/qvctl/control.go#L536-L570)）：它假设 `INSERT` 语句的结构是“1 个列名括号组 + N 个行元组括号组”，所以计数器 `n` 从 **`-1`** 开始起步，跳过单/双引号字符串及双写转义（`''`/`""`），每次顶层 `(` 让 `n++`。回执校验失败时（[cmd/qvctl/control.go:448-450](../../cmd/qvctl/control.go#L448-L450)）传的是 `uncertain(1, ...)` 而不是 `expected`，效果一样都是报“write outcome unknown”。

---

### 8. [cmd/qvctl/watch.go](../../cmd/qvctl/watch.go)（96 行）

负责 `-admin watch [seconds 1..3600] [positive count]` 的实时差分打印，默认 `period = 2` 秒、`count = 0`（无限循环）。

- 每次轮询都调用 `control.go:283-290` 传进来的闭包，**重新读取 session 文件并校验 `binding` 前缀**——中途 `logout` 或切换账号会立刻停表报错。
- 第 0 次采样只存进 `last` 不打印；从 `i >= 1` 开始，每轮输出一行 JSON（`interval(last, cur)`），当 `count == i` 时返回 `nil`。
- **重启/回退检测**（[cmd/qvctl/watch.go:31-33](../../cmd/qvctl/watch.go#L31-L33)）：`b.Started != a.Started || b.Uptime <= a.Uptime || b.Points < a.Points` 时直接吐 `{"reset": true}`，避免算出负数或天文数字吞吐。
- **P99 估算**（[cmd/qvctl/watch.go:38-50](../../cmd/qvctl/watch.go#L38-L50)）：每类请求有 `Buckets [32]uint64`（单位微秒、2 的幂分桶）。对两轮差值求和 `n`，从桶 0 累加 `seen`，第一个满足 `seen * 100 >= 99 * n` 的下标 `i` 输出 `p99_us = 1 << i`（取桶边界估算值，不是精确值）。注意这里只检查了全局 `b.Points < a.Points`，没有逐路由检查 `current.Completed < prev.Completed`。

---

## 四、合上代码自测

1. **QVS1 写入时，`sendLoop` 刚调 `s.pw.Write(pb.buf)` 就报错了。为什么它不能立刻调 `s.shutdown(nil)`？宽限多久？超时后会发生什么？**
   <details><summary>答案</summary>
   服务端拒绝第 `S` 帧时，通常会先发 `Ack(S-1)` 与 `Error(S)` 然后直接关请求体，导致客户端本地管道写先一步报错。如果 `sendLoop` 立刻调 `shutdown(nil)` 抢赢 `closeOnce`，就会把原本确定没执行的 `[S..s.seq]` 全误标成 `ErrUnknown`。所以它等 `timer := time.NewTimer(200 * time.Millisecond)`，让 `recvLoop` 读完 `StreamError` 先调用 `shutdown(f)`；超过 200ms 没等到，才调 `shutdown(nil)` 兜底标 `ErrUnknown`。（见 `client/stream.go:432-438`）
   </details>

2. **假设 `l.pending` 里按顺序有 `[B1, B2]`，`B1` 是刚创建的 `stUnwritten` 且收到 `429 BUSY` 进入 4ms 退避，此时业务方又调用了 `w.Flush(ctx)`。`Flush` 会越过 `B1` 先发出去吗？为什么？**
   <details><summary>答案</summary>
   不会。双保险拦着：① `dispatchPending()` 扫到 `B1` 的 `now.Before(pb.nextAt)` 直接 `return`，不会更新 `l.seenRetryGen`，所以 `canSendNewPastRetries()` 为 `false`；② `pumpJobs()` 处理 `bar`/`stop` 控制 job 时先检查 `!l.canSendNewPastRetries()`，为 `false` 就 `pushFrontJob(w, j)` 放回队头直接返回。（见 `client/lane.go:512-531`、`755-761`、`835-839`）
   </details>

3. **在 `stream.go` 里，收到 `StreamError(seq=S)` 且 JSON 里写了 `outcome="rejected"`、`code="BUSY"`、`status=429`，是否一定能安全重放 `S` 和 `S+1`？还差哪几条硬校验？**
   <details><summary>答案</summary>
   不一定。还要同时满足：① `expectedID` 非空且与 JSON `request_id` 一致（且若 `s.reqID` 非空则 `hdrReqID == s.reqID`）；② `f.seq > 0 && f.seq <= s.seq && f.seq == s.acks + 1`（紧跟已确认前缀）；③ 闭区间 `[f.seq, s.seq]` 里每个序号都存在于 `s.infl`，没有空洞。缺任何一条都会把剩余帧全标 `ErrUnknown`。（见 `client/stream.go:512-523`、`571-579`）
   </details>

4. **同一个 `Writer` 的 `segs` 里，`segs[0]` 属于物理批 `B1`（`stUnknown`），`segs[1]` 属于 `B2`（`stDurable`）。`advanceWriter` 会先把 `B2` 的点数加进 `Confirmed()` 再报错吗？如果 `B1` 是 `stQueued` 呢？**
   <details><summary>答案</summary>
   都不会。`advanceWriter` 严格只看 `w.segs[0]`：如果 `B1` 是 `stUnknown`（或 `stFailed`），立刻调 `failWriter(w, err)` 清空 `w.segs` 并关闭 `w.done`，`B2` 的点数绝不会计入 `Confirmed()`；如果 `B1` 是 `stQueued`（或 `stUnwritten`），直接 `return false` 原地等待。（见 `client/lane.go:946-989`）
   </details>

5. **通过 `qvctl -kind int write t1 100 9007199254740993` 和 `qvctl -kind float write t1 100 3.14` 写数据时，两者发出的 JSON `"value"` 字段类型有什么不同？为什么？**
   <details><summary>答案</summary>
   `int` 发的是 JSON 字符串 `"9007199254740993"`（保护 64 位整数不在 JSON float64 解析里丢精度），而 `float` 和 `bool` 会被包成 `json.RawMessage(args[3])`，原样作为 JSON 数字 `3.14` 或布尔值发送。（见 `cmd/qvctl/main.go:46-50`）
   </details>
