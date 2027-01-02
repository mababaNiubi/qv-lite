# 10 · 服务端外壳、安全认证、控制面与配额治理

[← 线协议与证书配置 internal/wire & localapi](09-wire-and-profile.md) · [返回总目录](README.md) · [服务端数据路径、QVS1 流与 SQL →](11-server-data-and-sql.md)

这 16 个文件共 **3,363 行**，组成了 `qv-server` 进程的整个“门厅与安检系统”：启动参数、双端口 TLS 监听、并发连接限流、离线备份恢复、HTTP 路由网关、账号密钥体系、`security.bin` 持久化、库表授权与两阶段 DDL 对账、配额与冷库回收、磁盘故障熔断、监控与告警。真正读写时序点的数据面（JSON/QVB1 写入、QVS1 流、查询与 SQL 执行）在下一篇展开。

## 文件清单

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [cmd/qv-server/main.go](../../cmd/qv-server/main.go) | 232 | 命令行模式分发、双监听启动顺序、信号捕获与优雅停服看门狗 | 必精读 |
| [cmd/qv-server/operations.go](../../cmd/qv-server/operations.go) | 235 | `server.json` 解析、实例初始化、原子换证、磁盘与资源定时巡检 | 必精读 |
| [cmd/qv-server/connections.go](../../cmd/qv-server/connections.go) | 55 | TLS 握手前的 TCP 连接数硬上限（管理端 16、数据端 128） | 顺带看 |
| [cmd/qv-server/backup.go](../../cmd/qv-server/backup.go) | 213 | 离线备份、SHA-256 清单校验、独立目录检查与恢复重置 | 顺带看 |
| [cmd/qv-server/space_unix.go](../../cmd/qv-server/space_unix.go) | 13 | Unix 平台通过 `Statfs` 查询可用字节数 | 查字典 |
| [cmd/qv-server/space_windows.go](../../cmd/qv-server/space_windows.go) | 13 | Windows 平台通过 `GetDiskFreeSpaceEx` 查询可用字节数 | 查字典 |
| [internal/server/http.go](../../internal/server/http.go) | 504 | 管理端/数据端双路由入口、准入排队、`strictJSON` 与统一响应 | 必精读 |
| [internal/server/security.go](../../internal/server/security.go) | 439 | `Server` 总结构、`security.bin` 持久化、会话/密钥/限流与离线恢复 | 必精读 |
| [internal/server/credentials.go](../../internal/server/credentials.go) | 148 | `bootstrap` / `activate` / `login` / `password` 与 Argon2id 并发保护 | 必精读 |
| [internal/server/admin.go](../../internal/server/admin.go) | 311 | 管理员控制面：用户、授权、机器密钥 CRUD 与乐观锁 `Revision` | 必精读 |
| [internal/server/access.go](../../internal/server/access.go) | 38 | 内存环形访问日志（512 条），与持久审计 `p.Audit` 分离 | 查字典 |
| [internal/server/catalog.go](../../internal/server/catalog.go) | 327 | 授权并集判定、`visible` 过滤、两阶段 `ddlIntent` 与重启对账 | 必精读 |
| [internal/server/governor.go](../../internal/server/governor.go) | 472 | 用户/库/表并发配额、`quotaTicket` 流式等待、`pin`/`unpin` 冷库回收 | 必精读 |
| [internal/server/storage.go](../../internal/server/storage.go) | 49 | 库级 I/O 写错熔断列表（`atomic.Pointer[[]string]`） | 顺带看 |
| [internal/server/monitor.go](../../internal/server/monitor.go) | 162 | `requestTrace`、2 幂次延迟直方图、任务取消表与 `/metrics` 快照 | 顺带看 |
| [internal/server/diagnostic.go](../../internal/server/diagnostic.go) | 152 | `Alerts` 告警聚合与管理端 `metrics`/`cancel`/`stats`/`disk` 诊断 | 顺带看 |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

如果把 `tsdb.Store` 当成一个只管往磁盘写数据的库房，`qv-server` 就是给它配的一栋“双门办公楼”。**一扇门开在 `127.0.0.1:8444`（管理端）**，只认管理员会话，管建库建表、管发账号密钥、看监控、救火；**另一扇门开在 `127.0.0.1:8443`（数据端）**，只认普通人员会话和机器密钥，干写入和查询。

为什么要把两扇门彻底拆成两个端口、两个 `net.Listener`、两个 `http.Handler`、两套连接槽位？假设某天数据写入端被 128 个慢连接打满，管理员依然能连上 `8444` 查 `/admin/v2/metrics`、取消慢查询、吊销惹祸的机器密钥。反过来，哪怕管理员账号泄露，拿它的 token 去打 `8443` 读写数据也会直接吃 401——身份和权限被硬切开了。

举一个具体请求走完的例子：设备端带着 `Bearer <machine-key>` 发 `POST https://127.0.0.1:8443/api/v2/batches`（QVB1 二进制写入）。它依次穿过：

1. `boundedListener`（占 1 个数据端 TCP 槽位，上限 128）；
2. `http.Server`（只允许 TLS 1.3，HTTP/2 单连接最多 32 并发流）；
3. `Server.Handler(false)`（检查证书未过期、未停服、无代理头、验 `machineKey`、扣用户写配额、占 `writeInFlight`、排队等 `dataSlots`、读完 <= 1 MiB 请求体）；
4. 交给下一篇的 `s.binaryWrite(...)` 写进 `tsdb.Database`；写完立刻 `permit.release()` 归还 `dataSlots`，等 group commit（`s.commits`）返回后再归还 `writeInFlight` 并用 `reply.durable(n)` 回包；
5. `defer trace.finish()` 归还用户/库/表配额和库 `pin`，顺便往延迟直方图记一笔。

```mermaid
flowchart LR
  subgraph Client["本机客户端 (127.0.0.1)"]
    AdminCLI["qvctl 管理命令"]
    DataSDK["SDK / 写入与查询"]
  end
  subgraph Cmd["cmd/qv-server"]
    AdminLn["boundedListener (16 slots, 8444)"]
    DataLn["boundedListener (128 slots, 8443)"]
    Mon["startMonitor / monitorResources (每 2s)"]
  end
  subgraph Srv["internal/server (核心与安全)"]
    AdminH["Handler(true) /admin/v2/*"]
    DataH["Handler(false) /api/v2/*"]
    Sec["security.go / credentials.go / admin.go / catalog.go"]
    Gov["governor.go / storage.go / monitor.go / diagnostic.go"]
  end
  Next["下一篇: data.go / transport.go / stream.go / query.go / sql.go"]
  Engine["tsdb.Store & tsdb.Database"]

  AdminCLI -->|"TLS 1.3"| AdminLn --> AdminH
  DataSDK -->|"TLS 1.3"| DataLn --> DataH
  AdminH --> Sec
  AdminH --> Gov
  DataH --> Sec
  DataH --> Gov
  DataH --> Next --> Engine
  Sec --> Engine
  Mon -->|"SetStorage / ReapIdle / Alerts"| Gov
```

**上游**：只有 `cmd/qv-server` 启动并挂载 `svc.Handler(true)` / `svc.Handler(false)`，以及测试代码直接调用 `server.Open(...)`。
**下游**：`internal/localapi`（`client.json` 与自签证书）、`internal/wire`（媒体类型与二进制编解码）、`tsdb`（存储引擎、`DatabaseIdentities`、`CloseDatabase`、`Stats`、`Resources`）、`tsdb/disk`（`SyncDir`）。

---

## 二、先拆最容易看晕的雷

### 雷 1：双监听启动顺序、冷实例等待与停服看门狗

刚读 `main.go` 很容易纳闷：为什么 `start(profile.Address(true), true)` 完了不是立刻起数据端，而是卡在 `<-svc.Ready()`？因为用 `-init` 新建的实例此时 `p.Setup != ""`、`len(p.Users) == 0`，`Open()` **不会**关掉 `s.ready` channel。只有管理员先连上 `8444` 调通 `POST /admin/v2/bootstrap` 创建了第一个管理员，`credentials.go` 才会 `close(s.ready)`，数据端 `8443` 才会开门营业。

优雅停服的 `defer` 顺序也很关键（Go 里 `defer` 后进先出）：

```mermaid
sequenceDiagram
  participant Sig as "OS 信号 (Ctrl+C / SIGTERM)"
  participant Run as "main.go: run()"
  participant Srv as "http.Server (8444 & 8443)"
  participant Mon as "monitorResources"
  participant Store as "tsdb.Store"

  Sig->>Run: ctx.Done() 触发
  Run->>Run: 1. svc.Drain() (新请求直接 503 DRAINING)
  Run->>Run: 2. 启动 watchdog = ShutdownSeconds + 1s (超时 os.Exit(1))
  Run->>Srv: 3. 并发 srv.Shutdown(ctx); 失败则兜底 srv.Close()
  Run->>Mon: 4. cancel() 并等待 <-stopped
  Run->>Store: 5. store.Close() (仍受 watchdog 计时保护)
  Run->>Run: 6. watchdog.Stop()
```

注意第 2 步：`watchdog` 一直活到第 5 步 `store.Close()` 返回后才停。只要 `ShutdownSeconds + 1s` 内没退干净（哪怕卡在不可中断的磁盘刷盘），看门狗直接 `os.Exit(1)` 并打日志提示“未确认写入状态未知，需要恢复”。另外，`startMonitor` 那个 goroutine 只收到 `cancel()` 信号，没用 channel 等它退出；只有 `monitorResources` 等了 `<-stopped`。

### 雷 2：并发准入的 4 层闸门与“早放行”的 `requestPermit`

写路径（`POST write` 和 `POST batches`）同时被好几个 channel 管着，不画图绝对看晕：

| 闸门 / channel | 容量 | 位置 | 管什么 | 满了怎么办 |
| --- | ---: | --- | --- | --- |
| `boundedListener.slots` | 管理 16 / 数据 128 | `connections.go` | TCP 连接总数（含 TLS 握手和空闲长连接） | 直接 `c.Close()`，计 `connection_rejections` |
| `HTTP2Config.MaxConcurrentStreams` | 32 / 连接 | `main.go` | 单条 HTTP/2 连接的并发流数 | HTTP/2 协议层流控 |
| `s.writeInFlight` | `8 + 8 = 16` | `http.go` | 写请求全程（读体 + 排队 + append + 等 fsync + 回包） | 立刻 429 `BUSY`（reason=`"inflight"`） |
| `s.writeQueue` | `8`（`queuedWrites`） | `http.go` | 仅 `dataSlots` 满时允许进队，最多等 **250ms** | 队满 `"queue_full"`；超时 `"queue_timeout"` |
| `s.dataSlots` | `8`（`writeProcessors`） | `http.go` | 正在读体/解码/append 的写请求 | 进 `writeQueue` 等 |
| `s.pipelineCredits` | `4`（`queuedWrites/2`） | `security.go` | 仅 QVB1 `transport.go` 早回 102 管道化信用 | 配合 `governor.pipelineOK` 判断 |
| `s.streamSlots` | `16` | `security.go` | QVS1 长连接流数（跳过 `http.go` 准入） | 由 `stream.go` 自行拦截 |
| `s.latestSlots` | `4` | `security.go` | `POST latest` | 立刻 429 `BUSY`（`"queue_full"`） |
| `s.querySlots` | `4` | `security.go` | `POST query`、`POST sql`（或短扫描借用） | 立刻 429 `BUSY`（`"queue_full"`） |
| `s.scans` / `s.shortScans` | `2` / `2` | `security.go` | 长扫占 `scans`；满时借 `shortScans`+`querySlots` 退化单块扫 | 立刻 429 `BUSY`（`"queue_full"`） |
| `s.adminSlots` | `8` | `security.go` | 所有管理端和控制面请求 | 立刻 429 `BUSY`（`"queue_full"`） |
| `s.hashSlots` | `2` | `security.go` | Argon2id 哈希并发（每次 19 MiB，最多约 38 MiB） | 立刻 429 `LOGIN_LIMIT` |
| `s.obs.disk` | `1` | `security.go` | `GET /admin/v2/disk` 遍历目录 | 立刻 429 `BUSY` |

为什么写路径同时有 `writeInFlight`（16）和 `dataSlots`（8）？因为 `data.go` 和 `transport.go` 在把数据 append 进内存/WAL 后、**等待 WAL fsync 确认之前**，会主动调用 `permit.release()` 提前归还 `dataSlots`（同时把 `permit.slots` 置 `nil`，防止 `http.go` 退出时重复释放）。这样下一个写请求就能开始解码和 append，让组提交攒批次；而 `writeInFlight` 依然占着直到回包完成，保证总在途写请求永远不超过 16。

### 雷 3：`security.bin` 磁盘布局与两套身份的硬隔离

`security.bin` 不走 `tsdb` 引擎，是独立存在实例目录 `<dir>/` 下的鉴权真相源。密钥文件 `<dir>/security.key` 固定 **32 字节**随机字节（权限 `0600`）：

```text
security.bin (原子写入临时文件 .security-* -> fsync -> rename -> SyncDir)
+----------------------------------+-----------------------------------------------+
| Byte 0..31 (32 bytes)            | Byte 32..EOF (variable)                       |
| HMAC-SHA256(security.key, JSON)  | JSON 序列化的 policy 结构体                   |
+----------------------------------+-----------------------------------------------+
  JSON 核心字段:
  - Version: 固定 1
  - Anchor: 锚定库(client.json 里的 DB)的引擎 Identity，防跨库串用 security.bin
  - Revision: 单调递增uint64，每次 record() +1，管理写操作靠它做乐观锁
  - Setup / Deadline: 首次初始化 setup.code 的 SHA-256 摘要及 24h 过期时间戳
  - Users: map[username]*account (ID, Kind, Enabled, Generation, Salt, Verifier, Activation, Deadline, Grants)
  - Keys:  map[sha256(token)]*machineKey (ID, User, Name, DB, Table, Actions, Expires, Generation, Scope)
  - Audit: 最多保留最近 512 条 event (Time, Actor, Action, Target, Revision)
  - Pending: *ddlIntent (仅两阶段 DDL 执行期间非空)
```

两套凭据和三种账号（`admin`、`person`、`service`）的边界常被混为一谈，直接看表：

| 凭据类型 | 存在哪 | 能访问 `8444` 管理端吗 | 能访问 `8443` 数据端吗 | 过期 / 失效规则 |
| --- | --- | --- | --- | --- |
| `admin` 会话 token | 仅内存 `s.sessions`（上限 4096） | 可以（敏感写操作要求登录后 **300s** 内） | **不行**（401） | 绝对 **900s (15 min)**；空闲 **600s (10 min)**；改密/禁用/重启失效 |
| `person` 会话 token | 仅内存 `s.sessions`（上限 4096） | **不行**（401） | 可以 | 绝对 **900s**；空闲 **600s**；改密/重置/禁用/重启失效 |
| `service` 机器密钥 | 持久在 `security.bin` 的 `Keys` | **不行**（401） | 可以（绑死单库+单表+动作位掩码） | 到期 `Expires`（创建时 1~365 天）；**无空闲过期**；`Generation` 变更或吊销失效 |

### 雷 4：两阶段 `ddlIntent` 与重启对账

建库、建表、加字段不能在一个原子事务里同时改 `tsdb` 目录和 `security.bin` 审计日志，所以 `catalog.go` 拆成两阶段，保证重启后不会丢审计、也不会误判到底成没成：

```mermaid
stateDiagram-v2
  [*] --> Precheck: "校验参数 / 库未熔断 / 前置条件 (不存在或 Revision 匹配)"
  Precheck --> PendingOnDisk: "begin(): 写入 Pending ddlIntent 并 publish security.bin"
  Precheck --> [*]: "校验失败直接返回 400/404/409/422"
  PendingOnDisk --> EngineCall: "调用 CreateDatabase / Create*Table / AddFields"
  PendingOnDisk --> [*]: "publish 失败返回 503 AUDIT_UNAVAILABLE (引擎未动)"
  EngineCall --> AuditDone: "引擎成功 -> finishDDL('')"
  EngineCall --> RejectedDone: "ErrFieldDefinition/ErrCatalogName -> finishDDL('rejected ')"
  EngineCall --> StuckUnknown: "其它错误 -> 保留 Pending, s.failed=true, 503 COMMIT_UNKNOWN"
  AuditDone --> [*]: "200 OK"
  AuditDone --> StuckUnknown: "finishDDL 失败 -> s.failed=true, 503 COMMIT_UNKNOWN"
  RejectedDone --> [*]: "422"
  StuckUnknown --> Reconcile: "独占重启 Open() 时调用 reconcileDDL()"
  Reconcile --> [*]: "按库/表存在性或 Revision 补记 'not applied ' / 'recovered ' 并清空 Pending"
```

注意：**`Pending` 只要还在磁盘上，重启对账发现无法判定（比如 `POST fields` 的 `def.Revision` 既不等于 `Before` 也不等于 `Before+1`）就直接拒绝启动**。

---

## 三、逐文件精读

按“进程启动 → 网关入口 → 安全与控制面 → 目录与配额 → 熔断与监控”的顺序走，读起来最顺。

### 1. `cmd/qv-server/main.go`（232 行）

**职责与调用方**：整个服务端二进制的唯一入口，解析所有 CLI flag，决定是跑离线维护命令还是启动常驻服务。

#### 全部命令行模式（互斥检查在 [main.go:47-57](../../cmd/qv-server/main.go#L47-L57)）

| Flag 组合 | 是否需要 `-out` | 是否开存储锁 / 进 `server.Open` | 实际干的事 |
| --- | --- | --- | --- |
| 默认（无模式 flag） | 否 | 是 / 是 | 正常起服务：挂信号、开监控、先监听管理端、等 `Ready()`、再监听数据端 |
| `-init`（可选 `-db plant -table temperature -kind float -port 8443 -admin-port 8444`） | 否 | 是（建新库）/ 是（`initialize=true`） | 原子创建新目录、`client.json`、`server.json`、初始库表、`security.key/bin`、`setup.code` |
| `-renew-setup` | **是** | 是 / 是 | 仅限未完成 bootstrap 的实例，作废旧 setup code，写新 24h setup code 到 `-out` |
| `-recover-admin <user>` | **是** | 是 / 是 | 仅限启用中的 `admin` 账号，清密码、`Generation++`，写 1h 激活码到 `-out` |
| `-rotate-cert` | 否 | 是 / 是 | 离线替换 TLS 密钥与证书，重写 `client.json` |
| `-backup <dest>` | 否 | 是 / **否** | 持有库锁但跳过 `server.Open`（防止触发对账或懒开库），整树拷贝 + 生成 `backup.json` |
| `-restore <src>` | 否 | 校验拷贝后临时开 / 是 | 恢复到全新的 `-dir`，重置所有凭据并自动换新证书 |
| `-verify` | 否 | 否 / 否 | 只校验 `-dir` 下 `backup.json` 和 `instance/` 的文件数与 SHA-256 |

#### 核心流程拆解

- [main.go:39-46](../../cmd/qv-server/main.go#L39-L46)：非 `-init` 模式如果传了 `-db`/`-table`/`-kind`/`-port`/`-admin-port` 会直接报 `-xxx requires -init` 退出码 2。
- [main.go:87-100](../../cmd/qv-server/main.go#L87-L100)：防呆保护——把 `-dir` 解析符号链接后，如果目录名（忽略大小写）是 `instance` 且父目录存在 `backup.json`，直接拒绝启动，避免运维不小心把备份目录当活库跑。
- [main.go:118-135](../../cmd/qv-server/main.go#L118-L135)：`openExisting` 拿到引擎独占锁后先处理 `-backup`（**必须在 `server.Open` 之前**）；再调用 `server.Open`，接着处理 `-renew-setup`/`-recover-admin`（靠 `out != ""` 判断）和 `-rotate-cert`。
- [main.go:137-151](../../cmd/qv-server/main.go#L137-L151)：加载并校验 TLS 证书有效期；调用 `svc.Configure(cfg.Limits)`；启动 `startMonitor` 和 `monitorResources`。
- [main.go:154-174](../../cmd/qv-server/main.go#L154-L174)：`start()` 闭包绑定 `tcp4`（只听 IPv4 回环），包上 `boundedListener`（管理 16 / 数据 128），配置 `http.Server`：`HTTP2.MaxConcurrentStreams=32`、`ReadHeaderTimeout=5s`、`ReadTimeout=15s`、`WriteTimeout=30s`、`IdleTimeout=30s`、`MaxHeaderBytes=16 KiB`、`TLSConfig.MinVersion=tls.VersionTLS13`。
- [main.go:175-207](../../cmd/qv-server/main.go#L175-L207)：先起管理端 `8444`，立刻注册停服 `defer`（`svc.Drain()` + `watchdog` + `shutdown`），然后阻塞在 `select` 等 `svc.Ready()`，就绪后起数据端 `8443` 并调用 `svc.Serving(leaf.NotAfter)`。
- [main.go:209-232](../../cmd/qv-server/main.go#L209-L232)：`shutdown()` 并发对两个 `http.Server` 调 `Shutdown(ctx)`，如果超时/报错则补调 `srv.Close()` 强关连接，再用 `errors.Join` 合并错误。

#### 读这里最容易问号脸的代码

1. **`-renew-setup` 这个 flag 压根没传进 `run()`**（[main.go:75](../../cmd/qv-server/main.go#L75)）。因为前面 `main()` 校验了 `(*renew || *recoverUser != "") != (*out != "")` 且模式互斥，所以在 `run()` 里只要 `out != ""` 就一定在跑 `OfflineRecovery(recoverUser, out)`：空字符串 `""` 走 renew-setup，非空走 recover-admin。
2. **默认 `port=8443`、`admin-port=8444` 的范围校验在非 `-init` 模式也照跑**（[main.go:54](../../cmd/qv-server/main.go#L54)），没传时靠默认值放行。
3. **启动后先挂 `defer` 停 `watchdog`，再挂 `defer` 关 `store.Close()`，最后挂 `defer` 停 `http.Server`**（[main.go:112-189](../../cmd/qv-server/main.go#L112-L189)）。正因为 `watchdog` 在 `store.Close()` 之前声明，停服时 `os.Exit(1)` 定时炸弹能一直兜底覆盖到 `store.Close()` 结束。

---

### 2. `cmd/qv-server/connections.go`（55 行）

**职责与调用方**：`main.go` 在 `srv.ServeTLS(ln, "", "")` 外面套的 TCP 连接硬上限包装器。

- `boundedListener`（[connections.go:11-37](../../cmd/qv-server/connections.go#L11-L37)）：循环调用底层 `Accept()`，非阻塞试往 buffered channel `slots` 塞一个空结构体。塞不进去说明当前并发连接已满，调 `refused()`（接到 `svc.SocketRefused`）并直接 `_ = c.Close()`——发生在启动 TLS 握手 goroutine 之前，连闲置 keep-alive 也一并拦住。
- `countedConn`（[connections.go:39-55](../../cmd/qv-server/connections.go#L39-L55)）：覆写 `Close()`，先关闭底层连接，再在 `sync.Once` 里执行 `<-c.slots` 和 `change(-1)`。

#### 读这里最容易问号脸的代码

为什么要给 `Close()` 加 `sync.Once`？因为 `net/http` 和 `crypto/tls` 在异常断开、超时回收、优雅停服时完全可能对同一个 `net.Conn` 调两次 `Close()`。不加 `Once`，第二次会多弹出一个别人的槽位，把连接数计数直接打成负数。

---

### 3. `cmd/qv-server/operations.go`（235 行）

**职责与调用方**：被 `main.go` 和 `backup.go` 调用，管 `server.json`、目录原子落盘、初始化、TLS 换证以及两个后台巡检 goroutine。

#### `config` 默认值与校验（[operations.go:22-53](../../cmd/qv-server/operations.go#L22-L53)）

| 字段 | JSON 键 | 默认值 | 校验范围 |
| --- | --- | --- | --- |
| `Limits` | `limits` | `IdleSeconds: 600`（其余 0） | 调 `c.Limits.Validate()` |
| `ShutdownSeconds` | `shutdown_seconds` | `30` | `[1, 3600]` |
| `ReserveMiB` | `reserve_mib` | `256` | `[0, 1<<40]`（`0` 关闭低盘保护） |
| `MaxResidentTables` | `max_resident_tables` | `0` | `>= 0` |
| `MemtableMiB` | `store_memtable_mib` | `0` | `[0, 1<<40]` |
| `CacheMiB` | `store_frame_cache_mib` | `0` | `[0, MaxInt>>20]`（防 `<< 20` 溢出） |

`server.json` 不存在时直接返回 `defaults`；存在时开启 `dec.DisallowUnknownFields()`，并用 `target := &c; dec.Decode(&target)` 拦住纯 JSON `null`，再用 `dec.Decode(new(any)) != io.EOF` 拦住尾部多余字符。

#### 核心函数拆解

- `openExisting`（[operations.go:54-62](../../cmd/qv-server/operations.go#L54-L62)）：先 `os.Stat` 确认 `data/CATALOG` 是普通文件，再按 `server.json` 配置调 `tsdb.OpenStore`（把 `MemtableMiB`/`CacheMiB` 左移 20 转成字节）。
- `startMonitor`（[operations.go:63-91](../../cmd/qv-server/operations.go#L63-L91)）：启动时先同步跑一次 `check()`，之后每 **2 秒**跑一次。`ReserveMiB > 0` 且（`freeSpace` 出错或剩余字节 `< ReserveMiB<<20`）时，调用 `s.SetStorage(free, true)` 锁死写入。证书剩余不足 **30 天**打一次提醒日志。
- `stage`（[operations.go:102-129](../../cmd/qv-server/operations.go#L102-L129)）：所有新建目录操作（`-init`、`-backup`、`-restore`）共用的原子暂存模板——在 `dest` 同父目录下建 `.qv-stage-*`（保证同一文件系统），执行 `build(tmp)`，`SyncDir`，再检查目标不存在，最后 `os.Rename` + `SyncDir(parent)`。
- `initialize`（[operations.go:130-159](../../cmd/qv-server/operations.go#L130-L159)）：走 `stage(dest, true, ...)`，建 `client.json`、私钥、`server.json`、初始库表，最后 `server.Open(st, dir, db, true)` 生成 `security.key`、`security.bin` 和 `setup.code`。
- `loadPair`（[operations.go:160-177](../../cmd/qv-server/operations.go#L160-L177)）：读 `server-<KeyID>.key` 与 `client.json` 内证书拼成 `tls.Certificate`，并强校验 `leaf.VerifyHostname("127.0.0.1")`。
- `rotateCertificate`（[operations.go:178-212](../../cmd/qv-server/operations.go#L178-L212)）：把 `client.json` 当成唯一提交点。顺序是：写新 `server-<newKeyID>.key` → `SyncDir` → `loadPair` 自检 → 写 `.client-<newKeyID>` → `os.Rename` 覆盖 `client.json` → `SyncDir` → 删除旧 key 文件 → `SyncDir`。中间任何一步崩溃，旧证书和旧 key 或新证书和新 key 必有一套完整可用。
- `monitorResources`（[operations.go:213-235](../../cmd/qv-server/operations.go#L213-L235)）：每 **2 秒**调用 `s.ReapIdle(now)`；再读取 `s.Alerts()`，仅当计数变化**且**距上次告警满 **30 秒**时往 stderr 打一行 JSON warn 日志。

#### 读这里最容易问号脸的代码

看 [operations.go:112-125](../../cmd/qv-server/operations.go#L112-L125) 里的 `defer os.RemoveAll(tmp)` 和后面的 `if nested { tmp = filepath.Join(tmp, "instance") }`。Go 的 `defer` 参数在注册那一行就求值定死了，所以 `RemoveAll` 删的一直是外层 `.qv-stage-*` 临时目录，而不是重命名后的 `dest`；`nested=true` 把内层 `instance` 改名成 `dest` 后，`defer` 刚好把空壳 `.qv-stage-*` 清掉。

---

### 4. `cmd/qv-server/backup.go`（213 行）

**职责与调用方**：`main.go` 离线 `-backup`、`-verify`、`-restore` 的实现。备份目录结构固定为两样东西：`<backup>/backup.json` 和 `<backup>/instance/...`。

#### 核心函数拆解

- `separate(src, dest)`（[backup.go:26-52](../../cmd/qv-server/backup.go#L26-L52)）：先对 `src` 和 `dest` 的父目录做 `filepath.Abs` + `filepath.EvalSymlinks`，再沿父目录一路向上用 `strings.EqualFold` 比对。为什么这么费劲？防止把备份或恢复写进源目录里面（哪怕绕了符号链接或 Windows 大小写差异），避免死循环拷贝或污染源库。
- `fileHash`（[backup.go:53-77](../../cmd/qv-server/backup.go#L53-L77)）：边拷贝边算 SHA-256（`io.MultiWriter(out, h)`），目标文件用 `O_EXCL` 创建并 `Sync()`。传 `dst == ""` 时只算哈希不落盘（给 `-verify` 复用）。
- `inventoryTree`（[backup.go:78-127](../../cmd/qv-server/backup.go#L78-L127)）：递归枚举真实文件树，拒绝非普通文件/非目录（如符号链接、FIFO）。目录记录 `"dir"`，文件记录 64 位小写 hex SHA-256，键统一用 `filepath.ToSlash(name)` 兼容跨平台。拷贝时最后**从深到浅逆序** `SyncDir(dirs[i])`。
- `backupStore`（[backup.go:128-146](../../cmd/qv-server/backup.go#L128-L146)）：走 `stage(dest, false, ...)`，把源目录拷到 `<tmp>/instance`，写出 `<tmp>/backup.json`，**改名前先调一次 `verifyBackup(tmp)`** 自检通过才原子 rename。
- `checkCopy`（[backup.go:147-178](../../cmd/qv-server/backup.go#L147-L178)）：读 `backup.json` 后枚举真实 `instance/` 目录对比，**绝不拿清单里的名字去磁盘创建路径**（防清单被篡改引发路径穿越）。强校验 4 个必需文件都必须是 64 字符哈希：`data/CATALOG`、`client.json`、`security.bin`、`security.key`；再比对总条目数与每一项值。
- `restoreBackup`（[backup.go:180-213](../../cmd/qv-server/backup.go#L180-L213)）：`separate` 校验后进 `stage(dest, true, ...)` → `checkCopy` 边校验边拷出 → 打开库和 `server.Open(..., false)` → 调 `svc.ResetRestoredCredentials()` 清掉全部机器密钥和口令、禁用非管理员 → 关库 → 调 `rotateCertificate` 换新 TLS 身份。

#### 读这里最容易问号脸的代码

为什么 `backup.json` 要放在 `instance/` **外面**？如果放里面，清单一方面没法哈希自己，另一方面恢复时又得特判跳过它。放外面后 `instance/` 是纯粹可校验的实例树，恢复时只要 `stage(dest, true, ...)` 把内层 `instance/` 原子改名成新 `-dir` 就齐活。

---

### 5. `cmd/qv-server/space_unix.go`（13 行）与 `cmd/qv-server/space_windows.go`（13 行）

- [space_unix.go:1-13](../../cmd/qv-server/space_unix.go#L1-L13)：显式声明 `//go:build unix`（因为 Go 不把 `*_unix.go` 当成隐式文件名约束），调 `unix.Statfs`，返回 `uint64(st.Bavail) * uint64(st.Bsize)`——用非特权用户实际可用的 `Bavail` 而不是包含 root 保留块的 `Bfree`。
- [space_windows.go:1-13](../../cmd/qv-server/space_windows.go#L1-L13)：靠 Go 隐式的 `*_windows.go` 文件名规则编译，把路径转成 UTF-16 指针调 `windows.GetDiskFreeSpaceEx(p, &free, nil, nil)`，返回调用者可用的剩余字节数。

---

### 6. `internal/server/http.go`（504 行）

**职责与调用方**：`svc.Handler(admin bool)` 返回的唯一 HTTP 入口，包揽健康检查、防代理校验、鉴权、用户配额、准入排队、请求体限流与安全解析、统一错误与回执编码。

#### 总路由表（管理端 `/admin/v2/*` 与数据端 `/api/v2/*`）

| 监听端 | 方法与路径 | 鉴权与限制 | 通道 / 请求体上限 | 分发目标 |
| --- | --- | --- | --- | --- |
| 管理 8444 | `GET /livez` | 无鉴权，跳过过期/Drain/Failed 检查 | — | 直接 `204` |
| 管理 8444 | `GET /readyz` | 无鉴权，要求 `serving && !failed && !draining && recovery==nil && !storageBlocked && expires>now` | — | `204` 或 `503 NOT_READY` |
| 管理 8444 | `POST /admin/v2/bootstrap` | 公开（仅首次初始化前有效，之后 404） | `adminSlots`(8) / 64 KiB | `s.credentials` |
| 双端 | `POST login` / `POST activate` | 公开，受登录限流与 `hashSlots`(2) | 对应端 slots / 64 KiB | `s.credentials` |
| 双端 | `GET me` / `POST logout` / `POST password` | `logout` 和 `password` 禁机器密钥；`logout` 允许空 body | 对应端 slots / 64 KiB | 内联 / `s.credentials` |
| 管理 8444 | `GET metrics` / `POST cancel` / `POST stats` / `GET disk` | `admin` 会话，不锁 `s.edit`，返回前重验会话 | `adminSlots`(8) / 64 KiB | `s.monitorAction` |
| 管理 8444 | `GET status` / `GET audit` / `GET users` / `GET keys` / `POST permissions` | `admin` 会话，无 `s.edit` 锁，无 300s 限制 | `adminSlots`(8) / 64 KiB | `s.control` |
| 双端 | `GET databases` / `POST list-tables` / `POST describe` | 数据端会缓冲响应并重验 `identity` + `s.current` 指针未变 | 对应端 slots / 64 KiB | `s.control` → `s.catalog` |
| 管理 8444 | `POST/PATCH/DELETE users` / `POST reset` / `POST/DELETE grants` / `POST/DELETE keys` | `admin` 会话 + **登录 300s 内** + `s.edit` 锁 + `Revision` 匹配 | `adminSlots`(8) / 64 KiB | `s.control` → `s.mutate` |
| 管理 8444 | `POST databases` / `POST tables` / `POST fields` | 同上 + 检查 `storageBlocked`（507 `LOW_DISK`） | `adminSlots`(8) / 64 KiB | `s.control` → `s.ddl` |
| 管理 8444 | `POST /admin/v2/sql` | 仅 `catalogSQL` 允许的目录/DDL/授权语句（`SELECT`/`INSERT` 直接 400） | `adminSlots`(8) / 64 KiB | `catalogSQL` → `s.control` |
| 数据 8443 | `POST /api/v2/write` | `person` 或 `service`（`application/json`） | `writeInFlight`(16) + `dataSlots`(8) / **1 MiB** | `s.data(..., true, &permit)` |
| 数据 8443 | `POST /api/v2/batches` | 同上（`application/vnd.qv.batch`） | 同上 / **1 MiB**（按 `Content-Length` 预分配定长切片） | `s.binaryWrite(..., &permit)` |
| 数据 8443 | `POST /api/v2/stream` | **必须 HTTP/2**（否则 426），`application/vnd.qv.stream`；跳过 `Handler` 鉴权与配额 | `streamSlots`(16)（在 `stream.go` 内） | `s.serveStream` |
| 数据 8443 | `POST /api/v2/latest` | JSON 或 `application/vnd.qv.latest` | `latestSlots`(4) / **1 MiB** | `s.data` 或 `s.binaryLatest` |
| 数据 8443 | `POST /api/v2/query` | JSON（64 KiB）或 `application/vnd.qv.query`（**1 MiB**） | `querySlots`(4) | `s.query` 或 `s.queryBinary` |
| 数据 8443 | `POST /api/v2/sql` | `catalogSQL` 拦截 `SHOW SERIES`/`DATABASES`/`TABLES`/`DESCRIBE`；其余走 `s.query` | `querySlots`(4) / 64 KiB | `s.series` / `s.control` / `s.query` |
| 数据 8443 | `POST /api/v2/scan` | JSON | `scans`(2)，满时借 `shortScans`(2)+`querySlots`(4) / 64 KiB | `s.scan(..., singleBlock)` |

#### 关键类型与函数拆解

- `requestPermit`（[http.go:22-32](../../internal/server/http.go#L22-L32)）：包着 `slots chan struct{}`。`release()` 弹出一次后立刻把 `p.slots = nil`，保证即使写路径在 append 后提前释放，外层的 `defer permit.release()` 也不会二次释放。
- `reply`（[http.go:39-122](../../internal/server/http.go#L39-L122)）：
  - `send(status, data)`：若 `o.buffered != nil` 只存内存待外层发送；否则更新 `s.obs` 计数器（401/403 计 `denied` 并写 `s.access`；特定 `code` 计 `unknown`/`throttled`/`queryTimeouts`/`limited`），>=400 用 `application/problem+json`；若 JSON `Encode` 失败，把 `trace.status = 0` 让 `finish()` 记为 `incomplete`。
  - `fail(status, code, reason...)`：只有 `"WRITE_UNKNOWN"` 和 `"COMMIT_UNKNOWN"` 的 `outcome` 是 `"unknown"`，其余全是 `"rejected"`；401 时补 `WWW-Authenticate: Bearer`。
  - `durable(n)`：二进制写热路径专用，用 96 字节切片直接 `append` 拼出 `{"written":N,"outcome":"durable","request_id":"..."}\n`，绕过 `map[string]any` 分配和反射编码。
- `Handler` 前置检查顺序（[http.go:150-173](../../internal/server/http.go#L150-L173)）：先 `/livez` 与 `/readyz` → 再 `CERTIFICATE_EXPIRED`（503）→ `DRAINING`（503）→ `SECURITY_UNAVAILABLE`（503）→ 拦掉带 `Origin`/`Forwarded`/`X-Forwarded-For` 或查询参数 `?a=b` 或前缀不对的请求（403 `FORBIDDEN`）。
- `admitReason(ctx, slots)`（[http.go:472-497](../../internal/server/http.go#L472-L497)）：先非阻塞试占 `slots`；满的话只有 `slots == s.dataSlots` 才允许进 `s.writeQueue`（8），等最多 **250ms**，返回 `""` / `"queue_full"` / `"cancelled"` / `"queue_timeout"`；其余所有通道满了一律秒拒 `"queue_full"`。
- `strictJSON(b)`（[http.go:418-456](../../internal/server/http.go#L418-L456)）：专给低频控制面用的严格校验——先后检查 `validText(b)`（拦非法 UTF-8 和孤立 UTF-16 代理对）、`json.Valid(b)`、嵌套深度 `<= 16`、根节点必须是 `{`、**拒绝任何大写字母键名、拒绝重复键名、拒绝任何 JSON `null` 值**（`t == nil` 直接 `false`）。
- 控制面防 TOCTOU（[http.go:400-413](../../internal/server/http.go#L400-L413)）：数据端的 `GET databases`/`POST list-tables`/`POST describe` 先记录 `before := s.current.Load()`，响应写进 `buffered`，返回 200 前重查 `identity(hash, false)` 且确认 `before == s.current.Load()`；期间只要策略文件发生过一次发布（哪怕改了别的账号），宁可保守退回 403 `FORBIDDEN`。
- 停服与状态 setter（[http.go:499-504](../../internal/server/http.go#L499-L504)）：`SetStorage(free, blocked)`、`Serving(expires)`、`Drain()` 全是单条原子写。

#### 读这里最容易问号脸的代码

1. **为什么 `binaryQuery` 判断不走 `mime.ParseMediaType`？** [http.go:211](../../internal/server/http.go#L211) 用原始字符串相等 `r.Header.Get("Content-Type") == wire.QueryMedia`，而下面 [http.go:271](../../internal/server/http.go#L271) 的 `binaryLatestHeader` 却用了 `ParseMediaType`。所以带参数的 `application/vnd.qv.query; charset=utf-8` 不会被识别为二进制查询，最终会在第 284 行撞上 `415 MEDIA`。
2. **`POST /api/v2/sql` 的 `INSERT` 和 `SHOW TABLES` 被算成什么负载？** `Handler` 在 [http.go:132-142](../../internal/server/http.go#L132-L142) 就把 `/api/v2/sql` 定性为 `classQuery`，所以就算后面 `catalogSQL` 把它转成了目录读取或进 `s.query` 执行 `INSERT`，它占的依然是 `querySlots`(4) 和用户 `queries` 配额，监控里也记在 `requests.query` 下。
3. **扫表借槽为什么写起来像“漏了释放”？** [http.go:244-249](../../internal/server/http.go#L244-L249) 若借到了 `shortScans` 但接下来 `s.querySlots` 满了，没关系——第 245 行已经 `defer func() { <-s.shortScans }()`，退出时会乖乖还回。

---

### 7. `internal/server/security.go`（439 行）

**职责与调用方**：`Server` 结构体大本营、密码/摘要工具、`security.bin` 读写发布、内存会话与登录限流、离线恢复入口。

#### `Server` 关键字段分组（[security.go:86-116](../../internal/server/security.go#L86-L116)）

| 字段 | 类型 | 谁改 / 哪把锁保护 | 存什么 |
| --- | --- | --- | --- |
| `current` | `atomic.Pointer[policy]` | 仅持有 `s.edit` 的写路径替换不可变副本（`ResetRestoredCredentials` 离线例外） | 当前生效的用户、密钥、审计、Pending DDL |
| `edit` | `sync.Mutex` | 管理员变更、改密/激活/初始化、DDL、`OfflineRecovery` | 串行化 `clone -> mutate -> publish` |
| `sessions` / `attempts` | `map[string]session` / `limit` | `s.mu` | 内存活跃会话（<=4096）与登录限流桶（<=256） |
| `meta` | `map[metaKey]metaEntry` | `s.metaMu`（读锁查，写锁填，满 8192 直接 `clear`） | 不可变目录标识缓存（`data.go` 使用：`identity`/`tableID`/`kind`） |
| `failed` | `atomic.Bool` | `publish` 的 `SyncDir` 失败或 DDL 状态未知时置 `true` | 一旦为 `true` 整机返回 503 `SECURITY_UNAVAILABLE` |
| `storageBlocked` / `freeBytes` | `atomic.Bool` / `Uint64` | `startMonitor` 每 2s 更新 | 低盘禁写开关与可用字节 |
| `recovery` | `atomic.Pointer[[]string]` | `storage.go` 用 CAS 追加 | 已发生 I/O 写错、待恢复的库名列表 |
| `expires` / `serving` / `draining` | `atomic.Int64` / `Bool` | `Serving()` / `Drain()` | 证书到期 Unix 秒、就绪、排空标记 |
| `ready` | `chan struct{}` | `Open`（无 Setup 时）或 `POST bootstrap` 关闭 | 通知 `main.go` 可以开启数据监听 `8443` |

#### 核心函数拆解

- `digest` / `verifyCode`（[security.go:139-147](../../internal/server/security.go#L139-L147)）：SHA-256 小写 hex，校验码用 `subtle.ConstantTimeCompare` 防时序侧信道。
- `hashPassword`（[security.go:148-150](../../internal/server/security.go#L148-L150)）：Argon2id，参数固定 `time=2`、`memory=19*1024`（19 MiB）、`threads=1`、`keyLen=32`。
- `goodPassword(s, name)`（[security.go:151-156](../../internal/server/security.go#L151-L156)）：原始字节 `<= 512`、`TrimSpace`+转小写后 rune 数 `>= 15`、不能含 `"password123"`、不能等于 `"123456789012345"` 或 `"1234567890123456"`、不能等于小写用户名、不能全是一个重复字符。
- `policy.record`（[security.go:166-172](../../internal/server/security.go#L166-L172)）：`p.Revision++`，追加审计事件，超过 **512** 条就截掉最早的。
- `publish(next)`（[security.go:178-204](../../internal/server/security.go#L178-L204)）：JSON 序列化 → 同目录建临时文件 `.security-*` → 写 `[32B HMAC][JSON]` → `Sync` → `Close` → `Rename` 为 `security.bin` → `disk.SyncDir(s.dir)` → `s.current.Store(next)`。只有 `SyncDir` 失败时才置 `s.failed.Store(true)`。
- `Open(store, dir, anchor, initialize)`（[security.go:217-281](../../internal/server/security.go#L217-L281)）：
  - 先验证 `anchor` 库存在并取它的 `Identity`；
  - `initialize=true` 时要求 `security.key` 与 `security.bin` 都不存在，生成 32B 随机 key 和 24h `setup.code`，写 `security.bin` 后返回（此时 `s.ready` **保持未关闭**）；
  - `initialize=false` 时校验 `len(raw) > 32`、HMAC 相等、`Version==1`、`Anchor==s.anchor`、`Users!=nil`、`Keys!=nil`、以及 `(p.Setup != "") == (len(p.Users) == 0)`；若 `p.Pending != nil` 立刻调 `s.reconcileDDL()`；若 `p.Setup == ""` 则关闭 `s.ready`。
- `identity(hash, admin)`（[security.go:293-325](../../internal/server/security.go#L293-L325)）：
  - 先查 `p.Keys[hash]`（机器密钥，**不拿 `s.mu` 锁**）：拒绝管理端、拒绝过期（`now >= k.Expires`）、拒绝禁用/非 `service`/代际不匹配；
  - 再拿 `s.mu` 查 `s.sessions[hash]`：检查 `ID`、`Enabled`、`Generation`、`now-issued < 900`、`now-last < 600`（否则当场删除），再强校验 `admin == (a.Kind == "admin")`。仅当 `now != t.last` 才更新 `t.last`（1 秒粒度）。
- `issue(name, a)`（[security.go:326-341](../../internal/server/security.go#L326-L341)）：活跃会话达到 **4096** 时先清一遍过期会话，还是满就返回 `""`（触发 429 `SESSION_LIMIT`）。
- `admitLogin(name, admin)`（[security.go:347-376](../../internal/server/security.go#L347-L376)）：60 秒固定窗口，同时校验两把桶——监听端总计（key `"true"`/`"false"`，上限 **60 次/分**）与单账号（key `"true/<name>"`，上限 **10 次/分**）。map 超过 **256** 项先扫过期；仍满时宁可拒绝新未知用户名（fail-closed）。
- `OfflineRecovery(name, file)`（[security.go:382-415](../../internal/server/security.go#L382-L415)）：先写 `secretFile(file, ...)` + `SyncDir(filepath.Dir(file))`，最后才 `s.publish(n)`，确保不会出现“旧码已作废但新码没落盘”。
- `ResetRestoredCredentials()`（[security.go:419-439](../../internal/server/security.go#L419-L439)）：清空全部 `Keys`，所有用户 `Generation++`、清密码和激活码、禁用非 `admin` 账号；若原本没 bootstrap 完，把 `Setup` 摘要换成随机不可知的摘要且 `Deadline = 0`；删 `setup.code`；记审计 `"restore-reset"`。

#### 读这里最容易问号脸的代码

1. **`ResetRestoredCredentials` 没加 `s.edit.Lock()`**（[security.go:419](../../internal/server/security.go#L419)）。因为它只在 `backup.go` 的离线恢复流程里被调用，此时没有任何 HTTP 监听在跑。
2. **机器密钥命中路径完全绕开了 `s.mu` 锁**（[security.go:299-305](../../internal/server/security.go#L299-L305)）。因为 `p := s.current.Load()` 拿到的是不可变快照，高并发数据写入靠 machine key 鉴权时不会和登录/会话续期抢锁。

---

### 8. `internal/server/credentials.go`（148 行）

**职责与调用方**：`http.go` 用缓冲 `reply` 调用它，处理 `POST login`、`POST password`、`POST bootstrap`、`POST activate`。

- 用户名正则 `^[a-zA-Z0-9_.-]{1,64}$`（[credentials.go:12](../../internal/server/credentials.go#L12)），所以 `POST bootstrap` 用 `"!setup"` 当限流桶名永远不会撞到任何合法用户名（[credentials.go:63](../../internal/server/credentials.go#L63)）。
- **无锁计算 Argon2id**：在拿 `s.edit.Lock()` 之前先检查 `admitLogin` 和占 `s.hashSlots`（2），再算密码哈希。算出结果后才加 `s.edit.Lock()`，并复核 `s.current.Load() != p || s.failed.Load()`（变了就回 409 `STATE_CHANGED`，登录路径则回 409 `RETRY_LOGIN`）。
- **防枚举耗时**：[credentials.go:86-93](../../internal/server/credentials.go#L86-L93) 即使用户不存在、已禁用、走错端口或是 `service` 账号，依然用全零的 16B salt 和 32B expected 跑一次 `hashPassword`，再做 `ConstantTimeCompare`。
- `POST bootstrap` 发布成功后才 `close(s.ready)` 并尽力删掉 `setup.code`（[credentials.go:143-146](../../internal/server/credentials.go#L143-L146)）。
- `POST password` 返回 204 不签发新 token；由于 `setPassword` 把 `a.Generation++`，调用者手里旧的会话 token 下一请求就会立刻失效。

#### 读这里最容易问号脸的代码

看 [credentials.go:57](../../internal/server/credentials.go#L57)：`if op != "POST login" && (!goodPassword(next, name) || next == password)`。在 `bootstrap` 和 `activate` 时 `password` 是 `""`，而 `goodPassword` 已经要求 >= 15 字符，所以 `next == password` 主要是在 `POST password` 场景拦住“新旧密码一样”。

---

### 9. `internal/server/admin.go`（311 行）

**职责与调用方**：`http.go` 分发 `/admin/v2/*` 和数据端目录查询到 `s.control(...)`。

- **动作位掩码**（[admin.go:12-23](../../internal/server/admin.go#L12-L23)）：`select`=`1`、`insert`=`2`、`both`=`3`、`none`=`0`。
- **读写分离加锁**（[admin.go:28-31](../../internal/server/admin.go#L28-L31)）：`GET databases`、`POST list-tables`、`POST describe` **不加 `s.edit.Lock()`**；但注意 `GET status`/`GET audit`/`GET users`/`GET keys`/`POST permissions` **其实进了 `s.edit.Lock()`**（只有那 3 个目录读豁免了锁）。
- **敏感操作 300 秒窗口**（[admin.go:88-91](../../internal/server/admin.go#L88-L91)）：所有会改策略或改库表的操作（`POST databases`/`tables`/`fields` 和 `mutate` 里全部写操作）都要求 `admin && now - who.issued < 300`，否则 403 `RECENT_ADMIN_LOGIN_REQUIRED`。
- **`mutate` 乐观锁与安全护栏**（[admin.go:105-287](../../internal/server/admin.go#L105-L287)）：
  - `PATCH users` / `POST reset` / `DELETE users` / `POST grants` / `DELETE grants` / `POST keys` / `DELETE keys` 全部强校验 `n.Revision == q.Revision`，不匹配回 409 `CONFLICT`。
  - 禁止自残：管理员不能禁用、重置或删除自己（`target == actor` → 409）。
  - `POST reset` 只给启用的 `person` 账号发 1 小时重置码（`admin` 必须走离线 `-recover-admin`）。
  - 任何禁用/重置/删除用户都会 `a.Generation++` 并**连带删掉该用户所有 `machineKey`**。
  - `POST grants`/`DELETE grants` 拒绝给 `admin` 授权，用位或/位清增删权限，权限清零时顺手删除空 map 键。
  - `POST keys` 要求 `Table != ""`、`Kind == "service"`、`Enabled`、`1 <= Days <= 365`、同用户下 `Name` 唯一，且要求 `(principal{account: a}).allowed(...) & mask == mask`（不能开出超过服务账号自身权限的密钥，否则 403 `EXCEEDS_GRANT`）。
- `activate`（[admin.go:288-294](../../internal/server/admin.go#L288-L294)）：生成激活/重置码，摘要存入 `a.Activation`，有效期 **1 小时**。
- `catalogError`（[admin.go:296-311](../../internal/server/admin.go#L296-L311)）：`errRetiring` → **429 `DATABASE_CLOSING`**、`ErrCatalogNotFound` → 404、`ErrCatalogExists` → 409、`ErrFieldDefinition` → 422 `INVALID_FIELDS`、`ErrCatalogName` → 422 `INVALID_NAME`、其余 → 503 `CATALOG_ERROR`。

#### 读这里最容易问号脸的代码

1. **[admin.go:26](../../internal/server/admin.go#L26) 注释说“别拿着写锁做网络写”，但 `defer s.edit.Unlock()` 明明包住了 `o.send(200, result)`！** 别慌，看 `http.go:401-412`：传进 `s.control` 的 `o` 带了 `buffered = &result`，所以 `o.send` 只是把 map 放进栈上结构体，真正的 HTTP JSON 写入在 `s.control` 返回、`s.edit` 解锁之后才执行。
2. **同样是库正在回收（`d.closing == true`），报错状态码却不一样**：`catalogError` 把 `errRetiring` 映射成 **429 `DATABASE_CLOSING`**，而 `governor.go` 里的 `databaseLimit` 直接返回 **503**。

---

### 10. `internal/server/access.go`（38 行）

**职责与调用方**：`s.access` 是纯内存的 **512** 条定长环形数组（`entries [512]accessEvent`），专记请求级访问事件（登录成功/失败、401/403 拒绝、`POST cancel` 取消操作），不落盘、不存请求体、不存凭据，与持久化在 `security.bin` 的管理审计 `p.Audit` 彻底分开。`snapshot()`（[access.go:30-38](../../internal/server/access.go#L30-L38)）按从旧到新的顺序 `(512 + next - n + i) % 512` 拷出快照，挂在 `GET /admin/v2/audit` 的 `recent_access` 字段里。

---

### 11. `internal/server/catalog.go`（327 行）

**职责与调用方**：管授权判定、目录查询以及两阶段 DDL。

- `allowed(db, table, g)`（[catalog.go:11-27](../../internal/server/catalog.go#L11-L27)）：
  - 库级授权（`entries[""]`）和精确表级授权（`entries[table]`）做**并集（位或）**，但两者都必须匹配当前库真实 `Identity`（表级还必须匹配 `TableID`）——就算某个库/表被删掉重建成同名对象，旧授权也自动失效。
  - 若是机器密钥，先强校验 `DB`、`Table`、`Identity`、`TableID` 全相等（否则返回 0），再用 `mask &= k.Actions` 做**交集收窄**。
- `visible(db, table)`（[catalog.go:29-38](../../internal/server/catalog.go#L29-L38)）：`admin` 全可见；机器密钥只见自己的单库/单表；普通用户看该库下是否存在非零授权（注意这里**没核对 `Identity`**，真正严格过滤是在 `catalog()` 里再调用 `allowed`）。
- `catalog()`（[catalog.go:57-146](../../internal/server/catalog.go#L57-L146)）：
  - `GET databases` 对非管理员额外核对 `g.Identity == id`（机器密钥还要 `u.allowed(...) != 0`），按字典序返回；
  - `POST list-tables` 只返回 `admin || mask != 0` 的表基本信息（不含 `fields`/`partition`）；
  - `POST describe` 多返回 `fields` 和 `partition`，若表被过滤掉则回 403 `FORBIDDEN`。
- `ddl()`（[catalog.go:148-274](../../internal/server/catalog.go#L148-L274)）：
  - 先查 `rejectFailedDatabase(o, q.DB)`；
  - `POST databases` 查库不存在 → `begin()` 落盘 `Pending` → `CreateDatabase`；
  - `POST tables` 支持 `float`/`int`/`bool`/`string`/`unknown`/`structure`（`precision` 范围 `0..19` 且仅限 `float`；`fields` 仅限 `structure`）→ `begin()` → 建表（`schema_revision` 返回 1）；
  - `POST fields` 仅限 `structure` 表且强校验 `q.Revision == def.Revision`（否则 409）→ `begin()` → `AddFields`（`schema_revision` 返回 `q.Revision + 1`）；
  - 错误分流：仅 `ErrFieldDefinition` / `ErrCatalogName` 调用 `finishDDL("rejected ")` 并回 422；**其他任何引擎错误**或 `finishDDL("")` 失败，都**保留 `Pending` 在盘上**、置 `s.failed.Store(true)` 并回 503 `COMMIT_UNKNOWN`。
- `reconcileDDL()`（[catalog.go:292-327](../../internal/server/catalog.go#L292-L327)）：仅在 `Open()` 独占库锁期间执行：
  - `POST databases` 查 `DatabaseIdentity(d.DB)`；
  - `POST tables` 先取库 handle 再查 `db.TableID(d.Table)`；
  - `POST fields` 比对 `def.Revision`：等于 `d.Before` 记 `"not applied "`，等于 `d.Before+1` 记 `"recovered "`，其它值直接报错 `"ambiguous schema revision"` 拒绝启动。

#### 读这里最容易问号脸的代码

1. **`POST databases` 建完库立刻 `pin` 又 `defer unpin`？** [catalog.go:192-194](../../internal/server/catalog.go#L192-L194) 后面并没有再操作库句柄。这么写主要是为了让新建的库（当 `IdleSeconds > 0` 时）立即进 `governor` 的空闲链表开始计闲置时间，方便后续 `ReapIdle` 按时回收。
2. **`reconcileDDL()` 遇到 `POST tables` 的库本身不存在时不会记 `"not applied "`**：[catalog.go:298-302](../../internal/server/catalog.go#L298-L302) 的 `s.store.Database(d.DB)` 若返回 `ErrCatalogNotFound` 会直接中断启动报错——因为正常流程在 `begin()` 之前已经确认该库存在了，库突然不见属于异常损坏。

---

### 12. `internal/server/governor.go`（472 行）

**职责与调用方**：管理所有用户级、库级、表级并发配额，并维护数据库空闲回收的双链表。

#### `Limits` 校验边界（[governor.go:18-44](../../internal/server/governor.go#L18-L44)）

| 字段 | 范围 | 语义 |
| --- | --- | --- |
| `per_user` / `per_database` / `per_table`（各含 `writes`/`latest`/`queries`/`scans`） | `>= 0` | `0` 表示不限 |
| `database_idle_seconds` / `table_idle_seconds` | `[0, 31536000]`（1 年） | `0` 关闭对应回收 |
| `max_range_seconds` | `[0, 9223372036]`（防 `* 1e9` 溢出 `int64`） | `tooWide` 用 `hi - lo >= SpanSeconds*1e9`（**相等也算超宽**） |
| `aggregate_points` | `[0, 1000000]` | 聚合点数上限 |

#### 核心结构与函数拆解

- `workload`（[governor.go:45-58](../../internal/server/governor.go#L45-L58)）：`classControl(0)`、`classWrite(1)`、`classLatest(2)`、`classQuery(3)`、`classScan(4)`。
- `requestTrace.take` / `user` / `databaseLimit` / `release`（[governor.go:89-182](../../internal/server/governor.go#L89-L182)）：
  - `requestTrace.keys` 是定长 `[4]resourceKey`（无堆分配），槽位分别装初始用户、SQL 写入账号、库、表；
  - `databaseLimit(db, table)` 在**一次 `g.mu.Lock()`** 内同时校验并扣减库配额、表配额，以及调用 `pinLocked(db)`，避免分开拿锁产生竞态。失败时：配额满或 `t.n+2 > 4` 回 `429`，库正在关闭回 `503`。
- `pin` / `unpin` / `unlink`（[governor.go:184-244](../../internal/server/governor.go#L184-L244), [governor.go:389-403](../../internal/server/governor.go#L389-L403)）：
  - `IdleSeconds == 0` 时全变无锁空操作；
  - `databaseUse` 用侵入式双向链表（`first`/`last`/`prev`/`next`）串起所有 `refs == 0` 的空闲库：`refs` 降到 0 时盖上 `d.idle = time.Now()` 追加到队尾 `last`；再被 `pin` 时从链表摘下。队头 `first` 永远是最久没用的冷库。
- `pipelineOK(t)`（[governor.go:250-272](../../internal/server/governor.go#L250-L272)）：常量 `pipelineCreditCap = 4`（对应 `security.go` 里 `pipelineCredits` 容量 `queuedWrites/2 = 4`）。检查每个已占键是否满足 `used + 4 < limit`——也就是说，只有限额至少比当前占用大 5 时，才允许 QVB1 写请求提前发 102 流水线确认。
- `quotaTicket` 与 `waitBatchQuota`（[governor.go:274-386](../../internal/server/governor.go#L274-L386)）：专供 `stream.go` 的 HTTP/2 QVS1 长流按批次拿配额。`acquireBatch` 一次锁住 `user`、`db`、`table` 三个写配额和 `pinLocked(db)`，任一失败立刻回滚已扣的键。满额时不直接断开长流，而是每 **10ms** 轮询重试、默认 **120ms** 放弃（可由 `ctx.Value(quotaTimeoutKey{})` 覆盖，或靠 `quotaAbortKey{}` 回调提前终止），借 HTTP/2 流控做背压。
- `metadataDB(name)`（[governor.go:408-420](../../internal/server/governor.go#L408-L420)）：先查 `DatabaseIdentity`，再 `pin(name)`，再 `store.Database(name)`；打开失败主动 `unpin`。
- `ReapIdle(now)`（[governor.go:425-452](../../internal/server/governor.go#L425-L452)）：每次运行给 **100ms** 时间预算；遇到 `IdleSeconds==0 || draining || failed || storageBlocked` 立刻退出。循环摘取队头冷库：置 `d.closing = true`、**释放 `g.mu`**、调 `s.store.CloseDatabase(candidate)`、重新拿锁从 `g.databases` 删掉该项。关闭期间的新访问看到 `d.closing == true` 会被立刻拒掉。

#### 读这里最容易问号脸的代码

看 [governor.go:445-449](../../internal/server/governor.go#L445-L449)：`s.store.CloseDatabase(candidate)` 返回错误后，`ReapIdle` 仍然把 `candidate` 从 `g.databases` 里删掉了（并记 `s.obs.closeErrors++`），而不是留着 `closing=true` 卡死这个库名；下次有请求进来会再建一个干净的 `databaseUse` 节点。

---

### 13. `internal/server/storage.go`（49 行）

**职责与调用方**：`data.go`、`transport.go`、`stream.go` 在写失败时调用 `recordWriteError(db, err)`，在写前调用 `rejectFailedDatabase(o, db)`；`/readyz`、`GET status`、`GET metrics` 读 `unhealthyDatabases()`。

- 仅当错误匹配 `*os.PathError`、`*os.SyscallError`、`syscall.ENOSPC` 或 `syscall.EIO` 时才触发熔断（业务校验错误不触发）。
- 用 `atomic.Pointer[[]string]`（`s.recovery`）+ `slices.Clone` + `CompareAndSwap` 无锁追加坏库名。**一旦进入列表，本进程生命周期内永远不自动摘除**（就算后面磁盘空间回升也不行，必须重启恢复）。
- 其他健康库继续对外服务（前提是 `storageBlocked` 为 `false`），但 `/readyz` 只要看到 `s.recovery.Load() != nil` 就会立刻回 503 `NOT_READY`。
- `unhealthyDatabases()` 没坏库时返回 `[]string{}` 而不是 `nil`，确保 JSON 序列化为 `[]` 而非 `null`。

---

### 14. `internal/server/monitor.go`（162 行）

**职责与调用方**：埋点结构体 `observation`、每请求跟踪 `requestTrace`、活跃查询取消表与 `GET /admin/v2/metrics` 快照。

- `calls` 与延迟桶（[monitor.go:13-17](../../internal/server/monitor.go#L13-L17), [monitor.go:52-92](../../internal/server/monitor.go#L52-L92)）：按 5 种 `workload` 各存一套 `completed`/`errors`/`rejected`/`unfinished`/`ns`/`active` 与 **32 个 2 的幂次微秒桶**。桶下标为 `min(31, bits.Len64(uint64(d.Microseconds())))`，`percentile(p)` 返回 `1 << i`（桶上界，比如 `0 us` 落进桶 0 也会返回 `1 us`）。
- 状态归类（[monitor.go:57-64](../../internal/server/monitor.go#L57-L64)）：`status == 0` 计 `unfinished`（输出叫 `"incomplete"`）；`429`/`507`/`413` 计 `rejected`；其余 `>= 400`（**注意 503 在这里**）计 `errors`。
- `track` 与 `cancelQuery`（[monitor.go:93-118](../../internal/server/monitor.go#L93-L118)）：`query.go`、`querybin.go`、`transport.go`（scan）把 `cancel` 函数注册进 `m.jobs[request_id]`，管理员调 `POST /admin/v2/cancel` 时查表执行 `op.cancel()` 并计数 `cancel_requests`。
- `metrics()`（[monitor.go:128-162](../../internal/server/monitor.go#L128-L162)）：一次性返回运行时间、5 类请求统计及 p50/p95/p99（us）、写入确认数/批数/未知数、group commit 耗时（`sync_round_ns`/`wait_ns`/`publish_ns`/`append_ns`）、QVS1 流状态、写闸门即时队列长度（`len(writeInFlight)`/`len(writeQueue)`/`len(dataSlots)`）、拒绝原因细分、活跃 `jobs`、扫描统计、配额当前占用、登录失败/鉴权拒绝/限流、连接数、磁盘与坏库、冷库关闭计数、`runtime.NumGoroutine()`、堆内存（`runtime/metrics` 读 `heap/objects:bytes`、`total:bytes - heap/released:bytes`）以及 `s.store.Resources()`。

---

### 15. `internal/server/diagnostic.go`（152 行）

**职责与调用方**：`monitorResources` 周期调 `s.Alerts()`；`http.go` 管理端调 `s.monitorAction(...)`。

- `Alerts()`（[diagnostic.go:15-26](../../internal/server/diagnostic.go#L15-L26)）：聚合 7 个累计计数器（`Quota`、`Overload`、`Stalls`、`Unknown`、`SyncErrors`、`AuthThrottled`、`CloseErrors`），其中 `Overload` 是 5 类 `calls[i].rejected` 之和，不触碰任何冷表。
- `monitorAction`（[diagnostic.go:30-92](../../internal/server/diagnostic.go#L30-L92)）：分派 `GET metrics`、`POST cancel`（写一条 `s.access` 记录）、`POST stats`（调 `metadataDB` + `d.Stats`）、`GET disk`。无论哪个分支，只要 `result != nil`，返回 200 前都会**再验一次 `s.identity(hash, true)`**，防止扫描期间管理员会话过期或被吊销。
- `inventory.walk`（[diagnostic.go:96-152](../../internal/server/diagnostic.go#L96-L152)）：`GET disk` 受 `s.obs.disk`（容量 1，忙则 429 `BUSY`）保护，**5 秒超时**、最大目录深度 **32**、每次 `ReadDir(128)`、拒绝符号链接/非普通文件。文件字节分类顺序（注意先后！）：
  1. 后缀 `.tmp` → `temporary_bytes`（即使在 `wal/` 目录内也归临时文件）
  2. 祖先目录名等于 `"wal"` → `wal_bytes`
  3. 后缀 `.qvp` → `archive_bytes`
  4. 其余 → `other_bytes`

---

## 四、合上代码自测

**1. 新执行 `qv-server -init` 后直接启动 `qv-server -dir ...`，为什么 `127.0.0.1:8443` 连不上？**

<details>
<summary>看答案</summary>
因为 `p.Setup != ""` 时 `server.Open` 不会关闭 `s.ready` channel，`main.go` 会一直阻塞在 `case <-svc.Ready():`，只开放了管理端 `8444`。必须先向 `POST https://127.0.0.1:8444/admin/v2/bootstrap` 提交 `setup.code` 创建首个管理员，`credentials.go` 关闭 `s.ready` 后数据端 `8443` 才会开始监听。
</details>

**2. 当 `per_database.writes` 设为 `4` 且当前该库已有 `1` 个在途写请求时，QVB1 管道化的 `pipelineOK()` 会放行吗？**

<details>
<summary>看答案</summary>
不会。`pipelineOK`（`governor.go:265`）的判断条件是 `if limit > 0 && g.counts[k]+pipelineCreditCap >= limit`，其中 `pipelineCreditCap = 4`。`1 + 4 = 5 >= 4`，直接返回 `false`。限额至少要比当前占用大 5（此处至少 `6`）才会放行早 102 流水线确认。
</details>

**3. 某台机器先发生了一次 `ENOSPC` 导致库 `plant` 被记入 `s.recovery`，10 分钟后运维清出 100GB 空间，`startMonitor` 把 `storageBlocked` 改回 `false`，此时再写 `plant` 和写另一个库 `lab` 分别会怎样？**

<details>
<summary>看答案</summary>
写 `plant` 依然会失败（`rejectFailedDatabase` 返回 503 `RECOVERY_REQUIRED`），因为 `s.recovery` 不会随磁盘空间恢复而自动清除，且 `/readyz` 也会继续返回 503 `NOT_READY`。但写 `lab` 可以正常继续（只要 `storageBlocked` 是 `false`）。
</details>

**4. 管理端 `POST /admin/v2/grants` 如果传 `{"username":"alice","db":"plant","table":"t1","action":"select","revision":3}` 但此时带了一个 `"note": null`，会报哪个错误？如果把 `table` 去掉只传 `{"db":"plant","action":"select","revision":3,"username":"alice"}` 呢？**

<details>
<summary>看答案</summary>
前者在进入 `s.control` 之前就被 `strictJSON` 拦下来返回 400 `INVALID_JSON`（因为 `t == nil` 拒绝所有 JSON `null`）。后者能通过 `strictJSON`，但在 `mutate` 里校验 `(q.Table == "" && q.Scope != "database")` 时失败，返回 400 `INVALID_REQUEST`。
</details>

**5. 为什么 `cmd/qv-server/main.go` 执行 `-backup` 时必须把 `backupStore()` 放在 `server.Open()` 之前？**

<details>
<summary>看答案</summary>
`openExisting` 已经拿到了引擎的独占锁，保证没有其他进程在改库；放在 `server.Open()` 之前是为了防止 `Open()` 执行 `reconcileDDL()` 修改 `security.bin`，或触发懒打开数据库改变目录内容，确保拷出来的文件树保持原样静止。
</details>
