# Go SDK 和批量传输

应用直接操作自己的数据目录时用 `tsdb`。目录已交给 qv-server 时用 `github.com/mababaNiubi/qv-lite/client`。SDK 只依赖 Go 标准库和仓库内的协议、证书配置包。SDK 从 client.json 读取本机数据端口和证书，通过 TLS 1.3 和 HTTP/2 复用连接。默认端口为 8443。

## 跑通一次采集

按[服务端入门](local-server.md)启动测试实例并登录管理端。以下示例向 plant.temperature 写入 sdk-demo 测线的 10,000 个浮点值，随后分块读取。请在仓库根目录执行。密钥保存在私有目录，实际采集器只写时将两处 both 改成 insert，并去掉读回。

```powershell
$dir = Join-Path $HOME "qv-local"
$env:QV_PROFILE = Join-Path $dir "client.json"
$env:QV_KEY_FILE = Join-Path $dir "sdk.key"
./bin/qvctl.exe -admin user-add sdkagent service
./bin/qvctl.exe -admin grant sdkagent plant temperature both
./bin/qvctl.exe -admin -out $env:QV_KEY_FILE key-add sdkagent demo plant temperature both 30
go run ./docs/v2/sdk-example
```

[完整示例](sdk-example/main.go)可以重复运行，开户和签发密钥只做一次。把 client.json 和密钥分别交付，禁止向应用分发 server-*.key。个人登录也可用 `client.Open(ctx, client.Options{Profile: path, Username: name, Password: password})`。会话绝对期限 15 分钟，空闲期限 10 分钟，服务重启后失效。Close 会尝试注销 SDK 自行登录的会话。Token 模式在实际请求时鉴权。密码模式在 Client 生命周期内保留内存中的用户名和口令，不写入磁盘。收到请求 ID 匹配、明确未接收的 401 UNAUTHORIZED 后，共享同一次重新登录并最多再提交一次。登录失败短暂退避，禁用、撤权或未知结果不会触发写入重放。会话变化后旧游标须重新查询。使用服务密钥时可以先签发同权限新密钥，调用 Client.SetToken 更新后续请求，等旧请求完成再撤销旧密钥。更换证书后重新分发 client.json 并重建 Client。

## 选择写入方式

```go
table := client.Table{DB: "plant", Name: "temperature", Kind: "float"}
err := c.Write(ctx, table, []client.Point{
    client.Float("pump-01", time.Now().UnixNano(), 22.5),
})
```

- 已有批次用 Write。每次一个库表，1 到 4096 点，编码后最多 1 MiB。返回 nil 表示整批拿到了持久化回执。时间为非负 Unix 纳秒。同测线同时间后写覆盖。表配置的精度仍然生效。
- 连续采集用 NewWriter。Append 复制输入，成功只代表进入内存队列。一次可交 1 到 4096 点，按每行 22 字节加 tag 和文本长度保守计费，合计不超过 1 MiB。每个来源最多 4 个 job 在等待队列，满后等待或返回调用上下文错误；同一 Client 同一库表的多个 Writer 共享一个按表合批协调器（lane）和有界暂存区（上限取活跃 Writer 的 BatchRows 最小值与字节预算），默认目标 4096 行、达到字节预算或最早未发点入队满 FlushInterval（默认 10 ms）后发送，不必手工合并 Writer。跨库表、跨类型不合并。
- Flush 等待该 Writer 此前接收的数据确认，不等其他 Writer 后来追加的数据。退出时先 Close(ctx) 各 Writer（可并发，排空各自已接收数据），再关闭 Client。Flush 或 Close 等待超时不会撤回已入队数据，可用新上下文再次等待，重复 Close 安全。Client.Close 直接取消进行中的请求。进程崩溃会丢失仍在客户端内存的队列，采集源只应按确认进度提交自己的检查点。
- Confirmed 是按该 Writer 入队顺序已确认的点数，只按连续持久化前缀推进。若中间一批回执未知（网络断、同步失败、503 WRITE_UNKNOWN 等），即使后批成功，Confirmed 也只到缺口之前；不在该失败批中的其他 Writer 不受株连，可继续写入。恢复时先核对缺口及其后可能已写入的数据。用 `errors.Is(err, client.ErrUnknown)` 判断不确定结果；用 `errors.As` 提取 `*client.Error` 的 HTTP 状态、Code、RequestID。507 LOW_DISK 和 503 RECOVERY_REQUIRED 表示该批在引擎准入前被明确拒绝（rejected）。SDK 绝不自动重放任何结果未知的数据。仅在服务端明确 `outcome=rejected` 且能证明未入引擎的 429 临时拒绝上，SDK 在 30 秒内按 2–100 ms 指数退避换新流重发确定未写入的批次，避免一次暂时拥堵让持续采集永久停止；507、403/撤权等非临时拒绝直接返回给受影响来源。普通和二进制 POST 批写合计最多在途 16 笔（8 处理 + 8 排队 250 ms），超限返回 429 BUSY 并附 `reason`（`inflight`/`queue_full`/`queue_timeout`）。流模式下每个在途批仍逐批检查凭据、权限、库表配额与磁盘保护；写配额满时服务端在流内做最长 120 ms 的有界等待：超时仍未拿到配额即向客户端发送流级终止拒绝（流内 `seq` 前已持久化的批次先收到确认，该批及之后批次保证未入引擎）并立即结束该条流、释放流名额。该 lane 的被拒批次 `S` 与其后序号 `>S` 的批次都已被证明未进入引擎（服务端单 reader 在 `S` 拒绝后立即停止读取后续帧）；`S` 之前尚未收到持久确认的在途批仍保守按 `ErrUnknown` 处理且绝不重放。SDK 对每个库表 lane 维护单一有序未完成队列（批创建时按合批顺序入队一次，重试只改状态不移动队列位置），被拒批按原位置退避重排，队首退避未到期或发送受阻时后续批次和新批次均不越过，绝不重排结果未知的批次；其他表的 lane 互不阻塞。
- 同一个 Client 可并发使用。需要保持覆盖顺序的点交给同一个 Writer（同 Writer 按序进入引擎，由流顺序或 102 顺序保证）。无顺序依赖的测线可以分给多个 Writer 共享同一 Client，lane 会自动合批。若需要来源之间完全不共享物理批结果，使用不同 Client。服务端每次请求或流内每一批独立检查凭据和库表权限。同一库表的等待请求合为一轮，一次取得已发布前缀的 WAL 序号。开始取目标后到达的请求进入下一轮。不同表可独立等待发布，共享 WAL 会复用已同步的水位。不同库独立。状态命令的 sync_requests 和 sync_rounds 统计服务进程内的确认请求和表级确认轮数，不能直接当作硬盘刷写次数。

|表类型|构造函数|Scan 取值|
|---|---|---|
|float|client.Float|math.Float64frombits(p.Bits)|
|int|client.Int|int64(p.Bits)|
|bool|client.Bool|p.Bits != 0|
|string|client.String|p.Text，UTF-8 最长 64 KiB|

## 查询

```go
items, err := c.Latest(ctx, table, []string{"pump-01", "pump-02"})
// 强类型查询（无 JSON 中转、原始位模式、单请求多测线，最多 256 条测线）：
vals, err := c.LatestValues(ctx, table, []string{"pump-01", "pump-02"})
ranges, err := c.Range(ctx, table, []string{"pump-01", "pump-02"}, start, end, 4096)
wins, err := c.Windows(ctx, table, []string{"pump-01", "pump-02"}, start, end, time.Minute, "avg", 1024)
page, err := c.Query(ctx, table, client.Query{
    Tag: "pump-01", Start: start, End: end,
    Op: "window", Fn: "avg", Every: "5m",
})
page, err = c.SQL(ctx, "plant",
    "SELECT COUNT(*) FROM temperature WHERE tag=$tag AND time >= $a AND time < $b",
    map[string]any{"tag":"pump-01", "a":strconv.FormatInt(start,10), "b":strconv.FormatInt(end,10)},
    client.Paging{})
```

上面是独立调用片段，每次先检查 err。`LatestValues`、`Range`、`Windows` 为强类型接口，返回切片与输入 `tags` 一一对应（保留重复测线，`Found`/`Status` 标识是否存在）；`Range` 左闭右开、时间升序，`Point.Bits` 为原始位模式（NaN、-0 无损），`Windows` 的 `WindowPoint` 含桶起点 `Start`、桶点数 `Count`、值 `Bits`/`Text`、`Null`（无值）标记和实际聚合值类型 `Kind`（`int`、`float`、`bool` 或 `string`）。聚合值类型由聚合函数决定：`count` 恒为 `int`（`Count` 与 `Bits` 均为计数），`avg`/`sum` 有数值时为 `float`，`min`/`max` 与数值源表一致，`first`/`last` 与源表类型一致（含 Bool、String）；每条线至多 `limit` 行。`Latest` 最多 256 条测线。Page.Rows 和末值 Value 保留 JSON 原值，整数和计数用十进制字符串。翻页保持原请求，传入上页 NextCursor。SQL 用于只读 SELECT。详见[聚合、过滤和 SQL](local-query.md)。

原始大范围读用 `c.Scan(ctx, table, tag, start, end, callback)`。单测线、单快照、左闭右开、时间升序。每块最多 2048 行，文本累计达到 128 KiB 后提前发送。**回调收到的行切片在返回后会被下一块复用，需要保留请自行复制。** 回调返回错误即停止。只有返回 nil 才能提交全量导出。中断时可能已经处理部分块，缺少结束记录或计数异常会返回 ErrIncomplete。重新发起 Scan 会取得新的快照。

扫描单独限 2 路，每路只排队一个已编码块，队列满等待最多 2 秒，单块网络写限 3 秒，扫描上下文 25 秒。超长任务可按时间切段，多段之间没有快照隔离。服务逐块检查权限，撤权前已发送的数据无法收回。内存表来源整理、磁盘 I/O 和等待引擎发布仍由引擎处理，网络缓冲限制不等于整次查询的总内存上限。

## 二进制协议

沿用数据端 Bearer 和错误 JSON。POST /api/v2/batches 使用 application/vnd.qv.batch，成功返回 JSON，核对 request_id 与响应头 X-Request-ID、outcome=durable、written 与输入点数。POST /api/v2/scan 使用 application/json，示例为 `{"db":"plant","table":"temperature","tag":"pump-01","start":"0","end":"1800000000000000000"}`。响应为 application/vnd.qv.batch。

QVB1 均为小端。字符串为 uint32 字节数加 UTF-8。顺序为四字节 ASCII QVB1、库名、表名、类型、uint16 行数 N、uint16 字典长度 D、D 个 tag 字符串、N 个从 0 开始的 uint16 字典下标、N 个 uint64 纳秒、N 个值。值为 uint64 原始位或字符串。布尔只允许 0 和 1。扫描每块前有 uint32 正文长度和 uint64 此前累计行数，最后发送长度 0 和总行数并结束响应。仅 HTTP 200 不能判断流已完成。

Writer 在 POST /batches 上发送 `X-QV-Pipeline: 1`。服务可在追加成功并登记同步轮次后返回带 `X-QV-Accepted: 1` 和请求编号的 HTTP 102。这只允许发下一批。只有最终 200 和完整持久化回执才能推进确认位置。服务最多同时保留 4 个提前通知名额，仍受原有请求总量限制；配置写配额时只有各配额余量大于该名额上限才发 102，避免流水线把配额打爆。

SDK 在 POST /latest 使用 `application/vnd.qv.latest`，JSON 调用方式不变。请求为 QVL1、库名、表名、uint16 数量和相应数量的 tag。成功响应为 QVR1、类型、uint16 数量和按请求顺序返回的各项。每项含 tag 和一字节状态，0 表示测线不存在，1 表示空，2 表示有值。仅状态 2 追加 uint64 纳秒和一个 QVB1 同类型值。数字和字符串沿用 QVB1 字节序和长度约定。客户端验证类型、数量、每个 tag 和正文结尾。SDK 与服务端需配套更新。

SDK 默认使用 `POST /api/v2/stream`（Content-Type `application/vnd.qv.stream`）的 QVS1 双向二进制流写入。帧头 16 字节小端：类型 1 字节（1 数据、2 累计持久确认、3 流终止错误、4 Ping）、版本 1（值 1）、2 个零字节、`uint64 seq`、`uint32` 正文长度。数据帧正文为一批 QVB1（≤1 MiB），`seq` 从 1 连续递增，同一 Client 的不同表可共享一条流（服务端逐批按各自库表鉴权与追加）。确认帧正文为空，`seq` 表示已持久化的连续最大数据批序号（累计前缀，服务端每推进前缀 Flush 一次，同轮完成的多批合成一帧）。Ping 帧正文为空。服务端按序单 goroutine 读取并同步放入引擎队列后才读下一批，因此无需 102 即可保证同流写入顺序；只有共享 WAL 持久化确认轮成功才推进确认 seq。流级终止错误帧（类型 3）在发出前先确认并发送完所有 `< seq` 批次的持久确认，发出后立即关闭流，表示 `seq` 批与所有更大 seq 批确定未入引擎：`seq` 对应批承担具体拒绝错误（401 密码会话过期由 SDK 共享续期后安全重排、SetToken 换密钥后重发旧令牌被拒批，以及 30 s 内的 429 退避重发；其他错误仅使该批失败），而 `> seq` 批次因明确未执行且同 lane 内无后继批次先落库，按原顺序安全重新调度。SDK 只在满足严格条件时才把错误帧视为可重放边界：错误体 JSON 的 `request_id` 与响应头及流 `X-Request-ID` 一致、`status` 为 400–599、`outcome` 为 `rejected`、`code` 非空且非 `WRITE_UNKNOWN`/`COMMIT_UNKNOWN`（429 仅配 `QUOTA`/`BUSY`、401 仅配 `UNAUTHORIZED`），并且 `f.seq` 恰好等于已持久确认前缀 + 1（`S` 前所有批次均已收到 durable ACK 且 `S` 自身未被确认）、`[f.seq, 已分配最大序号]` 区间无缺失帧。满足上述条件时，由服务端单 reader“完整读完帧 `S` 才做准入检查、拒绝后立即退出不再读取后续字节”的保证，序号 `>=S` 的批次（无论本地 `io.Pipe` 写尾是否刚好返回）均已被证明未入引擎：`S` 携带拒绝错误按退避/续期策略重发，`>S` 无错误地按原顺序重排；而 `<S` 中未获持久确认的批次仍返回 `ErrUnknown`。任何矛盾或证据不足的回执（先收到覆盖该序号的 ACK 又收到该序号拒绝、越界或倒退 ACK、拒绝序号自身未交付或在窗口中缺失、`WRITE_UNKNOWN`、错误 request_id 等）一律按 `ErrUnknown` 处理且绝不重放。持久确认也只在服务端累计 ACK 到达**且本次传输发送实例完整写完该批正文**后才推进：每次发送使用独立的单次发送对象（`inflightBatch`）记录 `seq`/`sendDone`/`acked` 并绑定发送代次 `attemptID`，旧连接或旧发送实例的迟到事件不能修改新一次重试的状态。服务端拒绝后关闭流时，本地 `PipeWriter.Write` 可能先因管道读端关闭报错而响应缓冲区里的 `StreamError` 尚在读取：SDK 写失败时先给读取循环一个最多 200 ms 的有界宽限窗口消费已到达的拒绝帧，超时仍无拒绝帧才按 `ErrUnknown` 保守结算，避免把明确拒绝误扩为 `ErrUnknown`。若某批 30 s 重试预算耗尽或遭遇不可恢复拒绝，对应 Writer 以 `ErrUnknown` 或明确拒绝错误失败并停止，同 Writer 的后续未确认数据不再静默越过写入。为防跨传输乱序，同一库表的 lane 任意时刻只使用一种传输，切换前必须等前一传输的在途批全部结清。流按需建立（空 Writer、空 Flush 不建流），写完后 Client 空闲约 30 秒且无在途批时自动半关闭流并释放服务端流名额，再次写入时自动重开；客户端每 12 秒发 Ping 保活。遇到 404/405/415/426 或非流响应时 SDK 自动降级到上述 `/batches` 流水。

复测命令为 `go test -race ./internal/server ./internal/wire` 和 `go test ./internal/server -run '^$' -bench 'BenchmarkLocalBatch/write256/(TLS|binary)$' -benchtime=300x`。基准排除客户端构造请求体的时间，包含复用 TLS 连接、服务解析、引擎写入和每批数据库同步。
