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
- 连续采集用 NewWriter。Append 复制输入，成功只代表进入内存队列。一次可交 1 到 4096 点，按每行 22 字节加 tag 和文本长度保守计费，合计不超过 1 MiB。队列有 4 个等待位置，满后等待或返回调用上下文错误。默认满 4096 行、达到字节预算或首点等待 10 毫秒后发送。计时不包含等待前批回执的时间。一个 Writer 同时只提交一批。
- Flush 等待此前接收的数据确认。退出时先 Close(ctx) 每个 Writer，再关闭 Client。Flush 或 Close 等待超时不会撤回已入队数据，可用新上下文再次等待。Client.Close 直接取消进行中的请求。进程崩溃会丢失仍在客户端内存的队列，采集源只应按确认进度提交自己的检查点。
- Confirmed 是按入队顺序已确认的点数。首次发送失败即停止该 Writer，错误会传递给后续操作。单次 Append 可能拆到不同批次，没有跨批事务。用 `errors.Is(err, client.ErrUnknown)` 判断回执丢失、同步失败等不确定结果，先核对存储，避免覆盖其他写入。用 `errors.As` 提取 `*client.Error` 的 HTTP 状态、Code、RequestID。429 rejected 表示写入未获准。507 LOW_DISK 和 503 RECOVERY_REQUIRED 表示该笔写入被提前拒绝。后者需要由管理员恢复对应库，不能按 HTTP 状态码把此前的 503 WRITE_UNKNOWN 也当成拒绝。除上文明确未接收的认证错误外，SDK 不自动重放写入。普通和二进制批写合计最多在途 16 笔，其中最多 8 笔同时处理请求体并送入引擎。等待持久化只占在途名额。处理前最多排队 8 笔，排队上限 250 毫秒。遇到持续过载请降低并发或增加单批点数，不要紧密循环重试。
- 同一个 Client 可并发使用。需要保持覆盖顺序的点交给同一个 Writer。无顺序依赖的测线可以分给少量 Writer，共享连接。服务端每次请求独立检查凭据和库表权限。同一库表的等待请求合为一轮，一次取得已发布前缀的 WAL 序号。开始取目标后到达的请求进入下一轮。不同表可独立等待发布，共享 WAL 会复用已同步的水位。不同库独立。状态命令的 sync_requests 和 sync_rounds 统计服务进程内的确认请求和表级确认轮数，不能直接当作硬盘刷写次数。

|表类型|构造函数|Scan 取值|
|---|---|---|
|float|client.Float|math.Float64frombits(p.Bits)|
|int|client.Int|int64(p.Bits)|
|bool|client.Bool|p.Bits != 0|
|string|client.String|p.Text，UTF-8 最长 64 KiB|

## 查询

```go
items, err := c.Latest(ctx, table, []string{"pump-01", "pump-02"})
page, err := c.Query(ctx, table, client.Query{
    Tag: "pump-01", Start: start, End: end,
    Op: "window", Fn: "avg", Every: "5m",
})
page, err = c.SQL(ctx, "plant",
    "SELECT COUNT(*) FROM temperature WHERE tag=$tag AND time >= $a AND time < $b",
    map[string]any{"tag":"pump-01", "a":strconv.FormatInt(start,10), "b":strconv.FormatInt(end,10)},
    client.Paging{})
```

上面是独立调用片段，每次先检查 err。Latest 最多 256 条测线。Page.Rows 和末值 Value 保留 JSON 原值，整数和计数用十进制字符串。翻页保持原请求，传入上页 NextCursor。SQL 用于只读 SELECT。详见[聚合、过滤和 SQL](local-query.md)。

原始大范围读用 `c.Scan(ctx, table, tag, start, end, callback)`。单测线、单快照、左闭右开、时间升序。每块最多 2048 行，文本累计达到 128 KiB 后提前发送。回调返回错误即停止。只有返回 nil 才能提交全量导出。中断时可能已经处理部分块，缺少结束记录或计数异常会返回 ErrIncomplete。重新发起 Scan 会取得新的快照。

扫描单独限 2 路，每路只排队一个已编码块，队列满等待最多 2 秒，单块网络写限 3 秒，扫描上下文 25 秒。超长任务可按时间切段，多段之间没有快照隔离。服务逐块检查权限，撤权前已发送的数据无法收回。内存表来源整理、磁盘 I/O 和等待引擎发布仍由引擎处理，网络缓冲限制不等于整次查询的总内存上限。

## 二进制协议

沿用数据端 Bearer 和错误 JSON。POST /api/v2/batches 使用 application/vnd.qv.batch，成功返回 JSON，核对 request_id 与响应头 X-Request-ID、outcome=durable、written 与输入点数。POST /api/v2/scan 使用 application/json，示例为 `{"db":"plant","table":"temperature","tag":"pump-01","start":"0","end":"1800000000000000000"}`。响应为 application/vnd.qv.batch。

QVB1 均为小端。字符串为 uint32 字节数加 UTF-8。顺序为四字节 ASCII QVB1、库名、表名、类型、uint16 行数 N、uint16 字典长度 D、D 个 tag 字符串、N 个从 0 开始的 uint16 字典下标、N 个 uint64 纳秒、N 个值。值为 uint64 原始位或字符串。布尔只允许 0 和 1。扫描每块前有 uint32 正文长度和 uint64 此前累计行数，最后发送长度 0 和总行数并结束响应。仅 HTTP 200 不能判断流已完成。

复测命令为 `go test -race ./internal/server ./internal/wire` 和 `go test ./internal/server -run '^$' -bench 'BenchmarkLocalBatch/write256/(TLS|binary)$' -benchtime=300x`。基准排除客户端构造请求体的时间，包含复用 TLS 连接、服务解析、引擎写入和每批数据库同步。
