# 在本机启动 qv-server

[范围、聚合、窗口和 SQL 使用说明](local-query.md) · [Go SDK、持续写入和流式读取](go-sdk.md) · [并发与恢复验收](server-acceptance.md)

服务有两个 HTTPS 入口。管理端 `127.0.0.1:8444` 管账号、密钥、授权和库表。数据端 `127.0.0.1:8443` 写入和读取。两端均只允许本机访问，管理员不能用管理会话读写点值。客户端按实例和端口分别保存会话。

[配置、健康检查、换证和离线恢复](server-operations.md)

[运行监控、配额与冷库回收](server-monitoring.md)

## 安装

在仓库根目录打开 PowerShell。将实例和临时凭据放在个人私有目录，Windows 下先确认父目录 ACL 只允许可信账号访问。不要把密码、激活文件、会话或私钥放入仓库或同步盘。

```powershell
go build -o ./bin/qv-server.exe ./cmd/qv-server
go build -o ./bin/qvctl.exe ./cmd/qvctl
$dir = Join-Path $HOME "qv-local"
./bin/qv-server.exe -init -dir $dir -db plant -table temperature -kind float
./bin/qv-server.exe -dir $dir
```

`-init` 只接受新目录，创建初始库和一张浮点或整数表后退出。后续启动只传 `-dir`。首次启动先监听管理端，完成初始化后才监听数据端。按 Ctrl+C 排空请求并关闭引擎。


## 第一次登录

另开一个 PowerShell 窗口。密码由终端隐藏输入，长度至少 15 个字符，最多 512 个 UTF-8 字节。不要把口令写进命令行参数。脚本可从受保护的标准输入传入，每行一个口令。

```powershell
$dir = Join-Path $HOME "qv-local"
$env:QV_PROFILE = Join-Path $dir "client.json"
$ctl = "./bin/qvctl.exe"
& $ctl bootstrap owner "$dir/setup.code"
& $ctl -admin login owner
& $ctl -admin status
& $ctl -admin databases
& $ctl -admin tables plant
```

初始化码限用一次，有效期 24 小时。初始管理员名可以自定。管理员只能管理，采集或看数据需创建另一个账号。

## 新建库表、给人授权

```powershell
& $ctl -admin db-create factory
& $ctl -admin table-create factory rpm int
& $ctl -admin table-create factory running bool
& $ctl -admin table-create factory note string
& $ctl -admin describe factory rpm
& $ctl -admin -out "$dir/operator.code" user-add operator person
& $ctl -admin grant operator plant temperature both
& $ctl -admin grant operator factory rpm select
& $ctl -admin permissions operator
```

把激活文件和信任的 client.json 单独交给本人。用户自己设置密码。示例在同一台机器上操作，实际使用不应给普通账号实例目录读取权限。

```powershell
& $ctl activate operator "$dir/operator.code"
& $ctl login operator
& $ctl me
& $ctl databases
& $ctl tables factory
& $ctl write pump-01 2026-01-01T00:00:00.000000001Z 23.5
'[{"tag":"pump-01","time":"1767225600000000002","value":24.5},{"tag":"pump-02","time":"1767225600000000002","value":19}]' | & $ctl batch
& $ctl latest pump-01 pump-02 pump-03
& $ctl -db factory -table rpm latest motor-01
```

前两次写入分别返回 `written=1` 和 `written=2`。查询按输入顺序返回 24.5、19 和 `not_found`。切换目标用 `-db` 和 `-table`。单点写不同类型时明确传 `-kind int|float|bool|string`。批量输入用 UTF-8 JSON 数组。整数写十进制字符串，例如 `"9007199254740993"`。布尔值用 true 或 false。时间接受非负 Unix 纳秒字符串或带时区的 RFC 3339。无损浮点可用 `{"float_bits":"0x8000000000000000"}` 表示负零。

## 采集器和权限变更

```powershell
& $ctl -admin user-add collector service
& $ctl -admin grant collector factory rpm insert
& $ctl -admin -out "$dir/collector.key" key-add collector meter01 factory rpm insert 30
& $ctl -key "$dir/collector.key" -db factory -table rpm -kind int write motor-01 1767225600000000003 2200
& $ctl -admin keys
& $ctl -admin revoke operator factory rpm select
& $ctl -admin disable collector
& $ctl -admin audit
```

- `select` 读，`insert` 写，`both` 读写。同测线同时间允许覆盖，写权限并非只追加。只有显式 `grant-db USER DB ACTION` 才会包含将来创建的表。库和表授权取并集，撤销一项不抵消另一项。用 `revoke-db` 撤销库级授权。
- 机器密钥限定单表、动作、1 到 365 天，有效权限还受所属账号当前授权限制。轮换时先用新名字签发、切换客户端，再 `key-delete ID`。暂时撤权后重新授权会让未过期的匹配密钥重新可用，永久撤销请删除密钥。禁用账号会销毁它的全部密钥。
- 管理员用 `users`、`enable USER`、`disable USER`、`user-delete USER` 管理账号，不能禁用或删除自己。用 `-out FILE reset USER` 撤销个人密码和会话并发出新激活码。新管理员通过 `user-add NAME admin` 创建，激活时带 `-admin`。所有一次性凭据输出均要求新文件。
- `password` 输入当前和新口令，`logout` 注销当前会话。两端分别登录，15 分钟绝对期限，10 分钟空闲期限。敏感管理操作要求 5 分钟内登录。会话文件默认在用户配置目录下的 qvctl 子目录，多账号可用 `-session FILE` 分开存放。重启后须重新登录。
- 管理员停服后可执行 `qv-server -dir DIR -renew-setup -out FILE` 重新生成尚未完成初始化的引导码，或 `qv-server -dir DIR -recover-admin NAME -out FILE` 重置已启用的管理员。重启后分别使用 bootstrap 或 `-admin activate`。只能在持有实例独占锁和目录权限的主机上操作。
- 结构表用 `table-create DB TABLE structure fields.json`，追加字段用 `fields-add DB TABLE REVISION fields.json`。字段示例为 `[{"name":"rpm","kind":"int"}]`。浮点表可在类型后传 0–19 的精度。类型 unknown 和 structure 目前仅支持定义管理。

## 不装 CLI

[HTTP 管理与账号接口](local-http.md)给出了完整路径和请求体。应用只信任 client.json 中的 Certificate，向 `https://127.0.0.1:8443/api/v2` 发请求。使用登录返回的 access_token 或本表机器密钥，设置 `Authorization: Bearer <token>` 和 `Content-Type: application/json`。不要关闭证书校验。

**POST /api/v2/write**

```json
{"db":"plant","table":"temperature","points":[{"tag":"pump-01","time":"1767225600000000003","value":25.5}]}
```

**POST /api/v2/latest**

```json
{"db":"plant","table":"temperature","tags":["pump-01","pump-02"]}
```

每次请求最多 1 MiB，单次写入最多 4096 点，查询最多 256 个 tag，非空 tag 最长 4096 字节。普通写入和二进制批写共用 8 个处理名额和 16 个总在途名额，末值查询独立 4 个，范围查询和 SQL 共用 4 个，长流式扫描单独 2 个，超限策略见下文。校验完成后才调用引擎，表写入、发布和目标 WAL 同步都成功才回执。仅在收到 durable 且 written 匹配时确认成功。连接断开、回执缺失或 unknown 时可能已有数据落盘，先核对数据，CLI 不自动重试。request_id 只用于定位请求，不提供去重。

## 部署边界

-db、-table、-kind、-port 和 -admin-port 只在 -init 时有效。启动已有实例时读取 client.json。该文件不接受令牌或其他未知字段。

实例目录包含 server-*.key、security.key、security.bin 和 data/，需要整体保护和备份，不能单独回滚权限文件。security.bin 记录带校验的权限快照及最近 512 条管理变更，不含明文口令或令牌。拿到整个目录的本机管理员能够直接访问数据。CLI 登录会话和发出的服务密钥是敏感文件。

当前仅开放本机。TLS 证书有效期一年，支持离线换证。尚未实现远程网段准入、自动换证、gRPC、跨实例认证、强制多因素、审计外送或库表物理删除。同一库表可合并持久化确认，查询逐个 tag 执行。未做长期生产负载验收。完整规划见[服务端设计](server-client.md)。

### 负载与持久化观测

数据端最多同时保留 128 个 TCP 连接，管理端另有 16 个。计数包含 TLS 握手和空闲连接，超出上限的新连接在握手前关闭。每条 HTTP/2 连接最多并发 32 条流。应用应长期复用 Client，避免按点新建客户端。普通写入和二进制批写从准入到返回合计最多 16 笔。读取请求体、鉴权、解码和送入引擎最多并行 8 笔。引擎接收后立即让出处理名额，等待持久化和返回回执期间继续占用总名额。处理名额用完且总名额还有空余时，最多排队 8 笔，等待上限 250 毫秒。SQL 写入沿用查询限流。等待发生在应用读取和解码请求体之前，取消会释放排队名额。排队超时、队列满或其他请求名额用完会收到 429。握手前关闭不会有 HTTP 状态码。

两个长扫描名额都占用时，扫描可临时借用范围查询和 SQL 的空闲名额，最多借用两个。此时先读取一个块，结果不超过 2,048 行且字符串值合计不超过 128 KiB 才返回。需要第二块时在发送数据前返回 429，不返回截断结果。借用期间仍按扫描计入账号、库表配额。

使用管理账号执行 `qvctl -admin status`。同一服务进程中取两个样本，用差值观察负载。以下时间为累计经过时间，包含调度等待，多个并发调用可以重叠。

|指标差值|含义|
|---|---|
|sync_requests / sync_rounds|每轮同表同步平均承接的确认数。轮数与底层硬盘实际刷写次数不同|
|write_append_ns / sync_requests|每次进入确认阶段前，组装引擎点数组和调用批量写入的平均纳秒数|
|sync_publish_ns / sync_rounds|每轮取得目标表已发布序号的平均耗时，单位纳秒，包含在 sync_round_ns 中|
|sync_wait_ns / sync_requests|每次等待持久化确认的平均纳秒数，含等待发布、排队和唤醒|
|sync_round_ns / sync_rounds|每轮等待发布及同步目标 WAL 的平均纳秒数。不同表可能重叠，若日志水位已经覆盖目标可以直接完成。该时间包含在请求等待中|

计数与耗时独立采样，短窗口可能跨越正在执行的请求。分母为零时跳过该项。同步失败也会计入轮数。同表先合批再取目标，发布失败也会计入 sync_requests。成功吞吐应按客户端收到的 durable 计算。
