# 本机 Server 的 HTTP 接口

[范围、聚合、窗口和 SQL 使用说明](local-query.md) · [Go SDK、持续写入和流式读取](go-sdk.md)

[启动和 qvctl 示例](local-server.md)适用于当前实现。下表只列可调用的接口。[完整设计](server-client.md)和 [OpenAPI 草案](openapi.yaml)还包含未交付的功能。

管理端 A 使用 `https://127.0.0.1:8444/admin/v2`，数据端 D 使用 `https://127.0.0.1:8443/api/v2`。信任管理员交付的 client.json 中的 Certificate，校验 IP 和证书。两端均要求 TLS 1.3，不支持跨域、代理转发头和 URL 参数。除二进制批写、二进制末值、二进制多测线查询（`application/vnd.qv.query`）和 QVS1 持续写入流（`application/vnd.qv.stream`）外，POST、PATCH、DELETE 以 UTF-8 JSON 对象作为正文，请求使用 `Content-Type: application/json`。GET 不传正文。除首次引导、激活和登录外都要发 `Authorization: Bearer <access_token>`。两端令牌不可互换。

## 首次使用

1. 按启动说明初始化并运行服务。向 A 发 `POST /bootstrap`，传 `{"setup_code":"本机文件里的码","username":"owner","password":"自选的长口令"}`。成功 204，初始化入口关闭。
2. 向 A 发 `POST /login`，传 `{"username":"owner","password":"刚设置的长口令"}`。后续管理操作使用返回的 access_token。
3. 向 A 发 `POST /users`，传 `{"username":"meter","kind":"service"}`。保存响应的 revision。向 A 发 `POST /grants`，例如 `{"username":"meter","db":"plant","table":"temperature","action":"insert","revision":2}`。将示例中的修订号换成刚收到的值。
4. 向 A 发 `POST /keys`，例如 `{"username":"meter","name":"gateway1","db":"plant","table":"temperature","action":"insert","days":30,"revision":3}`。使用新的修订号。access_token 仅随签发响应返回一次，妥善保管。
5. 向 D 发 `POST /write`，用机器密钥授权。正文示例为 `{"db":"plant","table":"temperature","points":[{"tag":"x","time":"1767225600000000001","value":23.5}]}`。该密钥不能读取末值。

## 账号和目录

|入口|请求|正文与结果|
|---|---|---|
|A|POST /bootstrap|一次性 setup_code、username、password|
|A、D|POST /activate|username、activation_code、password。管理员在 A 激活，个人账号在 D 激活。有效期一小时|
|A、D|POST /login|username、password。返回 token_type、access_token、expires_in|
|A、D|GET /me|当前主体的 id、username 和 kind|
|A、D|POST /logout|空对象，注销当前会话，成功 204。机器密钥不能注销|
|A、D|POST /password|current_password、new_password。成功 204，撤销该主体所有旧会话|
|A、D|GET /databases|管理员看到全部库，数据主体只看到授权范围|
|A、D|POST /list-tables|db。返回 tables，每张表含名称、类型、精度、修订和当前账号有效动作|
|A、D|POST /describe|db、table。返回一项 tables，包含 fields 和 partition|
|D|POST /write|db、table、points。返回 outcome 和 written|
|D|POST /batches|QVB1 二进制批写，返回持久化回执，见 [SDK 协议](go-sdk.md)|
|D|POST /stream|QVS1 持续双向二进制写入流（HTTP/2 + TLS 1.3），按序追加、累计持久确认，任何准入前拒绝均为流级 `StreamError(seq=S)` 并关闭流（`S` 保证未入引擎、`>S` 不再被服务端读取，`<S` 未获确认的批按未知处理），帧格式与客户端重放边界见 [SDK 协议](go-sdk.md)|
|D|POST /scan|单测线 JSON 请求，按块返回二进制数据和终止记录|
|D|POST /latest|db、table、tags。按输入顺序返回 items，status 为 found、empty 或 not_found。也支持 [SDK 二进制协议](go-sdk.md)|
|D|POST /query|JSON 查询；Content-Type 为 `application/vnd.qv.query` 时执行 QWQ1/QWR1 二进制多测线范围或窗口查询（窗口行按聚合实际类型编码 `kind`，`count` 为 int64）|

账号名限 1–64 个 ASCII 字母、数字、下划线、点和短横线。密码至少 15 个字符，最多 512 字节，保留原文，拒绝部分简单口令。每个入口每分钟最多 60 次口令相关请求，单账号每分钟最多 10 次，全实例最多同时进行两项口令校验。服务端仅在登录或密码操作时计算 Argon2id，使用独立随机盐、19 MiB、2 次迭代、并行度 1，参数参考 [OWASP 密码存储指南](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html)。会话按摘要查找，授权使用只读内存快照。写入在提交引擎前复核，已获准的批次继续完成同步，撤权不会回滚已接收数据。读结果回送前再次复核。

## 管理端专用

变更前可用 GET /status 取得安全修订 revision。权限、账号和密钥的变更使用这一全局修订。结构表追加字段则使用 describe 内的表修订。409 时刷新状态再确认操作。创建库、表或账号要求对象尚不存在。敏感操作要求最近五分钟登录。

|请求|正文与结果|
|---|---|
|GET /status|revision、账号数、密钥数和引擎资源统计|
|GET /audit|最近 512 条已记录的管理变更，含主体、操作、目标、Unix 秒和修订号|
|GET /users|列出账号 id、username、kind、enabled、pending|
|POST /users|username、kind。person 和 admin 返回一次性 activation_code，service 只能使用密钥|
|PATCH /users|username、enabled、revision。禁用清除本账号密钥、会话和激活码|
|DELETE /users|username、revision。不能删除自己，重建同名账号不继承授权|
|POST /reset|username、revision。仅限启用的 person，返回新激活码|
|POST /permissions|username。返回逐库和逐表授权来源|
|POST /grants、DELETE /grants|username、db、table、action、revision。整库授权要省略 table 并传 `"scope":"database"`。action 可为 select、insert、both|
|GET /keys|密钥 ID、所属账号、名称、范围、动作及到期 Unix 秒|
|POST /keys|username、name、db、table、action、days、revision。必须为 service 账号，单表且不能超出当前权限|
|DELETE /keys|id、revision，撤销单个密钥|
|POST /databases|db|
|POST /tables|db、table、kind。float 可附 precision，structure 可附 fields|
|POST /fields|db、table、revision、fields。追加结构字段，例如 `[{"name":"rpm","kind":"int"}]`|

## 错误和边界

[连接和请求上限、status 计数口径](local-server.md#负载与持久化观测)

- 响应头 X-Request-ID 对应 JSON 的 request_id。失败返回 application/problem+json。400 参数错误，401 身份无效，403 权限不足或要求近期登录，409 冲突，413 超限，415 类型错误，422 类型或密码策略不符合，429 繁忙（`BUSY` 附 `reason`：`inflight`、`queue_full`、`queue_timeout`；`QUOTA` 附 `user_quota`/`db_table_quota`），503 存储或安全状态不可用（库空闲关闭竞态返回 503 `DATABASE_CLOSING`），507 磁盘保护拒绝。
- 数据请求上限 1 MiB，控制请求 64 KiB。最多 4096 点或 256 个末值，末值响应的原始 tag 和字符串合计最多 1 MiB。读写支持 float、int、bool、string。授权按表控制，库级授权包含未来新表。管理 API 没有物理删除库表操作。
- 写入仅在返回 durable 且 written 等于输入点数时得到确认。请求超时、传输中断、缺失回执或 unknown 时不能盲目重放。DDL 先提交引擎，再记录管理审计，两者不在同一事务。若接口返回 COMMIT_UNKNOWN，先查目录和授权现状。
- 账号文件缺失、完整性校验失败或锚点库身份不符会阻止启动。恢复时必须使用同一份备份中的权限和数据。登录失败与普通读写未纳入持久审计。

## 运行检查

管理端根路径 GET /livez 和 GET /readyz 仅返回存活和就绪状态，均无需会话，成功 204，未就绪 503。其余管理操作仍需凭据。GET /admin/v2/status 增加 free_bytes、writes_blocked、certificate_expires（Unix 秒）、draining。GET /admin/v2/audit 的 events 记录持久管理事件，recent_access 包含最近 512 条内存认证及拒绝事件，重启清空。磁盘保护时写入和建库建表等请求可能收到 507 LOW_DISK，outcome=rejected。发生写入 I/O 故障时，第一批及其他已在途请求须按各自结果核对。503 WRITE_UNKNOWN 的 outcome=unknown。status 和 metrics 中的 recovery_required 列出当前进程需要恢复的库，新写入和表结构变更返回 503 RECOVERY_REQUIRED，outcome=rejected。操作步骤见[服务运维](server-operations.md)。

管理员可使用 GET /metrics、GET /disk、POST /stats、POST /cancel。请求体、指标口径、取消和权限限制见[资源限制与运行监控](server-monitoring.md)。
