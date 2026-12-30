# QV Server 的 HTTP 接口和时序 SQL

[服务端主方案](server-client.md) · [账号、安全与管理 API](server-security.md) · [OpenAPI 3.1 数据接口](openapi.yaml)

**协议评审稿，尚无运行中的服务。** OpenAPI 可先导入接口工具查看方法和样例。下文的地址、端口和响应是目标契约，示例假定保留期未启用。

## 1. 用户第一次使用

有浏览器就可以完成一次建库、写入、查询，不依赖命令行、Go 或数据库驱动。控制台由服务端内嵌提供，离线可用。

|步骤|操作|预期|
|---|---|---|
|部署管理员|在服务机打开 `https://localhost:8444/console`，通过本机初始化码创建管理员并登录|设置成功后初始化入口失效，外部仍不可连接|
|准备数据|在管理页创建 `plant` 库、无损浮点表 `temperature`。创建个人账号 `operator1`，仅授予此表读写权限|管理页可查看实际权限及来源限制，显示一次性激活码|
|数据用户|在 `https://localhost:8443/console` 激活账号并设置自己的密码，用账号密码登录|左侧只显示可访问库表，右侧能看表结构与时间单位|
|写入和查看|在录入页粘贴下文两行数据，点“提交”。在查询页选中测线并运行 SQL|看到持久化确认、两行结果、原始纳秒及趋势图，可复制请求到第三方程序|
|其他工作站|管理员显式开放数据地址和来源后，使用证书匹配的服务域名|只开放数据端口，无需暴露管理页面|

控制台显示当前账号、库、表、精度、时区和结果是否完整。默认只读编辑器。选中表时自动填入带测线和时间上下界的模板。写入、修改表结构或授权前显示目标、影响和确认按钮。只读账号即使绕过页面直接发包也无法写入。可停止长查询、分页预览，导出时须核对完整结束标记。请求复制功能用占位符替换凭据。

### 管理员看到的 SQL

实际执行通过本机 `POST /admin/v2/sql`，每次一条。表单封装为相同管理操作。创建用户、设置密码和发放密钥使用[专用接口](server-security.md)，不经过 SQL。

~~~sql
CREATE DATABASE plant
~~~

选中 `plant` 后执行，管理请求携带 `db`。表类型是测点值的类型，`tag` 和 `time` 固定存在，无需自行声明索引。

~~~sql
CREATE TABLE temperature (value FLOAT64) PRECISION 0
~~~

在管理页创建 `operator1` 后执行授权。示例中的 `revision` 由管理页从当前授权列表获取。

~~~json
{
  "sql": "GRANT SELECT, INSERT ON plant.temperature TO operator1",
  "revision": 3
}
~~~

撤销用 `REVOKE INSERT ON plant.temperature FROM operator1`，查看用 `SHOW GRANTS FOR operator1`。`CREATE TABLE counter (value INT64)` 等标量表复用引擎定义。结构表可在管理页定义字段，`ALTER TABLE devices ADD FIELD running BOOL` 仅追加可选字段，须提供表当前修订。首版没有 DROP、任意 DELETE、原地改字段类型或跨库事务。

## 2. 直接用 HTTPS

数据基址为 `https://localhost:8443/api/v2`。支持 HTTP/1.1 和 HTTP/2。请求体为 UTF-8 JSON，默认响应 `application/json`。所有示例可在图形化 HTTP 工具中填写。禁止 URL 内传口令、令牌或 SQL。路径和媒体类型有版本，响应增加可选字段时客户端应忽略不认识的字段。

### 登录

~~~http
POST /api/v2/login HTTP/1.1
Host: localhost:8443
Content-Type: application/json

{"username":"operator1","password":"<本人设置的密码>"}
~~~

成功返回 HTTP 200。以下令牌只是占位符。`expires_in` 单位为秒。首次激活可直接在页面完成，也可先向 `POST /api/v2/activate` 提交 `username`、`activation_code` 和 `password`，成功为 204，再登录。

~~~json
{"token_type":"Bearer","access_token":"<仅本次登录返回的令牌>","expires_in":900}
~~~

除激活和登录外，每次调用都须带 `Authorization: Bearer <令牌>`。受限机器密钥可以直接用于获准的数据操作。不要把长期密钥嵌入网页。控制台用当前页内存保存短会话。认证头采用 [Bearer 形式](https://www.rfc-editor.org/rfc/rfc6750.html)。

### 一批写入两点

~~~http
POST /api/v2/write HTTP/1.1
Host: localhost:8443
Authorization: Bearer <令牌>
Content-Type: application/json

{
  "db": "plant",
  "table": "temperature",
  "points": [
    {"tag":"pump-01","time":"2026-01-01T00:00:00.000000001Z","value":23.5},
    {"tag":"pump-01","time":"2026-01-01T00:01:00Z","value":24.5}
  ]
}
~~~

~~~json
{"request_id":"w_01","outcome":"durable","written":2}
~~~

一个请求只写一个库的一张表。整个请求完成校验后一次交给引擎，禁止中途拆成可能部分成功的多批。`written` 是已确认的输入行数。同一测线同一时间以后接收的值覆盖先前值，覆盖不增加可见点数。冲突时间按输入次序处理。写端仅接受成功状态、`outcome=durable` 且行数匹配的完整回执。批量持续采集优先用 gRPC Writer。

### 执行参数化 SQL

~~~http
POST /api/v2/sql HTTP/1.1
Host: localhost:8443
Authorization: Bearer <令牌>
Content-Type: application/json

{
  "db": "plant",
  "sql": "SELECT time, value FROM temperature WHERE tag = $tag AND time >= $start AND time < $end ORDER BY time LIMIT 100",
  "params": {
    "tag": "pump-01",
    "start": "2026-01-01T00:00:00Z",
    "end": "2026-01-01T00:05:00Z"
  }
}
~~~

~~~json
{
  "request_id":"q_01",
  "columns":[{"name":"time","type":"timestamp_ns"},{"name":"value","type":"float64"}],
  "rows":[["2026-01-01T00:00:00.000000001Z",23.5],["2026-01-01T00:01:00.000000000Z",24.5]],
  "next_cursor":null
}
~~~

以下为已登录数据页内的同源 JavaScript 示例。`token` 由登录结果传入，无需安装 SDK。完整应用应循环处理 `next_cursor`。

~~~javascript
async function readTemperature(token, tag, start, end) {
  const response = await fetch("/api/v2/query", {
    method: "POST",
    headers: {"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    body: JSON.stringify({db: "plant", table: "temperature", tag, start, end})
  })
  const body = await response.json()
  if (!response.ok) throw new Error(body.code || "HTTP " + response.status)
  return body
}
~~~

### 不写 SQL 也能用

|数据端路径|输入和用途|
|---|---|
|`POST /activate`、`POST /login`|一次性激活码设置密码，随后账号密码登录|
|`GET /me`、`POST /password`、`POST /logout`|查看本人、修改本人密码、撤销当前会话。改密会失效所有旧会话|
|`GET /capabilities`|实际开放的功能、请求字节上限、最大批次和查询页大小。对具体表仍须检查表级预算|
|`POST /write`|`db, table, points`，结构表另带 `revision`|
|`POST /latest`|`db, table, tags`，按输入顺序返回每条测线的状态与末值|
|`POST /query`|`db, table, tag, start, end`，默认查原始点。`op=aggregate` 加 `fn`，`op=window` 加 `fn, every`|
|`POST /sql`|`sql`、可选的 `params` 与数据库上下文。默认只读，写入另需 `mode=write`|
|`POST /queries/{id}/cancel`|取消本人的活动查询。断开连接也触发取消。不可用于撤销写入|

例如 `POST /latest` 的请求和响应如下。

~~~json
{"db":"plant","table":"temperature","tags":["pump-01","pump-02"]}
~~~

~~~json
{"request_id":"q_02","items":[
  {"tag":"pump-01","status":"found","time":"2026-01-01T00:01:00.000000000Z","value":24.5},
  {"tag":"pump-02","status":"not_found"}
]}
~~~

`empty` 表示测线已登记但没有可见点，`not_found` 表示尚未登记。引擎错误要报错，不能伪装成无数据。批量末值不承诺跨线原子快照。

例如 `POST /query` 按五分钟求平均。前述两点位于同一桶，结果为 24.0。

~~~json
{
  "db":"plant","table":"temperature","tag":"pump-01",
  "start":"2026-01-01T00:00:00Z","end":"2026-01-01T00:05:00Z",
  "op":"window","fn":"avg","every":"5m"
}
~~~

## 3. SQL 方言和执行计划

QV SQL 是针对现有时序模型的有界 SQL 子集。表内逻辑列为 `tag`、`time`、`value`。标签是测线名，时间精度为纳秒，值类型由表定义决定。首版通过 HTTPS 提交 SQL，不支持将 MySQL 客户端或 JDBC 驱动直接连入这些端口。

### 常用语句

下列各行可单独执行，`$tag`、`$start`、`$end` 按上例绑定。

~~~sql
SHOW DATABASES
SHOW TABLES
DESCRIBE temperature
SHOW SERIES FROM temperature LIMIT 100
SELECT time, value FROM temperature WHERE tag = $tag ORDER BY time DESC LIMIT 1
SELECT time, value FROM temperature WHERE tag = $tag AND time >= $start AND time < $end AND value > 24
SELECT COUNT(*), MIN(value), MAX(value), AVG(value) FROM temperature WHERE tag = $tag AND time >= $start AND time < $end
SELECT TIME_BUCKET('5m', time) AS bucket, AVG(value) AS mean FROM temperature WHERE tag = $tag AND time >= $start AND time < $end GROUP BY TIME_BUCKET('5m', time)
EXPLAIN SELECT time, value FROM temperature WHERE tag = $tag AND time >= $start AND time < $end
~~~

少量人工录入可通过 `POST /sql` 提交 INSERT。编辑器需切换为写入模式，调用方仍需 INSERT 权限，结果与 `/write` 使用同一种持久化回执。

~~~json
{
  "db":"plant","mode":"write",
  "sql":"INSERT INTO temperature (tag, time, value) VALUES ($tag, $at, $v)",
  "params":{"tag":"pump-01","at":"2026-01-01T00:06:00Z","v":25.0}
}
~~~

### 明确语义与成本

|语句|允许范围|执行方式|
|---|---|---|
|SHOW / DESCRIBE|只有 SHOW DATABASES 可省略 db。SHOW SERIES 返回已登记名称，可能含已过期测线|先过滤可见对象，分页读取目录。不得扫描测点或注册新 tag|
|有序范围|单表、单个 `tag = 值`、明确时间上下界。默认升序，支持列选择、别名和正整数 LIMIT|下推时间、测线、过滤和行数，在归并去重后输出。显式 LIMIT 限制整个逻辑结果|
|最近一点|精确匹配 `tag = 值 ORDER BY time DESC LIMIT 1` 且无其他过滤|走末值剪枝。其他降序形态在有反向迭代器前明确拒绝。不能先取最新一点再过滤掉它冒充“最新命中点”|
|全区间聚合|COUNT(*)、FIRST、LAST、MIN、MAX、SUM、AVG。除 COUNT 外参数为 value|同一条件多项统计使用一次 [Aggregate](../../tsdb/engine/query_aggregate.go)。不把原始点拉回 HTTP 层计算|
|窗口|`TIME_BUCKET('5m', time)`，SELECT 与 GROUP BY 桶宽必须相同，首版每个查询一种聚合|复用 QueryWindow，固定 UTC 纪元对齐，先裁剪请求区间，只输出非空桶。窗口中点数始终指过滤后行数|
|INSERT|单表、列顺序 `(tag,time,value)`，一组或多组 VALUES。显式 write 模式只允许 INSERT|先校验整批，再与 /write 走同一路径。禁止多语句和隐式建表|
|EXPLAIN|仅对已授权 SELECT|返回范围、测线数、执行算子、限制和可下推条件。不得执行查询、泄露路径或其他库统计|

- 关键词不区分大小写，标识符保留原拼写。特殊名称用双引号，字符串用单引号，内部引号加倍。数据 SQL 的库由 `db` 唯一指定，拒绝跨库限定名、`USE`、多语句、文件函数、系统命令、子查询、JOIN 和全库通配扫描。一次请求恰好一个语句，允许末尾一个分号。用结构化解析器建立语法树，禁止用正则猜语句类型或拼接 SQL。
- 处理顺序为验证会话 → 限制 SQL 字节、token 数和嵌套 → 解析动作和对象 → 检查权限 → 读取表定义、绑定值 → 生成与 JSON 同构的执行计划 → 限额与执行。`$name` 只绑定值，拒绝缺失、多余、类型错误或试图替换表名的参数。模板缓存如有必要，只缓存无凭据的语法树，每次复核权限和 schema 修订。参考 [InfluxDB 参数化查询](https://docs.influxdata.com/influxdb3/core/query-data/sql/parameterized-queries/)和 [OWASP 参数绑定](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html)。
- 时间及 tag 约束必须是顶层 AND 项。值条件支持 `= != < <= > >=` 和括号内的 AND、OR、NOT。布尔值只允许等于、不等于。整型条件不经 float64 中转。按 [Filter](../../tsdb/engine/query_filter.go) 的能力编译。结构字段路径须先检查定义，记录缺失或 null 时比较不命中，首版拒绝语义不明确的结构字段 NOT。动态或复合值比较在类型无法确定时拒绝。
- COUNT(*) 统计可见行，FIRST / LAST 按时间取原值。算术聚合只接收 Float、Int。MIN / MAX 保留整数精度，SUM / AVG 返回 float64，不承诺任意大整数精确求和。浮点 NaN 不参加算术聚合，仍计入 COUNT。空区间的全区间聚合返回一行，COUNT 为 `"0"`，其他值为 null。只有 NaN 的非空桶算术结果也为 null。当前 [bucketAgg.emit](../../tsdb/engine/query_aggregate.go) 无有效数时可能返回首值，接入前需明确传递有效数标志，不能把首值或默认零当成有效均值。
- 已知 tag 的空范围返回空行，未知 tag 的单线请求返回 `TAG_NOT_FOUND`。窗口行的第一个字段是桶起点，可能早于查询开始。`every` 为正整数加 `ns/us/ms/s/m/h/d`，一天固定 24 小时，检查乘法溢出。不做日历月、当地夏令时调整或隐式补点。
- 首版拒绝深 OFFSET、无限跨度及隐式逐表调用。多线实时读用 `/latest`。多线历史分组、任意降序、连续降采样和 SQL 驱动兼容待有明确场景时再扩展。能力列表未声明的语法返回明确错误，不静默退化成全表扫描。

## 4. 时间、值和边界

|类型|JSON 契约|
|---|---|
|时间|输入为带时区的 RFC 3339 字符串，最多 9 位小数，或十进制 Unix 纳秒**字符串**。输出统一 UTC 且保留 9 位。拒绝裸数字、负时间及超出 int64 范围的点，不猜秒或毫秒|
|整数|Int64、UInt64、COUNT 采用十进制字符串。`"9007199254740993"` 必须原样往返。页大小、修订号和单批行数采用有界 JSON 整数|
|浮点|有限普通值用 JSON 数字，最短往返格式。特殊位模式及负零用 `{"float_bits":"0x8000000000000000"}`，精度 0 按位保真。禁止裸 NaN 和 Infinity|
|Bool / String|布尔值用 true 或 false。文本用 UTF-8。对引擎既有非 UTF-8 字符串或 tag，首版 HTTP 明确报不可表示并提示走二进制接口，禁止静默替换|
|Unknown / Structure|动态标量用 `{"kind":"int64","value":"42"}` 等显式类型。结构值是字段对象，遗漏字段和显式 null 有别，写入时给出表修订。顶层 null 非法。未知或重复字段拒绝|

纳秒和大整数的表示参考 [RFC 8259 的互操作范围](https://www.rfc-editor.org/rfc/rfc8259.html)。解析时先保留数字原文再按列类型转换。拒绝重复键、无效 Unicode、尾随第二个 JSON 对象及未知请求字段。

`/query` 统一 `[start,end)`。SQL 按运算符原意，推荐 `time >= $start AND time < $end`。引擎及原生 gRPC Range 使用闭区间，适配层先判断空区间，再把非空半开区间转为 `[start,end-1ns]`。SQL 支持 `<=` 查询 int64 最大纳秒。严格大于和小于在上下界单独判空，禁止越界加减。相邻两个请求不能重复边界点。

## 5. 返回、分页和失败

### 有界 JSON 与流式导出

- 普通 JSON 在有界页内完成编码再发送。`columns` 含字段名、逻辑类型，`rows` 与列一一对应。`/query` 的原始行固定为 `time,value`，窗口为 `bucket,value,count`，全区间聚合列名为函数名。`/sql` 采用 SELECT 列序和别名。
- `page_size` 是单页上限，默认 1,000 行，还受返回字节限制。`next_cursor` 非空时重发相同请求并带 `cursor`。游标只保存续读位置、查询摘要、剩余 LIMIT、权限和表修订等有界状态。绑定原身份和查询，短期过期，不保留读取快照。下一页重新授权。续传按最后输出的时间或完整桶边界推进，目录按登记位置推进。迟到写、覆盖和过期可能改变后续结果，需要固定视图时只做一次受限流式查询。
- 长范围请求可用 `Accept: application/x-ndjson`，每行一个 JSON 对象，不能同时带分页参数。首版限定范围和窗口读。服务端先返回列定义、再按序输出块、最后返回行数。遇到错误以 error 结束或断流。客户端须同时验证序号、总行数、end 记录以及正常传输结束。只收到 HTTP 200 不能视为完整成功。参考 [ClickHouse 已发响应头后的失败情况](https://clickhouse.com/docs/concepts/features/connect-to-clickhouse/protocols/http)。

~~~jsonl
{"type":"start","request_id":"q_03","columns":[{"name":"time","type":"timestamp_ns"},{"name":"value","type":"float64"}]}
{"type":"block","seq":1,"rows":[["2026-01-01T00:00:00.000000001Z",23.5],["2026-01-01T00:01:00.000000000Z",24.5]]}
{"type":"end","blocks":1,"rows":"2"}
~~~

- 返回头 `X-Request-ID` 由服务端生成，供审计与取消。当 JSON 请求还没有响应头时，用浏览器 AbortController 断开。对流式读取可用 ID 另发取消，ID 不是授权凭据。结果块、慢读退出与扫描预算沿用[主方案第 7 节](server-client.md)。取消读不等于撤销写。
- 在反序列化前限制请求头、请求体大小、连接数和读写时限。首版拒绝压缩请求体。超额整批拒绝，不把半个请求交给引擎。慢传输占用计入同一主体预算。

### 错误和写入确认

错误体使用 [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html) 的 `application/problem+json`，追加稳定业务码、请求 ID 和写入结果。SQL 错误可附行列位置，禁止返回原始参数和内部路径。

~~~json
{"type":"about:blank","title":"Too Many Requests","status":429,"code":"WRITE_BUSY","request_id":"w_02","outcome":"rejected","detail":"写入准入超时，本批未接收"}
~~~

|状态|典型处理|
|---|---|
|400 / 415 / 422|JSON 或 SQL 语法、媒体类型、字段类型或不支持的语义。修正请求|
|401 / 403|重新验证身份或申请权限。登录失败统一提示，不暴露账号状态|
|404 / 409 / 410|已授权对象不存在、修订冲突、游标过期。刷新定义或重新查询|
|406|请求的响应格式不可用。在写入前拒绝不支持的 Accept|
|413 / 429|超出请求上限或触发限流。明确未接收后才可缩小批次或遵守 Retry-After 退避|
|500 / 503 / 504|内部错误、存储不可用、等待超时。结合 outcome 判定，禁止自动重放不确定写入|

`outcome=rejected` 仅表示服务端证明未接收，`unknown` 表示可能已接收。写入方发送后若断线、回执残缺或只收到网关错误，都按未知处理。请求 ID 只用于追踪，不提供幂等保证。禁止代理对写入自动重试。[HTTP 非幂等重试规则](https://www.rfc-editor.org/rfc/rfc9110.html) · [429 退避](https://www.rfc-editor.org/rfc/rfc6585.html)

## 6. 接入验收

- 只用浏览器执行首节流程，普通用户看不到管理功能。绕开界面向数据端发 DDL、跨库 SQL、写入混入只读模式，全部拒绝。撤权后旧游标和长流不能继续输出。
- 把同一批数据通过原生接口、HTTP 和 SQL 写入独立实例。逐点核对原始位、整数、缺失、null、重复覆盖、同一纳秒、空区间和窗口边界。验证含引号参数始终当作值处理。
- 为 SQL 和原生范围查询固定相同输入、预算和终点，记录实际扫描行、分配和 P99。EXPLAIN 和执行路径一致，限制不能通过分页反复重置。模拟慢下载与中途报错，验证没有成功假象和长期快照占用。
- 发布时从服务器实际路由复核 OpenAPI 和示例。首版只公布已交付能力。评审阶段的契约校验只能发现格式与样例错误，不能替代运行验收。
