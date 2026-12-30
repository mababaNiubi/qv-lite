# 范围、聚合、窗口与 SQL

先按[安装和账号示例](local-server.md)完成登录。下例使用数据账号，已设置 QV_PROFILE，目标为 plant.temperature。仅查数据需要 select，写入需要 insert。管理账号在独立端口登录。

## qvctl

```powershell
$ctl = "./bin/qvctl.exe"
$start = "2026-01-01T00:00:00Z"
$end = "2026-01-02T00:00:00Z"
& $ctl -db plant -table temperature range pump-01 $start $end
& $ctl aggregate pump-01 $start $end avg
& $ctl window pump-01 $start $end max 5m
& $ctl sql "SELECT value FROM temperature WHERE tag='pump-01' ORDER BY time DESC LIMIT 1"
& $ctl sql "SELECT COUNT(*), AVG(value) AS mean FROM temperature WHERE tag='pump-01' AND time >= '$start' AND time < '$end'"
```

参数放在命令前。range、aggregate、window 使用 client.json 默认库表，可用 -db、-table 覆盖。SQL 只从 -db 或配置取库名，表名在语句中指定。脚本中处理不可信输入时用参数文件，禁止把值拼到 SQL。

```powershell
'{"tag":"pump-01","start":"2026-01-01T00:00:00Z","end":"2026-01-02T00:00:00Z"}' | Set-Content -Encoding ascii params.json
& $ctl -params params.json sql 'SELECT time,value FROM temperature WHERE tag=$tag AND time >= $start AND time < $end AND (value > 25 OR value < 10) LIMIT 100'
& $ctl -params params.json sql 'SELECT TIME_BUCKET(''5m'',time) AS bucket,AVG(value) AS mean FROM temperature WHERE tag=$tag AND time >= $start AND time < $end GROUP BY TIME_BUCKET(''5m'',time)'
```

支持通过 stdin 传入 SQL。写入需使用 insert 命令。成功回执与批量写入一致，失败不要自动重试。

```powershell
& $ctl insert "INSERT INTO temperature(tag,time,value) VALUES ('pump-01','1767225600000000001',23.5),('pump-01','1767225600000000002',24)"
$p = & $ctl -page-size 100 range pump-01 $start $end | ConvertFrom-Json
if ($p.next_cursor) {
  & $ctl -page-size 100 -cursor $p.next_cursor range pump-01 $start $end
}
```

## HTTP 数据端

基地址为 `https://127.0.0.1:8443/api/v2`。发送 POST、application/json 和 Bearer 凭据，信任实例证书。以下各行是一次独立请求的正文。

**/query**

```json
{"db":"plant","table":"temperature","tag":"pump-01","start":"0","end":"1800000000000000000","page_size":100}
{"db":"plant","table":"temperature","tag":"pump-01","start":"0","end":"1800000000000000000","op":"aggregate","fn":"avg","filter":{"op":">","value":20}}
{"db":"plant","table":"temperature","tag":"pump-01","start":"0","end":"1800000000000000000","op":"window","fn":"max","every":"5m"}
```

**/sql**

```json
{"db":"plant","sql":"SELECT time,value FROM temperature WHERE tag=$tag AND time >= $start AND time < $end ORDER BY time LIMIT 200","params":{"tag":"pump-01","start":"0","end":"1800000000000000000"},"page_size":100}
{"db":"plant","mode":"write","sql":"INSERT INTO temperature(tag,time,value) VALUES ($tag,$at,$v)","params":{"tag":"pump-01","at":"1767225600000000003","v":24.5}}
```

读响应包含 request_id、columns、rows、next_cursor。原始值为 time、value，窗口为 bucket、value、count，SQL 按投影和 AS 别名排列。时间为 UTC 纳秒，整数和计数为十进制字符串，特殊浮点沿用 float_bits。整型写入用字符串或单引号字面量。空聚合 count 为 "0"，其余为 null。未知测线返回 404。

## 查询语义

- 范围使用左闭右开区间。SQL 必须指定单测线和时间上下界，按运算符处理边界。最近一点只支持精确的 ORDER BY time DESC LIMIT 1，不允许附加时间和值条件。
- count(*)、first、last、sum、avg、min、max 直接使用引擎。多项全区间统计共享一次扫描。first、last 按时间取值。min、max 对整数保持精度。sum、avg 用 float64，算术聚合仅适用于数值表。NaN 计入总点数，算术统计跳过，只有 NaN 的桶算术结果为 null。
- 窗口仅输出非空桶，按 Unix 纪元对齐。桶起点可早于 start，只统计区间内满足条件的点。宽度为正整数加 ns、us、ms、s、m、h 或 d。SQL 每个窗口查询一种聚合，投影和分组桶宽须一致。
- 值过滤支持 =、!=、<、<=、>、>=。布尔仅允许等于和不等于。SQL 中时间和 tag 只能作为顶层 AND 条件，值表达式允许括号、AND、OR、NOT。最多 12 层、64 个表达式节点。参数名使用小写字母、数字及下划线，不以数字开头。只绑定值，缺少、多余或类型不匹配均失败。
- 标识符保留拼写，特殊名称用双引号，字符串用单引号，内部引号写两次。只允许一个语句，不支持注释、联表、子查询、OFFSET、任意降序和跨库 SELECT。EXPLAIN SELECT 返回逻辑操作和限制。SHOW DATABASES、SHOW TABLES、DESCRIBE temperature 复用按权限过滤的目录响应。SHOW SERIES FROM temperature LIMIT 100 返回无序登记名，必须有 1–1000 的限制，可能包含已无可见点的测线。

## 管理 SQL

仅限 `POST https://127.0.0.1:8444/admin/v2/sql`，凭据使用管理员会话。正文示例为 `{"db":"plant","sql":"CREATE TABLE counter (value INT64)"}`。沿用管理接口的近期登录、授权修订、审计和冲突处理规则。管理 SQL 不允许读写点值。

```powershell
& $ctl -admin sql "CREATE DATABASE archive"
& $ctl -admin -db archive sql "CREATE TABLE meter (value FLOAT64) PRECISION 0"
$rev = (& $ctl -admin status | ConvertFrom-Json).revision
& $ctl -admin -db archive -revision $rev sql "GRANT SELECT, INSERT ON archive.meter TO operator"
& $ctl -admin sql "SHOW GRANTS FOR operator"
```

撤权使用 REVOKE INSERT ON archive.meter FROM operator。支持 FLOAT64、INT64、BOOL、STRING。ALTER TABLE devices ADD FIELD running BOOL 需要结构表修订号。账号和密钥仍走独立管理接口。无 DROP 或 DELETE。

## 资源和续页

查询与数据写入分开准入，/query 和数据 /sql 共用 4 个并发名额，超限返回 429。请求不超过 64 KiB，SQL 不超过 32 KiB 和 4096 个词法单元。每次最多 16 个投影，默认每页 1000 行，最多 4096 行，字符串表最多 16 行，字符串原文合计受 1 MiB 限制。范围和窗口多读取一条判断是否有下一页。全区间聚合最多 100 万个匹配点。范围和窗口限制返回点或桶数，不限制底层扫描点数。5 秒为引擎协作取消预算，无法强制中断系统 I/O 或发布等待。

续页发送相同请求并添加 cursor，沿用原凭据和 page_size。每页重新鉴权，游标签名绑定查询、表身份、凭据和权限修订，5 分钟过期。变更授权或管理修订后可能返回 410，需重新开始。LIMIT 约束所有页合计。游标不持有读快照，按上页预读的下一条时间或桶边界恢复，期间补写、覆盖和过期可能改变结果。当前仅有界 JSON 分页，未提供流式导出。
