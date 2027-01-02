# 09. 二进制线协议与本地接入配置

[← 查询、快照与对外 API](08-engine-query-api.md) · [返回总目录](README.md) · [服务端骨架、安全、配额与运维 →](10-server-core-and-security.md)

## 文件清单

| 文件 | 总行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [internal/localapi/profile.go](../../internal/localapi/profile.go) | 136 | 定义并严格加载 `client.json`（端口、表信息、自签 Ed25519 证书），生成私钥文件名 | 必精读 |
| [internal/wire/batch.go](../../internal/wire/batch.go) | 269 | `QVB1` 批写列式编码、池化 scratch、零拷贝按偏移读取视图 `View` | 必精读 |
| [internal/wire/latest.go](../../internal/wire/latest.go) | 164 | `QVL1` / `QVR1` 最新值点查协议（含 0/1/2 三态和 JSON 标量换算） | 必精读 |
| [internal/wire/query.go](../../internal/wire/query.go) | 363 | `QWQ1` / `QWR1` 多序列范围查询与窗口聚合协议（含 `flags` 类型码与空值占位） | 必精读 |
| [internal/wire/stream.go](../../internal/wire/stream.go) | 62 | HTTP/2 全双工写入流的 16 字节帧头编解码（注释里称 `QVS1`） | 必精读 |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

这两个包只干两件非常具体的事：`internal/localapi` 管“客户端怎么找到本机服务端并钉死 TLS 证书”，`internal/wire` 管“客户端和服务端在 HTTP/2 请求体里怎么省字节、省分配地传二进制数据”。

为什么不直接用 JSON？举个例子：一批 4096 行浮点数测点，tag 全是 `"boiler.temp.01"`。走 JSON 每行都要重复一遍字段名、引号和十进制数字字符串，还要走一遍反射或 `strconv`；走 `QVB1`，tag 在字典里只存一次，后面每行只剩 `2B` tag 索引 + `8B` 时间戳 + `8B` 原始 float64 位模式。

更重要的是依赖边界。这个仓库用 `go list` 直接核对过依赖：

- `internal/localapi` 只依赖 14 个 Go 标准库包。
- `internal/wire` 只依赖 Go 标准库 + `internal/localapi`（唯一用到的外部符号是 `localapi.MaxTags = 256`）。
- `client` SDK 的全部非标准库依赖只有 `internal/localapi` 和 `internal/wire`，完全没有拉入 `tsdb` 或 `variant`。

```mermaid
flowchart LR
    SDK["client/ (Go SDK)"] --> LOCAL["internal/localapi (profile.go)"]
    SDK --> WIRE["internal/wire (batch/latest/query/stream)"]
    WIRE --> LOCAL
    SRV["internal/server/ (HTTP/2 处理)"] --> WIRE
    SRV --> LOCAL
    SRV --> TSDB["tsdb/ & variant/ (存储引擎)"]
    CLI["cmd/qv-server & cmd/qvctl"] --> LOCAL
```

也就是说，外部 Go 业务程序只 `import "github.com/mababaNiubi/qv-lite/client"` 时，编译器不会把整个时序存储引擎打进它的二进制里。所有传给引擎的点切片转换（比如 `tsdb.Point`、`tsdb.IntPoint`）都留在了服务端 [internal/server/data.go:221-269](../../internal/server/data.go#L221-L269) 和 [internal/server/querybin.go:84-289](../../internal/server/querybin.go#L84-L289)。

---

## 二、先拆最容易看晕的雷

### 雷 1：魔数不统一，`QVS1` 甚至压根没写魔数

第一次翻 `internal/wire`，十有八九会被几个名字带偏：

| 协议 | Content-Type | 请求魔数 | 响应魔数 | 单体上限 | 容易踩的坑 |
| --- | --- | --- | --- | --- | --- |
| 批写 | `application/vnd.qv.batch` | `QVB1` | 无（HTTP 状态码） | `MaxBytes` = 1 MiB | 行数上限 `MaxRows = 4096` |
| 最新值 | `application/vnd.qv.latest` | `QVL1` | `QVR1` | 请求 1 MiB / 响应 `MaxLatestBytes` = 1,056,800 B | 响应比 1 MiB 多 `32*256+32 = 8224 B` |
| 范围/窗口查询 | `application/vnd.qv.query` | **`QWQ1`** | **`QWR1`** | 请求 1 MiB / 响应 `MaxQueryReplyBytes` = 4 MiB | **不是 `QVQ1`**！第二位是 `W` |
| 全双工写入流 | `application/vnd.qv.stream` | **无魔数** | **无魔数** | 单帧 payload `MaxBytes` = 1 MiB | 注释和错误叫 `QVS1`，线上只发 16B 帧头 |

所有整数和浮点位模式统一使用**小端序**（[batch.go:20](../../internal/wire/batch.go#L20)：`var le = binary.LittleEndian`）。所有字符串统一是 **`Str` 编码**：`4B uint32 LE 长度 + UTF-8 字节`。

### 雷 2：4 套二进制协议的精确逐字节布局

下面所有长度、偏移和范围都来自源码实现。

#### (1) `QVB1` 批写格式（[batch.go](../../internal/wire/batch.go)）

```text
+-------------------------------------------------------------------+
| 0..3   | "QVB1"            | 4B ASCII 魔数                        |
+--------+-------------------+--------------------------------------+
| 4..    | db   (Str)        | uint32 LE len + UTF-8, 1..4096 B     |
| ...    | table (Str)       | uint32 LE len + UTF-8, 1..4096 B     |
| ...    | kind (Str)        | "float"|"int"|"bool"|"string", <=8 B |
+--------+-------------------+--------------------------------------+
| +0..1  | rowCount  (n)     | uint16 LE, 1..MaxRows (4096)         |
| +2..3  | dictSize  (d)     | uint16 LE, 1..n                      |
+--------+-------------------+--------------------------------------+
| dict   | tag[0..d-1] (Str) | d 个 Str, 每个 1..4096 B, 非空       |
+--------+-------------------+--------------------------------------+
| cols   | tagID[0..n-1]     | n * uint16 LE (2n B), 每项 < d       |
| (10nB) | time[0..n-1]      | n * int64  LE (8n B), 每项 >= 0      |
+--------+-------------------+--------------------------------------+
| values | float/int/bool:   | n * uint64 LE (8n B), bool 限 0 或 1 |
|        | string:           | n 个 Str, 每个 0..MaxText (65536 B)  |
+-------------------------------------------------------------------+
总字节数校验: 1 <= total <= MaxBytes (1 << 20 = 1,048,576 B)
```

把 `tagID` 和 `time` 紧挨着放在 `cols`（总长 `10*n`）里，解析完后 `View` 不复制数值字节，直接用切片偏移按行读：
- 第 `i` 行 `tagID` 偏移：`columns[2*i : 2*i+2]`
- 第 `i` 行 `time` 偏移：`columns[2*n+8*i : 2*n+8*i+8]`
- 第 `i` 行数值偏移：`values[8*i : 8*i+8]`

#### (2) `QVL1` 请求与 `QVR1` 响应（[latest.go](../../internal/wire/latest.go)）

`QVL1` 请求（总长 `<= MaxBytes` = 1 MiB）：

```text
+------------------------------------------------------------------+
| 0..3   | "QVL1"            | 4B ASCII 魔数                       |
| 4..    | db   (Str)        | 1..4096 B                           |
| ...    | table (Str)       | 1..4096 B                           |
| +0..1  | tagCount (n)      | uint16 LE, 1..localapi.MaxTags(256) |
| ...    | tag[0..n-1] (Str) | n 个 Str, 每个 1..4096 B            |
+------------------------------------------------------------------+
末尾必须刚好读完 (len(r) == 0)。
```

`QVR1` 响应（总长 `<= MaxLatestBytes` = `1048576 + 32*256 + 32` = `1,056,800 B`）：

```text
+------------------------------------------------------------------+
| 0..3   | "QVR1"            | 4B ASCII 魔数                       |
| 4..    | kind (Str)        | 与预期表 kind 相等, <=8 B           |
| +0..1  | tagCount (n)      | uint16 LE, 必须等于请求 len(tags)   |
+------------------------------------------------------------------+
随后按请求顺序重复 n 条记录:
  status == 0 ("not_found"):
  +-------------------+--------+
  | tag (Str)         | 0x00   |  (无时间和值)
  +-------------------+--------+

  status == 1 ("empty"):
  +-------------------+--------+
  | tag (Str)         | 0x01   |  (无时间和值)
  +-------------------+--------+

  status == 2 ("found"):
  +-------------------+--------+------------------+----------------+
  | tag (Str)         | 0x02   | time (int64 LE)  | value          |
  +-------------------+--------+------------------+----------------+
                                 >= 0, 8B           string: Str(<=64KiB)
                                                    其他:   uint64 LE (8B)
                                                    (bool 限 0 或 1)
```

每条 `QVR1` 记录都会把 `tag` 原样回显出来，解析器逐条比对 `name == tags[i]`，错序就报错。

#### (3) `QWQ1` 查询请求与 `QWR1` 响应（[query.go](../../internal/wire/query.go)）

`QWQ1` 请求（总长 `<= MaxBytes` = 1 MiB）：

```text
+---------------------------------------------------------------------+
| 0..3   | "QWQ1"            | 4B ASCII 魔数 (注意不是 QVQ1!)         |
| 4..    | db   (Str)        | 1..4096 B                              |
| ...    | table (Str)       | 1..4096 B                              |
| ...    | op (Str)          | "range" 或 "window", <=16 B            |
| ...    | fn (Str)          | range 必须为 ""; window 限 7 个聚合名  |
+--------+-------------------+----------------------------------------+
| +0..7  | width (int64 LE)  | 窗口宽度 (ns); window 模式必须 > 0     |
| +8..15 | start (int64 LE)  | 闭区间起点, 必须 >= 0                  |
| +16..23| end   (int64 LE)  | 开区间终点, 必须 > start               |
| +24..27| limit (uint32 LE) | 每序列行数上限, 1..MaxQueryRows(16384) |
| +28..29| tagCount (uint16) | 1..localapi.MaxTags (256)              |
+--------+-------------------+----------------------------------------+
| ...    | tag[0..n-1] (Str) | n 个 Str, 每个 1..4096 B               |
+---------------------------------------------------------------------+
固定 30B 数值头: width(8) + start(8) + end(8) + limit(4) + tagCount(2)
7 个合法聚合名: count, first, last, avg, sum, min, max
```

`QWR1` 响应（总长 `<= MaxQueryReplyBytes` = 4 MiB）：

```text
+---------------------------------------------------------------------+
| 0..3   | "QWR1"            | 4B ASCII 魔数                          |
| 4..    | tableKind (Str)   | 源表类型, 必须与请求预期 kind 一致     |
| +0..1  | groupCount (u16)  | 必须等于请求 len(tags)                 |
+---------------------------------------------------------------------+
随后按请求顺序重复 groupCount 组 (注意: 不回显 tag 名!):
+--------+-------------------+----------------------------------------+
| +0     | status (uint8)    | 0=QueryStatusOK, 1=QueryStatusMissing  |
| +1..4  | rowCount (u32 LE) | 0..16384; status==1 时必须为 0         |
+--------+-------------------+----------------------------------------+
  若是 range 行 (重复 rowCount 次, ts 严格递增):
  +------------------+------------------------------------------------+
  | ts (int64 LE)    | value (string: Str<=64KiB; 其他: 8B uint64 LE) |
  +------------------+------------------------------------------------+

  若是 window 行 (重复 rowCount 次, start 严格递增):
  +------------------+------------------+---------+-------------------+
  | start (int64 LE) | count (int64 LE) | flags   | value             |
  | 8B, >= 0         | 8B, >= 0         | 1B      | 按 flags 高4位解析|
  +------------------+------------------+---------+-------------------+
```

#### (4) `QVS1` 16 字节流帧头（[stream.go](../../internal/wire/stream.go)）

```text
 0        1        2        3        4..11 (8B LE)      12..15 (4B LE)
+--------+--------+--------+--------+------------------+--------------+
|  typ   |  ver   |  0x00  |  0x00  |   seq (uint64)   |  n (uint32)  |
+--------+--------+--------+--------+------------------+--------------+
  1=Data   固定 1   保留, 必须全 0    帧序号/累积ACK     payload 字节数
  2=Ack                                                  (紧跟 n 字节)
  3=Error
  4=Ping
```

四种帧对 payload 长度 `n` 的校验并不一样（看清 `ReadStreamHeader` 和服务端谁多拦了一刀）：

| `typ` 常量 | 值 | `ReadStreamHeader` 允许的 `n` | 上层额外限制 |
| --- | ---: | --- | --- |
| `StreamData` | `1` | `1 .. MaxBytes` (1..1 MiB) | payload 为一帧完整 `QVB1` 批写；`seq` 从 1 严格递增 |
| `StreamAck` | `2` | 必须 `== 0` | `seq` 为已持久化的累积最大序号 |
| `StreamError` | `3` | `0 .. MaxBytes` | 服务端 [stream.go:67-81](../../internal/server/stream.go#L67-L81) 填入 `problemJSON` |
| `StreamPing` | `4` | `0 .. MaxBytes` | 服务端 [stream.go:498-501](../../internal/server/stream.go#L498-L501) 额外要求 `n == 0` |

### 雷 3：`QWR1` 窗口行的 `flags` 字节与空值占位

窗口聚合时，结果类型不一定等于源表类型。比如在 `string` 表上跑 `count`，结果是 `int64`；在 `int` 表上跑 `avg` 或 `sum`，结果可能是 `float64`。所以 `QWR1` 头里的 `tableKind` 只是校验源表，每行实际的值编码要看 `flags`：

```text
flags (1 字节, bit 7 为最高位):
  bit 7..4        bit 3..1        bit 0
 +---------------+---------------+-------+
 |  value type   |   reserved    | null  |
 +---------------+---------------+-------+
   flags >> 4      flags & 0x0e    flags & 0x01
   1 = int (8B)    必须全为 0      1 = QueryNullFlag
   2 = float (8B)
   3 = bool (8B)
   4 = string (Str)
```

两个极容易看漏的点：
- **Null 行不省 payload**：就算 `null == true`，后面依然要带完整的值字段。`float` 会被写死成 `NaN` 位模式（8B），`int`/`bool` 会被写死成 `0`（8B），`string` 依然跟一个 `Str`（4B 长度 + 内容）。
- **注释写 `bits 4..6`，代码直接 `flags >> 4`**：只要 `bit 7` 置 1，`flags >> 4` 就是 8..15，`ValueTypeKind` 返回 `""`，最终同样会被拦截。

### 雷 4：`Profile` 和 `wire` 的 `Kind` 范围不一致

`internal/localapi/profile.go` 校验 `Kind` 只接受 `"float"` 或 `"int"`（第 79 行和第 132 行），不接受 `"bool"` 和 `"string"`。而 `internal/wire/batch.go` 的 `ValidKind` 接受 `"float"`、`"int"`、`"bool"`、`"string"` 全部四种。

原因很现实：`client.json` 描述的是服务初始化时创建的那张默认表，而后续建表接口可以再建 `bool`/`string` 表，数据线协议当然要覆盖四种。别以为 `profile.go` 里写着两类就代表引擎只支持两类。

另外 `localapi` 定义了 `MaxBody = 1 << 20`、`MaxPoints = 4096`、`MaxTags = 256`，`wire` 又各自独立定义了 `MaxBytes = 1 << 20` 和 `MaxRows = 4096`，只有 `MaxTags` 直接复用了 `localapi.MaxTags`。

---

## 三、逐文件精读

建议按 **profile → batch → latest → query → stream** 的顺序读，先看配置与共享类型，再看协议，最后看流帧封装。

### 1. [internal/localapi/profile.go](../../internal/localapi/profile.go)（136 行）

#### 职责与上下游
负责本机 HTTPS 接入配置文件 `client.json` 的生成、命名约定和严格反序列化。上游是 `cmd/qv-server`（初始化、启动、证书轮换、备份检查）和 `cmd/qvctl`，以及 `client.Open`（加载 `client.json` 并钉死服务端自签证书）。

#### 常量与核心结构体

| 符号 | 行号 | 值 / 字段 | 说明 |
| --- | --- | --- | --- |
| `MaxBody` | [profile.go:23](../../internal/localapi/profile.go#L23) | `1 << 20` (1 MiB) | `qvctl` 等本地工具的请求体上限 |
| `MaxPoints` | [profile.go:24](../../internal/localapi/profile.go#L24) | `4096` | 本地工具单批点数上限 |
| `MaxTags` | [profile.go:25](../../internal/localapi/profile.go#L25) | `256` | 被 `internal/wire` 直接引用的单次多 tag 上限 |
| `Profile` | [profile.go:27-32](../../internal/localapi/profile.go#L27-L32) | `DB, Table, Kind string`；`Port, AdminPort uint16`；`KeyID string`；`Certificate string` | 无 struct tag，JSON 键名就是导出字段名；**故意没有 Token 和私钥字段** |

#### 核心函数逐步拆解

1. **`Certificate(now time.Time)`**（[profile.go:34-62](../../internal/localapi/profile.go#L34-L62)）
   - 生成 Ed25519 密钥对（不是 RSA/ECDSA）。
   - 生成 128 位随机序列号（`1 << 128` 范围内的 `rand.Int`）。
   - 证书模板：`CommonName: "QV local"`，有效期 `[now - 1m, now + 1 year]`（往前拨 1 分钟防时钟微偏），`IPAddresses` 只填 `127.0.0.1`（不含 `::1` 或 `localhost`），`KeyUsageDigitalSignature` + `ExtKeyUsageServerAuth`。
   - 自签生成 DER 后编码成 PEM `"CERTIFICATE"` 字符串，私钥按 PKCS#8 编码成 PEM `"PRIVATE KEY"` 字节切片。

2. **`Address` / `NewKeyID` / `KeyName`**（[profile.go:63-77](../../internal/localapi/profile.go#L63-L77)）
   - `Address(admin bool)`：永远硬编码返回 `"127.0.0.1:<port>"`，`admin==true` 用 `AdminPort`，否则用 `Port`。
   - `NewKeyID()`：读 16 字节随机数，转成 32 位小写十六进制字符串。
   - `KeyName()`：固定拼接 `"server-" + p.KeyID + ".key"`，让每次证书轮换都能在不覆盖旧私钥的前提下落盘新私钥。

3. **`Create(dir, db, table, kind string, port, admin uint16)`**（[profile.go:78-105](../../internal/localapi/profile.go#L78-L105)）
   - 前置校验：`port == 0 || admin == 0 || port == admin || db == "" || table == "" || (kind != "float" && kind != "int")`。
   - 生成证书与新 `KeyID`，用 `json.MarshalIndent` 序列化 `Profile`。
   - `os.Mkdir(dir, 0700)` 创建目录（若目录已存在直接报错）。
   - 依次落盘：`.gitignore`（内容 `"*\n"`，权限 `0600`）→ `server-<KeyID>.key` → `client.json`。
   - 私钥和 `client.json` 都走 `createFile`（[profile.go:106-113](../../internal/localapi/profile.go#L106-L113)）：用 `os.O_WRONLY|os.O_CREATE|os.O_EXCL` 独占创建（权限 `0600`），写入后调用 `f.Sync()` 和 `f.Close()`，用 `errors.Join` 合并错误。把 `client.json` 放最后写，把它作为发布点。

4. **`Load(path string)`**（[profile.go:115-136](../../internal/localapi/profile.go#L115-L136)）
   - 读文件后用 `json.NewDecoder` 开启 `dec.DisallowUnknownFields()`（[profile.go:121](../../internal/localapi/profile.go#L121)）：任何多出来的字段（比如误把旧版或手工塞进去的 `"Token"` 字段写进 `client.json`）一律拒收。
   - 紧接着再调一次 `dec.Decode(new(any)) != io.EOF`（[profile.go:125](../../internal/localapi/profile.go#L125)）：拒收 JSON 对象后面拼接的多余数据（如 `{...}{}`）。
   - 校验 `KeyID` 必须是合法十六进制且长度等于 32；`Port` 和 `AdminPort` 都非零且不相等。
   - 校验 `DB`、`Table`、`Certificate` 非空，且 `Kind` 为 `"float"` 或 `"int"`。

#### 读这里最容易问号脸的代码

- **`Load` 压根不解析 `Certificate`**：只要 `p.Certificate != ""` 就放行，连是不是合法 PEM、有没有过期都不管。真正解析发生在下游：`client.Open`（[client/client.go:107-110](../../client/client.go#L107-L110)）调 `AppendCertsFromPEM` 把它当 `RootCAs` 钉死；服务端 `loadPair`（[cmd/qv-server/operations.go:160-174](../../cmd/qv-server/operations.go#L160-L174)）调 `tls.X509KeyPair` 和 `leaf.VerifyHostname("127.0.0.1")` 验证。
- **为什么 `Create` 里没做 `SyncDir`，而轮换证书做了**：`Create` 是首次建目录，`createFile` 仅 `f.Sync()`；一旦后面 `client.json` 写失败，目录和 `.gitignore`/私钥会留在原地没有清理。而在线轮换（[operations.go:178-206](../../cmd/qv-server/operations.go#L178-L206)）专门调了 `disk.SyncDir(dir)` 并保留旧私钥直到新 `client.json` 替换完成。
- **`NewKeyID` 忽略了 `rand.Read` 返回的错误**（[profile.go:72](../../internal/localapi/profile.go#L72)）：因为现代 Go 下 `crypto/rand.Read` 失败会直接致命错误或极少返回 err，但这里没有任何错误处理分支。

---

### 2. [internal/wire/batch.go](../../internal/wire/batch.go)（269 行）

#### 职责与上下游
定义 `QVB1` 列式批写格式、编码器 `Encode`、零拷贝读取视图 `View` 以及便捷解码器 `Decode` / `DecodeInto`。上游是 `client`（编码批写帧和 HTTP 单次写入）与 `internal/server/data.go`、`internal/server/stream.go`（`wire.Parse` 零拷贝解析后填入 `tsdb.*Point` 切片）。

#### 关键类型与字段表

| 类型 / 变量 | 行号 | 关键字段 | 作用与约束 |
| --- | --- | --- | --- |
| `Row` | [batch.go:22-28](../../internal/wire/batch.go#L22-L28) | `Kind, Tag string`; `Time int64`; `Bits uint64`; `Text string` | 通用输入/输出行；`Kind` 在编码输入侧可留空 |
| `Batch` | [batch.go:29-32](../../internal/wire/batch.go#L29-L32) | `DB, Table, Kind string`; `Rows []Row` | 整批写入数据 |
| `encodeScratch` | [batch.go:52-55](../../internal/wire/batch.go#L52-L55) | `ids map[string]uint16`; `order []string` | 编码字典复用缓冲，由全局 `scratchPool`（`sync.Pool`）管理 |
| `View` | [batch.go:139-145](../../internal/wire/batch.go#L139-L145) | `DB, Table, Kind string`; `tags []string`; `columns, values []byte`; `texts []string`; `n int` | 数值列直接指向 `src` 切片；`string` 表的文本在 `Parse` 时一次性解码进 `texts` |

#### 核心函数逐步拆解

1. **校验助手：`ValidKind` / `Name` / `ValidRow`**（[batch.go:34-49](../../internal/wire/batch.go#L34-L49)）
   - `ValidKind`：`float` / `int` / `bool` / `string`。
   - `Name`：`1 <= len(s) <= 4096` 且必须是合法 UTF-8。
   - `ValidRow`：`r.Kind` 为空或等于批类型；`r.Tag` 满足 `Name`；`r.Time >= 0`。按类型追加：`float`/`int` 要求 `r.Text == ""`；`bool` 要求 `r.Bits <= 1 && r.Text == ""`；`string` 要求 `r.Bits == 0 && len(r.Text) <= MaxText && utf8.ValidString(r.Text)`。

2. **`Encode(dst []byte, b Batch)`**（[batch.go:63-120](../../internal/wire/batch.go#L63-L120)）
   - 校验头字段及 `1 <= len(b.Rows) <= MaxRows`（4096）。
   - 从 `scratchPool` 拿 `*encodeScratch`，先 `clear(ids)`，重置 `order = sc.order[:0]`；`defer` 时 `clear(order)`、`sc.order = order[:0]` 再放回池子。
   - **第一遍扫描 `b.Rows`**：逐行跑 `ValidRow`，顺手构建 tag 字典（按首次出现顺序赋 `0..d-1` 的 `uint16` ID），累加 `dictBytes` 和 `values` 字节数。
   - 计算精确总长 `total = 4 + (4+len(DB)) + (4+len(Table)) + (4+len(Kind)) + 4 + dictBytes + 10*n + values`，若 `> MaxBytes` 直接返回 `ErrFormat`。
   - `dst = slices.Grow(dst[:0], total)` 尽量复用调用方传入的 `dst` 底层数组。
   - **第二、三、四遍写列**：写魔数 `"QVB1"`、三个头字符串、`n` 和 `d`、字典 tag 列表、全部 `tagID`（`uint16`）、全部 `Time`（`uint64`）、全部值（`string` 走 `put`，其余走 `le.AppendUint64`）。

3. **`reader.text(max int)`**（[batch.go:124-137](../../internal/wire/batch.go#L124-L137)）
   - 不足 4 字节直接 `( "", false )`。
   - 读 `n := int(le.Uint32(b))`，检查 `n < 0 || n > max || n > len(b)-4 || !utf8.Valid(b[4:4+n])`。
   - 成功后才推进 `*r = b[4+n:]`，并返回 `string(b[4 : 4+n])`（**这里会拷贝字节生成 Go string**）。

4. **`View` 的零拷贝访问方法**（[batch.go:147-174](../../internal/wire/batch.go#L147-L174)）
   - `Len()` / `Tags()`：返回 `b.n` 和 `b.tags`。
   - `TagIndex(i)`：`int(le.Uint16(b.columns[2*i:]))`，直接读 2 字节，无拷贝。
   - `Time(i)`：`int64(le.Uint64(b.columns[2*b.n+8*i:]))`，跳过 `2*b.n` 字节的 `tagID` 列直接读 8 字节。
   - `Bits(i)`：`texts != nil` 时返回 `0`，否则直接 `le.Uint64(b.values[8*i:])`。
   - `Text(i)`：`texts == nil` 时返回 `""`，否则返回预解码好的 `b.texts[i]`。
   - `At(i)`：按需组装成完整的 `Row`（填入 `Kind: b.Kind` 和 `Tag: b.tags[id]`）。

5. **`Parse(src []byte)`**（[batch.go:176-235](../../internal/wire/batch.go#L176-L235)）
   - 校验 `4 <= len(src) <= MaxBytes` 和魔数 `"QVB1"`。
   - 依次读 `DB`（<=4096）、`Table`（<=4096）、`Kind`（<=8），检查非空和 `ValidKind`，以及剩余长度 `>= 4`。
   - 读 `n`、`d`，校验 `1 <= n <= MaxRows` 且 `1 <= d <= n`。
   - 分配 `tags := make([]string, d)` 逐个读非空 tag（<=4096）。
   - 检查剩余字节 `>= 10*n`，切出 `cols := r[:10*n]`，剩下的 `r` 就是值区；非 `string` 类型立刻精确校验 `len(r) == 8*n`。
   - `string` 类型提前分配 `b.texts = make([]string, n)`。
   - 逐行校验 `tagID < d` 和 `Time >= 0`；`string` 逐个调 `r.text(MaxText)` 填 `b.texts[i]`；`bool` 校验 `le.Uint64(r[8*i:]) <= 1`。
   - `string` 类型最后补校验 `len(r) == 0`，拒绝尾随脏字节。

6. **`Decode` / `DecodeInto`**（[batch.go:236-269](../../internal/wire/batch.go#L236-L269)）
   - 只是在 `Parse` 之上把行循环 `v.At(i)` 灌进 `[]Row`；`DecodeInto` 若 `cap(dst) >= v.Len()` 就复用 `dst` 底层数组。

#### 读这里最容易问号脸的代码

- **`Parse` 丢掉了 `r.text` 的 `ok` 返回值**（[batch.go:182-184](../../internal/wire/batch.go#L182-L184)）：看着像漏校验，其实是靠 `reader.text` 失败时返回 `""` 且不推进 `r`，后面紧跟着判 `b.DB == "" || b.Table == "" || !ValidKind(b.Kind)` 照样能挡住。
- **`scratchPool` 清空 `ids` 和 `order` 的时机不对称**（[batch.go:70-76](../../internal/wire/batch.go#L70-L76)）：`order` 在 `defer` 归还前 `clear(order)`，防止长期引用旧 tag 字符串；但 `ids` 是下次 `Get()` 之后才 `clear(ids)`，刚归还的那个 map 在下次被取走前仍会临时挂着上一批的 tag key 引用。
- **所谓“零拷贝”仅限数值列**：`columns` 和 `values` 借用了 `src`，所以调用方在 `View` 使用期间绝不能改写 `src`（例如服务端流读取复用 `body` 缓冲，必须在本批 `appendView` 完成后才读下一帧）。但 `tags` 和 `string` 表的 `texts` 在 `reader.text` 中仍执行了 `string(...)` 拷贝。此外 `TagIndex(i)`、`Time(i)`、`Bits(i)` 本身不做 `0 <= i < n` 越界检查，全靠调用方守规矩。

---

### 3. [internal/wire/latest.go](../../internal/wire/latest.go)（164 行）

#### 职责与上下游
定义批量最新值点查的二进制请求 `QVL1` 与响应 `QVR1`，并附带一个公共 JSON 标量换算方法 `JSONValue`。服务端在 [internal/server/querybin.go:19-78](../../internal/server/querybin.go#L19-L78) 调用 `ParseLatest`、`LatestReply`、`LatestValue.Append`；客户端调用 `LatestRequest` 和 `ReadLatest`。

#### 核心结构体与函数逐步拆解

1. **常量**（[latest.go:12-13](../../internal/wire/latest.go#L12-L13)）
   - `LatestMedia = "application/vnd.qv.latest"`
   - `MaxLatestBytes = MaxBytes + 32*localapi.MaxTags + 32`（1,056,800 B）

2. **`LatestRequest` / `ParseLatest`**（[latest.go:15-57](../../internal/wire/latest.go#L15-L57)）
   - 编码端：检查 `Name(db)`、`Name(table)`、`1 <= len(tags) <= localapi.MaxTags`（256），边写边检查 `len(b)+4+len(tag) <= MaxBytes`。
   - 解析端：检查 `4 <= len(b) <= MaxBytes`、魔数 `"QVL1"`、头字段非空、`1 <= n <= 256`、每个 tag 非空且 `<= 4096`，末尾必须 `len(r) == 0`。

3. **`LatestValue` 与状态码**（[latest.go:59-87](../../internal/wire/latest.go#L59-L87)）
   - 结构体字段：`Status string`（`"not_found"` / `"empty"` / `"found"`）、`Time int64`、`Bits uint64`、`Text string`。
   - `LatestReply(kind, n)`：只写响应头 `"QVR1"` + `kind` 字符串 + `uint16(n)`。
   - `Append(b, tag, kind)`：先写 `tag`，再按 `v.Status` 写 1B 状态码：`0`（`not_found`）和 `1`（`empty`）直接返回；`2`（`found`）再追加 `8B Time` 和值（`string` 会检查 `len <= MaxText` 且 UTF-8 合法，其余直接追加 `8B Bits`）。

4. **`ReadLatest(b, kind, tags)`**（[latest.go:89-146](../../internal/wire/latest.go#L89-L146)）
   - 校验长度 `<= MaxLatestBytes`、魔数 `"QVR1"`、`ValidKind(kind)`、`1 <= len(tags) <= 256`。
   - 校验响应里的 `k == kind` 以及条数 `== len(tags)`。
   - 循环 `i, tag := range tags`：读回显的 `name`，**必须 `name == tag`**（乱序直接拒绝）；读 1B `code`：`0` → `"not_found"`、`1` → `"empty"`、`2` → 读 `8B Time`（校验 `>= 0`）+ 按 `kind` 读值（`bool` 校验 `Bits <= 1`）。
   - 其他状态码或末尾 `len(r) != 0` 直接返回 `ErrFormat`。

5. **`JSONValue(kind string) any`**（[latest.go:149-164](../../internal/wire/latest.go#L149-L164)）
   - `"bool"` → `v.Bits != 0`
   - `"string"` → `v.Text`
   - `"int"` → `strconv.FormatInt(int64(v.Bits), 10)`（**转成十进制字符串**，防 JSON 浮点丢失 64 位整数精度）
   - `default`（`"float"`）：正常浮点数直接返回 `float64`；遇到 `NaN`、`±Inf` 或 `-0.0`（`f == 0 && math.Signbit(f)`）返回 `map[string]string{"float_bits": fmt.Sprintf("0x%016x", v.Bits)}` 保真。

#### 读这里最容易问号脸的代码

- **为什么 `MaxLatestBytes` 比 `MaxBytes` 怪异地多出 `32*localapi.MaxTags + 32`？** 看服务端 [internal/server/querybin.go:51-68](../../internal/server/querybin.go#L51-L68) 就明白了：服务端预算 `budget := 1 << 20` 只扣 `len(tag) + len(item.Text)`，没算每条的 `4B tagLen + 1B status + 8B ts + 4B textLen`（最多 17~21 B/条）和头部 16 B。响应体实际长度可能略超 1 MiB，`32*256 + 32` 正好给这些协议开销兜底。
- **读写校验不对称**：`Append` 不检查 `v.Time < 0`，也不检查 `bool` 模式下 `v.Bits > 1`；但 `ReadLatest` 会严格拦截这两者。

---

### 4. [internal/wire/query.go](../../internal/wire/query.go)（363 行）

#### 职责与上下游
定义多序列二进制范围查询和窗口聚合协议（`QWQ1` / `QWR1`）。服务端入口在 [internal/server/querybin.go:84-289](../../internal/server/querybin.go#L84-L289)（挂载在 `/api/v2/query`，通过 `Content-Type: application/vnd.qv.query` 与 JSON 查询区分）；客户端通过 `EncodeQuery`、`ParseRangeReply`、`ParseWindowReply` 调用。

#### 常量与核心结构体

| 符号 | 行号 | 值 / 字段 | 说明 |
| --- | --- | --- | --- |
| `QueryMedia` | [query.go:24](../../internal/wire/query.go#L24) | `"application/vnd.qv.query"` | HTTP Content-Type |
| `MaxQueryReplyBytes` | [query.go:25](../../internal/wire/query.go#L25) | `4 << 20` (4 MiB) | 单次响应体上限 |
| `MaxQueryRows` | [query.go:26](../../internal/wire/query.go#L26) | `16384` | **每条序列**最大返回行数（非总行数） |
| `QueryRange` / `QueryWindow` | [query.go:27-28](../../internal/wire/query.go#L27-L28) | `"range"` / `"window"` | 查询操作类型 |
| `QueryStatusOK` / `Missing` | [query.go:29-30](../../internal/wire/query.go#L29-L30) | `0` / `1` | 序列组状态；`1` 表示 tag 不存在 |
| `QueryNullFlag` | [query.go:31](../../internal/wire/query.go#L31) | `1` | 窗口行 `flags` 的 bit 0 |
| `ValTypeInt`..`String` | [query.go:35-38](../../internal/wire/query.go#L35-L38) | `1=int`, `2=float`, `3=bool`, `4=string` | 窗口行 `flags >> 4` 的实际值类型码 |
| `QueryRequest` | [query.go:69-75](../../internal/wire/query.go#L69-L75) | `DB, Table, Op, Fn`; `Width, Start, End int64`; `Limit uint32`; `Tags []string` | 时间语义 `[Start, End)` 左闭右开 |
| `QuerySample` / `QuerySeries` | [query.go:77-81](../../internal/wire/query.go#L77-L81), [169-172](../../internal/wire/query.go#L169-L172) | `Time, Bits, Text` / `Status, Points` | 范围查询结果 |
| `QueryWindowSample` / `Series` | [query.go:83-90](../../internal/wire/query.go#L83-L90), [174-177](../../internal/wire/query.go#L174-L177) | `Start, Count, Null, Bits, Text, Kind` | `Kind` 是聚合结果**实际**类型 |

#### 核心函数逐步拆解

1. **`ValueTypeCode` / `ValueTypeKind` / `ValidAggregate`**（[query.go:41-67](../../internal/wire/query.go#L41-L67), [115-121](../../internal/wire/query.go#L115-L121)）
   - `ValueTypeCode` 与 `ValueTypeKind` 在 `"int"`/`"float"`/`"bool"`/`"string"` 与 `1..4` 之间互转，未知返回 `0` / `""`。
   - `ValidAggregate` 白名单只有 7 个：`count`、`first`、`last`、`avg`、`sum`、`min`、`max`。

2. **`EncodeQuery` / `ParseQuery`**（[query.go:92-113](../../internal/wire/query.go#L92-L113), [123-167](../../internal/wire/query.go#L123-L167)）
   - 两边执行完全一致的联动校验：`Start >= 0 && End > Start`、`1 <= Limit <= 16384`、`1 <= len(Tags) <= 256`；`window` 时 `Width > 0 && ValidAggregate(Fn)`；`range` 时 `Fn == ""`。
   - 请求编码在 `"QWQ1"` 后依次写入 4 个字符串和固定 30B 数值头（`Width`/`Start`/`End`/`Limit`/`len(Tags)`），再逐个写 `Tags` 并保证总长 `<= MaxBytes`（1 MiB）。
   - 解析端校验 `Op`、`Fn` 字符串长度上限为 16B，末尾必须 `len(rd) == 0`。

3. **响应拼装助手**（[query.go:180-199](../../internal/wire/query.go#L180-L199)）
   - `NewQueryReply(kind, tags)`：写 `"QWR1"` + `kind` + `uint16(tags)`。
   - `AppendSeriesHeader(dst, status)`：先写 `status` + **占位 `uint32(0)`**。服务端（[querybin.go:147-214](../../internal/server/querybin.go#L147-L214)）在流式追加完这一组所有行后，直接 `binary.LittleEndian.PutUint32(out[secStart+1:secStart+5], uint32(rows))` 原地回填行数；若遇到 `tsdb.ErrTagNotFound`，直接截断回 `out[:secStart]` 改写 `QueryStatusMissing`。
   - `AppendQueryValue(dst, kind, bits, text)`：`string` 检查 `<= MaxText` 和 UTF-8 后写 `Str`；其余写 8B `uint64 LE`。

4. **`ParseRangeReply(b, kind, want)`**（[query.go:201-263](../../internal/wire/query.go#L201-L263)）
   - 校验长度 `<= 4 MiB`、魔数 `"QWR1"`、`k == kind`、组数 `== want`（`1..256`）。
   - 每组检查 `st` 只能是 `0` 或 `1`，`0 <= rows <= 16384`，且 `st == 1` 时 `rows` 必须为 `0`。
   - 每行读 `8B ts`（要求 `>= 0`，且同一组内 `ts > prev.Time` **严格递增**），再按 `kind` 读值（`bool` 要求 `Bits <= 1`）。结尾要求 `len(rd) == 0`。

5. **`ParseWindowReply(b, kind, want)`**（[query.go:265-331](../../internal/wire/query.go#L265-L331)）
   - 头部和组头校验同上。
   - 每行先读 17B 定长头：`start(8) + count(8) + flags(1)`。
   - 提取 `vt := ValueTypeKind(flags >> 4)`，同时校验 `start >= 0 && count >= 0 && flags&0x0e == 0 && vt != ""` 以及 `start` 严格递增。
   - 把 `flags&QueryNullFlag != 0` 存进 `v.Null`，实际类型 `vt` 存进 `v.Kind`。
   - 按 **`vt`（而非表 `kind`）**读值：`"string"` 读 `Str`；其余读 8B，且 `vt == "bool"` 时仅在 `!v.Null` 的情况下要求 `v.Bits <= 1`。结尾要求 `len(rd) == 0`。

6. **`AppendWindowRow`**（[query.go:335-363](../../internal/wire/query.go#L335-L363)）
   - 把实际聚合类型 `kind` 转成 `code`（非法返回 `ErrFormat`），写 `start`、`count`，拼 `flags := code << 4`（`null` 时再 `| 1`）。
   - `string` 分支直接调用 `AppendQueryValue(dst, kind, 0, text)`；非 `string` 分支在 `null == true` 时强制覆盖 `bits`：`float` 写成 `math.Float64bits(math.NaN())`，`int`/`bool` 写成 `0`。

#### 读这里最容易问号脸的代码

- **`range` 模式不校验 `Width == 0`**：`EncodeQuery` 和 `ParseQuery` 都只检查了 `r.Op == QueryRange && r.Fn != ""`，`Width` 哪怕传了非零值也会原样占 8 字节发过去，服务端直接忽略它。
- **`QWR1` 响应不回显 tag 名，和 `QVR1` 风格不同**：`QVR1` 每条都重复写了一遍 `tag` 字符串并逐个比对；`QWR1` 省掉了这些重复字节，全靠数组下标跟请求 `tags` 顺序对齐。
- **`AppendWindowRow` 在 `null == true && kind == "string"` 时并没有强制把 `text` 置空**：[query.go:344-350](../../internal/wire/query.go#L344-L350) 注释说空字符串仍编码一个空串 payload，但函数体里直接把调用方传进来的 `text` 传给了 `AppendQueryValue`，靠服务端 `windowValue`（[querybin.go:254-259](../../internal/server/querybin.go#L254-L259)）保证传 `""`。另外 `ParseRangeReply` / `ParseWindowReply` 都不校验返回时间戳是否落在请求 `[Start, End)` 内（因为它们压根没接收请求区间参数）。

---

### 5. [internal/wire/stream.go](../../internal/wire/stream.go)（62 行）

#### 职责与上下游
给 HTTP/2 `POST` 全双工写入流提供最薄的一层 16 字节定长帧头拼装与校验。没有状态、没有锁、不碰 `net/http`。服务端在 [internal/server/stream.go](../../internal/server/stream.go) 调用，客户端在 [client/stream.go](../../client/stream.go) 调用。

#### 常量与函数逐行拆解

- **常量**（[stream.go:14-23](../../internal/wire/stream.go#L14-L23)）：
  - `StreamMedia = "application/vnd.qv.stream"`
  - `StreamHeaderLen = 16`、`StreamVersion = 1`
  - 帧类型：`StreamData = 1`、`StreamAck = 2`、`StreamError = 3`、`StreamPing = 4`
- **`ErrStream`**（[stream.go:25](../../internal/wire/stream.go#L25)）：`fmt.Errorf("invalid QVS1 stream frame")`。
- **`AppendStreamFrame(dst, typ, seq, payload)`**（[stream.go:28-34](../../internal/wire/stream.go#L28-L34)）：
  - 直接追加 4B `[typ, StreamVersion, 0, 0]` + 8B `seq`（LE）+ 4B `uint32(len(payload))`（LE）+ `payload`。
  - **不做任何合法性校验**：非法 `typ`、非空 `StreamAck`、超长 `payload` 它都照拼。
- **`ReadStreamHeader(hdr)`**（[stream.go:37-62](../../internal/wire/stream.go#L37-L62)）：
  - 要求 `len(hdr) >= 16`（注意是 `<` 不是 `!=`，允许调用方传更大切片但只读前 16B）。
  - 严格要求 `hdr[1] == 1`、`hdr[2] == 0`、`hdr[3] == 0`。
  - `typ` 必须是 `1..4`。
  - 解出 `seq = le.Uint64(hdr[4:])`、`n = le.Uint32(hdr[12:])`。
  - 长度规则：`StreamData` 要求 `1 <= n <= MaxBytes`；其他类型要求 `n <= MaxBytes`；`StreamAck` 额外要求 `n == 0`。

#### 读这里最容易问号脸的代码

- **客户端发 `StreamData` 时故意传 `payload = nil` 给 `AppendStreamFrame`**：看 [client/stream.go:394-399](../../client/stream.go#L394-L399)，客户端为了避免把已编码好的 `pb.buf` 再拷贝进帧缓冲区，先用 `AppendStreamFrame(hdrBuf[:0], wire.StreamData, ib.seq, nil)[:wire.StreamHeaderLen]` 写出 16B 帧头，再用 `binary.LittleEndian.PutUint32(frameHdr[12:16], uint32(len(pb.buf)))` 覆写长度，最后分两次 `s.pw.Write(frameHdr)` 和 `s.pw.Write(pb.buf)` 发出去。
- **为什么 `ReadStreamHeader` 允许 `StreamPing` 带 payload，服务端却拒收**：协议头解析函数只挡了 `> MaxBytes`，而服务端 [internal/server/stream.go:498-501](../../internal/server/stream.go#L498-L501) 额外检查 `if n != 0` 直接回 `INVALID_STREAM`；反过来 `StreamError` 允许带 JSON 错误体（由 `problemJSON` 生成）。
- **流语义（序号连续性）不在 `stream.go` 里保证**：`ReadStreamHeader` 连 `seq == 0` 都不拦（因为 `StreamPing` 的 `seq` 就是 `0`，空流上的 `StreamAck` 也可能是 `0`）。`seq` 从 1 严格递增、`StreamAck(S-1)` 必须在 `StreamError(S)` 之前发出，全由 [internal/server/stream.go](../../internal/server/stream.go) 和 [client/stream.go](../../client/stream.go) 实现。

---

## 四、合上代码自测

1. **在 `client.json` 里多加一个 `"Token": "abc"`，或者在末尾再拼一个 `{}`，调用 `localapi.Load` 会怎样？如果把 `Certificate` 改成 `"not-a-pem"` 呢？**
   - 答案：加 `"Token"` 会被 `dec.DisallowUnknownFields()` 拒收；拼 `{}` 会被 `dec.Decode(new(any)) != io.EOF` 拒收。但改成 `"not-a-pem"` 时 `Load` **会成功返回**，因为它只判了 `p.Certificate == ""`，真正解析 PEM 发生在下游 `client.Open` 或服务端 `loadPair`。

2. **假设一条 `QVB1` 批写有 10 行 `float` 数据，全部使用同一个 tag，第 3 行的时间戳在 `View` 里位于 `b.columns` 的哪个字节偏移？调用 `b.Bits(3)` 会触发内存分配或字节拷贝吗？**
   - 答案：`tagID` 列占 `2 * 10 = 20` 字节，第 3 行（下标 `3`）时间戳偏移是 `2*10 + 8*3 = 44..51`。`b.Bits(3)` 直接返回 `le.Uint64(b.values[24:])`，不分配、不拷贝；但如果这是 `string` 表，`b.Text(3)` 读的是 `Parse` 期间已经拷贝解码好的 `b.texts[3]`。

3. **同样是 `bool` 表上的 `window` 查询，当某个窗口 `null == true` 且载荷里故意填了 `Bits = 42` 时，`ParseWindowReply` 会报错吗？换成 `range` 查询呢？**
   - 答案：`ParseWindowReply` **不会报错**，因为校验条件是 `if vt == "bool" && v.Bits > 1 && !v.Null`（`null` 时放宽了）。而 `ParseRangeReply` 没有 `null` 概念，只要 `v.Bits > 1` 直接返回 `ErrFormat`。

4. **为什么 `internal/wire/latest.go` 的 `MaxLatestBytes` 等于 `MaxBytes + 32*localapi.MaxTags + 32`，而不是直接等于 `MaxBytes`？**
   - 答案：服务端 `binaryLatest` 用 `budget := 1 << 20` 只扣除了 `len(tag) + len(item.Text)`，没把每条记录的 `4B tagLen + 1B status + 8B time + 4B textLen` 以及头部 16B 算进去。最多 256 条时实际响应字节会略超 1 MiB，`32*256 + 32 = 8224` 字节用来兜住这些固定开销。

5. **抓包 `POST /api/v2/stream`（`Content-Type: application/vnd.qv.stream`）的 TCP 解密明文，前 4 个字节会是 `"QVS1"` 吗？如果收到一帧 `hdr = [4, 1, 0, 0, 0..0, 5, 0, 0, 0]`（带 5 字节 payload 的 Ping），`wire.ReadStreamHeader` 和服务端 `serveStream` 分别怎么处理？**
   - 答案：不会是 `"QVS1"`，线上帧头没有魔数，前 4 字节是 `[typ, 1, 0, 0]`。对带 5 字节 payload 的 `StreamPing`：`wire.ReadStreamHeader` 会返回成功（因为非 `StreamData` 且非 `StreamAck` 时只检查 `n <= MaxBytes`），但服务端 `serveStream` 紧接着检查 `if n != 0` 会判为 `INVALID_STREAM`（HTTP 语义的 `StreamError` / 终止流）。
