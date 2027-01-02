# 11. 服务端数据通路、流式写入、二进制查询与 SQL 层

[← 服务端骨架、安全、配额与运维](10-server-core-and-security.md) · [返回总目录](README.md) · [Go SDK（lane/stream 状态机）与 CLI qvctl →](12-client-sdk-and-cli.md)

| 文件 | 总行数 | 一句话职责 | 建议优先级 |
| --- | --- | --- | --- |
| [internal/server/json.go](../../internal/server/json.go) | 278 | 手写 JSON 游标解析器与时间戳校验，专治 `encoding/json` 静默吞错 | `顺带看` |
| [internal/server/data.go](../../internal/server/data.go) | 471 | JSON 写/末值、4 个行池、库表解析缓存、落盘确认、以及进引擎前总闸门 `finalWriteCheck` | `必精读` |
| [internal/server/commit.go](../../internal/server/commit.go) | 154 | 按 `{db, table}` 把并发写请求合并成一轮 `SyncPoint` + `Sync` | `必精读` |
| [internal/server/transport.go](../../internal/server/transport.go) | 283 | `POST /api/v2/batches` 提前回 HTTP 102 与 `POST /api/v2/scan` 有界流式导出 | `必精读` |
| [internal/server/stream.go](../../internal/server/stream.go) | 556 | HTTP/2 全双工 QVS1 写入流：单 reader 顺序进引擎 + 主循环按 seq 连续 ACK | `必精读` |
| [internal/server/query.go](../../internal/server/query.go) | 520 | JSON 查询/窗口/聚合、SQL 执行分发、HMAC 签名游标分页与 `SHOW series` | `必精读` |
| [internal/server/querybin.go](../../internal/server/querybin.go) | 289 | 二进制多测线 `binaryLatest`（QVL1/QVR1）与 `queryBinary`（QWQ1/QWR1） | `必精读` |
| [internal/server/sql.go](../../internal/server/sql.go) | 435 | 手写词法器 `lex`、递归下降 `parser`、`parseSQL` 生成执行 `plan` | `顺带看` |
| [internal/server/sql_catalog.go](../../internal/server/sql_catalog.go) | 165 | 把 DDL/SHOW/DESCRIBE/GRANT/REVOKE 翻译成既有控制面 JSON 操作 | `查字典` |

合计 **9 个文件，3151 行**。

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

上一篇的 `http.go` 管的是进门检票、限流排队和路由分发；这一篇的 9 个文件干的才是真正的脏活累活：**把网络上的字节变成引擎里的时序点，再把引擎里的时序点安全、有界地吐回网络。**

这里没有 gRPC，也没有 Protobuf。整条链路走的是 **HTTP/2 + JSON / 私有小端二进制协议**（`QVB1`、`QVS1`、`QVL1`/`QVR1`、`QWQ1`/`QWR1`）。

举个具体例子：假设采集器同时往 `db1.cpu` 塞 20 条写批次，里面有 10 条走 `POST /api/v2/batches`，另外 10 条走 `POST /api/v2/stream`。这 20 条各自完成鉴权、配额、类型检查后，都会钻进 `data.go` 的 `appendView` 把点拷进引擎内存块，然后**共同**投进 `commit.go` 的同一个 `syncGroup` 里，被揉成 1～2 轮 `SyncPoint` + `Sync`，不用每来一批就独自敲一次磁盘 `fsync`。

```mermaid
flowchart LR
    H["http.go Handler() 入口路由"] --> W1["POST /api/v2/write (data.go)"]
    H --> W2["POST /api/v2/batches (transport.go)"]
    H --> W3["POST /api/v2/stream (stream.go)"]
    H --> R1["POST /api/v2/latest JSON (data.go)"]
    H --> R2["POST /api/v2/latest bin (querybin.go)"]
    H --> R3["POST /api/v2/query JSON (query.go)"]
    H --> R4["POST /api/v2/query bin (querybin.go)"]
    H --> R5["POST /api/v2/scan (transport.go)"]
    H --> S1["POST /api|admin/v2/sql (sql_catalog.go)"]
    S1 -->|"SELECT/EXPLAIN/INSERT"| R3
    S1 -->|"SHOW series"| R6["series() (query.go)"]
    S1 -->|"DDL/GRANT/SHOW"| C["control() / admin"]
    W1 -->|"decode()"| J["json.go"]
    R3 -->|"INSERT 复用"| W1
    R3 -->|"parseSQL()"| S2["sql.go"]
    W1 --> F["finalWriteCheck()"]
    W2 --> F
    W3 --> F
    F --> A["write()/appendView() -> tsdb.Database"]
    A --> G["commit.go syncGroup"]
```

上下游边界很干净：
- **上游**：只有 `http.go` 的 `Handler(admin bool)` 会直接调用这些入口；`admin` 监听器只会在 `POST /admin/v2/sql` 碰到 `sql_catalog.go`。
- **下游**：数据落库与读取全部调用 `tsdb.Database`（如 `Write*Batch`、`SyncPoint`、`VisitRange`、`QueryWindow`、`Aggregate`、`QueryLatest*`、`SampleTags`）；协议编码依赖 `internal/wire`（`QVB1`、`QVS1`、`QVL1`/`QVR1`、`QWQ1`/`QWR1`）。

阅读顺序建议从易到难、顺着数据流看：`json.go` → `data.go` → `commit.go` → `transport.go` → `stream.go` → `query.go` → `querybin.go` → `sql.go` → `sql_catalog.go`。

---

## 二、先拆最容易看晕的雷

### 雷 1：三路写入的双层名额与 `finalWriteCheck` 总闸门

刚开始读 `data.go`、`transport.go`、`stream.go` 时，最容易困惑两个问题：
1. 明明已经有 `dataSlots`（8 个），干嘛外面还要套一个 `writeInFlight`（16 个），`batches` 还要再抢一个 `pipelineCredits`（4 个）？
2. 进函数时已经查过 `identity` 和 `resolve` 权限了，为啥进引擎前还要再调一次 `finalWriteCheck`？

答案全在这张时序流里：

| 名额/通道 | 定义与容量 | 什么时候拿 | 什么时候放 | 干嘛用 |
| --- | --- | --- | --- | --- |
| `writeInFlight` | [security.go:247](../../internal/server/security.go#L247)，`8+8 = 16` | `http.go` 入口（非阻塞抢） | `Handler` 函数 `defer` 退出 | 锁死整个 POST 写入生命周期的总在飞上限 |
| `dataSlots` | [security.go:244](../../internal/server/security.go#L244)，`8` | `http.go` 排队（`writeQueue` 等 250ms），或 `stream.go` 逐帧抢 | **`Write*Batch` 返回后立刻放**（不等 `Sync`） | 限制同时解包和往引擎拷贝数据的 CPU/内存并发 |
| `pipelineCredits` | [security.go:246](../../internal/server/security.go#L246)，`4` | `binaryWrite` 确认 HTTP/2 + `X-QV-Pipeline: 1` + `pipelineOK` | `binaryWrite` 等完 `Sync` 返回时 `defer` | 限制“提前拿了 HTTP 102、还没拿 200”的超前批次数 |
| `streamSlots` | [security.go:248](../../internal/server/security.go#L248)，`16` | `serveStream` 入口（非阻塞抢） | `serveStream` 返回时 `defer` | 限制同时挂着的长连接流条数 |

看明白 `dataSlots` 提前放这一点，一切就通了：第 1～8 个请求拷完内存后立刻把 `dataSlots` 腾给第 9～16 个请求，自己退到 `syncGroup` 里等磁盘 `fsync`，但仍占着 `writeInFlight` 防止内存无限堆积。

而 `finalWriteCheck`（[data.go:445-471](../../internal/server/data.go#L445-L471)）之所以必须卡在**所有阻塞等待之后、调 `Write*Batch` 之前**，是因为等 `writeQueue`（最多 250ms）、`waitBatchQuota`（最多 120ms）、`dataSlots` 期间，外面随时可能发生：
- 账号被禁用/改密（`Generation` 变更）或 token 被吊销 → `401 UNAUTHORIZED`
- 授权被回收 → `403 ACCESS_DENIED`
- 表被删了又建了同名表（`TableID` 变了）或库身份变了 → `403 ACCESS_DENIED`
- 服务端开始停机排空 `draining` → `503 DRAINING`
- 安全元数据坏了 `failed` 或该库进 `recovery` 故障名单 → `503 RECOVERY_REQUIRED`
- 磁盘低水位 `storageBlocked` → `507 LOW_DISK`

它**不开冷库、不二次拿配额**，只做便宜的内存/原子标志加一次 `h.db.TableID(table)` 核对。

### 雷 2：`syncGroup` / `syncRound` 的两级合并队列（绝不搭顺风车）

很多人第一眼看 `commit.go` 会犯嘀咕：为啥同一个表已经在跑 `Sync()` 了，新来的请求不直接塞进当前 `head` 等 `head.done`，非要新建一个 `head.next`？

原因很简单：**正在跑的那一轮 `head`，很可能已经调用了 `t.db.SyncPoint(t.table)` 拍完了要刷盘的 WAL 位置快照！** 后到的批次写在快照后面，如果也等 `head.done`，它就以为自己落盘了，其实还在内存里——断电就丢数据。

所以 `active[source]` 最多只挂两节车厢：

```mermaid
flowchart LR
    H["head = active[source] (正在执行 SyncPoint + Sync)"] --> N["next = head.next (排队合并所有新到请求)"]
    W1["POST 请求 1..k (阻塞 <-next.done)"] --> N
    W2["Stream 帧 m..n (注册 hooks 回调)"] --> N
```

等 `head` 的 `Sync()` 结束：
1. 在 `g.mu` 下把 `head.next` 扶正为 `active[source]`（如果是 `nil` 就 `delete` 掉这个 key）。
2. 取出 `head.hooks` 并置空，先 `close(head.done)` 唤醒所有阻塞在 `<-r.done` 的 POST 协程。
3. **解锁 `g.mu` 之后**，再逐个调用 `hooks(r.err)` 把结果塞回 `stream.go` 的 `doneCh`（防回调里再抢锁或做慢操作）。
4. 同一个 `drain` 协程原地循环 `r = next`，无缝开跑下一轮。

### 雷 3：`stream.go` 双协程完整交互时序图

QVS1 写入流是这 9 个文件里状态机最复杂的一块。先死死记住三条铁律：
1. **只有一个 reader 协程（`streamRead`）**，严格按 `seq = 1, 2, ...` 顺序读帧、过闸门、调引擎 `appendView` 并交到 `commits.submitRows`，**做完当前帧才读下一帧**。
2. **ACK 绝对连续无空洞**：只要前面任何一帧被拒（哪怕是 429 配额超时、403 越权、422 类型错）或写入/同步出错，**整条流终止**。
3. **先 ACK 完 `< S`，再发 `StreamError(S)`**：假如 `seq = 4` 被拒，`seq = 1, 2, 3` 必须先等 `syncGroup` 落盘并成功把 `StreamAck(3)` flush 给客户端，最后才发 `StreamError(4)` 并 `return` 释放 `streamSlots`。

```mermaid
sequenceDiagram
    participant C as "HTTP/2 客户端"
    participant M as "serveStream 主循环"
    participant R as "streamRead (单 reader)"
    participant E as "tsdb.Database + syncGroup"

    C->>M: "POST /api/v2/stream (QVS1)"
    M->>C: "200 OK + Flush()"
    M-->>R: "启动 reader 协程 (expected=1)"

    loop "正常帧 seq=1,2,3"
        C->>R: "StreamData(seq, QVB1)"
        R->>R: "<-ringFree (槽 idx) + Parse + identity + resolve"
        R->>R: "waitBatchQuota (<=120ms, 10ms 轮询)"
        R->>R: "<-dataSlots + finalWriteCheck"
        R->>E: "appendView() 同步拷贝入引擎"
        R->>R: "立刻释放 dataSlots (保留 quotaTicket)"
        R->>E: "commits.submitRows(rows, hook)"
        R->>M: "newSubs <- idx (挂入 pending, inflightG.add)"
    end

    E-->>M: "hook 异步触发 doneCh <- {idx, err}"
    M->>M: "drainReady() 连续推进 ackSeq"
    M->>C: "StreamAck(ackSeq) + Flush()"
    M->>R: "释放 ticket, inflightG.remove, ringFree <- idx"

    Note over C,E: "场景 A: seq=4 准入拒绝 (如 429 QUOTA)"
    C->>R: "StreamData(seq=4)"
    R->>M: "faultCh <- {429, QUOTA, seq:4} 并退出 reader"
    M->>M: "等待 pending 中 seq < 4 全部完成 (drainTimer=30s)"
    E-->>M: "doneCh 收齐 seq=1..3"
    M->>C: "StreamAck(3) + Flush()"
    M->>C: "StreamError(4, problemJSON rejected) + Flush()"
    M->>M: "return (defer 取消 ctx、等 readDone<=2s、释放 streamSlots)"

    Note over C,E: "场景 B: seq=2 异步 Sync 失败"
    E-->>M: "hook: recordWriteError + doneCh <- {idx2, syncErr}"
    M->>C: "先发 StreamAck(1) (若 ackSeq > lastSent)"
    M->>C: "StreamError(2, 503 WRITE_UNKNOWN, sync)"
    M->>M: "释放 pending 全部本地槽并 return"
```

### 雷 4：几套二进制协议的字节布局（全小端）

写查询和导出代码时，光看 Go 代码容易脑补错偏移，直接画在这：

```text
1) QVS1 流帧头 (固定 16 字节, wire/stream.go)
+------+---------+----------+------------------+------------------+
| type | version | reserved |       seq        |   payload_len    |
|  1B  |  1B(=1) |  2B(=0)  |    8B uint64     |    4B uint32     |
+------+---------+----------+------------------+------------------+
  type: 1=StreamData(QVB1)  2=StreamAck(n=0)  3=StreamError(JSON)  4=StreamPing(n=0)

2) POST /api/v2/scan 响应块帧头 (固定 12 字节, transport.go)
+------------------+------------------+----------------------------+
|   payload_len    |      offset      |      QVB1 payload bytes    |
|    4B uint32     |    8B uint64     |      payload_len bytes     |
+------------------+------------------+----------------------------+
  正常终结帧: payload_len == 0, offset == 总已发点数 total (无 payload)
  中断时: 绝不发送终结帧

3) QWR1 窗口查询单行 (wire/query.go + server/querybin.go)
+------------------+------------------+-------+-----------------------------+
|   bucket_start   |   point_count    | flags |            value            |
|    8B uint64     |    8B uint64     |  1B   | 8B raw bits 或 4B len+UTF-8 |
+------------------+------------------+-------+-----------------------------+
  flags 位定义: bit 7=0 | bits 6..4 = 值类型码 (1=int 2=float 3=bool 4=string)
                bits 3..1=0 | bit 0 = QueryNullFlag (1=null)

4) QWR1 每个测线段头 (querybin.go 原地回填)
+----------+------------------+
|  status  |    row_count     |
|    1B    |    4B uint32     |
+----------+------------------+
  status: 0=QueryStatusOK  1=QueryStatusMissing (row_count 固定为 0)
```

---

## 三、逐文件精读

### 1. [internal/server/json.go](../../internal/server/json.go)（278 行）

**职责与调用方**：专给 JSON 批写（`POST /api/v2/write`）和 JSON 末值查询（`POST /api/v2/latest`）用的手写扫描器。`data.go` 调 `decode(data, write)`；`query.go` 和 `transport.go` 复用 `timestamp()` 和 `cursor.value()`；`http.go` 里的 `strictJSON` 复用 `validText()`。

**先说大实话：它并没有完全弃用 `encoding/json`。** 看 [json.go:229](../../internal/server/json.go#L229)，`decode` 一上来还是先跑 `json.Valid(b)`；遇到带反斜杠转义的字符串（[json.go:120-126](../../internal/server/json.go#L120-L126)）也还是调 `json.Unmarshal`。这么折腾只为绕开标准库的 3 个毛病：
- **静默替换非法代理对**：标准库遇到孤立 `\ud800` 会默默换成 `U+FFFD`。`validText`（[json.go:21-54](../../internal/server/json.go#L21-L54)）先扫一遍完整 UTF-8，再盯紧每个 `\uXXXX`：高代理 `0xd800..0xdbff` 必须紧跟 `\u` + 低代理 `0xdc00..0xdfff`，孤立低代理直接拒。
- **结构体反序列化太宽容**：标准库默认忽略大小写、容忍重复键、默认跳过未知字段。`cursor.fields`（[json.go:137-160](../../internal/server/json.go#L137-L160)）用 3 位掩码 `seen` 强制**恰好 3 个字段、精确大小写、不重复、顺序随便**。
- **64 位整数与特殊浮点**：普通 JSON number 过了 $2^{53}$ 会丢精度，也表示不了 `-0.0`、`NaN`、`±Inf`。所以 `value()`（[json.go:162-206](../../internal/server/json.go#L162-L206)）认四种形态：字符串、布尔字面量、普通数字、以及 `{"float_bits":"0x..."}`（必须恰好 18 字符、`0x` 前缀、16 位十六进制）。

| 函数 | 行号 | 干了什么 / 关键边界 |
| --- | --- | --- |
| `validText` | [21-54](../../internal/server/json.go#L21-L54) | 检查 UTF-8 与 UTF-16 代理对，拒绝残缺 `\u` 和孤立代理 |
| `timestamp` | [70-82](../../internal/server/json.go#L70-L82) | `len(s) <= 19` 走 `ParseUint(s, 10, 63)`（`0..MaxInt64` 纳秒）；`len(s) > 19` 必须匹配正则 `iso` 并过 `RFC3339Nano` 且落在 `[1970, MaxInt64 ns]` |
| `cursor.text` | [107-130](../../internal/server/json.go#L107-L130) | 无转义时零分配直接切片转 `string`；有转义才拼引号调 `json.Unmarshal` |
| `cursor.name` | [131-134](../../internal/server/json.go#L131-L134) | 调用 `text()` 且限制 `1 <= len(s) <= 4096` |
| `cursor.fields` | [137-160](../../internal/server/json.go#L137-L160) | 固定 3 键对象扫描器，信封用 `db`/`table`/`points`（或 `tags`），点对象用 `tag`/`time`/`value` |
| `cursor.value` | [162-206](../../internal/server/json.go#L162-L206) | 解析 string / `float_bits` / bool / float64 数字，用 `kind`（`'s'`/`'f'`/`'b'`）和 `bits`/`str` 返回 |
| `decode` | [227-278](../../internal/server/json.go#L227-L278) | 写模式上限 `localapi.MaxPoints`（4096），末值模式上限 `localapi.MaxTags`（256）；末尾强查 `c.peek() == 0` |

**读这里最容易问号脸的代码**：
1. **为啥 `timestamp` 用 `len(s) <= 19` 当分水岭？** 因为 `math.MaxInt64` 是 `9223372036854775807`，正好 19 位；而最短合法 RFC3339 时间 `"2026-01-01T00:00:00Z"` 正好 20 位！所以 20 位纯数字不会当整数解析，会跌进 `iso` 正则被拒。
2. **空数组 `points: []` 过得去吗？** 过不去。[json.go:251-271](../../internal/server/json.go#L251-L271) 进了循环直接先解析第一个点/tag，遇到 `]` 会失败返回 `invalid`。
3. **为啥 `query.go:314` 调用 `c.value(&p)` 前要硬塞一个空格 `' '`？** 看 [json.go:196](../../internal/server/json.go#L196)：数字结尾靠 `bytes.IndexAny(*c, ",} \t\r\n")` 找边界。单独一个 `"42"` 没分隔符会返回 `-1` 导致解析失败，补个空格才切得出来。

---

### 2. [internal/server/data.go](../../internal/server/data.go)（471 行）

**职责与调用方**：`POST /api/v2/write` 和 JSON `POST /api/v2/latest` 的主处理函数（`s.data`）；同时也把 `write`、`writeView`、`appendView`、`confirmWrite`、`latest`、`resolve`、`finalWriteCheck` 共享给 `transport.go`、`stream.go`、`query.go`、`querybin.go`。

**关键结构与池**：
- `target`（[data.go:19-25](../../internal/server/data.go#L19-L25)）：一次解析后的句柄包，包含 `{db, table, kind, identity, tableID}`。
- 4 个 `sync.Pool`（[data.go:199-202](../../internal/server/data.go#L199-L202)）：`pointPool`、`intPointPool`、`boolPointPool`、`stringPointPool`，预分配容量都是 `wire.MaxRows`（4096）。
- 4 个归还函数 `putFloatPoints` / `putIntPoints` / `putBoolPoints` / `putStringPoints`（[data.go:205-208](../../internal/server/data.go#L205-L208)）：固定三连——`clear(*p)` → `*p = (*p)[:0]` → `Pool.Put(p)`。

**核心函数逐步拆解**：

1. **`data()`**（[data.go:27-141](../../internal/server/data.go#L27-L141)）：
   - `decode(data, write)` 失败报 `400 INVALID_BATCH`。
   - `s.identity(hash, false)` 失败报 `401 UNAUTHORIZED`。
   - 按 `write` 决定要 `insertRows` 还是 `selectRows`，调 `s.resolve(o.trace, ...)`。
   - 检查 `h.kind` 必须是 `FloatKind`/`IntKind`/`BoolKind`/`StringKind` 之一（结构表等报 `422 UNSUPPORTED_DATA_KIND`）。
   - **写分支**（[data.go:56-107](../../internal/server/data.go#L56-L107)）：
     - 逐点校验类型：`IntKind` 强要求 JSON 字符串、能过 `ParseInt(10, 64)` 且不带 `"+"` 前缀；`StringKind` 长度不能超过 `tsdb.MaxTextBytes`（64 KiB）；不对就 `422 TYPE_MISMATCH`。
     - 复核 `authorized()` → 检查 `r.Context().Err()`（已取消直接静默 `return`）→ **调 `finalWriteCheck`** → 再查一次 `r.Context().Err()`。
     - 调 `s.write(permit, h, ...)`；任何错误都先 `s.recordWriteError(q.db, err)`（只有 `*os.PathError`、`*os.SyscallError`、`ENOSPC`、`EIO` 才会把库名写进 `s.recovery` 原子列表），再统一报 `503 WRITE_UNKNOWN`。成功回 `200 {"written": n, "outcome": "durable"}`。
   - **末值分支**（[data.go:108-140](../../internal/server/data.go#L108-L140)）：
     - 设 `budget := 1 << 20`（1 MiB），循环调 `h.latest(p.tag)`，扣减 JSON 转义前的 `len(p.tag) + len(item.Text)`（`IntKind` 且 `found` 时再扣十进制字符串长度）。超了报 `413 RESULT_TOO_LARGE`。
     - 返回前再复核一次 `authorized()`（防止查询途中权限被回收）。

2. **`write()` 与 `writeView()` / `appendView()`**（[data.go:143-272](../../internal/server/data.go#L143-L272)）：
   - `write()` 给 JSON 批写和 SQL INSERT 用，通过回调 `at(i) wire.Row` 从池里填切片进引擎；
   - `writeView()` 给 `transport.go` 的 QVB1 批写用，`appendView()` 直接读 `wire.View` 的列式字段，少一层 `wire.Row` 中转；`stream.go` 直接调 `appendView()`（因为它不走 `confirmWrite`，自己走异步 `submitRows`）。
   - 引擎 `Write*Batch` 返回前已经把点拷进 ingest 块了，所以池切片立刻 `put*Points` 归还，随后累加 `s.commits.appendNS`。

3. **`confirmWrite()`**（[data.go:274-296](../../internal/server/data.go#L274-L296)）：
   - **第 275 行先调 `permit.release()`** 归还 `dataSlots`（如果是 SQL INSERT 传入的 `permit == nil`，内部判空跳过）。
   - 增加 `obs.waiting` 和 `obs.waitingRows`。
   - 调 `s.commits.waitAcceptedRows(tableSync{h.db, h.table, &g.publishNS}, uint64(n), acceptedCb)`：如果 `permit != nil && permit.accepted != nil`，回调里给响应头加 `X-QV-Accepted: 1`、发 `WriteHeader(102)`、立刻 `Del("X-QV-Accepted")` 免得污染后面的 200 响应。
   - 等落盘返回后扣回 `waiting` 计数；无错就累加 `obs.confirmed` 和 `obs.batches`。

4. **`latest()`**（[data.go:298-335](../../internal/server/data.go#L298-L335)）：
   - 按 `h.kind` 调对应的 `QueryLatest*`；`StringKind` 顺手验一遍 `utf8.ValidString`，坏数据返回 `invalid`（外层转 `503 READ_FAILED`）。
   - 状态映射：`tsdb.ErrTagNotFound` → `"not_found"`；`!found` → `"empty"`；否则 `"found"`。

5. **`resolve()` 与 `resolveCode()`**（[data.go:337-437](../../internal/server/data.go#L337-L437)）：
   - 先查 `who.visible(name, table)`，不可见直接 `403 deniedCode`（绝不开冷库）。
   - 查 `s.meta` 缓存（`metaMu.RLock`），存的是 `{identity, tableID, kind}`。命中后仍要检查 `who.allowed(...)`、扣 `trace.databaseLimit(name, table)`、打开 `s.store.Database(name)`、再查一次 `who.allowed(...)`（防打开冷库期间被撤权）。
   - 未命中时先调 `s.store.DatabaseIdentity(name)`（失败返回 `403` 而非 `404`，避免暴露库是否存在），查配额 + 开库 + 拿 `db.TableID(table)` 和 `db.DescribeTable(table)`（这两处失败才返回 `404 deniedCode`），最后写入 `s.meta`。
   - `s.meta` 达到 `8192` 条时直接 `clear(s.meta)` 全清重建，没有 LRU。
   - `resolveCode` 只特化 `429 -> "QUOTA"` 和 `503 -> "DATABASE_CLOSING"`，其余返回传入的 `denied`（`"ACCESS_DENIED"` 或 `"QUERY_DENIED"`）。

6. **`finalWriteCheck()`**（[data.go:445-471](../../internal/server/data.go#L445-L471)）：
   - `ctx.Err() != nil` 返回 `(0, "")`，交由调用方自己决定怎么退。
   - 依次校验：`identity` 有效且 `u.account.ID == expectSubject` → `allowed(...)&insertRows != 0` → `h.db.TableID(table) == scope.TableID && scope.Identity == h.identity` → `!draining` → `!failed && !recoveryRequired(dbName)` → `!storageBlocked`（`507 LOW_DISK`）。

**读这里最容易问号脸的代码**：
1. **`putFloatPoints` 把长度切回 `[:0]`，下次 `Get()` 为啥直接 `(*fp)[:n]` 不会越界？** 因为池子 `New` 出来时底层数组 `cap` 固定是 `wire.MaxRows`（4096），而进引擎的批次大小不超过 4096，`[:0]` 只改 len 不改 cap；前面的 `clear(*p)` 是为了防止 `stringPointPool` 里的字符串底层字节一直被池子引用不释放。
2. **同样是写，为啥 `data.go:94` 在 `finalWriteCheck` 之后又查了一次 `r.Context().Err()`，而 `transport.go:47-51` 没有？** 这就是真实代码里两处轻微不一致：`data.go` 在客户端取消时会直接 `return` 不进引擎；`binaryWrite` 在 `finalWriteCheck` 遇到 `ctx.Err() != nil` 拿到 `(0, "")` 后会继续执行 `s.writeView`。而 `stream.go:438` 也显式写了 `if st != 0 || ctx.Err() != nil`。
3. **JSON 写 `IntKind` 为啥非要用字符串？** 因为 JSON number 按 IEEE-754 双精度表示，超过 $2^{53}$ 的 `int64` 在上游编码时就失真了；同时禁止 `"+123"` 保持规范唯一表示。

---

### 3. [internal/server/commit.go](../../internal/server/commit.go)（154 行）

**职责与调用方**：服务端唯一的写落盘合并器（`s.commits`）。`data.go` 的 `confirmWrite` 调 `waitAcceptedRows`；`stream.go` 的 `processStreamFrame` 调 `submitRows`；另外还有快捷封装 `confirm`、`wait`、`waitAccepted`（主要是同包辅助/测试用）。

**核心数据结构**（[commit.go:16-47](../../internal/server/commit.go#L16-L47)）：
- `tableSync{db *tsdb.Database, table string, publishNS *atomic.Uint64}`：实现 `syncSource` 接口，同时作为 `active` map 的 key（三个字段都可比较）。`Sync()` 先计时调 `t.db.SyncPoint(t.table)` 记入 `publishNS`，再调 `point.Sync()`。
- `syncGroup`：`mu` 保护 `active map[syncSource]*syncRound`；其余都是原子统计量（`failures`、`rounds`、`requests`、`confirmedRows`、`roundNS`、`waitNS`、`appendNS`、`publishNS`）。
- `syncRound`：`next`（下一轮指针）、`done`（关闭以唤醒同步等待者）、`err`、`rows`、`hooks []func(error)`（**仅在 `g.mu` 下向尚未开始 `Sync()` 的轮次追加**）。

**执行步骤拆解**：
- **`waitAcceptedRows(source, rows, accepted)`**（[commit.go:63-93](../../internal/server/commit.go#L63-L93)）：
  - 锁 `g.mu`，`requests++`，查 `head := g.active[source]`。
  - 若 `head != nil`：绝不插进 `head`，而是新建或复用 `head.next`，把 `rows` 累加上去，解锁。
  - 若 `head == nil`：建新 `syncRound` 放入 `active[source]`，解锁后起 `go g.drain(source, r)`。
  - **在解锁 `g.mu` 后、等 `<-r.done` 前**调用 `accepted()`（即发 HTTP 102）。这样既不持锁做网络 I/O，又保证发出 `X-QV-Accepted: 1` 前该批次已经登记到了未来的 sync 轮次里。
  - 等 `<-r.done`，累加 `waitNS`，返回 `r.err`。
- **`submitRows(source, rows, hook)`**（[commit.go:98-125](../../internal/server/commit.go#L98-L125)）：
  - 逻辑跟上面几乎一模一样，区别是不阻塞：包一层 `wrapped` 在执行 `hook(err)` 前顺手累加 `waitNS`，挂进 `r.hooks` 后立刻返回。
  - **关键效应**：同表的 HTTP POST 写和 QVS1 Stream 写共享同一个 `s.commits` 和 `active` 表，会自然合并进同一轮 `SyncPoint` + `Sync`。
- **`drain(source, r)`**（[commit.go:126-154](../../internal/server/commit.go#L126-L154)）：
  - `for r != nil` 循环：记录 `rounds++` → `r.err = source.Sync()` → 成功且 `r.rows > 0` 加 `confirmedRows`，失败加 `failures` → 记 `roundNS`。
  - 加 `g.mu`：取 `next := r.next`；若 `next == nil` 删 `active[source]`，否则 `active[source] = next`；拷贝并清空 `r.hooks`；`close(r.done)`；解锁。
  - **锁外**逐个执行 `hooks(r.err)`，然后 `r = next` 继续下一轮。

**读这里最容易问号脸的代码**：
1. **`close(r.done)` 在解锁前还是后？** 在 `g.mu` **内**（[commit.go:147-148](../../internal/server/commit.go#L147-L148)），但 `hooks` 挪到锁外执行。因为 `close` 只是内存操作不阻塞，而唤醒的 `waitAcceptedRows` 根本不用再抢 `g.mu`；反过来 `hook` 可能涉及 `recordWriteError` 或 channel 发送，绝不能捏着 `g.mu`。
2. **第 84 行 `rows` 为啥不直接用 `confirmedRows` 统计单次 `Sync` 行数？** 新创建并立刻启动 `drain` 的 `head` 只包含抢先起飞的那 1 个批次，后续同毫秒涌进来的 50 个并发请求全部挤进 `head.next`，所以真正大头合并发生在第二轮。

---

### 4. [internal/server/transport.go](../../internal/server/transport.go)（283 行）

**职责与调用方**：`http.go` 把 `POST /api/v2/batches` 分发给 `binaryWrite`，把 `POST /api/v2/scan` 分发给 `scan`。

#### A. `binaryWrite`（[transport.go:14-56](../../internal/server/transport.go#L14-L56)）
- 流程：`wire.Parse(body)`（失败 400 `INVALID_BATCH`）→ `s.identity`（401）→ `s.resolve`（带 `o.trace`）→ 检查 `string(h.kind) == b.Kind`（422 `TYPE_MISMATCH`）。
- **HTTP 102 提前通知条件**（[transport.go:38-45](../../internal/server/transport.go#L38-L45)），四个条件缺一不可：
  1. `r.ProtoMajor == 2`（HTTP/1.1 不发 102）；
  2. 请求头 `X-QV-Pipeline == "1"`；
  3. `s.gov.pipelineOK(o.trace)` 返回 `true`（[governor.go:250-269](../../internal/server/governor.go#L250-L269)：检查本次占用的每个配额键，若 `limit > 0 && counts[k] + 4 >= limit` 则拒绝开流水线，即 `pipelineCreditCap = 4`）；
  4. 非阻塞抢到 `s.pipelineCredits`（容量 `4`），并 `defer` 直到 `binaryWrite` 落盘返回才归还。
  任一条件不满足都不报错，静默退化回等落盘完只回 200 的串行模式。
- 调 `finalWriteCheck` → `s.writeView(permit, h, b)`（失败记 `recordWriteError` + `503 WRITE_UNKNOWN`）→ `o.durable(b.Len())`（手拼固定字节，零反射回 200 JSON）。

#### B. `scan`（[transport.go:68-283](../../internal/server/transport.go#L68-L283)）
- 入口校验：`strictJSON` + `parse` + `wire.Name`（DB/Table/Tag）+ `timestamp` 且 `start < end`（引擎闭区间 `[start, end-1]`）→ `identity` → `resolve` → 校验 `wire.ValidKind` → `allowed()` → `limits.tooWide(start, end-1)`（413 `QUERY_SPAN`）。
- 超时与取消：`context.WithTimeout(r.Context(), 25*time.Second)`，挂入 `s.track(o, cancel, req.DB, req.Table, "scan")` 供管理端 `POST /admin/v2/cancel` 远程打断。
- **分块参数与 `singleBlock` 借槽模式**：
  - 正常模式（占 `s.scans`，上限 2）：攒够 **`2048` 行** 或累计 **`textBytes >= 128<<10`（128 KiB）** 就推入发送队列。
  - `singleBlock == true`（两条长 scan 槽满后，`http.go:244-248` 借用 `shortScans` + `querySlots`）：一旦 `len(b.Rows) == 2048 || textBytes+len(text) > 128<<10` 直接返回 `errStreamBusy`（429 `BUSY`），**绝不一边占着引擎快照一边写网络**。
  - 切片扩容技巧（[transport.go:231-235](../../internal/server/transport.go#L231-L235)）：起步容量 `64`（短扫描不浪费内存）；一旦超过 64 且 `< 2048`，一步跳到 `cap = 2048`。
- **有界排队（最多 3 块同时在飞）**：
  - `b.Rows` 里正在攒 1 块 + `queue = make(chan scanBlock, 1)` 里最多排 1 块 + 后台 writer 协程正在发 1 块。
  - **短扫描快路径**（[transport.go:185-190](../../internal/server/transport.go#L185-L190)）：如果 `queue == nil && final`（全程只 1 块），`VisitRange` 已经释放了快照，直接在当前协程调 `writeBlock(part)`，省掉 goroutine 和 channel。
  - 背压超时（[transport.go:209-219](../../internal/server/transport.go#L209-L219)）：非阻塞塞 `queue` 失败就等 `2s` 定时器；超时给 `obs.stalls++` 并返回 `context.DeadlineExceeded`。
- **`writeBlock` 写超时切换**（[transport.go:132-166](../../internal/server/transport.go#L132-L166)）：
  - 每次写前复核 `allowed()` 和 `ctx.Err()`。
  - 设短写超时 **`3s`** → 写 12 字节小端帧头（`len` + 累计行数 `total`）+ QVB1 payload → `rc.Flush()`。
  - Flush 成功后立刻把 write deadline **拨回 `ctx.Deadline()`（25s）**，避免下次网络抖动把磁盘读块的时间也卡死。
- **结束帧与中断规则**（[transport.go:256-282](../../internal/server/transport.go#L256-L282)）：
  - 正常结束：写 12 字节帧头 `[uint32(0), uint64(total)]`（无 payload），置 `o.trace.status = 200`。
  - 中途出错/`ctx.Err() != nil`/`!allowed()`：**绝不发结束帧**。只有 `total == 0`（第一块都还没发出去）才回 JSON 错误码；已经发过块的直接静音退出，客户端靠收不到 `len=0` 尾帧识别断流。

**读这里最容易问号脸的代码**：
1. **为啥 `send(false)` 等 `queue` 2s 超时后，如果 `total == 0` 返回的可能是 `503 SCAN_FAILED` 而不是 `504 QUERY_TIMEOUT`？** 看 [transport.go:218](../../internal/server/transport.go#L218) 和 [258-274](../../internal/server/transport.go#L258-L274)：`send(false)` 返回的是值 `context.DeadlineExceeded`，并不会取消 `ctx`！所以 `switch` 里检查 `ctx.Err() != nil` 不命中，一路掉进 `default:` 报 `503 SCAN_FAILED`。
2. **`writeBlock` 怎么把 `total` 写在帧头第 4..12 字节？** 第 1 块 `total=0`，第 2 块是第 1 块的行数，终结帧才是总行数——它代表的是“这一块之前的起始行数偏移”。

---

### 5. [internal/server/stream.go](../../internal/server/stream.go)（556 行）

**职责与调用方**：`http.go:196-206` 验证 `ProtoMajor == 2`（否则 `426 HTTP2_REQUIRED`）和 `Content-Type == "application/vnd.qv.stream"`（否则 `415 MEDIA`）后调用 `s.serveStream(o, r, hash)`。注意 `http.go:182` 刻意跳过了外层的 `identity` 和 `trace.user(classWrite)`，由 `serveStream` 自己验一次身份并按**每一帧**单独抢配额。

**硬性常量**（[stream.go:38-44](../../internal/server/stream.go#L38-L44)）：

| 常量 | 值 | 用在哪 |
| --- | --- | --- |
| `maxStreamInFlight` | `32` | `ring`、`doneFlags`、`ringFree`、`doneCh`、`newSubs` 容量上限 |
| `streamDrainTimeout` | `30s` | 收到 `faultCh` 或 `readDone` 终止信号后，等剩余 `< S` 落盘的最大时间 |
| `streamReadIdle` | `45s` | 每次读 16 字节帧头前的读超时 |
| `streamReadBody` | `15s` | 每次读帧体 payload 前的读超时 |
| `streamWriteDeadline` | `15s` | 每次写 Ack/Error/Ping 帧前的写超时 |

**关键状态变量**（[stream.go:116-129](../../internal/server/stream.go#L116-L129)）：
- `ring []streamSlot`（len 32）：存 `{seq, rows, ticket, err}`，槽位下标由 `ringFree` 分配和回收。
- `doneFlags []bool`（len 32）：标记该槽位是否已收到 `syncGroup` 完成回调。
- `pending []int`：按 `seq` 严格递增排队的已 `appendView` 但尚未 ACK 的槽下标。
- `ackSeq uint64`：本地已连续确认落盘的最高 `seq`；`lastSent uint64`：已成功 flush 给客户端的最高 ACK `seq`。
- `inflightG *streamInflightTracker`（[stream.go:333-357](../../internal/server/stream.go#L333-L357)）：本流私有的 `map[int]int`，精确记录自己往全局 `obs.streamInflight` / `obs.streamInflightRows` 加了多少；释放单槽调 `remove`、退出 `defer` 调 `removeAll`，一律用 `Add(-1)` / `Add(-r)` 做 delta，绝不覆盖全局值。

**两个协程的分工拆解**：

1. **reader 协程 `streamRead` + `processStreamFrame`**（[stream.go:359-530](../../internal/server/stream.go#L359-L530)）：
   - `expected := uint64(1)` 递增循环读 16 字节帧头。
   - `io.ReadFull(hdr)` 出错（且 `ctx` 未取消）→ 发 `streamFault{eof: true}`（正常半关闭，排空前面已提交的全部帧）。
   - `StreamPing`（必须 `n == 0`，否则 `400 INVALID_STREAM`）→ 非阻塞塞 `pingCh` 继续读下一帧。
   - **只要不是 `StreamData` 或 `seq != expected`**（含客户端乱发 Ack/Error）→ 发 `400 INVALID_STREAM`（reason: `"seq"`）退出。
   - 读 body 超时/短读（且 `ctx` 未取消）→ 发 `streamFault{status: 400, code: "BODY", seq: seq, reason: "short_body", unknown: true}` 退出。
   - 调 `processStreamFrame`：`<-ringFree` → `wire.Parse` → `s.identity` → `s.resolve(nil, ...)`（`trace` 传 `nil`！）→ 类型校验 → `s.gov.waitBatchQuota`（最多 120ms，每 10ms 轮询一次并检查 `identityStillValid`，撤销报 401，超时报 429 `QUOTA`）→ 抢 `s.dataSlots`（记 `streamSlotWaitNS`）→ **`finalWriteCheck`（若 `st != 0 || ctx.Err() != nil` 立刻放 slot 和 ticket）** → `s.appendView` → **立刻释放 `dataSlots`** → 保留 `ticket` 填入 `ring[slotIdx]`（`owned = true`）→ 调 `s.commits.submitRows`（hook 里**无视客户端断没断**，只要 `syncErr != nil` 就 `s.recordWriteError`，再塞 `doneCh`）→ `newSubs <- slotIdx`。

2. **主循环 `serveStream` + `drainReady`**（[stream.go:193-319](../../internal/server/stream.go#L193-L319)）：
   - 每轮先调 `drainReady()` 从 `pending[0]` 顺序收割：
     - **队头 sync 失败**（`doneFlags[head] && ring[head].err != nil`）：先把 `ackSeq > lastSent` 刷出 `StreamAck(ackSeq)`；`obs.unknown++`；发 `StreamError(seq, 503 WRITE_UNKNOWN, "sync")`；释放 `pending` 里所有剩余槽并返回 `false` 终止。
     - **队头 `seq >= terminal.seq`（非 EOF）**：防御性丢弃不发 ACK，释放槽。
     - **队头 `!doneFlags[head]`**：立刻 `break`，严禁跨洞 ACK。
     - **队头成功**：`obs.confirmed += rows`、`obs.batches++`、`ackSeq = seq`、`releaseLocalSlot(head)`（放 `ticket`、减 `inflightG`、清 `doneFlags`、归还 `ringFree`）。
     - 若 `ackSeq > lastSent` 且 `(progressed || lastSent == 0)`，刷出累计 `StreamAck(ackSeq)`，`lastSent = ackSeq`。
   - 紧接着检查 `terminal != nil`：当 `ackSeq == lastSent && (terminal.eof || ackSeq >= terminal.seq-1) && !hasBeforeTerminal(pending, ring, terminal.seq)` 时：
     - `eof` → `status = 200` 退出；
     - 否则发 `StreamError(terminal.seq, problemJSON(...))`（`terminal.unknown || code == "WRITE_UNKNOWN"` 时强转 `503 WRITE_UNKNOWN`），更新 `denied`/`limited`，**立刻 `return` 经 `defer` 释放 `streamSlots` 和 `streamActive`**。
   - **心跳保活**：`tick` 每 `3s` 触发；只要 `time.Since(lastTouch) >= 9s`，补发一个 `StreamAck(lastSent)`。
   - 底部三个小辅助函数（[stream.go:532-556](../../internal/server/stream.go#L532-L556)）：`identityStillValid` 核对身份未撤销且 `account.ID` 没变；`recoveryRequired` 检查原子切片 `s.recovery` 是否包含当前库；`resolveReason` 把 429/403/503/404 翻成简短字符串。

**读这里最容易问号脸的代码**：
1. **看 [stream.go:291-292](../../internal/server/stream.go#L291-L292)：为啥注释反复强调不能把 `readDone = nil`？** 因为 `defer` 也要等 `<-readDone`（最多 2s），置 `nil` 会导致 `defer` 白等 2 秒。**但副作用也很真实**：如果 reader 已经退出、且 `terminal != nil` 但 `< S` 的批次还没 sync 完，`select` 里 `case <-readDone` 会一直处于就绪状态，导致主循环短暂自旋轮询直到 `drainReady` 收完所有 `< S` 的批次或 `drainTimer` 超时。
2. **读帧体半路断了（`short_body`）明明没进引擎，为啥客户收到的是 `503 WRITE_UNKNOWN`？** [stream.go:522](../../internal/server/stream.go#L522) 把 `short_body` 的 `unknown` 设成了 `true`，主循环 [stream.go:253](../../internal/server/stream.go#L253) 见到 `terminal.unknown` 就统一改写 `503 WRITE_UNKNOWN`（保守处理）。
3. **既然 `newSubs <- idx` 在 `submitRows` 后面，万一 `doneCh` 先被主循环选中怎么办？** 没事！`ring[idx]` 的字段早在 `submitRows` 前写完（由 channel 建立 happens-before）；`doneCh` 先把 `doneFlags[idx] = true`，随后 `newSubs` 把 `idx` 追进 `pending`，下一轮 `drainReady()` 直接收割。
4. **`s.resolve` 传了 `trace = nil`，那库空闲关闭怎么办？** `resolve` 不拦 `closing`（因没调 `databaseLimit`），但紧接着 `waitBatchQuota` 里的 `acquireBatch` 会调 `g.pinLocked(db)` 返回 `false`，轮询满 120ms 后按 `429 QUOTA` 终止流。

---

### 6. [internal/server/query.go](../../internal/server/query.go)（520 行）

**职责与调用方**：`http.go:350` 把非二进制 `POST /api/v2/query`（`sql=false`）和未映射的 `POST /api/v2/sql`（`sql=true`）送到 `s.query`；`http.go:340` 把 `SHOW series` 送到 `s.series`。

**关键结构**（[query.go:20-86](../../internal/server/query.go#L20-L86)）：
- `functions` / `comparisons`：映射 7 个聚合函数（`count`/`first`/`last`/`avg`/`sum`/`min`/`max`）和 6 个比较符（`=`/`!=`/`<`/`<=`/`>`/`>=`）。
- `queryBody.plan()`：校验 `[Start, End)` 转成引擎闭区间 `[lo, hi] = [start, end-1]`；默认 `op = "range"`；`window` 必须带 `every` 和 `fn`；`range` 不准带 `fn`。
- `statement`：SQL 请求体 `{DB, SQL, Mode, Cursor, Params, Page}`。
- `continuation`：游标载荷 `{Binding, Next, Expires, Remaining}`。

**核心流程拆解**：

1. **SQL `mode == "write"` 分支**（[query.go:126-146](../../internal/server/query.go#L126-L146)）：
   - 禁带 `page_size`（用 `hasPage(b)` 抓显式 `0`）或 `cursor`。
   - 把 `parseSQL` 产出的 `q.points` 打包成 JSON `{"db": a.DB, "table": q.table, "points": q.points}`（超过 `1 MiB` 报 `413 TOO_LARGE`）。
   - 调 `o.trace.user(classWrite)` 切工作负载并扣写配额，然后调用 **`s.data(o, r, hash, wire, true, nil)`**。传 `permit = nil` 是因为外层 `http.go` 占的是 `querySlots` 不是 `dataSlots`。

2. **签名游标分页 `encodeCursor` / `resume`**（[query.go:88-102](../../internal/server/query.go#L88-L102)、[189-198](../../internal/server/query.go#L189-L198)）：
   - 编码：`base64rawurl(HMAC-SHA256(payload) || payload)`，token 最长 `512` 字节，有效期固定 `300s`（5 分钟）。
   - `binding` 用 SHA-256 绑定 5 样东西：`hash`（凭证哈希）+ `policy.Revision`（策略修订号，**改一次账号/权限，全局旧游标立刻作废**）+ `scope.Identity` + `scope.TableID` + `normalized`（把 `Cursor` 清空后重新 Marshal 的请求）。
   - 校验失败或过期一律返回 `410 CURSOR_EXPIRED`。恢复后覆盖 `q.lo = c.Next`、`q.limit = c.Remaining`。

3. **分页上限与探测技巧**（[query.go:165-210](../../internal/server/query.go#L165-L210)）：
   - 默认 `page = 1000`，硬顶 `4096`，`StringKind` 强制收紧到 `min(page, 16)`；显式 `"page_size": 0` 会被 `hasPage(b)` 拒绝。
   - **故意多要 1 行**（`Limit: page + 1`）来探测有没有下一页；唯独 `q.limit == page`（刚好收尾）时改成 `Limit: page`。
   - 查询总超时 **`5s`**（对比 `scan` 是 `25s`），挂 `s.track` 支持管理员取消。

4. **列类型与 `explain`**（[query.go:218-249](../../internal/server/query.go#L218-L249)）：
   - `time`/`bucket` → `"timestamp_ns"`；`count` → `"int64"`；`sum`/`avg` → `"float64"`；`min`/`max` 保留源表类型（非数值表报 `422 NOT_NUMERIC`）。
   - `explain == true` 直接吐计划（`series: 1`）不查引擎。
   - `aggregate` 把 `opts.MaxPoints` 改成 `limits.AggregatePoints`（为 0 时默认 `1000000`），`run()` 里把 `opts.Limit` 清零。

5. **`predicate.condition` / `numeric` / `scalar` / `stat`**（[query.go:293-392](../../internal/server/query.go#L293-L392)）：
   - 递归把 `not`/`and`/`or` 树翻译成 `tsdb.Not`/`And`/`Or`/`Cond`。`BoolKind` 只许 `=`/`!=`。
   - `numeric`：遇到 `NaN`、`±Inf` 或**负零 `-0.0`** 改返回 `{"float_bits":"0x%016x"}`。
   - `scalar`：`int64` 和 `count` 转十进制字符串（防 JS 丢精度）。
   - **`run()` 的 window 空桶特例**（[query.go:433-437](../../internal/server/query.go#L433-L437)）：`FloatKind` 表做 `avg`/`sum`/`min`/`max` 时，如果值是 `NaN`（空桶），输出 JSON `null` 而不是 `float_bits`。
   - `StringKind` 结果在返回前再核一遍 `1 MiB` 字符串预算和 UTF-8 合法性。

6. **`series()`**（[query.go:480-520](../../internal/server/query.go#L480-L520)）：给 `SHOW series` 用，调 `h.db.SampleTags(q.Table, q.Limit)`，同样扣 `1 MiB` 字节预算，返回单列 `tag`。

**读这里最容易问号脸的代码**：
1. **`q.limit == 0` 时 `next_cursor` 里的 `Remaining` 怎么算？** `max(0, q.limit-page)` 结果还是 `0`，恢复后 `if q.limit > 0` 不生效，刚好表示“不限总行数”。
2. **多聚合列 `SELECT count(*), avg(value)` 为啥能跑通？** 看 [query.go:419-425](../../internal/server/query.go#L419-L425)：`aggregate` 调完一次 `h.db.Aggregate` 拿到包含全部字段的 `AggregateResult`，然后 `emit` 循环 `q.fields` 用 `stat(*a, f.src)` 各取各的。

---

### 7. [internal/server/querybin.go](../../internal/server/querybin.go)（289 行）

**职责与调用方**：`http.go:318-322` 在 `Content-Type` 分别是 `application/vnd.qv.latest` 或 `application/vnd.qv.query` 时，分发给 `binaryLatest`（`QVL1` → `QVR1`）和 `queryBinary`（`QWQ1` → `QWR1`）。

#### A. `binaryLatest`（[querybin.go:19-79](../../internal/server/querybin.go#L19-L79)）
- 流程：`wire.ParseLatest` → `identity` → `resolve` → 类型白名单 → 循环调 `h.latest(tag)` → 扣 `1 MiB` 预算（只扣 `len(tag)+len(item.Text)`，不扣 Int 十进制位数，因为二进制直接写 8 字节）→ `item.Append` → 写回 `wire.LatestMedia`。
- 小坑：循环中途如果 `r.Context().Err() != nil || !authorized()`，第 54 行直接 `return` 没调 `o.fail`。

#### B. `queryBinary`（[querybin.go:84-227](../../internal/server/querybin.go#L84-L227)）
- 只支持多测线的 `range` 和 `window`（不支持 `aggregate`、`latest`、`filter`、cursor）。
- `req.End - 1` 转闭区间 `hi`；超时 `5s`；`window` 时 `opts.MaxPoints` 默认 `1000000`；整个回复字节硬顶 `wire.MaxQueryReplyBytes`（`4 MiB`）。
- **原地回填测线段头**（[querybin.go:147-214](../../internal/server/querybin.go#L147-L214)）：
  - 先写 5 字节占位（`status=0` + `uint32(0)`），记下 `secStart`。
  - `range` 走零拷贝 `VisitRange`，到 `limit` 返回哨兵 `errQueryRows` 提前收工（外层把它当 `nil`）。
  - 遇到 `tsdb.ErrTagNotFound` 时**不报错中断整批查询**，而是截回 `out = out[:secStart]` 改写成 `QueryStatusMissing (1)` + `uint32(0)` 继续下一条测线。
  - 成功完结后直接 `PutUint32(out[secStart+1:secStart+5], uint32(rows))`。

#### C. `windowValue` 与 `aggValueKind` 聚合结果类型规则（[querybin.go:234-289](../../internal/server/querybin.go#L234-L289)）

| 条件 | `windowValue` 返回 | `aggValueKind` 返回 | 编码到 QWR1 `flags` |
| --- | --- | --- | --- |
| `fn == "count"`（任意源表） | `uint64(v.Count)`, `""`, `null=false` | `"int"` | `1 << 4` |
| `variant.TypeFloat64` | `Float64bits(f)`；仅 `FloatKind` 且 `avg`/`sum`/`min`/`max` 且 `IsNaN(f)` 置 `null=true` | `"float"` | `2 << 4`（可置 bit 0） |
| `variant.TypeInt64` | `uint64(i)`, `""`, `null=false` | `"int"` | `1 << 4` |
| `variant.TypeBool` | `1`/`0`, `""`, `null=false` | `"bool"` | `3 << 4` |
| `variant.TypeString` | `text`；非法 UTF-8 置 `""`, `null=true` | `"string"` | `4 << 4`（可置 bit 0） |
| `default`（空值/无类型） | `NaN bits`, `""`, `null=true` | `StringKind` 表给 `"string"`，否则 `"float"` | `4<<4\|1` 或 `2<<4\|1` |

注意：`querybin.go:108-112` 已经把非数值表的 `min`/`max`/`sum`/`avg` 拦成 `422 NOT_NUMERIC` 了，所以 `default` 分支里的 `StringKind -> "string"` 主要是为了接住字符串表做 `first`/`last` 时遇到的空桶。

**读这里最容易问号脸的代码**：
1. **`range` 超 `4 MiB` 的判定顺序**：[querybin.go:157-164](../../internal/server/querybin.go#L157-L164) 先追加完当前行、再检查 `len(out) > wire.MaxQueryReplyBytes`。因为还没往 `ResponseWriter` 写一个字节，所以客户端拿到的仍是干净的 `413 QUERY_LIMIT`。
2. **为啥 `queryBinary` 里循环遇 `ctx.Err()` 只 `break` 不直接 `return`？** 统一掉到 [querybin.go:216-226](../../internal/server/querybin.go#L216-L226) 按取消 `409` / 超时 `504` / 越权 `403` 输出响应。

---

### 8. [internal/server/sql.go](../../internal/server/sql.go)（435 行）

**职责与调用方**：手写词法器 `lex`、递归下降 `parser` 和 `parseSQL(sql, params, write) (plan, error)`；`query.go:120` 调它把 SQL 变成执行 `plan`。`sql_catalog.go` 也直接复用了这里的 `lex` 和 `parser`。

**词法器 `lex(s)`**（[sql.go:46-110](../../internal/server/sql.go#L46-L110)）：上限 **32768 字节**、**4096 个 token**。
- `'\''` 单引号字符串（`''` 转义）
- `'"'` 双引号标识符（`""` 转义）
- `'i'` 标识符/关键字（`[A-Za-z_][A-Za-z0-9_]*`）
- `'$'` 参数占位符（`$[A-Za-z_][A-Za-z0-9_]*`，`v` 不带 `$`）
- `'n'` 数字（以数字或 `-` 开头，贪婪吃掉 `[0-9.eE+-]` 后用 `json.Valid` 验合法性）
- `'p'` 标点与操作符（`(),;.*=!<>` 及 `<=`、`>=`、`!=`；**没有 `<>`，也没有算术符号**）

**语法器 `parser` 支持的模板与硬边界**：

| 语句类型 | 接受的语法 | 明确拒绝的边界 |
| --- | --- | --- |
| `INSERT`（写模式） | `INSERT INTO <table> (tag, time, value) VALUES (<t>, <t>, <v>), ...` | 列名和顺序固定死了，不准改顺序/缺列/多列；值只支持字符串/数字/布尔/`$param` |
| `SELECT`（range） | `[EXPLAIN] SELECT time, value [AS ...] FROM <table> WHERE ... [ORDER BY time [ASC\|DESC]] [LIMIT <n>]` | 最多 16 列、不准别名重复；必须有且只有一个 `tag = ...`；必须有上下界 `time`（且 `lo <= hi`） |
| `SELECT`（latest 特例） | `SELECT ... FROM <table> WHERE tag = '...' ORDER BY time DESC LIMIT 1` | 只有**无下界、无上界、无 value 谓词、`DESC`、`LIMIT 1`** 同时成立才转成 `op = "latest"`；其它所有 `DESC` 一律拒绝 |
| `SELECT`（aggregate） | `SELECT count(*), avg(value) ... FROM <table> WHERE tag = ... AND time ...` | 聚合模式不准同时选 `time` 或 `value` |
| `SELECT`（window） | `SELECT time_bucket('<dur>', time), <agg> FROM <table> WHERE ... GROUP BY time_bucket('<dur>', time)` | `len(q.fields)` **必须等于 2**（一次只能输出桶时间 + 1 个聚合列，不能像 JSON window 那样顺带出 `count`）；SELECT 和 GROUP BY 的宽度必须完全一致 |
| `WHERE` value 谓词 | `AND` 连接 `value <cmp> <v>`；`NOT` 与**加括号的** `(a AND b OR c)` | 顶层 `WHERE` 只认 `AND`，想写 `OR` 必须套圆括号；嵌套深度 `<= 12`，谓词项数 `<= 64` |
| `params` 参数 | `$name` 从 `params` JSON map 取出 | 展开总字节 `<= 1 MiB`；**传了未使用的参数直接报错**（`len(p.used) != len(params)`） |
| `duration(s)` | 正整数 + `ns`/`us`/`ms`/`s`/`m`/`h`/`d` | 不能以 `'0'` 开头，不能溢出 `MaxInt64` |

**读这里最容易问号脸的代码**：
1. **`LIMIT $n` 传 `{"n": "10"}` 为啥失败？** 看 [sql.go:363](../../internal/server/sql.go#L363)：`p.value()` 对 JSON 字符串保留了引号（`"\"10\""`），`strconv.ParseInt` 直接报错。必须传 JSON 数字 `10`。
2. **`WHERE time > '2026-...'` 专门防 `MaxInt64` 溢出，`<` 咋没防？** 看 [sql.go:313-328](../../internal/server/sql.go#L313-L328)：`>` 执行 `n++`，如果 `n == MaxInt64` 会回绕所以显式拦住；`<` 执行 `n--`，就算 `n == 0` 变成 `-1`，后面 `q.lo > q.hi` 也会拦下来（`lo >= 0`）。
3. **支持 `JOIN`、子查询、`GROUP BY tag`、`OFFSET`、多语句吗？** 全不支持；结尾最多允许一个 `;`，后面多一个 token 就返回 `invalid`。

---

### 9. [internal/server/sql_catalog.go](../../internal/server/sql_catalog.go)（165 行）

**职责与调用方**：`http.go:334` 在 `POST /api/v2/sql` 和 `POST /admin/v2/sql` 上先过 `strictJSON(b)`，再调 `catalogSQL(b, admin)`。它把目录/DDL/授权 SQL **翻译成既有控制面操作名 + JSON body**，绝不把任何 SQL 文本丢进存储引擎。

**分流规则**（[sql_catalog.go:27-35](../../internal/server/sql_catalog.go#L27-L35)）：
- 只有 **`!admin`** 且首 token 是 `select`、`explain`、`insert` 时，才返回 `("", nil, nil)` 放行给 `query.go`。
- 不能带 `page_size`、`cursor`、`params`；`mode` 只能是 `""` 或 `"read"`（`"read"` 下禁所有写操作）；`!admin` 时 `revision` 必须为 `0`。

| SQL 语句 | 监听端限制 | 翻译成的内部 `op` | 关键限制 |
| --- | --- | --- | --- |
| `SHOW series FROM <table> LIMIT <n>` | **仅 `!admin`** | `"SHOW series"`（转 `s.series`） | 必须带 `db`，`1 <= limit <= 1000` |
| `SHOW databases` | 数据/管理均可 | `"GET databases"` | — |
| `SHOW tables` | 数据/管理均可 | `"POST list-tables"` | 带 `db: a.DB` |
| `DESCRIBE <table>` | 数据/管理均可 | `"POST describe"` | 带 `db: a.DB` |
| `SHOW grants FOR <user>` | **仅 `admin`** | `"POST permissions"` | — |
| `CREATE DATABASE <db>` | **仅 `admin`** | `"POST databases"` | — |
| `CREATE TABLE <table> (value <kind>) [PRECISION <int>]` | **仅 `admin`** | `"POST tables"` | 类型关键字是 `float64`/`int64`/`bool`/`string`，翻成 `float`/`int`/`bool`/`string` |
| `ALTER TABLE <table> ADD FIELD <f> <kind>` | **仅 `admin`** | `"POST fields"` | 附 `revision` |
| `GRANT\|REVOKE <select\|insert> ON <db>.<table> TO\|FROM <user>` | **仅 `admin`** | `"POST grants"` / `"DELETE grants"` | 若 `a.DB` 非空必须和 `<db>` 一致；附 `revision` |

**读这里最容易问号脸的代码**：
1. **在管理端口 `/admin/v2/sql` 发 `SELECT ...` 会发生什么？** 看 [sql_catalog.go:27](../../internal/server/sql_catalog.go#L27)：`!admin` 不成立，不会放行；一路掉进 `default:` 分支被当成 `GRANT` 解析，然后报 `400 INVALID_SQL`。
2. **`SHOW series` 传 `LIMIT 10.0` 行不行？** 不行。`lex` 虽然允许 `'n'` token，但第 49 行 `strconv.Atoi(n.v)` 会失败。
3. **`GRANT select, select ON db.t TO u` 会报错吗？** 不会，循环里重复 `mask |= selectRows`，最后 `label(mask)` 输出 `"select"`。

---

## 四、合上代码自测

1. **Q：`POST /api/v2/batches` 开启 HTTP 102（`X-QV-Pipeline: 1`）时，假设表写配额 `limit = 5`，当前已经有 1 个在飞写请求（`counts[k] = 1`），第 2 个请求能拿到 HTTP 102 吗？**
   - 答：拿不到。看 `governor.go:265`（`pipelineOK`）的判断是 `counts[k] + pipelineCreditCap >= limit`，其中 `pipelineCreditCap = 4`。`1 + 4 >= 5` 为真，所以 `pipelineOK` 返回 `false`，静默退化为等落盘完才回 200 的串行模式。

2. **Q：QVS1 写入流中，`seq = 1` 和 `seq = 2` 已经 `appendView` 入引擎但还没 `sync` 完，此时收到 `seq = 3` 且触发了 `429 QUOTA`。客户端最终会收到哪几帧、什么顺序？**
   - 答：主循环先等 `seq = 1, 2` 都完成 `syncGroup` 落盘，发出 `StreamAck(2)`（并 flush）；确认 `ackSeq == lastSent && ackSeq >= 3-1 && !hasBeforeTerminal` 后，再发出 `StreamError(3)`（内含 `429`、`code: "QUOTA"`、`outcome: "rejected"`），随后立刻 `return` 释放 `streamSlots`。

3. **Q：在 `commit.go` 里，如果 `db1.t1` 正在跑 `Sync()`，此时一个 HTTP POST 写和一个 Stream 帧同时到达 `db1.t1`，它们会各自触发一次 `Sync()` 吗？会不会加入当前正在跑的那一轮？**
   - 答：不会加入正在跑的 `head`（因为 `head` 可能已经拍了 `SyncPoint`），但它们俩会被**合并进同一个 `head.next`**，等 `head` 完结后由同一轮 `SyncPoint` + `Sync` 一起确认。

4. **Q：用 `queryBinary`（`QWQ1`）一次查询 3 条测线 `[a, b, c]`，其中 `b` 不存在，整个请求会返回 `404` 吗？**
   - 答：不会。`querybin.go:193-198` 捕获到 `tsdb.ErrTagNotFound` 时，会把 `out` 截回 `secStart` 并改写该段为 `status = QueryStatusMissing (1)`、`row_count = 0`，继续查 `c`，最终返回 HTTP 200。

5. **Q：SQL `SELECT time_bucket('1m', time), avg(value), count(*) FROM t WHERE tag='a' AND time >= '0' AND time < '60000000000' GROUP BY time_bucket('1m', time)` 会成功吗？**
   - 答：会失败（`400 INVALID_SQL`）。`sql.go:272` 硬性要求 `window` 模式下 `len(q.fields) == 2`，只能输出桶时间和 1 个聚合列。如果去掉 `GROUP BY` 改成纯 `aggregate` 查询多个聚合列，倒是允许的。
