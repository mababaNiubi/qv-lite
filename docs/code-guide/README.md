# qv-lite 代码精读指南（零 AI 味版）

这套文档只有一个目的：**帮你跳过过时文档和乱糟糟的命名，直接对照真实 Go 源码把全部 154 个业务文件读懂。**

每一篇都直接读源码写出来，**没有参考仓库里原有的任何 `.md` 文档**，也没有照搬可能过时的注释。涉及二进制格式、锁顺序、并发状态机和常量数值的地方，全部挂了可点击的相对路径和真实行号。

- 先看主线：[01 · 端到端四条主流程](01-end-to-end-flows.md)
- 返回原文档入口：[docs/README.md](../README.md)

---

## 一、全系统鸟瞰：其实就两大块

别被 154 个文件吓到，整个仓库清清爽爽分成两半：**左边是纯本地嵌入式时序库 `tsdb/`，右边是套在它外面的 HTTPS 服务、协议和客户端。**

```mermaid
flowchart TD
    subgraph ClientSide["外部客户端与命令行"]
        CLI["cmd/qvctl (3 文件, 817 行)"]
        SDK["client/ Go SDK (5 文件, 2693 行)"]
    end

    subgraph Proto["共享协议与配置 (不依赖 tsdb)"]
        WIRE["internal/wire/ (4 文件, 858 行)"]
        PROF["internal/localapi/ (1 文件, 136 行)"]
    end

    subgraph ServerSide["独立服务端"]
        CMD["cmd/qv-server/ (6 文件, 761 行)"]
        SRV["internal/server/ (19 文件, 5753 行)"]
    end

    subgraph Engine["嵌入式存储引擎 tsdb/ (纯本地, 无网络依赖)"]
        API["tsdb/v2.go (1 文件, 184 行)"]
        ENG["tsdb/engine/ (66 文件, 12886 行)"]
        PRIM["disk(4) / memtable(3) / wal(7) (1927 行)"]
        CODEC["tsdb/columncodec/ (17 文件, 3580 行)"]
        QVP["tsdb/qvp(12) / archive(6) (2850 行)"]
    end

    CLI --> PROF
    SDK --> PROF
    SDK --> WIRE
    CMD --> SRV
    CMD --> PROF
    SRV --> WIRE
    SRV --> PROF
    SRV --> API
    API --> ENG
    ENG --> PRIM
    ENG --> CODEC
    ENG --> QVP
    QVP --> CODEC
    QVP --> PRIM
```

依赖非常干净：`client/` 和 `internal/wire/` 完全不依赖 `tsdb/`；服务端 `internal/server/` 只通过 `tsdb/v2.go` 重导出的公开接口调用引擎。

---

## 二、为什么现在看代码会觉得“特别乱”？（6 条大实话）

1. **旧文档误导**：仓库里某些旧设计文档还在画 gRPC / Protobuf / 分层子目录，实际代码里根本没有——真正跑的是 **TLS 1.3 + HTTP/2 + JSON / 私有小端二进制协议**（`QVB1`、`QVL1`/`QVR1`、`QWQ1`/`QWR1` 和无魔数 16B 帧头的 `QVS1`）。
2. **`tsdb/engine/` 平铺了 66 个文件**：写、刷、合并、查询、恢复、对外 API、各种 `part_*.go` 全挤在同一个包里，没有子包。按本指南切开成 **05（骨架）/ 06（写入）/ 07（刷盘合并）/ 08（查询）** 4 块看，瞬间就清爽了。
3. **同一件事两套名字 / 同一个名字多处复用**：
   - **`part` 和 `extent` 是同一个东西**：`engine` 叫 `part`，底层 `qvp/archive` 和临时文件 `.qv-extent-*.tmp` 叫 `extent`。
   - **两套“预算”毫不相干**：`WALBudgetBytes` 管库级**磁盘**日志上限（默认 `256 MiB`）；`WriteBufferBytes` 管单张**定长表**的内存上限（变长表强制置 `0`）。
   - **`MemtableBytes` 被身兼三职**：活动内存表封表软阈值、变长表的接入块字节上限、变长表大 WAL 缓冲释放阈值。
4. **为了压性能拆出大量快慢双路径**：同一件事经常写两三套实现（普通行组 vs 12B 头短行组、无过滤 `readSnapshot` vs 通用 `scanStream`、固定浮点十进制刻度 vs `TickRepairs` 位差修补 vs XOR、`QVS1` 全双工流 vs `POST /batches` HTTP 102 管线），初看会以为是重复代码。
5. **并发状态和注释轻微打架**：比如 `table.go` 注释说 `ingest.mu` 在 `flush.mu` 前面，但实际 `flushLoop` 持 `flush.mu` 时拿了 `ingest.mu`；表里还同时存在 `Table.failed`、`flush.closing`、`ingest.{closing,abort,err,fail}` 三套关闭/失败字段；`table.go` 注释还提到了早已不存在的 `api_tables.go`。
6. **测试文件比业务文件还多**：全仓共有 167 个 `*_test.go` 和 154 个业务 `.go` 文件混在同目录。用 GoLand/VS Code 看代码时，建议先按 `*_test.go` 过滤掉再读主干。

---

## 三、4 阶段推荐阅读路线

不用从第 1 页死磕到第 13 页，按你当前想搞懂的东西挑路线：

- **路线 A：1 小时先搞懂全貌**
  只读 [01-end-to-end-flows.md](01-end-to-end-flows.md) → [05](05-engine-store-and-table.md) 的“一、二节” → [11](11-server-data-and-sql.md) 的“一、二节” → [12](12-client-sdk-and-cli.md) 的“一、二节”。
- **路线 B：自底向上吃透存储引擎（写/刷/查/编码）**
  [02](02-tsdb-primitives.md) → [04](04-tsdb-qvp-archive.md) → [05](05-engine-store-and-table.md) → [06](06-engine-write-pipeline.md) → [07](07-engine-flush-merge-parts.md) → [08](08-engine-query-api.md) → 最后再啃纯算法的 [03 columncodec](03-tsdb-columncodec.md)。
- **路线 C：排查线上服务、权限、配额或断流问题**
  [09](09-wire-and-profile.md) → [10](10-server-core-and-security.md) → [11](11-server-data-and-sql.md) → [12](12-client-sdk-and-cli.md)（重点盯 `lane.go` 和 `stream.go`）。
- **路线 D：查某一个具体 `.go` 文件**
  直接在下面的 [154 文件总索引](#五全部-154-个业务-go-文件速查总索引) 里 `Ctrl+F` 搜文件名，跳进对应精读篇章。

---

## 四、13 篇精读文档导览

| 编号 | 文档 | 覆盖包 / 主题 | 文件数 | 源码行数 |
| :---: | --- | --- | ---: | ---: |
| 01 | [01-end-to-end-flows.md](01-end-to-end-flows.md) | 四条端到端主流程与 8 个跨模块踩坑点 | — | — |
| 02 | [02-tsdb-primitives.md](02-tsdb-primitives.md) | `tsdb/disk`、`tsdb/memtable`、`tsdb/wal` | 14 | 1,927 |
| 03 | [03-tsdb-columncodec.md](03-tsdb-columncodec.md) | `tsdb/columncodec`（`QVC\x01` 全部 `mode` 与决策树） | 17 | 3,580 |
| 04 | [04-tsdb-qvp-archive.md](04-tsdb-qvp-archive.md) | `tsdb/qvp`、`tsdb/qvp/archive`（`QVA1`/`QVP2`/`QCX1`） | 18 | 2,850 |
| 05 | [05-engine-store-and-table.md](05-engine-store-and-table.md) | `tsdb/v2.go` + Store/Database/Table 骨架、WAL 协调、恢复与关闭 | 27 | 3,975 |
| 06 | [06-engine-write-pipeline.md](06-engine-write-pipeline.md) | 引擎写入入口、接入队列、写预算、WAL 构帧与复合值打包 | 12 | 2,776 |
| 07 | [07-engine-flush-merge-parts.md](07-engine-flush-merge-parts.md) | 封表、六步原子提交、分层合并、稀疏回收与 `part*.go` | 16 | 2,923 |
| 08 | [08-engine-query-api.md](08-engine-query-api.md) | `Database` 门面、无锁快照、归并扫描、过滤聚合与末值缓存 | 12 | 3,396 |
| 09 | [09-wire-and-profile.md](09-wire-and-profile.md) | `internal/localapi`、`internal/wire`（4 套线协议字节图） | 5 | 994 |
| 10 | [10-server-core-and-security.md](10-server-core-and-security.md) | `cmd/qv-server` + HTTPS 路由、安全认证、DDL、配额与监控 | 16 | 3,363 |
| 11 | [11-server-data-and-sql.md](11-server-data-and-sql.md) | 数据端写入、`syncGroup`、HTTP 102/scan、`QVS1`、JSON 与 SQL | 9 | 3,151 |
| 12 | [12-client-sdk-and-cli.md](12-client-sdk-and-cli.md) | `client/` Go SDK 状态机（`lane`/`stream`）与 `cmd/qvctl` | 8 | 3,510 |
| — | **合计** | **全仓全部非测试 `.go` 业务文件（不含 `docs/` 示例）** | **154** | **32,445** |

---

## 五、全部 154 个业务 `.go` 文件速查总索引

### `client/`（5 文件，2,693 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [client/client.go](../../client/client.go) | 410 | TLS 1.3 + HTTP/2 初始化、自动续登、单批 `Write` 与有界 `Scan` | [12](12-client-sdk-and-cli.md) |
| [client/lane.go](../../client/lane.go) | 1047 | 单 `(Client, Table)` 合批协调器、`l.pending` 有序队列与切流 epoch | [12](12-client-sdk-and-cli.md) |
| [client/query.go](../../client/query.go) | 317 | `Query`/`SQL` 分页与 `Latest`/`LatestValues`/`Range`/`Windows` 查询 | [12](12-client-sdk-and-cli.md) |
| [client/stream.go](../../client/stream.go) | 649 | `laneBatch` 五态常量与 `QVS1` 全双工流收发、200ms 宽限与重放判定 | [12](12-client-sdk-and-cli.md) |
| [client/writer.go](../../client/writer.go) | 270 | 业务写入句柄：`slots=4` 背压、切片池、`Confirmed` 前缀、`Flush`/`Close` | [12](12-client-sdk-and-cli.md) |

### `cmd/qv-server/`（6 文件，761 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [cmd/qv-server/backup.go](../../cmd/qv-server/backup.go) | 213 | 离线备份、SHA-256 清单校验与独立目录恢复 | [10](10-server-core-and-security.md) |
| [cmd/qv-server/connections.go](../../cmd/qv-server/connections.go) | 55 | `boundedListener` 与 `countedConn` 并发连接限流 | [10](10-server-core-and-security.md) |
| [cmd/qv-server/main.go](../../cmd/qv-server/main.go) | 232 | 命令行模式入口、先管后数双端口监听与排空关停 | [10](10-server-core-and-security.md) |
| [cmd/qv-server/operations.go](../../cmd/qv-server/operations.go) | 235 | `server.json` 读取、`-init`、换证、2s 资源巡检与磁盘告警 | [10](10-server-core-and-security.md) |
| [cmd/qv-server/space_unix.go](../../cmd/qv-server/space_unix.go) | 13 | Unix 平台可用磁盘空间查询 | [10](10-server-core-and-security.md) |
| [cmd/qv-server/space_windows.go](../../cmd/qv-server/space_windows.go) | 13 | Windows 平台可用磁盘空间查询 | [10](10-server-core-and-security.md) |

### `cmd/qvctl/`（3 文件，817 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [cmd/qvctl/control.go](../../cmd/qvctl/control.go) | 570 | 全部数据/管理子命令、会话绑定文件、拉 `revision` 与 `insert` 校验 | [12](12-client-sdk-and-cli.md) |
| [cmd/qvctl/main.go](../../cmd/qvctl/main.go) | 151 | 命令行单次 TLS 请求 `exchange`、基础读写与不确定错误提示 | [12](12-client-sdk-and-cli.md) |
| [cmd/qvctl/watch.go](../../cmd/qvctl/watch.go) | 96 | 定时拉取 `/admin/v2/metrics` 差分打印吞吐和延迟分桶 | [12](12-client-sdk-and-cli.md) |

### `internal/localapi/`（1 文件，136 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [internal/localapi/profile.go](../../internal/localapi/profile.go) | 136 | `client.json` 严格创建与加载、证书解析、随机 `KeyID` 与私钥命名 | [09](09-wire-and-profile.md) |

### `internal/server/`（19 文件，5,753 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [internal/server/access.go](../../internal/server/access.go) | 38 | 内存访问事件滚动缓冲（上限 512 条） | [10](10-server-core-and-security.md) |
| [internal/server/admin.go](../../internal/server/admin.go) | 311 | 管理端路由、`s.edit` 串行写操作、账号/激活与错误映射 | [10](10-server-core-and-security.md) |
| [internal/server/catalog.go](../../internal/server/catalog.go) | 327 | 授权判定（库/表并集）与两阶段 `ddlIntent` 幂等建表/加字段/对账 | [10](10-server-core-and-security.md) |
| [internal/server/commit.go](../../internal/server/commit.go) | 154 | `syncGroup` 同表并发写入合并成一轮 `SyncPoint` + `Sync` | [11](11-server-data-and-sql.md) |
| [internal/server/credentials.go](../../internal/server/credentials.go) | 148 | 登录、改密、注销、激活码兑换与限流 | [10](10-server-core-and-security.md) |
| [internal/server/data.go](../../internal/server/data.go) | 471 | 数据端路由、JSON/二进制写转换、`confirmWrite` 与 `finalWriteCheck` | [11](11-server-data-and-sql.md) |
| [internal/server/diagnostic.go](../../internal/server/diagnostic.go) | 152 | 告警状态 `Alerts`、监控响应与有界磁盘目录盘点 | [10](10-server-core-and-security.md) |
| [internal/server/governor.go](../../internal/server/governor.go) | 472 | 并发/用户/库配额、流写有界等待 `waitBatchQuota` 与冷库 `pin` | [10](10-server-core-and-security.md) |
| [internal/server/http.go](../../internal/server/http.go) | 504 | 管理/数据双 `Handler`、槽位准入、`strictJSON`、统一响应与 `Drain` | [10](10-server-core-and-security.md) |
| [internal/server/json.go](../../internal/server/json.go) | 278 | 手写严格 JSON 解析器（64 位大整数、负零 `float_bits`、时间戳校验） | [11](11-server-data-and-sql.md) |
| [internal/server/monitor.go](../../internal/server/monitor.go) | 162 | 请求追踪 `requestTrace`、取消查询注册表与指标快照输出 | [10](10-server-core-and-security.md) |
| [internal/server/query.go](../../internal/server/query.go) | 520 | JSON/SQL 查询执行、5s 超时、HMAC 游标分页与 `INSERT` 回写 | [11](11-server-data-and-sql.md) |
| [internal/server/querybin.go](../../internal/server/querybin.go) | 289 | 二进制多测线 `QVL1`/`QVR1` 末值与 `QWQ1`/`QWR1` 范围/窗口查询 | [11](11-server-data-and-sql.md) |
| [internal/server/security.go](../../internal/server/security.go) | 439 | `Server` 结构、Argon2id、会话/机器密钥与 `security.bin` HMAC 持久化 | [10](10-server-core-and-security.md) |
| [internal/server/sql.go](../../internal/server/sql.go) | 435 | 手写词法器 `lex`、递归下降 `parser` 与 SQL 执行计划生成 | [11](11-server-data-and-sql.md) |
| [internal/server/sql_catalog.go](../../internal/server/sql_catalog.go) | 165 | 目录/DDL/授权/SHOW 类 SQL 分发与权限隔离 | [11](11-server-data-and-sql.md) |
| [internal/server/storage.go](../../internal/server/storage.go) | 49 | 致命写错记录、库健康状态标记与后续写入拒绝 | [10](10-server-core-and-security.md) |
| [internal/server/stream.go](../../internal/server/stream.go) | 556 | `QVS1` 双协程（单 reader 保序入库 + 累计 ACK / 流级终止错误帧） | [11](11-server-data-and-sql.md) |
| [internal/server/transport.go](../../internal/server/transport.go) | 283 | `POST /batches` HTTP 102 提前通知与 `POST /scan` 有界双队列流导出 | [11](11-server-data-and-sql.md) |

### `internal/wire/`（4 文件，858 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [internal/wire/batch.go](../../internal/wire/batch.go) | 269 | `QVB1` 批量写入格式、`scratchPool` 编码与 `View` 零拷贝读取 | [09](09-wire-and-profile.md) |
| [internal/wire/latest.go](../../internal/wire/latest.go) | 164 | `QVL1` 请求 / `QVR1` 响应批量末值协议（状态 0/1/2） | [09](09-wire-and-profile.md) |
| [internal/wire/query.go](../../internal/wire/query.go) | 363 | `QWQ1` 请求 / `QWR1` 响应多测线范围与窗口聚合协议及值类型码 | [09](09-wire-and-profile.md) |
| [internal/wire/stream.go](../../internal/wire/stream.go) | 62 | `QVS1` 16B 帧头编码与校验（Data/Ack/Error/Ping） | [09](09-wire-and-profile.md) |

### `tsdb/`（1 文件，184 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/v2.go](../../tsdb/v2.go) | 184 | 对外唯一公开包入口，重导出类型、常量、函数和 28 个哨兵错误 | [05](05-engine-store-and-table.md) |

### `tsdb/columncodec/`（17 文件，3,580 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/columncodec/binary32_decimal.go](../../tsdb/columncodec/binary32_decimal.go) | 68 | Float32 扩宽十进制读数编码与还原（`mode 0x16`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/codec.go](../../tsdb/columncodec/codec.go) | 412 | `QVC\x01` 总入口、tile 切分、`mode` 枚举表与解码分发 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/counter_exceptions.go](../../tsdb/columncodec/counter_exceptions.go) | 119 | 小步进整数带例外编码（`mode 0x10`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/dense_decode.go](../../tsdb/columncodec/dense_decode.go) | 102 | 稠密列整解、头部轻校验与 `[lo, hi)` 窗口跳过解码 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/float.go](../../tsdb/columncodec/float.go) | 340 | 常规浮点分流、XOR 补丁与尾数裁切（`mode 0x07/0x08/0x09`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/frame_fallback.go](../../tsdb/columncodec/frame_fallback.go) | 32 | 无损刻度失败后决定是否尝试 `tickRepairs` 小数位 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/frame_scale.go](../../tsdb/columncodec/frame_scale.go) | 94 | 四点抽样探查十进制倍率与全列逐位验证 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/frame_ticks.go](../../tsdb/columncodec/frame_ticks.go) | 217 | `frameTicks (0x19)` 全部子布局编码（步进/周期/差值/偏移） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/frame_ticks_decode.go](../../tsdb/columncodec/frame_ticks_decode.go) | 114 | `frameTicks` 整解与按窗口跳行解码 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/frame_ticks_merge.go](../../tsdb/columncodec/frame_ticks_merge.go) | 314 | 合并时直读/直写整数刻度 `AppendFrameTickValues` 不绕浮点 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/noise.go](../../tsdb/columncodec/noise.go) | 67 | 稀疏脉冲整数编码（`mode 0x0A`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/numbers.go](../../tsdb/columncodec/numbers.go) | 213 | 整数通用路径、原样字与字节平面回退（`mode 0x00/0x01/0x02/0x06`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/residuals.go](../../tsdb/columncodec/residuals.go) | 416 | 多种预测器与残差位宽/游程/平面打包 | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/slow.go](../../tsdb/columncodec/slow.go) | 271 | 少变化刻度事件与小增量位打包（`mode 0x0E/0x0F`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/states.go](../../tsdb/columncodec/states.go) | 271 | 布尔、整数状态字典/游程与字符串编码（`mode 0x03-0x05/0x0B-0x0D`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/tick_repairs.go](../../tsdb/columncodec/tick_repairs.go) | 246 | 参考整数刻度 + 精确位差修补（`mode 0x17`） | [03](03-tsdb-columncodec.md) |
| [tsdb/columncodec/tick_set.go](../../tsdb/columncodec/tick_set.go) | 284 | 不规则刻度集合编号 + 定宽例外子布局（`frameSet=8`） | [03](03-tsdb-columncodec.md) |

### `tsdb/disk/`（4 文件，245 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/disk/checksum.go](../../tsdb/disk/checksum.go) | 13 | Castagnoli CRC32C 计算与续算封装 | [02](02-tsdb-primitives.md) |
| [tsdb/disk/directory.go](../../tsdb/disk/directory.go) | 21 | 跨平台目录项同步（Windows 直接返回 `nil`） | [02](02-tsdb-primitives.md) |
| [tsdb/disk/errors.go](../../tsdb/disk/errors.go) | 6 | 共享损坏哨兵错误 `ErrCorrupt` | [02](02-tsdb-primitives.md) |
| [tsdb/disk/time_block.go](../../tsdb/disk/time_block.go) | 205 | 三种时间戳块编码、`RunOrder` 与窗口跳过定位 | [02](02-tsdb-primitives.md) |

### `tsdb/engine/`（66 文件，12,886 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/engine/api_database.go](../../tsdb/engine/api_database.go) | 741 | `Database` 唯一公开门面：建表、解析、各类型读写查与维护入口 | [08](08-engine-query-api.md) |
| [tsdb/engine/api_query.go](../../tsdb/engine/api_query.go) | 134 | `QueryOptions`、`Filter`/`Condition` 与聚合枚举定义 | [08](08-engine-query-api.md) |
| [tsdb/engine/api_types.go](../../tsdb/engine/api_types.go) | 441 | 表类型、`SeriesRef`、各类型点/样本结构与 `Variant` 转换边界 | [08](08-engine-query-api.md) |
| [tsdb/engine/catalog_metadata.go](../../tsdb/engine/catalog_metadata.go) | 74 | 目录记录元数据常量、版本与 JSON 结构 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/clock_other.go](../../tsdb/engine/clock_other.go) | 11 | 非 Windows 单调时钟封装 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/clock_windows.go](../../tsdb/engine/clock_windows.go) | 49 | Windows 单调时钟封装 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/common.go](../../tsdb/engine/common.go) | 31 | 共享 `crc32c` 与回放缓冲 `scratchRows` | [05](05-engine-store-and-table.md) |
| [tsdb/engine/compound_read.go](../../tsdb/engine/compound_read.go) | 95 | 将规范紧凑字节解包回 `variant.Variant` | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/compound_value.go](../../tsdb/engine/compound_value.go) | 204 | 结构表字段布局编译、输入校验与规范行打包 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/database.go](../../tsdb/engine/database.go) | 358 | 命名库打开、冷表懒加载、建表与优雅关闭 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/database_journal.go](../../tsdb/engine/database_journal.go) | 232 | `dbJournal` 共享 WAL 协调、75% 软水位刷冷表与 100% 硬水位准入 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/database_schema.go](../../tsdb/engine/database_schema.go) | 151 | `TableDefinition`、结构表字段修订号与演进校验 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/file_lock.go](../../tsdb/engine/file_lock.go) | 27 | 表目录 `SERIES` 独占锁入口 `acquireTable` | [05](05-engine-store-and-table.md) |
| [tsdb/engine/file_lock_other.go](../../tsdb/engine/file_lock_other.go) | 43 | 非 Unix/Windows 占位锁文件实现 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/file_lock_unix.go](../../tsdb/engine/file_lock_unix.go) | 27 | Unix `flock` 独占文件锁 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/file_lock_windows.go](../../tsdb/engine/file_lock_windows.go) | 24 | Windows `LockFileEx` 独占文件锁 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/latest_cache.go](../../tsdb/engine/latest_cache.go) | 64 | 按 `commitGen` 惰性失效的磁盘末值缓存 | [08](08-engine-query-api.md) |
| [tsdb/engine/manifest.go](../../tsdb/engine/manifest.go) | 318 | 表级原子提交账本 `MANIFEST` 追加、回放与超 1024 条重写 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/options.go](../../tsdb/engine/options.go) | 89 | `SyncLevel` 与 `Options` 全部默认值配置 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/part.go](../../tsdb/engine/part.go) | 134 | 只读 `part` 句柄、索引加载、引用计数与延迟退役 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_compression.go](../../tsdb/engine/part_compression.go) | 104 | 自适应 Zstd 档位切换与 `compressPool` 并行有序压缩 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_frame.go](../../tsdb/engine/part_frame.go) | 133 | 外层帧读校验、`seqReader` 与 `readBuf` 复用 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_frame_cache.go](../../tsdb/engine/part_frame_cache.go) | 117 | 每表 `frameCache` 与跨库共享 `framePool` 载荷上限 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_merge_cursor.go](../../tsdb/engine/part_merge_cursor.go) | 118 | 合并输入 `partCursor` 逐 run 迭代与切片读取 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_merge_rows.go](../../tsdb/engine/part_merge_rows.go) | 414 | 最小堆多路归并、非重叠直搬跳过重编码与可取消合并 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_payload_writer.go](../../tsdb/engine/part_payload_writer.go) | 98 | 变长载荷（String/Dynamic/Structure）run 缓冲与写组 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_reader.go](../../tsdb/engine/part_reader.go) | 237 | 行组目录二分裁剪、帧缓存读取与 `visitRange` 解码回调 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_store.go](../../tsdb/engine/part_store.go) | 108 | 表 `data/` 目录封装：刷盘 `Image` 与合并 `DirectWriter` 工厂 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/part_writer.go](../../tsdb/engine/part_writer.go) | 229 | 构组封帧阈值、短/普通行组选择与 `finish`/`seal` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/probe_flush_timing.go](../../tsdb/engine/probe_flush_timing.go) | 76 | 封表至刷盘耗时采样与环形缓冲 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/query_aggregate.go](../../tsdb/engine/query_aggregate.go) | 504 | 全区间单次扫描聚合与 Unix 纪元对齐时间桶窗口聚合 | [08](08-engine-query-api.md) |
| [tsdb/engine/query_filter.go](../../tsdb/engine/query_filter.go) | 487 | 过滤条件预编译（标量零装箱快路径 vs 结构点号路径） | [08](08-engine-query-api.md) |
| [tsdb/engine/query_merge.go](../../tsdb/engine/query_merge.go) | 94 | 多源按新到旧优先级堆归并去重（`mergeSamples`） | [08](08-engine-query-api.md) |
| [tsdb/engine/query_scan.go](../../tsdb/engine/query_scan.go) | 319 | 按非空分区流式归并 `streamCursor[S]` 与 `ctx` 取消检查 | [08](08-engine-query-api.md) |
| [tsdb/engine/registry.go](../../tsdb/engine/registry.go) | 358 | `CATALOG`/`TABLES` 追加式 JSON 登记表（12B 独立头 CRC） | [05](05-engine-store-and-table.md) |
| [tsdb/engine/series_catalog.go](../../tsdb/engine/series_catalog.go) | 314 | `tag ↔ sid` 256 分片映射、1024 直映缓存与 `SERIES` 持久化 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/store.go](../../tsdb/engine/store.go) | 236 | `Open`/`DB`/`OpenStore`/`databaseSlot` 与多库生命周期 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/store_resources.go](../../tsdb/engine/store_resources.go) | 354 | 常驻表数、空闲超时回收、总活动内存表软目标与 `pin`/`unpin` | [05](05-engine-store-and-table.md) |
| [tsdb/engine/sync_point.go](../../tsdb/engine/sync_point.go) | 45 | 已发布表前缀句柄 `SyncPoint` | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table.go](../../tsdb/engine/table.go) | 278 | `Table` 结构体总览、锁顺序注释、哨兵错误、`openTable` 与统计 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_archive.go](../../tsdb/engine/table_archive.go) | 134 | 稀疏 `.qvp` 文件搬迁重组与 `RelocateHeader` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_close.go](../../tsdb/engine/table_close.go) | 158 | 正常关表排干顺序 `close` 与测试模拟崩溃 `abortWorkers` | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_commit.go](../../tsdb/engine/table_commit.go) | 158 | 六步原子提交、`CommitHook` 注入点与 `publishCheckpointLocked` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_expire.go](../../tsdb/engine/table_expire.go) | 47 | 单调推进过期线并整分区退休旧 `part` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_flush.go](../../tsdb/engine/table_flush.go) | 285 | 8 种 `sealReason`、`sealLocked`、进程内提交等待与 `flushLoop`/`ageLoop` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_flush_rows.go](../../tsdb/engine/table_flush_rows.go) | 226 | 内存表按分区切分、有序 run 归并去重与调用 `partWriter` | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_ingest.go](../../tsdb/engine/table_ingest.go) | 433 | 调用方到写线程的有界接入队列 `ingestBlock` 与 `ingestLoop` | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_latest.go](../../tsdb/engine/table_latest.go) | 191 | 内存优先短路末值查询与倒查磁盘 `part` | [08](08-engine-query-api.md) |
| [tsdb/engine/table_mem_budget.go](../../tsdb/engine/table_mem_budget.go) | 269 | 定长表 `WriteBufferBytes` 预留、移交、压力封表与回收归还 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_mem_budget_recovery.go](../../tsdb/engine/table_mem_budget_recovery.go) | 196 | 启用定长写预算时的两阶段校验 + 有界内存回放 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_memory_stats.go](../../tsdb/engine/table_memory_stats.go) | 47 | 按表代统计在用结构容量（Active/Sealed/Retained） | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_memtable.go](../../tsdb/engine/table_memtable.go) | 68 | `tableBuffer` 轻量封装（包住 `memtable.Table`、`maxSeq` 与电荷） | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_merge.go](../../tsdb/engine/table_merge.go) | 381 | 分层连续选区（扇出 8/硬限 32）、背压等待、取消与异步合并循环 | [07](07-engine-flush-merge-parts.md) |
| [tsdb/engine/table_progress.go](../../tsdb/engine/table_progress.go) | 64 | 表级接收/发布/刷盘/合并进度采样与等待计数器 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_publication.go](../../tsdb/engine/table_publication.go) | 65 | 独立发布进度通知 `publicationProgress`（替代旧 `notifyIngest`） | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_query.go](../../tsdb/engine/table_query.go) | 253 | 无过滤范围查询投影 `rangeProjection` 与浮点借用缓冲读取 | [08](08-engine-query-api.md) |
| [tsdb/engine/table_recovery.go](../../tsdb/engine/table_recovery.go) | 166 | 表启动恢复、归档对账与坏区 `*.bad` 隔离 | [05](05-engine-store-and-table.md) |
| [tsdb/engine/table_snapshot.go](../../tsdb/engine/table_snapshot.go) | 136 | 不可变读视图 `snapshot` 引用计数、`acquire`/`swap`/`release` | [08](08-engine-query-api.md) |
| [tsdb/engine/table_wal.go](../../tsdb/engine/table_wal.go) | 283 | 预留 29B 头零拷贝构帧、尾随新标签声明与回放分发 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_write.go](../../tsdb/engine/table_write.go) | 203 | 浮点写入口、写线程主循环 `ingestBlock` 与 `appendWALAndPublish` | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_write_payload.go](../../tsdb/engine/table_write_payload.go) | 148 | 变长载荷表（String/Dynamic/Structure）入队、子帧与回放 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_write_prepared.go](../../tsdb/engine/table_write_prepared.go) | 495 | `SeriesRef` 预解析句柄快路径与 Int/Bool/String/Value 写入口 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/table_write_scalar.go](../../tsdb/engine/table_write_scalar.go) | 194 | 通用 `Variant` 写分发与 Int/Bool 子帧编解码 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/value_parse_int.go](../../tsdb/engine/value_parse_int.go) | 107 | 十进制文本解析为 `int64` / `uint64` 与溢出检查 | [06](06-engine-write-pipeline.md) |
| [tsdb/engine/visit.go](../../tsdb/engine/visit.go) | 32 | `Database.VisitRange` 流式遍历对外入口 | [08](08-engine-query-api.md) |
| [tsdb/engine/wal_frame_float.go](../../tsdb/engine/wal_frame_float.go) | 277 | 浮点 WAL 子帧分列压缩（`frameBuilder`）与解码 | [06](06-engine-write-pipeline.md) |

### `tsdb/memtable/`（3 文件，705 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/memtable/budget.go](../../tsdb/memtable/budget.go) | 101 | 固定 2 倍扩容、`Settle` 结算与封表 `SealBudget` 退差 | [02](02-tsdb-primitives.md) |
| [tsdb/memtable/index.go](../../tsdb/memtable/index.go) | 211 | 连续 SID 前缀直映、分页槽、块分配与首行无指针分离 | [02](02-tsdb-primitives.md) |
| [tsdb/memtable/table.go](../../tsdb/memtable/table.go) | 393 | 私有写入区、乱序 run 跟踪、`Publish` 无锁切视图与文本池 | [02](02-tsdb-primitives.md) |

### `tsdb/qvp/`（12 文件，2,077 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/qvp/compound_cell.go](../../tsdb/qvp/compound_cell.go) | 124 | `QCX1` 规范紧凑单元格定义、编解码与字段遍历 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/compound_column.go](../../tsdb/qvp/compound_column.go) | 357 | 动态/结构列递归编码（同型、`0xfe` 混合、`0xff` 行存兜底） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/compound_column_fields.go](../../tsdb/qvp/compound_column_fields.go) | 253 | 结构字段“出现位置 + 非空位置”双编码（区分缺字段与 null） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/frame.go](../../tsdb/qvp/frame.go) | 47 | 13B 外层帧头编解码与 `DecodeFrame`（原样 / Zstd） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/merge_reader.go](../../tsdb/qvp/merge_reader.go) | 82 | 合并读取器：区分直接搬运原始列与解开重编 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/part_directory.go](../../tsdb/qvp/part_directory.go) | 184 | 行组目录分列差分、帧长校验与可选 Zstd 目录压缩 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/part_format.go](../../tsdb/qvp/part_format.go) | 164 | `QVP2` 80B 头（v11 兼容 v10）、32B 尾与 `RelocateHeader` | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/rowgroup.go](../../tsdb/qvp/rowgroup.go) | 257 | 普通行组组装、run 目录与组内时间向量去重复用 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/rowgroup_reader.go](../../tsdb/qvp/rowgroup_reader.go) | 211 | 普通行组读取器、`Scratch` 复用与按区间解码 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/short_batch.go](../../tsdb/qvp/short_batch.go) | 287 | 12B 头短行组（连续 SID 直算行号、时间模式 0/1/2、平面转置） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/value_column.go](../../tsdb/qvp/value_column.go) | 80 | 标量列桥接到 `columncodec`（含 `AddFrameTicks` 直通） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/value_layout.go](../../tsdb/qvp/value_layout.go) | 31 | `VariablePayload` 判定与单值载荷上限计算 | [04](04-tsdb-qvp-archive.md) |

### `tsdb/qvp/archive/`（6 文件，773 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/qvp/archive/direct_writer.go](../../tsdb/qvp/archive/direct_writer.go) | 185 | 合并与搬迁专用：懒建新 `.qvp` 文件与 256 KiB 直写提交 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/archive/handles.go](../../tsdb/qvp/archive/handles.go) | 96 | `[32]` 读槽 + `[8]` 写槽 fd 池与槽位读写锁保护 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/archive/image.go](../../tsdb/qvp/archive/image.go) | 79 | 刷盘暂存（4 MiB 内内存、超限溢盘 `.qv-extent-*.tmp`）再追加 | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/archive/lifetime.go](../../tsdb/qvp/archive/lifetime.go) | 64 | `Seal`/`Obsolete` 死字节统计与稀疏分区队列（垃圾 >= 50%） | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/archive/recovery.go](../../tsdb/qvp/archive/recovery.go) | 132 | `.qvp` 文件名校验、启动扫描、缺失检测与残尾 `Reconcile` | [04](04-tsdb-qvp-archive.md) |
| [tsdb/qvp/archive/store.go](../../tsdb/qvp/archive/store.go) | 217 | `QVA1` 32B 封套、64 MiB 文件换代、`Append`/`Lookup`/`Retire` | [04](04-tsdb-qvp-archive.md) |

### `tsdb/wal/`（7 文件，977 行）

| 文件 | 行数 | 一句话职责 | 精读文档 |
| --- | ---: | --- | --- |
| [tsdb/wal/shared_wal.go](../../tsdb/wal/shared_wal.go) | 338 | 29B 共享帧头、按表跨度追踪、合并同步与 `Checkpoint` 推进 | [02](02-tsdb-primitives.md) |
| [tsdb/wal/shared_wal_recovery.go](../../tsdb/wal/shared_wal_recovery.go) | 348 | 双槽 16B `HEAD`、启动扫描、尾撕裂截断/重写段头与回放 | [02](02-tsdb-primitives.md) |
| [tsdb/wal/wal.go](../../tsdb/wal/wal.go) | 150 | `QVW2` 20B 段头、段追加、轮转与延迟删除队列 | [02](02-tsdb-primitives.md) |
| [tsdb/wal/wal_recovery.go](../../tsdb/wal/wal_recovery.go) | 21 | WAL 哨兵错误与 20 位零填充段文件名校验 | [02](02-tsdb-primitives.md) |
| [tsdb/wal/wal_sync.go](../../tsdb/wal/wal_sync.go) | 64 | 快照水位后解锁刷盘并处理轮转句柄关闭权 | [02](02-tsdb-primitives.md) |
| [tsdb/wal/wal_sync_other.go](../../tsdb/wal/wal_sync_other.go) | 7 | 非 Windows 活动段刷盘（直接 `writer.Sync()`） | [02](02-tsdb-primitives.md) |
| [tsdb/wal/wal_sync_windows.go](../../tsdb/wal/wal_sync_windows.go) | 49 | Windows 用 `ReOpenFile` 开独立句柄同步以防阻塞写句柄 | [02](02-tsdb-primitives.md) |
