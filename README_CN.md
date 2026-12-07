<p align="center">
  <img src="./logo.png" alt="qv-lite logo" width="200" />
</p>

<h1 align="center">qv-lite</h1>

<p align="center">
  <strong>轻量化边端KV时序数据库引擎。</strong>
</p>

<p align="center">
  <strong>中文</strong> | <a href="./README.md">English</a>
</p>

本页介绍 `tsdb` 引擎。使用 V2 Go 存储引擎请从 [V2 手册](docs/v2/README.md)进入。在仓库根目录运行 `go run ./docs/v2/example` 即可体验多库建表、写入、查询和重开。[示例源码](docs/v2/example/main.go)

## 目录

- [特性](#特性)
- [组件](#组件)
- [安装](#安装)
- [使用方法](#使用方法)
  - [打开与关闭](#打开与关闭)
  - [注册时钟](#注册时钟)
  - [写入](#写入)
  - [查询](#查询)
  - [表管理](#表管理)
  - [数据类型](#数据类型)
  - [聚合](#聚合)
  - [条件过滤](#条件过滤)
- [配置项](#配置项)
- [压缩算法](#压缩算法)
- [数据编码](#数据编码)
- [依赖](#依赖)

## 特性

- **嵌入轻量** — 专为边缘网关、工业控制器、IoT 设备等 CPU/内存/磁盘受限场景设计。
- **代码精简** — 紧凑、可审计的核心代码，极少三方依赖。直观的目录布局：每表一个元数据文件、时间戳命名的段文件与 WAL 日志 — 不依赖重型数据库引擎，便于排查、备份和迁移。
- **高性能写入** — 单线程同步设计。单点写入性能 **800 万+ 点/秒**。
- **自适应类型编码** — 运行时自动识别输入数据的结构，根据数据类型选择合适的压缩编码器，达到最优存储效率。
- **高压缩率** — 紧凑的数据编码加二次块压缩，实现极致的存储效率。
- **多表支持** — 管理多个独立表，每个表拥有独立的 Schema 定义和列集合。
- **降采样查询** — 长时间范围查询支持滑动窗口聚合（avg / min / max）。
- **数据过期** — 可配置的基于时间的数据自动清理。
- **去重与最小间隔** — 可配置的去重窗口和最小写入间隔，防止重复数据。
- **块级索引** — 基于二分搜索的块索引，快速过滤时间范围，无需扫描无关数据。

## 组件

qv-lite 以嵌入式引擎为核心，另有两个可选接入层。各组件均有独立 README，
本文档只聚焦嵌入式引擎本身。

| 组件 | 说明 | 文档 |
|------|------|------|
| `tsdb` | 嵌入式时序引擎（本文档） | — |
| `server` | 独立网络服务（Beta）：HTTP/JSON 与 Line Protocol 写入、流式查询、窗口聚合、Go 客户端库、命令行入口 | [server/README.md](./server/README.md) |
| `plugin` | CGO 桥接，把引擎打包为原生 C 共享/静态库（`qv_write` / `qv_query` 等） | [plugin/README.md](./plugin/README.md) |

## 安装

```bash
go get github.com/mababaNiubi/qv-lite/tsdb
```

## 使用方法

### 打开与关闭

```go
import (
    "context"
    "github.com/mababaNiubi/qv-lite/tsdb"
)

db, err := tsdb.Open(tsdb.Config{
    Path: "./qvLite-data",
}, context.Background())
if err != nil {
    panic(err)
}
defer db.Close()
```

`Open` 在给定路径创建或打开数据库。`default` 表在首次使用时自动创建。`Close()` 会刷新所有缓冲数据并释放资源。

### 注册时钟

默认使用系统时钟，无需额外配置。可以通过 `tsdb.RegisterClock` 注册实现了
`Now() time.Time` 的自定义时钟，也可以用 `tsdb.ClockFunc` 包装函数：

```go
// 示例：使用业务时钟。回调需要支持并发调用。
tsdb.RegisterClock(tsdb.ClockFunc(func() time.Time {
    return time.Now().Add(2 * time.Hour)
}))

// 使用与引擎一致的时钟生成写入时间戳。
written, err := db.Write("", "sensor_temp", tsdb.Now().UnixNano(), variant.New(25.6))

// 恢复系统时钟。
tsdb.RegisterClock(nil)
```

注册是进程级的，对所有数据库实例生效（包括已打开的实例），可在运行中安全替换。
自定义时钟用于写入时间校验、查询过期范围、过期数据清理、WAL/段文件命名及
服务端 Line Protocol 缺省时间戳。固定时间或时钟回拨时，文件名仍保持唯一且递增。
后台刷新/清理周期、查询超时和服务运行时长仍使用系统计时器。显式传入的写入时间戳保持原值。

### 写入

```go
import (
    "time"
    "github.com/mababaNiubi/variant"
)

// 写入 default 表（tableName = "" 或 "default"）
written, err := db.Write("", "sensor_temp", time.Now().UnixNano(), variant.New(25.6))

// 写入指定的表
written, err := db.Write("metrics", "cpu_usage", time.Now().UnixNano(), variant.New(42.5))
```

- `tableName` — 空字符串或 `"default"` 写入自动创建的默认表。
- `tag` — 时序标识（如传感器名称、指标 key）。
- `timestamp` — Unix 时间戳，单位为**纳秒**。
- `value` — 使用 `variant.New(v)` 包装任意支持的 Go 值。
- 返回 `(true, nil)` 表示写入成功；`(false, nil)` 表示因去重或最小间隔规则被跳过。

### 查询

```go
// 范围查询 + 降采样 — 按固定时间窗口聚合
points, err := db.Query("default", "sensor_temp",
    time.Now().Add(-1*time.Hour).UnixNano(), // startTime (ns)
    time.Now().UnixNano(),                   // endTime (ns)
    int64(time.Minute),                      // windowSize — 聚合窗口大小 (ns)，0 = 原始数据
    tsdb.AvgFusion,                          // 聚合模式
    nil,                                     // 条件过滤（nil = 无过滤）
)

// 获取全部原始数据（不降采样）
points, err := db.QueryAll("default", "sensor_temp",
    time.Now().Add(-30*time.Minute).UnixNano(),
    time.Now().UnixNano(),
    nil,
)

// 获取 tag 的最新值
point, err := db.QueryLatest("default", "sensor_temp")
if point != nil {
    fmt.Printf("latest: time=%d, value=%v\n", point.Tms, point.V)
}
```

| 方法 | 说明 |
|------|------|
| `Query(tableName, tag, startTime, endTime, windowSize, fusion, cond)` | 范围查询。`windowSize` 为聚合窗口（纳秒，>0 时按窗口降采样，0 = 返回全部原始点）；`fusion` 为聚合模式（`AvgFusion` / `MinFusion` / `MaxFusion`）。 |
| `QueryAll(tableName, tag, startTime, endTime, cond)` | 返回范围内的全部原始数据点，不做数量限制（大范围请谨慎使用）。 |
| `QueryIter(ctx, tableName, tag, startTime, endTime, cond, opts)` | **流式查询**：按时间序逐点输出，不物化完整结果集，峰值内存远低于 `QueryAll`；`opts`（`*tsdb.QueryOptions`）可设 `Limit`（返回点数上限）与 `Offset`（跳过的点数）。返回的迭代器必须 `Close()`。 |
| `QueryLatest(tableName, tag)` | 返回指定 tag 的最新一条数据。 |

所有时间戳单位为**纳秒**（UnixNano）。原始点查询请务必配合 `limit` 或聚合窗口使用，避免一次查询拉取全量数据。

> 注：`Query` 的第 5 个参数是 `windowSize`（聚合窗口），**不是**结果数量上限；结果数量限制请用 `QueryIter` + `QueryOptions.Limit`（HTTP 接口的 `limit`/`offset` 字段即走该路径）。

### 表管理

```go
// 创建简化指标表，拥有最高的写入性能
err := db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "device",
        Desc: "attributes",
        Type: tsdb.ColumnTypeFloat,
        FloatPrecision: 2,
    },
})


// 创建多列表
err = db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "metrics",
        Desc: "Dev01.CPU",
        Type: tsdb.ColumnTypeStructure,
        Structure: []tsdb.ColumnAttribute{
            {Name: "value",   Type: tsdb.ColumnTypeFloat, FloatPrecision: 2},
            {Name: "quality", Type: tsdb.ColumnTypeInt},
            {Name: "status",  Type: tsdb.ColumnTypeString},
        },
    },
})

// 创建自适应 Schema 的表（运行时自动发现字段，比固定结构慢）
err = db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "events",
        Desc: "动态事件日志",
        Type: tsdb.ColumnTypeUnknown, // 自适应 — 运行时发现字段格式
    },
})
```

### 数据类型

| 常量 | 类型 | 说明 |
|------|------|------|
| `ColumnTypeUnknown` (0) | 自适应 | 运行时自动检测嵌套结构 |
| `ColumnTypeInt` (1) | 整数 | 有符号 64 位整数 |
| `ColumnTypeFloat` (2) | 浮点数 | 64 位浮点数，可配置小数精度 |
| `ColumnTypeString` (3) | 字符串 | UTF-8 字符串 |
| `ColumnTypeBool` (4) | 布尔值 | true / false |
| `ColumnTypeJson` (5) | JSON | 任意嵌套 variant |
| `ColumnTypeStructure` (6) | 固定结构体 | 预定义列 Schema |

### 聚合

| 常量 | 值 | 说明 |
|------|-----|------|
| `AvgFusion` | 0 | 滑动窗口取平均值 |
| `MinFusion` | 1 | 滑动窗口取最小值 |
| `MaxFusion` | 2 | 滑动窗口取最大值 |

### 条件过滤

查询方法的 `cond` 参数支持按值过滤数据点：

```go
// 等值过滤 — 仅返回 value == "ok" 的点
cond := tsdb.Condition{
    Operator: tsdb.OpEqual,
    Value:    variant.New("ok"),
}
points, err := db.QueryAll("default", "status", startTs, endTs, cond)

// 逻辑与 — 组合多个条件
logicalCond := tsdb.LogicalCondition{
    Op:   tsdb.LogicalAnd,
    Cond: []any{
        tsdb.Condition{Operator: tsdb.OpGreaterThan, Value: variant.New(80)},
        tsdb.Condition{Operator: tsdb.OpLessThan,    Value: variant.New(100)},
    },
}
points, err := db.QueryAll("default", "cpu", startTs, endTs, logicalCond)
```

## 配置项

### Config

| 字段 | 类型 | 默认值 | 说明                                                  |
|------|------|--------|-----------------------------------------------------|
| `Path` | `string` | `"./qvLite-data"` | 数据库数据存储路径                                           |
| `WalConfig` | `WalConfig` | — | WAL 配置（见下）                                          |
| `IngestConfig` | `IngestConfig` | — | 分片表级攒批配置（见下）                                        |
| `MaxSegmentSize` | `int64` | `67108864` (64MB) | 单个段文件最大大小（字节）                                       |
| `MaxSegmentTimeInterval` | `int64` | `0`（不限制） | 单个段文件最大时间跨度（秒）                                      |
| `MaxStorageTime` | `int64` | `0`（不限制） | 拒绝时间戳远超当前时间的数据写入                                      |
| `ExpirationMinuteTime` | `int64` | `0`（禁用） | 数据过期时间（分钟），每次写入时自动清理超出时间的数据 |
| `DedupWindowMs` | `int64` | `0`（禁用） | 去重窗口（毫秒），同一 tag 相同值在此窗口内重复写入时跳过                            |
| `MinIntervalMs` | `int64` | `0`（禁用） | 最小写入间隔（毫秒），两次写入间隔小于该值时跳过                               |
| `SecondaryCompressionName` | `string` | `"zstd"` | 块压缩算法：`"zstd"`、`"lz4"`、`"snappy"`、`"gzip"`、`"none"` |
| `AsyncFlush` | `bool` | `false` | flushCache 编码在后台 goroutine 中执行，不阻塞写入路径 |
| `AsyncCleanup` | `bool` | `false` | 过期段文件由后台 goroutine 定期清理，而非每次写入时内联清理 |
| `CleanupIntervalSeconds` | `int64` | `60` | 异步清理的间隔（秒），启动时会立即执行一次初始清理 |
| `QueryTimeout` | `time.Duration` | `60s` | 单次查询（物化与流式）的最长执行时间；负值表示不限制 |
| `MaxQueryPoints` | `int64` | `1000000` | 单次物化查询（Query/QueryAll/QueryWindow）的最大返回点数（1M 点 ≈ 40MB）；负值表示不限制 |

### IngestConfig

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `Shards` | `int` | `16` | 独立加锁的原始 tag 分片数，自动向上取整为 2 的幂 |
| `MaxBatchSize` | `int` | `4096` | 活动点数达到该值时交换并异步提交一个批次 |
| `FlushIntervalMs` | `int64` | `5` | 点停留在活动批次中的最大时长（毫秒），到期强制交换 |
| `QueueSize` | `int` | `8` | 等待 WAL worker 的冻结批次数上限；常规写入只在活动缓冲超过紧急水位时等待 |

写入在分片锁下追加原始 tag 点；后台 worker 对每个 tag 解析一次 tagCode、按
tag 排序时间戳、先持久化 Meta，再把准备好的批次追加到 WAL——期间新写入继续
使用新缓冲。查询与关闭会建立提交屏障。

### WalConfig

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `MaxFileSize` | `int64` | `67108864` (64MB) | WAL 内存缓存最大大小（字节） |
| `MaxFileNumber` | `int` | — | 最大 WAL 文件数量 |
| `CloseBuffer` | `bool` | `false` | 是否关闭内存 WAL 读缓存 |
| `MaxBufferBatchSize` | `int` | `4096` | WAL 读缓存 chunk 容量（非写批阈值） |

`CloseBuffer` 不再改变写入的持久性/攒批行为：WAL 批次在查询/关闭的可见性屏障
完成前都会刷盘；该选项只在「查询直接重读 WAL 文件（省内存）与读内存缓存
（更快）」之间做取舍。

## 压缩算法

| 数据类型 | 策略 |
|----------|------|
| 时间戳 | delta-of-delta + 缩放 + simple8b / RLE |
| 整数 | delta + zigzag + simple8b / RLE |
| 浮点数 | XOR-delta + 尾数截断（基于小数精度） |
| 布尔值 | 位打包（每字节 8 个）或全 True/False RLE |
| 字符串 | uvarint 长度前缀拼接 + Snappy |
| JSON | variant 二进制序列化 + LZ4 |
| 固定结构体 | 按列独立编码，每列使用对应类型的子编码器 |
| 自适应结构体 | 自动发现 Map 中的列，递归嵌套，自描述格式 |

## 数据编码

### 磁盘布局

```
{db_path}/
  table.json              # 表元数据
  default/                # 默认表目录
    meta.json             # 标签字典
    data/                 # 段数据文件
      1234567890.tsb      # 段文件（BlockFile 格式）
      1234567890.tsb.idx  # 段块索引
    wal/                  # WAL 目录
      1234567890.wal      # WAL 日志文件
```

### 段文件 (.tsb) — BlockFile

每个 `.tsb` 文件是一个 **BlockFile**，包含若干压缩数据块，末尾附有块级索引：

```
┌──────────────────────────────────────────────────────┐
│                    BlockFile (.tsb)                    │
├───────────────┬──────────────────────────────────────┤
│ FileHeader    │ Magic、版本、事务状态、压缩算法等       │
├───────────────┼──────────────────────────────────────┤
│ 物理块 0       │ ┌ LenPrefix ───────────────────────┐ │
│               │ │ CompressedPayload                │ │
│               │ │  = 多个逻辑块拼接后一起压缩         │ │
├───────────────┤ └──────────────────────────────────┘ │
│ 物理块 1       │ ┌ LenPrefix ───────────────────────┐ │
│               │ │ CompressedPayload                │ │
│               │ │  ...                              │ │
├───────────────┤ └──────────────────────────────────┘ │
│     ...       │                                       │
├───────────────┼──────────────────────────────────────┤
│ 块索引         │ Count + IndexEntry × M               │
│               │  · RawOff  → 解压后逻辑偏移            │
│               │  · CompOff → 压缩后物理偏移            │
│               │  · CompLen → 压缩后大小               │
│               │  · Crc32   → 校验码                   │
└───────────────┴──────────────────────────────────────┘
```

**块索引**位于文件末尾，记录每个物理块的物理位置与解压后逻辑偏移的映射关系，支持按偏移直接定位到任意块。

### 段索引文件 (.tsb.idx)

与 `.tsb` 段文件配套存在，用于时间范围和标签维度的快速过滤：

```
┌──────────────────────────────────────────────────┐
│              段索引 (.tsb.idx)                      │
├──────────────┬───────────────────────────────────┤
│ Header       │ Magic、BlockCount、MinTime、MaxTime │
├──────────────┼───────────────────────────────────┤
│ Entry [0]    │ TagCode、MinTime、MaxTime、         │
│              │ Offset、DataSize                   │
├──────────────┼───────────────────────────────────┤
│ Entry [1]    │ ...                                │
├──────────────┼───────────────────────────────────┤
│     ...      │  （每个逻辑块一条记录）               │
└──────────────┴───────────────────────────────────┘
```

每条记录描述一个逻辑块属于哪个标签列、覆盖的时间范围、以及在 `.tsb` 文件中的位置。查询时通过二分搜索快速定位相关块并跳过无关数据。

### 逻辑块

列编码器写入的基本单元，多个逻辑块拼接后压缩为一个物理块：

```
┌──────────────────────────────────────────────────────────┐
│                     一个逻辑块                              │
├────────────────┬─────────────────────────────────────────┤
│ SegmentHeader  │           Payload（压缩后的数据）          │
│                │  ┌─────────────────┬──────────────────┐ │
│  · TagCode     │  │ CompressedValue │ CompressedTime   │ │
│  · MinTime     │  │ （类型编码器）    │ （delta-of-delta）│ │
│  · MaxTime     │  └─────────────────┴──────────────────┘ │
│  · DataSize    │                                          │
│  · CRC32       │                                          │
└────────────────┴──────────────────────────────────────────┘
```

### 负载格式

**标量类型**（Int、Float、String、Bool、Json）：

```
┌────────────────────┬─────────────────────┬──────────────────┐
│ ValueByteLength    │ CompressedValueData │ CompressedTime   │
│  （长度前缀）        │ （类型编码器压缩）    │ （TimeEncoder）   │
└────────────────────┴─────────────────────┴──────────────────┘
```

**结构体类型**（固定 / 自适应结构体）：

```
┌────────┬──────────┬──────────┬─────┬──────────────────┬──────────────────┐
│ Marker │ Field0Len│ Field1Len│ ... │ FieldData Concat │ CompressedTime   │
│ (1B)   │  （各 8B）           │     │ （各字段独立压缩）  │ （TimeEncoder）   │
└────────┴──────────┴──────────┴─────┴──────────────────┴──────────────────┘
```

结构体的每个字段使用各自类型对应的压缩器独立编码后拼接。Marker 标记区分固定结构体（预注册列）和自适应结构体（运行时自动发现 Map 中的列）。
