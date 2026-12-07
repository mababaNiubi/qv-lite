<p align="center">
  <img src="./logo.png" alt="qv-lite logo" width="200" />
</p>

<h1 align="center">qv-lite</h1>

<p align="center">
  <strong>Lightweight Edge KV Time-Series Database Engine.</strong>
</p>

<p align="center">
  <a href="./README_CN.md">中文</a> | <strong>English</strong>
</p>

This README covers the `tsdb` engine. For the V2 Go storage engine, start with the [V2 handbook (中文)](docs/v2/README.md), or run the [multi-database example](docs/v2/example/main.go) with `go run ./docs/v2/example` from the repository root.

## Table of Contents

- [Features](#features)
- [Components](#components)
- [Installation](#installation)
- [Usage](#usage)
  - [Open & Close](#open--close)
  - [Register a Clock](#register-a-clock)
  - [Write](#write)
  - [Query](#query)
  - [Table Management](#table-management)
  - [Data Types](#data-types)
  - [Aggregation](#aggregation)
  - [Condition Filtering](#condition-filtering)
- [Configuration](#configuration)
- [Compression Algorithms](#compression-algorithms)
- [Data Encoding](#data-encoding)
- [Dependencies](#dependencies)

## Features

- **Embedded & Lightweight** — Designed for edge gateways, industrial controllers, and IoT devices with limited CPU/memory/disk.
- **Minimal & Self-Contained** — Compact, auditable codebase with minimal third-party dependencies. Straightforward on-disk layout: one metadata file per table, timestamp-named segment files, and WAL logs — no heavy database engine, easy to inspect, back up, and migrate.
- **High Write Throughput** — Single-threaded synchronous design. Achieves **8,000,000+ points/second** single-node write performance.
- **Adaptive Type Encoding** — Auto-detects input data structure at runtime and selects the optimal compression codec per data type for maximum storage efficiency.
- **High Compression Ratio** — Compact data encoding plus secondary block compression for extreme storage savings.
- **Multi-Table Support** — Manage multiple independent tables, each with its own schema definition and column set.
- **Downsampling Queries** — Sliding-window aggregation (avg / min / max) for long time-range queries.
- **Data Expiration** — Configurable time-based automatic data eviction.
- **Dedup & Min Interval** — Configurable deduplication window and minimum write interval to prevent duplicate data.
- **Block-Level Index** — Binary-search block index for fast time-range filtering without scanning irrelevant data.

## Components

qv-lite ships as an embedded engine plus two optional access layers. Each
component has its own README; this document focuses on the embedded engine.

| Component | Description | Docs |
|-----------|-------------|------|
| `tsdb` | Embedded time-series engine (this document) | — |
| `server` | Standalone network service (Beta): HTTP/JSON + Line Protocol writes, streaming queries, window aggregation, Go client library, CLI | [server/README.md](./server/README.md) |
| `plugin` | CGO bridge packaging the engine as a native C shared/static library (`qv_write` / `qv_query` / ...) | [plugin/README.md](./plugin/README.md) |

## Installation

```bash
go get github.com/mababaNiubi/qv-lite/tsdb
```

## Usage

### Open & Close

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

`Open` creates or opens a database at the given path. The `default` table is auto-created on first use. `Close()` flushes all buffered data and releases resources.

### Register a Clock

The system clock is used by default. Register a custom implementation of
`Now() time.Time` with `tsdb.RegisterClock`, or wrap a function with `tsdb.ClockFunc`:

```go
// Example application clock. The callback must support concurrent calls.
tsdb.RegisterClock(tsdb.ClockFunc(func() time.Time {
    return time.Now().Add(2 * time.Hour)
}))

// Generate timestamps using the same clock as the engine.
written, err := db.Write("", "sensor_temp", tsdb.Now().UnixNano(), variant.New(25.6))

// Restore the system clock.
tsdb.RegisterClock(nil)
```

Registration is process-wide and applies to all databases, including those already
open. The source can be replaced safely at runtime. It controls write timestamp
validation, query expiration bounds, expired-data cleanup, WAL/segment file names,
and omitted Line Protocol timestamps in the server. File names remain unique and
increasing when the clock is frozen or moves backwards. Background flush/cleanup
intervals, query timeouts and server uptime use system timers. Explicit point
timestamps are preserved as supplied.

### Write

```go
import (
    "time"
    "github.com/mababaNiubi/variant"
)

// Write to the default table (tableName = "" or "default")
written, err := db.Write("", "sensor_temp", time.Now().UnixNano(), variant.New(25.6))

// Write to a named table
written, err := db.Write("metrics", "cpu_usage", time.Now().UnixNano(), variant.New(42.5))
```

- `tableName` — empty string or `"default"` writes to the auto-created default table.
- `tag` — the time-series identifier (e.g. sensor name, metric key).
- `timestamp` — Unix timestamp in **nanoseconds**.
- `value` — use `variant.New(v)` to wrap any supported Go value.
- Returns `(true, nil)` if written; `(false, nil)` if skipped by dedup or min-interval rules.

### Query

```go
// Range query with downsampling — aggregation into fixed-size time windows
points, err := db.Query("default", "sensor_temp",
    time.Now().Add(-1*time.Hour).UnixNano(), // startTime (ns)
    time.Now().UnixNano(),                   // endTime (ns)
    int64(time.Minute),                      // windowSize — aggregation window (ns), 0 = raw data
    tsdb.AvgFusion,                          // aggregation mode
    nil,                                     // condition filter (nil = no filter)
)

// Fetch all raw data (no downsampling)
points, err := db.QueryAll("default", "sensor_temp",
    time.Now().Add(-30*time.Minute).UnixNano(),
    time.Now().UnixNano(),
    nil,
)

// Get the latest value for a tag
point, err := db.QueryLatest("default", "sensor_temp")
if point != nil {
    fmt.Printf("latest: time=%d, value=%v\n", point.Tms, point.V)
}
```

| Method | Description |
|--------|-------------|
| `Query(tableName, tag, startTime, endTime, windowSize, fusion, cond)` | Range query. `windowSize` is the aggregation window in nanoseconds (> 0 downsamples by window, 0 = return all raw points); `fusion` is the aggregation mode (`AvgFusion` / `MinFusion` / `MaxFusion`). |
| `QueryAll(tableName, tag, startTime, endTime, cond)` | Returns all raw data points in the range without limit (use with care for wide ranges). |
| `QueryIter(ctx, tableName, tag, startTime, endTime, cond, opts)` | **Streaming query**: emits points one at a time in time order without materializing the full result set, keeping peak memory far below `QueryAll`. `opts` (`*tsdb.QueryOptions`) supports `Limit` (max points) and `Offset` (points to skip). The returned iterator must be `Close()`d. |
| `QueryLatest(tableName, tag)` | Returns the most recent point for the given tag. |

All timestamps are in **nanoseconds** (UnixNano). Always pair raw-point queries with a `limit` or an aggregation window so a single query cannot pull the whole dataset.

> Note: the 5th parameter of `Query` is `windowSize` (the aggregation window), **not** a result-count cap; cap results with `QueryIter` + `QueryOptions.Limit` (the HTTP `limit`/`offset` fields use this path).

### Table Management

```go
// Create a simple single-column table — highest write performance
err := db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "device",
        Desc: "attributes",
        Type: tsdb.ColumnTypeFloat,
        FloatPrecision: 2,
    },
})

// Create a multi-column table
err = db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "metrics",
        Desc: "Dev01.CPU",
        Type: tsdb.ColumnTypeStructure,
        Structure: []tsdb.ColumnAttribute{
            {Name: "value",   Type: tsdb.ColumnTypeFloat, FloatPrecision: 2}, // auto-calculate precision
            {Name: "quality", Type: tsdb.ColumnTypeInt},
            {Name: "status",  Type: tsdb.ColumnTypeString},
        },
    },
})

// Create an adaptive-schema table (auto-discovers fields at runtime, slower than fixed schema)
err = db.CreateTable(tsdb.TableInfo{
    ColumnAttribute: tsdb.ColumnAttribute{
        Name: "events",
        Desc: "dynamic event log",
        Type: tsdb.ColumnTypeUnknown, // adaptive — discovers field format at runtime
    },
})
```

Table metadata is persisted in `{db_path}/table.json` and automatically reloaded on next `Open`.

### Data Types

| Constant | Type | Description |
|----------|------|-------------|
| `ColumnTypeUnknown` (0) | Adaptive | Auto-detect nested structure at runtime |
| `ColumnTypeInt` (1) | Integer | Signed 64-bit integer |
| `ColumnTypeFloat` (2) | Float | 64-bit float with configurable decimal precision |
| `ColumnTypeString` (3) | String | UTF-8 string |
| `ColumnTypeBool` (4) | Boolean | true / false |
| `ColumnTypeJson` (5) | JSON | Arbitrary nested variant |
| `ColumnTypeStructure` (6) | Fixed Struct | Pre-defined column schema |

### Aggregation

| Constant | Value | Description |
|----------|-------|-------------|
| `AvgFusion` | 0 | Sliding-window average |
| `MinFusion` | 1 | Sliding-window minimum |
| `MaxFusion` | 2 | Sliding-window maximum |

### Condition Filtering

The `cond` parameter in query methods supports filtering data points by value:

```go
// Equality filter — only return points where value == "ok"
cond := tsdb.Condition{
    Operator: tsdb.OpEqual,
    Value:    variant.New("ok"),
}
points, err := db.QueryAll("default", "status", startTs, endTs, cond)

// Logical AND — combine multiple conditions
logicalCond := tsdb.LogicalCondition{
    Op:   tsdb.LogicalAnd,
    Cond: []any{
        tsdb.Condition{Operator: tsdb.OpGreaterThan, Value: variant.New(80)},
        tsdb.Condition{Operator: tsdb.OpLessThan,    Value: variant.New(100)},
    },
}
points, err := db.QueryAll("default", "cpu", startTs, endTs, logicalCond)
```

## Configuration

### Config

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `Path` | `string` | `"./qvLite-data"` | Database data storage path |
| `WalConfig` | `WalConfig` | — | WAL settings (see below) |
| `IngestConfig` | `IngestConfig` | — | Sharded table-level accumulation settings (see below) |
| `MaxSegmentSize` | `int64` | `67108864` (64MB) | Maximum segment file size in bytes |
| `MaxSegmentTimeInterval` | `int64` | `0` (unlimited) | Maximum segment time span in seconds |
| `MaxStorageTime` | `int64` | `0` (unlimited) | Reject writes whose timestamps are too far ahead of current time |
| `ExpirationMinuteTime` | `int64` | `0` (disabled) | Auto-evict data older than this many minutes (checked on each write) |
| `DedupWindowMs` | `int64` | `0` (disabled) | Dedup window in ms — skips writes with the same value for the same tag within this window |
| `MinIntervalMs` | `int64` | `0` (disabled) | Minimum interval between consecutive writes in ms — writes arriving too quickly are skipped |
| `SecondaryCompressionName` | `string` | `"zstd"` | Block compression: `"zstd"`, `"lz4"`, `"snappy"`, `"gzip"`, `"none"` |
| `AsyncFlush` | `bool` | `false` | Run `flushCache` encoding in a background goroutine instead of blocking the write path |
| `AsyncCleanup` | `bool` | `false` | Remove expired segments via a background goroutine on a fixed interval instead of inline during writes |
| `CleanupIntervalSeconds` | `int64` | `60` | Interval (seconds) between async cleanup sweeps; an initial sweep runs on startup |
| `QueryTimeout` | `time.Duration` | `60s` | Max execution time for one query (materialized and streaming); negative disables |
| `MaxQueryPoints` | `int64` | `1000000` | Max points returned by a materialized query (Query/QueryAll/QueryWindow, ~40MB per 1M points); negative disables |

### IngestConfig

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `Shards` | `int` | `16` | Number of independently locked raw-tag shards; rounded up to a power of two |
| `MaxBatchSize` | `int` | `4096` | Active point count that swaps and asynchronously commits a batch |
| `FlushIntervalMs` | `int64` | `5` | Maximum time points remain in the active batch before a swap |
| `QueueSize` | `int` | `8` | Frozen batches allowed ahead of the ordered WAL worker; normal writes wait only if active buffers exceed the emergency high-water mark |

Writes append the original string tag under a shard lock. The background worker
resolves tag codes once per distinct tag, sorts per-tag timestamps, persists Meta,
then appends the prepared batch to WAL while new writes continue in fresh buffers.
Queries and shutdown establish a commit barrier.

### WalConfig

| Field | Type | Default           | Description |
|-------|------|-------------------|-------------|
| `MaxFileSize` | `int64` | `67108864` (64MB) | Maximum WAL in-memory cache size in bytes |
| `MaxFileNumber` | `int` | —                 | Maximum number of WAL files |
| `CloseBuffer` | `bool` | `false`           | Disable the WAL read cache and query WAL files directly |
| `MaxBufferBatchSize` | `int` | `4096`            | WAL read-cache chunk capacity (not a write-batch threshold) |

`CloseBuffer` no longer changes write durability or batching. WAL batches are
flushed before a query/shutdown visibility barrier completes; the option only
trades query speed for lower memory usage.

## Compression Algorithms

| Data Type | Strategy |
|-----------|----------|
| Timestamp | delta-of-delta + scaling + simple8b / RLE |
| Integer | delta + zigzag + simple8b / RLE |
| Float | XOR-delta with mantissa truncation based on decimal precision |
| Boolean | bit-packed (8 per byte) or all-true/all-false RLE |
| String | uvarint length-prefixed concatenation + Snappy |
| JSON | variant binary serialization + LZ4 |
| Fixed Struct | column-by-column encoding, each with typed sub-encoder |
| Adaptive Struct | auto-discovers columns from Maps, recursive nesting, self-describing |

## Data Encoding

### On-Disk Layout

```
{db_path}/
  table.json              # Table metadata
  default/                # Default table directory
    meta.json             # Tag dictionary
    data/                 # Segment data files
      1234567890.tsb      # Segment (BlockFile format)
      1234567890.tsb.idx  # Segment block index
    wal/                  # WAL directory
      1234567890.wal      # WAL log file
```

### Segment File (.tsb) — BlockFile

Each `.tsb` file is a **BlockFile** containing compressed data blocks plus a block-level index at the end:

```
┌──────────────────────────────────────────────────────┐
│                    BlockFile (.tsb)                    │
├───────────────┬──────────────────────────────────────┤
│ FileHeader    │ Magic, version, tx state, codec, etc. │
├───────────────┼──────────────────────────────────────┤
│ Physical      │ ┌ LenPrefix ───────────────────────┐ │
│ Block 0       │ │ CompressedPayload                │ │
│               │ │  = N logical blocks concatenated  │ │
│               │ │  then compressed together         │ │
├───────────────┤ └──────────────────────────────────┘ │
│ Physical      │ ┌ LenPrefix ───────────────────────┐ │
│ Block 1       │ │ CompressedPayload                │ │
│               │ │  ...                              │ │
├───────────────┤ └──────────────────────────────────┘ │
│     ...       │                                       │
├───────────────┼──────────────────────────────────────┤
│ Block Index   │ Count + IndexEntry × M               │
│               │  · RawOff  → logical offset           │
│               │  · CompOff → physical offset          │
│               │  · CompLen → compressed size          │
│               │  · Crc32   → checksum                 │
└───────────────┴──────────────────────────────────────┘
```

The **block index** sits at the end of the file and maps each physical block's position to its decompressed logical offset, enabling direct seek to any block.

### Segment Index File (.tsb.idx)

Sits alongside each `.tsb` segment for time-range + tag filtering without reading segment data:

```
┌──────────────────────────────────────────────────┐
│              Segment Index (.tsb.idx)              │
├──────────────┬───────────────────────────────────┤
│ Header       │ Magic, BlockCount, MinTime, MaxTime│
├──────────────┼───────────────────────────────────┤
│ Entry [0]    │ TagCode, MinTime, MaxTime,         │
│              │ Offset, DataSize                   │
├──────────────┼───────────────────────────────────┤
│ Entry [1]    │ ...                                │
├──────────────┼───────────────────────────────────┤
│     ...      │  (one entry per logical block)     │
└──────────────┴───────────────────────────────────┘
```

Each entry records which tag column a logical block belongs to, its time range, and where to find it in the `.tsb` file. Queries binary-search the index to skip irrelevant blocks.

### Logical Block

The basic unit written by column encoders. Multiple logical blocks are concatenated and compressed into one physical block:

```
┌──────────────────────────────────────────────────────────┐
│                    One Logical Block                       │
├────────────────┬─────────────────────────────────────────┤
│ SegmentHeader  │          Payload (compressed data)       │
│                │  ┌─────────────────┬──────────────────┐ │
│  · TagCode     │  │ CompressedValue │ CompressedTime   │ │
│  · MinTime     │  │ (type-specific) │ (delta-of-delta) │ │
│  · MaxTime     │  └─────────────────┴──────────────────┘ │
│  · DataSize    │                                          │
│  · CRC32       │                                          │
└────────────────┴──────────────────────────────────────────┘
```

### Payload Formats

**Scalar types** (Int, Float, String, Bool, Json):

```
┌────────────────────┬─────────────────────┬──────────────────┐
│ ValueByteLength    │ CompressedValueData │ CompressedTime   │
│  (length prefix)   │ (type encoder)      │ (TimeEncoder)    │
└────────────────────┴─────────────────────┴──────────────────┘
```

**Structure types** (fixed / adaptive structs):

```
┌────────┬──────────┬──────────┬─────┬──────────────────┬──────────────────┐
│ Marker │ Field0Len│ Field1Len│ ... │ FieldData Concat │ CompressedTime   │
│ (1B)   │  (each 8B)          │     │ (per-field enc.) │ (TimeEncoder)    │
└────────┴──────────┴──────────┴─────┴──────────────────┴──────────────────┘
```

Each field within a struct is independently encoded using its own type-specific compressor, then concatenated. The marker identifies whether the schema is fixed (pre-registered) or adaptive (auto-discovered from Maps).

