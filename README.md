<p align="center">
  <img src="./logo.png" alt="qv-lite" width="180" />
</p>

<h1 align="center">qv-lite V2</h1>

qv-lite 是用 Go 写的嵌入式时序数据库，适合在边缘网关、工控机上保存设备读数。数据写在本地目录里，采集程序可以一边写入，一边查询历史数据，不需要单独部署数据库服务。

[快速上手](#快速上手) · [开库](#1-打开与关闭) · [建表](#2-建表与数据类型) · [写入](#3-单点批量与固定测线写入) · [结构表](#4-动态值和结构表) · [查询](#5-查询末值与历史记录) · [过滤](#6-条件过滤分页和超时) · [聚合](#7-聚合和降采样) · [备份](#8-同步清理和备份) · [配置项](#配置项) · [常见错误](#常见错误)

## 主要特性

| 功能 | 说明 |
| --- | --- |
| 多库多表 | 可以按厂区分库，按温度、流量、运行状态分表。表内用 `tag` 区分测线，例如每台水泵一个 `tag`。 |
| 批量写入 | 一批可以写入多条测线，也可以补传历史读数。同一测线、同一时刻重复写入时，保留最后写入的值。 |
| 数据类型 | 支持浮点数、64 位整数、布尔值、字符串、动态值和结构表。电表的累计脉冲数可以直接用整数保存。 |
| 自动压缩 | 引擎根据数据特征选择编码。浮点表默认无损，也可以在建表时指定保留几位小数。 |
| 查询与统计 | 查最新值、按时间范围和条件筛选，或按固定时间窗口统计均值、极值、总和与点数。 |
| 持久化与过期 | 同库多表共享预写日志（WAL），重启时回放尚未写入数据文件的记录。历史数据按时间分区，可按指定时间清理。 |

## 快速上手

需要 Go 1.24 或更高版本。已经检出 V2 源码的话，可以直接在仓库根目录运行[多库示例](docs/v2/example/main.go)。

```sh
go run ./docs/v2/example
```

示例在临时目录里创建两个库，分别写入计数器读数，关闭后再打开，读取各自的最新值。

### 安装

在空目录中创建一个 Go 项目。已有项目可以跳过第一条命令。这里指定了 V2 的提交，避免安装到旧版。

```sh
go mod init example.com/qv-demo
go get github.com/mababaNiubi/qv-lite/tsdb@767df80508ec
```

### 写入和查询温度

水泵 `pump-01` 先上报 08:01 的温度，随后补传 08:00 的读数，最后把 08:01 的温度从 24.0 ℃ 修正为 24.5 ℃。

将下面的代码保存为 `main.go`，运行 `go run main.go`。程序会在当前目录创建 `qv-data`，可以重复运行。

```go
package main

import (
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	db, err := tsdb.Open("./qv-data", tsdb.Options{Sync: tsdb.Synced})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	// 精度 0 表示无损保存 float64。
	err = db.CreateFloatTable("temperature", 0)
	if err != nil && !errors.Is(err, tsdb.ErrCatalogExists) {
		return err
	}

	const tag = "pump-01"
	start := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC).UnixNano()
	end := start + int64(time.Minute)

	err = db.WriteFloatBatch("temperature", []tsdb.Point{
		{Tag: tag, Timestamp: end, Value: 24.0},
		{Tag: tag, Timestamp: start, Value: 23.5},
		{Tag: tag, Timestamp: end, Value: 24.5},
	})
	if err != nil {
		return err
	}
	if err := db.Sync(); err != nil {
		return err
	}

	rows, err := db.QueryFloat("temperature", tag, start, end)
	if err != nil {
		return err
	}
	for _, row := range rows {
		t := time.Unix(0, row.Tms).UTC()
		fmt.Printf("%s  %s  %.1f ℃\n", t.Format("15:04"), tag, row.V)
	}
	return nil
}
```

查询结果按时间升序排列，08:01 只返回修正后的温度。

```text
08:00  pump-01  23.5 ℃
08:01  pump-01  24.5 ℃
```

时间戳使用 Unix **纳秒**。查询范围 `[start, end]` 包含两端。实际采集时可以用 `time.Now().UnixNano()`，补传数据时用设备原来的采样时间。

### 写入什么时候落盘

`WriteFloatBatch` 成功表示整批已接收。此时可以直接查询，引擎会等这批数据可见后再返回结果。

示例中的 `tsdb.Synced` 默认每秒同步一次 WAL。如果设备要求数据落盘后才回执，等 `db.Sync()` 成功后再回复设备。程序退出时也要检查 `db.Close()` 的错误。

## API 使用手册

下面的片段可以依次放到上面 `run` 函数最后的 `return nil` 之前。沿用 `db`、`tag`、`start` 和 `end`。用到结构表和条件过滤时，加上两个导入。

```go
import (
	"context"
	"github.com/mababaNiubi/variant"
)
```

### 1. 打开与关闭

| 调用 | 用途 |
| --- | --- |
| `tsdb.Open(dir, opts)` | 打开或创建默认库，返回 `*tsdb.DB`。单库程序用这个入口即可。 |
| `tsdb.OpenStore(dir, opts)` | 打开多库实例。只打开根目录，具体库按需加载。 |
| `store.CreateDatabase(name)` | 新建并返回库。同名已存在返回 `ErrCatalogExists`。 |
| `store.Database(name)` | 打开已有库。找不到时返回 `ErrCatalogNotFound`。 |
| `store.CloseDatabase(name)` | 单独关闭一个库，旧库对象和预解析句柄失效。 |
| `db.Close()`、`store.Close()` | 分别对应 Open 和 OpenStore，排干写入并释放资源。应用退出时检查错误。 |

一个实例目录只打开一次，供程序内多个 goroutine 共用。不要每采一个点都打开、关闭数据库。设备使用独立数据盘时，启动前先核对挂载路径，避免在空目录里新建库。多库程序把 `store.Database` 返回的 `*tsdb.Database` 传给业务代码即可。参见[两个厂区独立写入、关闭与重开](docs/v2/example/main.go)。

### 2. 建表与数据类型

每张表存一种值类型。一个设备有多种读数时，可以让多张表使用相同的 `tag`。如果整条记录总是一起写、一起读，也可以用结构表。

| 表 | 创建方法 | 单点写入 | 批量写入与点类型 | 范围查询 |
| --- | --- | --- | --- | --- |
| 浮点 | `CreateFloatTable(name, precision)` | `WriteFloat` | `WriteFloatBatch([]Point)` | `QueryFloat` |
| 整数 | `CreateIntTable(name)` | `WriteInt` | `WriteIntBatch([]IntPoint)` | `QueryInt` |
| 布尔 | `CreateBoolTable(name)` | `WriteBool` | `WriteBoolBatch([]BoolPoint)` | `QueryBool` |
| 字符串 | `CreateStringTable(name)` | `WriteString` | `WriteStringBatch([]StringPoint)` | `QueryString` |
| 动态 | `CreateTable(name, tsdb.UnknownKind)` | `Write` | `WriteBatch([]ValuePoint)` | `Query` |
| 结构 | `CreateStructureTable(name, fields)` | `Write` | `WriteBatch([]ValuePoint)` | `Query` |

表中批量方法的第一个参数都是表名，第二个参数才是点切片。强类型接口要求表已存在，类型与方法匹配。`db.TableNames()` 列出表名，`db.DescribeTable(name)` 返回表类型、浮点精度、分区间隔、字段及修订号。

重复打开已有表不会修改它的精度。程序依赖无损存储时，建议在启动时核对一次。

```go
def, err := db.DescribeTable("temperature")
if err != nil {
	return err
}
if def.Kind != tsdb.FloatKind || def.FloatPrecision != 0 {
	return fmt.Errorf("temperature 应为无损浮点表")
}
```

### 3. 单点、批量与固定测线写入

单点参数依次为表名、测线名、Unix 纳秒时间戳、值。批量写入示例见上面的 `WriteFloatBatch`。同一批可含多条测线，调用返回后即可复用点切片。

```go
if err := db.WriteFloat("temperature", "pump-02", start, 21.5); err != nil {
	return err
}
```

每轮都采集同一批设备时，可以先解析一次名称，在采集循环里复用句柄。返回顺序和输入名称一致。

```go
refs, err := db.PrepareTags("temperature", []string{"pump-01", "pump-02"})
if err != nil {
	return err
}
next := end + int64(time.Minute)
err = db.WriteFloatBatchRefs([]tsdb.RefPoint{
	{Ref: refs[0], Timestamp: next, Value: 24.8},
	{Ref: refs[1], Timestamp: next, Value: 21.9},
})
if err != nil {
	return err
}
```

单条测线用 `PrepareTag` 和 `WriteFloatRef`。预解析会登记新名称，偶尔写一次直接用名称即可。一次批写的句柄必须来自同库同表，关库重开后重新获取。

### 4. 动态值和结构表

通用写入把空表名映射为 `default`。首次写入时自动创建动态表，可逐点保存有符号整数、无符号整数、浮点数、布尔值和字符串。

```go
if err := db.Write("", tag, start, variant.NewString("启动")); err != nil {
	return err
}
if err := db.Write("", tag, end, variant.NewInt64(1200)); err != nil {
	return err
}
```

结构表先定义字段。下例在同一时刻记录运行状态和转速。

```go
err = db.CreateStructureTable("motor", []tsdb.Field{
	{Name: "running", Kind: tsdb.BoolKind},
	{Name: "rpm", Kind: tsdb.IntKind},
})
if err != nil && !errors.Is(err, tsdb.ErrCatalogExists) {
	return err
}
motor := variant.NewValueMap(map[string]variant.Variant{
	"running": variant.NewBool(true),
	"rpm":     variant.NewInt64(1200),
})
if err := db.Write("motor", tag, start, motor); err != nil {
	return err
}
```

`db.AddFields("motor", []tsdb.Field{{Name: "alarm", Kind: tsdb.BoolKind}})` 可追加字段。旧记录中没有这个字段。显式写入 `variant.NewEmpty()` 表示字段为 null。相同时间重写会替换整条记录，未传的字段不会自动沿用旧值。

### 5. 查询末值与历史记录

`QueryLatestFloat` 返回时间戳最大的可见点。即使刚刚补写了昨天的数据，末值也不会倒退到昨天。

```go
last, found, err := db.QueryLatestFloat("temperature", tag)
if err != nil {
	return err
}
if found {
	fmt.Printf("最近一次温度 %.1f ℃\n", last.V)
}
```

- `QueryFloat(table, tag, start, end)` 返回 `[]tsdb.Sample`，时间在 `Tms`，读数在 `V`。通用 `Query` 返回 `[]tsdb.ValueSample`，值在 `Value`。
- 整数、布尔和字符串分别用 `QueryLatestInt`、`QueryLatestBool`、`QueryLatestString`。动态和结构表用 `QueryLatest`。
- 未登记的测线返回 `tsdb.ErrTagNotFound`。已登记但没有可见点时，范围查询返回空结果，末值查询返回 `found=false`。
- 范围查询把结果放入切片。读取几个月的数据时，优先缩小时间范围或使用窗口统计。分段读取时注意闭区间，下一段从上一段结束后的第 1 纳秒开始。

### 6. 条件过滤、分页和超时

取出 08:00 到 08:01 之间温度大于 24 ℃ 的前 100 个点。

```go
ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()
hot, err := db.QueryFloatWithOptions("temperature", tag, start, end, tsdb.QueryOptions{
	Filter: tsdb.Cond("", tsdb.OpGreaterThan, variant.NewFloat64(24)),
	Limit:  100,
	Ctx:    ctx,
})
if err != nil {
	return err
}
fmt.Println("超过 24 ℃ 的点数", len(hot))
```

| QueryOptions 字段 | 零值 | 用途 |
| --- | --- | --- |
| `Filter` | 不过滤 | 标量字段名传 `""`，结构表传 `"rpm"` 或 `"sensor.temp"`。用 `tsdb.And`、`Or`、`Not` 组合。 |
| `Offset` | 不跳过 | 跳过指定数量的匹配点或窗口。大偏移仍要扫描前面的结果。 |
| `Limit` | 不限 | 取够即返回成功。 |
| `MaxPoints` | 不限 | 超限返回 `ErrQueryLimitExceeded`。范围查询计返回点，窗口查询计桶，Aggregate 计参与聚合的点。 |
| `Ctx` | 不取消 | 传入 context，扫描时检查取消。等待发布或系统 I/O 时可能晚于截止时间返回。 |

比较运算符为 `OpEqual`、`OpNotEqual`、`OpGreaterThan`、`OpGreaterThanOrEqual`、`OpLessThan`、`OpLessThanOrEqual`。布尔值只支持相等和不等。其他类型也有对应的 `QueryIntWithOptions`、`QueryBoolWithOptions`、`QueryStringWithOptions` 和 `QueryWithOptions`。

### 7. 聚合和降采样

只关心一段时间的统计值，用 `Aggregate`。它一次扫描就能取得点数、最小值、最大值、总和、均值、首值和末值。

```go
stats, ok, err := db.Aggregate("temperature", tag, start, end, tsdb.QueryOptions{})
if err != nil {
	return err
}
if ok && stats.HasValue {
	fmt.Printf("%d 个点，平均 %.1f ℃\n", stats.Count, stats.Avg)
}
```

画趋势图时，可以每 5 分钟取一个平均值。

```go
buckets, err := db.QueryWindow("temperature", tag, start, end,
	5*time.Minute, tsdb.AggAvg, tsdb.QueryOptions{})
if err != nil {
	return err
}
for _, b := range buckets {
	avg, err := b.Value.AsFloat64()
	if err != nil {
		return err
	}
	fmt.Println(time.Unix(0, b.Tms).UTC(), avg, b.Count)
}
```

窗口按 Unix 纪元对齐。08:03 开始查，首个 5 分钟桶的时间仍为 08:00，只计算查询区间内的点，空桶跳过。还可选 `AggMin`、`AggMax`、`AggSum`、`AggCount`、`AggFirst`、`AggLast`。全区间聚合只使用 Filter、Ctx 和 MaxPoints，Limit 与 Offset 不参与计算。

### 8. 同步、清理和备份

| 方法 | 何时用 |
| --- | --- |
| `db.Sync()` | 等待本库已打开表的前序写入并同步共享 WAL。需要持久化确认时调用。 |
| `db.Flush("temperature")` | 将指定表的活动数据刷到分区文件，后台合并可能还在继续。无需每批调用。 |
| `db.Expire("temperature", cutoff)` | 隐藏早于 cutoff 的点，保留等于 cutoff 的点。返回退役的数据区数量和错误。截止时间只能向前推进，空间可能稍后才释放。 |
| `db.Stats(name)` | 查看一张表的接收、发布、刷盘、合并及内存统计。可能打开冷表。 |
| `db.WriteBufferStats(name)` | 查看定长表写预算的上限、已用、峰值和等待数。 |
| `db.Resources()` 或 `store.Resources()` | 查看实例常驻表、内存表和帧缓存等资源。 |

备份前停止写入，确认 Close 成功，再复制整个实例目录。单独复制表目录会漏掉共享 WAL 和库目录。详见[备份与恢复](docs/v2/operations.md)。

## 配置项

配置传给 `tsdb.Open` 或 `tsdb.OpenStore`。`tsdb.Options{}` 可以直接使用，默认不做周期 WAL 同步。若希望后台每秒同步一次，用快速上手里的 `tsdb.Options{Sync: tsdb.Synced}`。

| Options 字段 | 零值对应的行为 | 作用范围和注意事项 |
| --- | --- | --- |
| `Sync` | `SyncOff` | 每库。SyncOff 不启用周期同步，SyncBuffered 也不周期同步，正常关表另做同步。Synced 按 SyncInterval 同步。三者都写 WAL。 |
| `SyncInterval` | 1 秒 | 只在 Synced 下生效。缩短间隔会增加同步频率。 |
| `WALBudgetBytes` | 256 MiB | 每库的日志磁盘水位。约 75% 开始主动刷表，达到水位暂停新写入，已接收的批次可使占用短时超过水位。 |
| `PartitionInterval` | 1 小时 | 建表时保存，重开时沿用原值。影响分区数量和整分区回收粒度。 |
| `FloatPrecision` | 0，无损 | `CreateTable(name, tsdb.FloatKind)` 的默认精度。`CreateFloatTable` 用显式参数。1–19 表示保留的小数位数。 |
| `Retention` | 不启用 | 持续拒绝早于保留期的写入，并在打开表时推进过期线。常驻表要定期清理旧数据，应用需调用 Expire。 |
| `MemtableBytes` | 32 MiB | 每表活动内存表的封表软阈值，按需分配。 |
| `FlushInterval` | 120 秒 | 按活动表年龄触发封表，负数关闭此项。容量和其他压力仍可触发刷盘。 |
| `WriteBufferBytes` | 不设限 | 每张 Float、Int、Bool 表的写预算，非零至少 64 KiB。变长表不使用此限制。 |
| `FrameCacheBytes` | 4 MiB | 每表查询解压帧缓存，负数关闭。 |
| `CompressWorkers` | 当前协程执行 | 0 和 1 均串行。2–32 为单次刷盘或合并的并行压缩数。 |
| `MaxResidentTables` | 不限制 | 整个实例常驻表的软目标，优先回收空闲表。 |
| `TableIdleTimeout` | 不按空闲回收 | 空闲时长，也用作检查周期。再次访问时自动重开。 |
| `StoreMemtableBytes` | 不设目标 | 整个实例活动表的软目标，超出后优先刷冷表。封存表、旧快照和目录另计。 |
| `StoreFrameCacheBytes` | 只按每表限制 | 跨库共享的帧缓存载荷上限，每表上限仍生效。 |

例如网关有两张常写的定长表，偶尔读取其他表，可以从下面的配置开始。把它替换到快速上手的 `Open` 调用中。

```go
opts := tsdb.Options{
	Sync:                 tsdb.Synced,
	WriteBufferBytes:     8 << 20,
	StoreFrameCacheBytes: 2 << 20,
	TableIdleTimeout:     10 * time.Minute,
}
db, err := tsdb.Open("./qv-data", opts)
```

两张定长表的写入额度合计 16 MiB，其他打开的定长表各有自己的额度。进程还要为测线目录、查询结果、压缩工作区和 Go 运行时留空间。若所有表都会被频繁轮询，优先控制缓存，避免频繁关表重开。详见[嵌入式架构审查](docs/v2/embedded-review.md)。

### 常见错误

用 `errors.Is(err, tsdb.ErrCatalogExists)` 这样的方式判断错误，别依赖提示文本。

| 错误 | 检查项 |
| --- | --- |
| `ErrTableInUse` | 目录是否已被其他实例占用。 |
| `ErrTableKind`、`ErrValueType` | 表类型、调用方法、字段类型是否匹配。 |
| `ErrNegativeTime`、`ErrExpired` | 是否把毫秒当成纳秒，时间是否早于过期线。 |
| `ErrWriteBatchTooLarge` | 单批超过定长表预算，缩小批次或增大预算。 |
| `ErrInvalidSeriesRef` | 是否跨库、跨表或重开后仍在使用旧句柄。 |
| `ErrUnsupportedPartVersion`、`ErrUnsupportedWALFormat` | 保留原目录，用匹配版本读取，勿直接删除文件。 |

## 文档

- [使用手册](docs/v2/usage.md) · [公开 API](tsdb/v2.go) · [各类数据的读写示例](tsdb/v2_test.go)
- [查询与快照](docs/v2/queries.md) · [配置与备份](docs/v2/operations.md) · [内存与写入进度](docs/v2/resources.md)
- [存储架构](docs/v2/architecture.md) · [数据编码](docs/v2/encoding.md) · [性能测试与研究记录](docs/research/README.md)
- [全部文档](docs/README.md) · [服务端设计](docs/v2/server-client.md) · [HTTP 与 SQL](docs/v2/server-http-sql.md) · [账号与安全](docs/v2/server-security.md)

## 版本说明

当前分支提供 V2 嵌入式引擎。独立服务端、HTTP 和 SQL 仍在设计中。旧版服务端、客户端和 C 插件不随 V2 提供。

从早期 V2 迁移时，将导入路径改为 `github.com/mababaNiubi/qv-lite/tsdb`，移除接入块大小和分区合并触发数配置，这两项已由引擎管理。

当前写入 QVP2 正文版本 11，可读取版本 10。旧程序无法读取新写入的数据区，升级前请备份。旧版及不兼容的实验格式数据需要先用原程序导出，再导入新的 V2 目录。
