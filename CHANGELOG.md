# Changelog

## Unreleased（性能与内存优化 P0）

### 修复

- 浮点精度越界导致进程崩溃：`FloatPrecision > 19` 的表此前能建成功，但在首个
  WAL 文件轮转后的 flush 中索引 `precision[20]` 越界 panic（发生在 batcher 的
  worker goroutine，没有 recover）；直调 `NewFloatEncoder(0)`（自动精度）遇到
  需要 20 位小数的值同样 panic。现在 `CreateTable` 对越界精度返回
  `ErrorInvalidFloatPrecision`，编码器内部钳位到 19，解码器对块头越界精度返回
  `ErrorInvalidFileFormat`
- `CreateTable` 失败后不再登记表：此前目录条目在新表构造之前追加，构造失败会留下
  幻影条目（`TableNames` 列出未建成的表，同名重试一直返回 `already exists`）。现在
  先构造、成功后登记，`table.json` 写入失败则回滚并关闭新表
- 并发 `CreateTable` 加锁（`DB.tableMu`）：此前并发建表存在数据竞争，且
  `table.json` 会丢条目；`TableNames`/`TableInfos`/`BuildTable` 使用同一把锁。
  并发首次写默认表时，输掉建表竞争的一方不再收到 `ErrorTableExists`

### 修复（存储健壮性审计）

- **跨段查询读错文件**：一次查询跨多个段时，索引随机访问路径复用上一段已打开
  的 `*BlockFile`，第二段起按新段偏移读旧文件，返回重复点/丢点/错值，块头
  解析越界时还会 panic。`fileReader.ReadAt` 现在补上与 `OpenReader` 相同的
  `Rebind` 判断
- **崩溃重开后段索引缺失**：`.idx` 侧车未写出时，`InspectBlockIndex` 重建的
  索引被空索引挡掉，后续 flush 只持久化部分索引，崩溃前的块永久不可见。
  `InspectBlockIndex` 在扫描结果更完整时采纳，`RebuildMissingIndexes` 在首次
  flush 前重建所有缺失索引
- **NaN/±Inf 毒化整表**：固定类型编码器记录 sticky error 却返回成功，毒值到
  刷段才暴露，之后该表所有 tag 的写入和 `Close` 永久报错。写入入口现在按
  编码器的转换规则校验 NaN/±Inf、非数值字符串与嵌套值，返回
  `ErrorUnsupportedNaN`/`ErrorUnsupportedInf`/`ErrorValueTypeMismatch`
- **类型切换丢点**：刷段末尾被值编码器拒绝的挂起点只留在内存，WAL 却已截断。
  `ssColumn.FlushPending` 在最终 `glowWrite` 前写入挂起点；用显式 `hasPending`
  取代 `preTms == 0` 哨兵，时间戳 0 的切换点不再丢失
- **时间 0 的索引哨兵**：段级 MinTime/MaxTime 与 `RangeFromTime` 改用"索引是否
  有块"判断，epoch 0 的数据不再被当作"无索引"而漏查；无索引段只跳过不中断
- **Close 语义**：`Close` 后 `Write`/`WriteBatch` 返回 `ErrorWALClose`，不再
  重建默认表并把点写盘；Close 与写并发时，已接受的点由最终 freeze 落盘，不再
  丢失，查询也不会再 `send on closed channel` panic
- **输入校验**：tag 长度超过 65535（meta 的 uint16 长度字段）返回
  `ErrorTagTooLong`，避免重开后字典截断、旧点跑到新 tag 下并永久
  `ErrorWALDataCorruption`；表名拒绝空/`.`/`..`/路径分隔符
  （`ErrorInvalidTableName`）；`WalConfig.MaxFileNumber = 1` 规范为 2，避免
  WAL 永不轮转、写满后永久 `ErrorWALCacheFull`；自适应/结构体列名超过 255
  字节（块格式的一字节长度）返回 `ErrorColumnNameTooLong`，不再等到刷段才
  毒化整表
- **浮点零符号**：写入 `+0.0` 读回 `-0.0` 的编码/解码舍入已修正，`+0`/`-0`
  都按写入时的符号返回（落盘字节随符号变化，属于本次有意修正）
- **查询窗口一致性**：`QueryLatest` 应用过期窗口，过期点不再被无限返回；
  `PointDiskPack` 用显式过滤标志，`endTime = 0` 不再被当成"不限"；WAL 恢复
  对同时间戳改为后写覆盖，与运行时 last-wins 一致
- **删除段前先释放缓存句柄**：Windows 上缓存 reader 仍打开时 `os.Remove` 失败
  且错误被忽略，过期清理实际不生效
- **server**：流式查询中途错误写入 `"error"` 字段；未知 tag、引擎值校验失败等
  映射为 4xx；超过 64KiB 的合法 Line 行按整行解析；`MaxBytesReader` 超限返回
  413；非法表名返回 400

### 重构（行为不变，公开 API 不变）

- 超大文件按流水线阶段拆分：`file_wal.go`(1103) → `wal.go` / `wal_write.go` /
  `wal_readbuffer.go` / `wal_record.go` / `wal_recover.go`；`point_iter.go`(998) →
  `point_iter_wal.go` / `point_iter_disk.go`；`table.go` → `table_flush.go` /
  `table_cleanup.go` / `table_query.go`；`db.go` → `config.go` / `db_catalog.go`；
  `point.go` → `point_pool.go` / `point_disk_pack.go`；`segment.go` →
  `segment_header.go` / `segment_list.go`；磁盘布局常量移到 `layout.go`
- 表构造函数从 18 个位置参数改为 `tableOptions`，并合并建表处两段重复的
  WAL 预算切分（`walConfigPerTable` / `tableOptions`）
- 修正拼写：`mewSSTable` → `newSSTable`、`walFileEnty` → `walFileEntry`、
  `DB.Query` 参数 `polymerization` → `fusion`、
  `segment_compression_unknow.go` → `segment_compression_unknown.go`
- 删除确认无引用的死代码：`BlockFile.markActive`、`fileSegmentList.len`、
  `FloatDecoder.Values`、空操作的整数/字符串编码器 `Flush`、`encoderInitCap`、
  与生产路径并行的 `EvalCondition`/`EvalLogicalCondition` 解释器（其测试改为经
  `CompileCondition` 断言）、`PointPack`/`PointCachePack`、`container.SyncSet`
- 补齐 `doc.go`（文件地图与"新代码放哪"）及 DB / 表 / 列 / 段文件等核心声明的
  文档注释；`Query` 的聚合参数在 README 中改为 `fusion`

### 重构：表对象拆分为组件（行为不变）

`ssTable` 原先是一个 26 字段、22 方法、6 类职责混在一起的对象；现在它只做
编排（14 字段），各项工作由各自持有状态的组件承担，依赖由构造函数显式注入，
没有任何组件回指表：

- `tableLocks{flush, query}`：表级两把锁成为具名对象，各组件共享同一对
- `tagRegistry`：tag 字典（`*Meta` 不再嵌入表）与列数组；`load / resolve /
  create / column`
- 写缓冲经三方法接口 `commitSink` 回调表，不再持有 `*ssTable`
- `retention`：过期清理的后台循环与内联清扫
- `flusher`：刷盘引擎（`flushCache` 整体搬迁，未拆分）、异步刷盘 goroutine
  及其错误槽
- 段列表自持 reader 缓存；`FileSegment` 增加 `newQueryReader / rebind`，
  磁盘迭代器不再持有表对象，也不再对段/阅读器做类型断言改私有字段
- `walTagIndex`：WAL 的每 tag 末值索引收成一个值类型
- `windowAggregator`：窗口聚合的 avg/min/max 状态机抽成纯类型并补单元测试
- 删除只写不读的 `BlockFile.lastRawOff`
- 收尾：`BlockFile.Truncate` 复用 `writeIndexLocked`；WAL 值解码统一走
  `unmarshalWalValue`；`newDiskIter` 只接收表结构与段列表；查询 reader 改用具体
  类型，非测试代码里不再有对段/阅读器的类型断言
- 测试：修复两个没有测到目标的用例（浮点负零、元文件截断恢复）；为 `retention`、
  `tagRegistry` 与写缓冲的 `commitSink` 补边界测试

锁对象、持锁顺序、`Close` 的步骤与错误优先级均未改变；验证见互读三向比对
（落盘逐字节一致）与交替 A/B 基准。

> 说明：曾尝试把引擎拆为 `tsdb/internal/*` 多层包，因公开数据模型被各层共用，
> 在 Go 中必须把类型下沉到 internal 再于门面做别名才能避免循环依赖；这笔
> 别名层与跨包导出的代价对本仓库（约 1 万行）不划算，已回退，改为单包内按
> 流水线阶段分文件。


### 性能

- 列时间编码器惰性创建 simple8b 工作区：每列常驻分配 2896B → 567B；单时间戳块
  直接输出 9 字节 packed 帧，不再经过 simple8b（`NewTimeEncoder` 对外行为不变）
- 自适应列编码器的 schema 三切片（columnOrder/columnEncoders/columnTypes）改为
  按需创建：标量 tag 不再支付结构体模式的预分配开销
- `BlockFile` 新增单槽解压块缓存：同一 64KiB 物理块内的多个逻辑块不再重复
  Seek/Read/解压/CRC（审计实测 48 次逻辑读 → 6 次解压）；顺带修正顺序读的物理
  位置判断（原 `CompOff+4` vs `CompOff+CompLen` 永不相等，每块都发 Seek）
- 稀疏段读取判据由 `命中过半 || 命中>100` 收紧为 `&&`，避免"大段少量命中"被整段扫
- 查询可见性屏障只把点提交到 WAL，不再触发段编码：轮询型查询不再造成
  "每次查询刷一段"的写放大
- 乱序批次与刷段排序改用类型化 `slices.SortStableFunc`：每个 tag 缓冲排序的
  分配从 3 次降为 0；`GetTagMaxTimestamp` 去掉活动 chunk 的冗余重扫，默认配置
  的 `Write` 不再读取 `Now()`；`walFile.Close` 去掉重复 `Flush`；干净 EOF 的
  WAL 打开不再逐文件发 no-op `Truncate`
- `DB.QueryWindow` 新增对产出窗口的 Limit/Offset 下推：server 的窗口查询按
  limit+offset 提前停止，不再物化整个时间范围的窗口
- 流式查询 JSON 输出改用 append 编码器：int/uint/float/bool 不再每点
  `json.Marshal` 分配；浮点格式与 `encoding/json` 逐字节一致
- 一个逻辑块的头/长度/值/时间四段写入合并为一次 `BlockFile` 加锁写
- 跨批 tag 的备用缓冲改为按需、每槽独立分配：不再一次建满 `QueueSize+1` 个
  描述符，同时保持冻结批次持有的指针地址稳定

### 修复

- `BlockFile.Rebind` 持有 `b.mu` 时又调用会再次加锁的 `loadAndRecover`，导致查询
  跨段复用 reader 时永久死锁
- server 流式入库不再为每张出现过的表保留 50k 容量缓冲（单请求上万表即可 OOM）
- 请求内字符串驻留增加条数/字节双预算（超限后停止驻留，仍返回独立副本）
- 所有 HTTP 端点统一 `MaxBodyBytes` 上限（此前 `/api/v1/write`、`/api/v1/query`、
  `/api/v1/tables` 走 `decodeBody` 完全没有限制）

### 行为变更

- `MaxQueryPoints` 默认值由 0（不限制）改为 `1_000_000`；`QueryTimeout` 默认由 0
  改为 `60s`。**显式传负值可保持"不限制"的旧行为。**
- 查询可见性语义不变（写的点查询立即可见），但查询不再保证顺带触发一次段编码。

### 测试

- 新增持久化契约测试 `T-CONTRACT-01..04`（进程崩溃模拟 + WAL 删除后的段自包含），
  配套 `docs/optimization-program-2026-11-18/DURABILITY.md`
- 新增块缓存/失效矩阵/Rebind 死锁回归/扫描判据/驻留预算/可见性屏障等用例

## v1.3.1 (2026-11-03)

### 新功能

- 新增进程级时钟注册接口 `tsdb.RegisterClock`、`Clock` 和 `ClockFunc`，支持
  运行中并发安全切换；默认使用系统时钟，传入 `nil` 可恢复默认。
- 新增 `tsdb.Now()`，统一写入时间校验、查询过期范围、数据清理、WAL/段文件
  命名与 server Line Protocol 缺省时间戳的时间来源。
- 后台刷新/清理周期、查询超时和服务运行时长继续使用系统计时器。

### 修复

- 固定时钟或时钟回拨时，WAL 和段文件使用唯一且递增的文件名，避免文件覆盖
  及重启后文件排序错误。
- 同一次查询的过期范围使用同一个当前时间快照。
- 插件 `qv_version()` 与发布版本同步为 `1.3.1`。

## v1.3.0 (2026-08-31)

本次发布合并 `feature/tsdb-server-query` 分支，共 28 个提交，新增 server 端
（Beta）与流式查询能力，修复查询读路径正确性问题，并大幅优化查询/写入性能
（server Line 协议写入提速约 2.5 倍）。

### 新功能

- **新增 server 端（Beta）**：全新 HTTP 服务与 Go 客户端库（详见 `server/README.md`）
  - HTTP API：`/api/v1/health`、`/api/v1/tables`（建表/列表）、`/api/v1/write`
    （JSON 单点）、`/api/v1/write/line`（Line 协议）、`/api/v1/batch`（JSON/
    二进制批量）、`/api/v1/query`（原始/窗口聚合）、`/api/v1/query/latest`、
    `/debug/pprof/*`（性能剖析）
  - 流式入库 `StreamIngestor`：边解码边分批（50K 点/批）写入引擎，内存峰值
    恒定，不随请求体量增长；Line/JSON/二进制三种协议共用同一管线
  - Go 客户端库（`server/client`）与命令行入口（`server/cmd`）、配置文件示例
- **流式查询**：引擎层新增 `QueryIter`/`PointIter` 拉取式流接口——disk→WAL
  两相流逐点输出，不物化全量结果，支持条件过滤、offset/limit、ctx 取消与
  查询超时；server 端 `POST /api/v1/query` 以增量编码的 JSON 流
  （`{"points":[...],"count":N}`）下发结果，超大结果集内存恒定
- 查询超时（`QueryTimeout`）与结果点数上限（`MaxQueryPoints`）：
  物化与流式查询路径均支持，每 4096 点批量检查 ctx，超时响应延迟有界
- server 写入管线优化：批通道流式化（恒定内存）、缓存与预处理降低内存占用与
  GC 压力、tagCode 缓存命中率提升、列 map 改数组

### 性能

- **server Line 协议写入提速约 2.5 倍**：`ReadSlice` 行拆分 + 预分配批缓冲 +
  分隔符位掩码；解析状态机内联（parseSeries/parseFields/值扫描合并 + 定长整数
  快速路径）；整数 field 值快速路径（|v|≤2^53 直转 float64）；`spanEq` 用
  memequal 替代手写循环
- 查询优化：解压缓冲复用、零拷贝读块、时间窗整块跳过、分片 chunk 池；窗口
  avg 快路径实测比泛型路径快 52-71%；高基数写入内存降低
- E2E 基准增加流式进度输出，长跑（如 tags10000 读阶段约 9 分钟）实时可见

### 修复

- **CloseBuffer 查询尾部丢点**（重要）：流式迭代器复用了首个 WAL 文件句柄，
  快照中其余文件被静默跳过，AsyncFlush 下首查丢失连续尾部数据；已修复并新增
  回归测试，E2E TagScale 4 配置 5000 万点全部对账通过
- `QueryWindow` 以 ts=0 起始时首窗口丢失（`lastTms==0` 哨兵误判）；补非数值
  采样与 ts=0 测试
- 分片 chunk 池轮转错位致小结果查询每轮重建块；分片池懒初始化 data race；
  NoCompressor 解压缓冲别名重叠
- readerCache 同路径覆盖句柄泄漏；Rebind 失败路径防坏块文件入缓存
- segment 时间切分判断（0=不限，统一纳秒并处理溢出）；窗口查询跳过首个 WAL
  缓存点；WAL `NeedFlush`、配置更新、读写关闭状态纳入互斥保护

### 重构

- `point_iter.go` 重构：四层嵌套拆平、慢路径去重、全中文注释，行为不变；
  热路径内联决策均经微基准验证（直调 0.55ns/点 vs 泛型分发 10.8ns/点等）
