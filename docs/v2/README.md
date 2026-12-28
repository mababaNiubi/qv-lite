# qv-lite V2 存储引擎手册

> 想直接读代码、核对结构体/字节布局/调用链，请看[《V2 架构与代码地图》](../v2-guide/README.md)。本手册保留为使用与行为说明。

V2 是嵌入 Go 程序的时序存储引擎。用 `tsdbv2.OpenStore` 打开实例，在具名数据库中建表。设备的一次上报包含表内的 tag、Unix 纳秒时间戳和值。写入后可以直接按 tag 查一段时间或取末值。当前开发版可混读 QVP v8 和 v9。包含批量短行组的数据区写为 v9。仅支持 v8 的程序无法打开含 v9 的库，升级前请保留一致备份。

在仓库根目录运行 `go run ./docs/v2/example`，即可把两组同名设备的计数器分别写进两个库，关闭后重新打开并读取末值。[示例源码](example/main.go) · [预期输出和用法](usage.md)

## 从哪里开始

| 你现在要做什么 | 阅读入口 |
|---|---|
| 第一次建库写点，关掉程序再读回来 | [Go 使用手册与可运行示例](usage.md) |
| 选 Float、Int、Bool、String、Unknown 或 Structure，在线加字段 | [Go 表类型和写入契约](usage.md) |
| 从一次 WriteBatch 追到日志、内存表、分区文件和检查点 | [架构、写入与崩溃恢复](architecture.md) |
| 搞清楚时间、数值、字段、索引、压缩和校验各放在哪里 | [文件布局与编码](encoding.md) |
| 查四个点或千个末值，理解实际读了多少数据 | [查询、快照与合并](queries.md) |
| 设置内存和 WAL 预算，过期、备份、迁移或处理打开失败 | [配置与运维](operations.md) |
| 看为什么这样设计，哪些优化已经采用、哪些仍有反例 | [设计决策、优化与证据](decisions.md) |
| 了解 V2 为什么要重构、各项研究能解决什么 | [存储架构重构与分阶段实施方案（评审稿）](../STORAGE_V2_REFACTOR_PLAN.md#why) · [证据与反例](../STORAGE_V2_REFACTOR_PLAN.md#evidence) · [开发清单](../STORAGE_V2_REFACTOR_PLAN.md#tasks) |
| 复现或评估写入/压缩性能，接手研究任务 | [研究资产入口](../../tsdbv2/testdata/research/README.md) · [研究索引](../../tsdbv2/testdata/research/INDEX.md) · [当前交接](../../tsdbv2/testdata/research/HANDOFF.md#current) |

## 用一个测点认识系统

设 `plant` 是库，`temperature` 是浮点表，`pump-01` 是其中一条序列。设备在时刻 `t` 上报 `21.5`。表把 tag 解析为序列 ID；库把表 ID、新序列声明和该批数据顺序写入共享日志；表的写线程再把这批行发布给查询。随后后台按时间分区把行编码进 QVP，提交表清单里的检查点。重开时，库从共享日志找回各表检查点之后的点。同名 tag 在另一张表中拥有自己的序列及历史。[写入与恢复](architecture.md)

| 名词 | 在这个例子里是什么 | 影响哪件事 |
|---|---|---|
| 实例 `Store` | 一个根目录，登记了 `plant` 等库 | 打开、独占和正常关闭的入口 |
| 库 `Database` | `plant` 内各表共享一个 WAL | 追加排序、同步、重放、日志空间背压 |
| 表 | `temperature` 有自己的类型、序列目录和分区 | 同一时间戳的覆盖、查询可见性、保留期截止值 |
| 序列 | 表和 tag 共同确定，如 `temperature/pump-01` | 点按时间排列，重复时间戳保留后一次有效写入 |
| 分区、数据区 | 时间戳决定分区，一次刷出向涉及的分区追加不可变数据区 | 一个分区文件可以容纳多次刷出的结果 |
| 帧、行组、run | 帧内装完整行组；run 是组内属于同一序列的连续行 | 外层按帧解压，内层按命中 run 解码时间和值 |
| 日志序号与检查点 | 日志序号（LSN）在库内递增，每张表各自记已经落盘的水位 | 一张表刷完，其他表仍依赖的旧日志继续保留 |

单库通过 `Open` 获得 `DB`，多库通过 `OpenStore` 获得 `Store`，再按库取得 `Database`。公开读写经 `DB` 或 `Database` 进行，表由引擎内部管理。磁盘上的表名映射、序列 ID、LSN 和数据区 ID 由引擎分配。仓库根手册的 `tsdb`、HTTP 服务和插件属于另一套入口。V2 的公开读写能力以当前 Go 接口为准。[实例入口](../../tsdbv2/tsdbv2.go) · [源码导航](../v2-guide/README.md) · [存储架构评审范围](../STORAGE_V2_REFACTOR_PLAN.md#roadmap)

## 可选的无损浮点压缩

打开库时设置 `tsdbv2.Options{CompactFloats: true}` 可让独立的零精度浮点表在首刷与合并重编码时尝试精确修补。默认关闭。近似落在同一十进制网格、每段有较多连续样本时可能有效。小时采样加一小时分区通常没有可用长段。对整线读取敏感的业务先核对延迟，见[同机对照与退化样本](../../tsdbv2/testdata/research/studies/run_layout_20261227/README.md)。

关闭后重开库即可停止尝试。已写数据和原样搬运的段沿用原存储字节，读者按段识别，无需改表或迁移。指定精度、可空与结构列不变。

## 跟代码和测试走

| 想核对的行为 | 源码 | 可执行的例子 |
|---|---|---|
| 源点经哪个方法入库，什么时候可见 | [浮点写入](../../tsdbv2/internal/engine/table_write.go)、[类型入口](../../tsdbv2/internal/engine/table_write_scalar.go)、[接入队列](../../tsdbv2/internal/engine/table_ingest.go) | [多表并发写后重开](../../tsdbv2/internal/engine/database_concurrent_test.go) |
| 两库同名表、一个库里只刷一张表时如何恢复 | [库级恢复](../../tsdbv2/internal/engine/database.go)、[共享日志](../../tsdbv2/internal/wal/shared_wal_recovery.go) | [子进程退出与重放](../../tsdbv2/internal/engine/store_test.go) |
| 增字段时旧批仍在 WAL，旧点的字段如何解释 | [模式演进](../../tsdbv2/internal/engine/database_schema.go)、[按历史模式读值](../../tsdbv2/internal/engine/compound_read.go) | [模式变更与崩溃恢复](../../tsdbv2/internal/engine/schema_test.go) |
| 合并多个数据区后还有哪些行 | [归并与去重](../../tsdbv2/internal/engine/part_merge_rows.go)、[查询时的多路归并](../../tsdbv2/internal/engine/query_merge.go) | [合并回归](../../tsdbv2/internal/engine/merge_test.go)、[变长列边界](../../tsdbv2/internal/engine/part_text_test.go) |

涉及版本演变，可继续读[多库多表开发计划](../STORAGE_V2_DEVELOPMENT_PLAN.md)、[编码器接入记录](../encoding/README.md)和[写入研究原始记录](../../tsdbv2/WRITE_PATH_RESEARCH.md)。历史实验里的临时写法、测量配置和实现状态在[设计决策](decisions.md)中标明。
