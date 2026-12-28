# 配置、容量、备份与故障排查

[返回 V2 手册](README.md) · [第一次写入与重开](usage.md) · [提交和恢复协议](architecture.md)

## 打开时哪些设置会生效

`OpenStore(root, Options{...})` 的参数既包括建表默认值，也包括本次运行的资源配置。对已有托管表，打开时从 TABLES 重新装入表类型、字段模式、浮点精度和分区时长。换机器或者改进程配置时，用 `Database.DescribeTable(name)` 核对实际表定义。[默认值](../../tsdbv2/internal/engine/options.go) · [按表定义打开](../../tsdbv2/internal/engine/database.go) · [定义查询](../../tsdbv2/internal/engine/schema.go)

| Options 字段 | 零值对应的行为 | 作用及取舍 |
|---|---|---|
| `PartitionInterval` | 1 小时 | 新表的分区时长。短分区使整区回收更细，也可能让同一批乱序点触及更多文件。改变建表默认值只影响新建的表。 |
| `FloatPrecision` | 0，保留原浮点精度 | 泛型建浮点表时使用。托管入口接受 0–19；显式 `CreateFloatTable(name, p)` 使用参数 p。固定结构的浮点字段单独声明精度。 |
| `Retention` | 关闭随当前时间推算的保留窗口 | 正数参与写入截止时间，打开表时推进可见截止值。已由 `Expire` 记录的截止值持续有效。 |
| `IngestBlock` | 2,048 点 | 每表给写线程移交的目标点数。相邻小批可合并；一个超过目标的大批仍可整体接收，接入内存随之变化。 |
| `MemtableBytes` | 每表 32 MiB | 整块发布后按活动表结构容量加变长正文检查，块尾允许超出。相同配置下单点可能更晚封存，多点扩容可能更早封存。封存表和旧读者保留的代由启用的写预算单独约束。 |
| `WriteBufferBytes` | 使用原有接入队列与封存控制 | 每张 Float、Int、Bool 表独立生效，最小 64 KiB。变长表按载荷封表。 |
| `FlushInterval` | 120 秒 | 按活动表年龄检查封存。负值关闭这项触发；内存阈值、显式 Flush 和库日志压力仍能触发刷出。 |
| `Sync`、`SyncInterval` | `SyncOff`；周期默认 1 秒 | `Synced` 启用后台周期同步，托管库共用同步器；`SyncBuffered` 没有周期同步。应用确认某次持久化时调用表的 `Sync()` 并检查返回值。托管表发布检查点时仍要执行必要同步。 |
| `WALBudgetBytes` | 每个具名库 256 MiB | 约 75% 开始主动刷阻塞回收的表，达到硬水位有未覆盖记录时暂停接收。已接收批次可以排干。单个特别大的批次可造成短时超额。 |
| `MaxParts` | 每分区 32 个有效数据区 | 超过阈值时该分区的区合并为一个。小值减少查询需要归并的来源，也可能让相同历史点多次参与重编。 |
| `CompressWorkers` | 0，在提交线程顺序压帧 | 0 和 1 均顺序执行。设为 2–32 可并行压帧，提交线程仍按顺序写帧。活跃表同时刷出时，CPU 和在途帧内存按并发工作量增长。 |
| `CompactFloats` | 关闭 | 仅影响独立、精度 0 的 Float64 新段及重编码。密集近网格长段可节省空间。先在业务数据上对比写入、冷读、整线及滑窗。短段通常无收益。 |
| `FrameCacheBytes` | 每表 4 MiB | 前台缓存通过校验的解压帧；负值关闭缓存。冷启动千序列末值与重复查同一小窗口的缓存行为不同。 |

实现可从[接入批所有权](../../tsdbv2/internal/engine/ingest.go)、[封表和排干](../../tsdbv2/internal/engine/flush.go)、[库级水位](../../tsdbv2/internal/engine/db_journal.go)、[压缩工作线程](../../tsdbv2/internal/engine/part_compression.go)和[帧缓存](../../tsdbv2/internal/engine/frame_cache.go)核对。

### 定长表的写入缓冲额度

嵌入 Go 时可以用 `tsdbv2.OpenStore(dir, tsdbv2.Options{WriteBufferBytes: 64 << 20, Sync: tsdbv2.Synced})`。这给每张定长表的接入、构帧与内存表设置 64 MiB 的写入额度，含等待刷出的表和仍被旧查询持有的写入缓冲。库级共享缓冲、序列目录中的名称与待写记录、QVP 刷出及合并的临时工作区、查询结果和 Go 运行时另外占用内存。根据这些开销给进程留出额外空间。[额度实现](../../tsdbv2/internal/engine/table_mem_budget.go)

- `table.WriteBufferStats()` 返回当前使用的预留字节、打开以来的峰值、上限和正在等待额度的调用数。它反映资源归属与保守预留，可与进程 RSS 配合观察。内存表排干后，已缓存的接入块和固定 WAL 工作区仍可能占一小部分额度。
- 可容纳的批次在空间不足时等待，已有批次继续追加、发布、刷出。旧读者结束后，它最后引用的已提交内存表才能归还额度。大于单批上限返回 `ErrWriteBatchTooLarge`，错误里带最大行数，调用方可在下一次接入前缩小批次。
- 打开目录时按帧读取并校验 WAL。需要腾出额度时，将已验证的完整库级记录前缀刷入 QVP 和清单。历史记录若因名称声明超大，先分块校验整条记录，再从文件分段恢复名称。实际行数或数据子帧超过当前恢复上限时返回 `ErrWALFrameTooLarge` 并保留 WAL。用较大额度或原配置重开并完成 `Flush()`，随后可采用小额度再次打开。[恢复实现](../../tsdbv2/internal/engine/table_mem_budget_recovery.go) · [回归](../../tsdbv2/internal/engine/write_budget_test.go)

- 定长表开启写预算时，连续编号且能放入预留空间的声明随 WAL 写入。遇到预注册跳号或声明过大，先同步现有 SERIES 目录前缀再引用编号。这种写入可能多等一次目录同步。名称仍占目录空间，WAL 载荷减小不代表总写入量等比例减小。
- `Stats.Commits` 在清单成功提交且读快照发布后增加。发布前发生错误时，尝试写出的 Part 不计入成功批次的文件数和字节。发布后的日志回收失败仍然返回错误。`Stats.Seals.LastLogicalBytes` 保留每槽 96 B、每行 16 B 等历史口径。`LastChargedBytes` 与 `PeakChargedBytes` 反映封表计量，包含块空余、稀疏页估值与变长正文。普通回放完成校验后检查尾代，有界二次回放也在整条日志记录之间检查。

### 两种经常混淆的等待

- **写入返回前等待。** 库级 WAL 接收预算或本表接入队列可能阻塞调用方。队列后面还有每表有界的封存队列。查询一个刚写入的 tag 时也可能要等本表写线程先发布。若关心写入是否跟得上，分别计接收返回、查询可见和 Flush/Sync 排干三个时刻。[接入与背压](../../tsdbv2/internal/engine/ingest.go) · [多表验收口径](../../tsdbv2/testdata/research/studies/managed_store/README.md)
- **调用 Sync 与 Flush。** 托管表的 Sync 先等本表此前批次发布，再同步共享日志。它不会替其他表把还在各自接入队列中的批次推进到 WAL。Flush 等本表此前点提交到分区并完成相应后台工作。做一致的离线复制时，应让整个实例成功关闭。[同步](../../tsdbv2/internal/engine/engine.go) · [刷表](../../tsdbv2/internal/engine/flush.go) · [关闭实例](../../tsdbv2/internal/engine/store.go)

## 过期与磁盘空间何时回收

若当前时刻为 `now`，正数保留时长为 `R`，写入检查的下界是 `max(已发布截止值, now-R)`。查询使用所取快照中的已发布截止值。长时间运行的程序若希望历史查询随时间滑动，可在应用维护时机调用表的 `Expire(now-R)` 并检查错误；按年龄刷表的定时器只负责封表。清单把截止值持久化，重新打开时正数 Retention 也会参与推进截止值。[写入校验](../../tsdbv2/internal/engine/write.go) · [打开时处理](../../tsdbv2/internal/engine/shared_table.go) · [查询截止值](../../tsdbv2/internal/engine/query.go)

`Expire(t)` 保留时间 `>= t` 的点，返回退役的**数据区数**。即便返回 0，位于边界分区内且早于 t 的行也会对新查询隐藏。物理回收还要等整个分区退役或数据重新合并，以及最后的读者和合并任务释放数据区引用。合并只在选区时借用完整快照，持有所选输入直到退出，提交前重新检查过期线和输入是否仍然生效。传入的 t 若不大于已记录的截止值，水位保持原值。[过期提交](../../tsdbv2/internal/engine/table_expire.go) · [快照引用](../../tsdbv2/internal/engine/table_snapshot.go)

## 如何解释整库大小

| 要回答的问题 | 计量边界 |
|---|---|
| 相同可见点最终压完占多少 | 全部写入已刷盘，各分区已完成约定的最终合并，已回收旧代。计所有有效分区文件完整长度、SERIES、MANIFEST、CATALOG、TABLES、已生成的 HEAD 及其他必需元数据。每个文件只计一次。 |
| 一点平均占多少 | 上一行逻辑总字节 ÷ 各表经过覆盖、去重、过期后的可见点数。一个结构样本有多个字段也只计一个点。另列文件系统实际分配字节，多张小表可能有更高分配开销。 |
| 运行中的设备需要多少剩余空间 | 除存活文件外另计仍保留的 `.wal`、写入或合并暂存文件、旧代和未释放的快照。`WALBudgetBytes` 约束库级接收，不等于设备所需总空间。 |

`Store.Close()` 成功返回表明先前写入已经排干。生产合并按每分区 `MaxParts` 触发，Close 本身不能证明“每分区已经合为一个区”。仓库验收使用隔离测试库强制每个非空分区经过最终合并，核对每个容器仅包含存活数据区、收敛清单、重开逐点核验，再盘点文件。完整迁移要带上仍承担恢复责任的日志段，即使它们排除在最终压缩率之外。[最终合并与核验](../../tsdbv2/testdata/research/studies/managed_store/README.md) · [文件分类与分配字节](../../tsdbv2/testdata/research/studies/managed_store/measure.py)

内存则要分别考虑活跃写者的批、活动及封存内存表、查询结果、帧缓存、旧快照、打开的文件和编解码器。已访问的表会保留引擎到 Store 关闭，冷表重新打开前只需目录定义、检查点等信息；一次打开具名库时还要检查注册表的元数据。每表 32 MiB 和每库 256 MiB 分别是封表阈值和 WAL 水位，均无法充当实例 RSS 上限。[资源范围与待评估项](../STORAGE_V2_DEVELOPMENT_PLAN.md#多表资源的下一项评估)

## 备份与迁移的可操作流程

P5 的范围读取与结果预分配不改变文件格式。P4 的 `CompactFloats` 复用已有 QVC 方式。无需为开关转换备份或重写存量。恢复时按原表定义打开，关闭该选项重开即可停止试写。已生成的修补列继续按自身方式解码。若需要退回 P4 读器，先在离线副本上核对点数、时间、位值、过期线和同键覆盖，再切换程序。保留 P0 正确性修复。


1. 选一个明确的写入边界，停止向该实例提交新批次。保存要核对的库表名、`DescribeTable` 结果、一个历史闭区间和若干代表 tag 的末值。对动态或结构表也记录逻辑类型、缺失和显式 null。
2. 调用 `Store.Close()` 并处理其返回错误。成功后，把**整个实例根目录**复制到新的备份路径。保留 `CATALOG`、全部 `db-*` 子目录、`TABLES`、`wal/` 和所有表目录的原始相对位置。这里描述的是离线实例复制；单独复制热表目录无法收集仍在库 WAL 中的批次。
3. 恢复到独立目录，使用支持该格式的引擎和预期的运行选项打开副本，尤其核对 Retention。依次打开需要验收的库、表，核对定义、历史范围和末值。只执行 `OpenStore` 尚未触发每个库的日志恢复，也没有读到每个数据帧。
4. 核对成功后再让应用切换路径。保留原始备份，后续验证使用它的副本；打开和恢复本身可能截断不完整的末次追加、清理临时文件或回收过期数据。

整个实例根目录可以改名或迁移。库和表的数字 ID 子目录及内部相对路径须原样保留，混入另一份备份的同名文件可能破坏目录身份或检查点之间的对应关系。现有 V1 存储通过原入口读取，当前手册覆盖同格式 V2 实例的复制；V1 历史导入需要单独的数据转换流程。[目录身份检查](../../tsdbv2/internal/engine/catalog_registry.go) · [完整性与恢复用例](../../tsdbv2/internal/engine/store_test.go)

## 从症状找到下一步

| 症状 | 先查什么 | 如何处理 |
|---|---|---|
| 建库或建表报 `ErrCatalogExists` | 同一作用域已有该名称。创建与打开是两种操作。 | 以 `Store.Database` 与 `Database.Table` 或 `FloatTable` 打开，用 `DescribeTable` 核对业务期望。 |
| `ErrTagNotFound`，或者末值返回 `ok=false, err=nil` | 前者是该表缺少此 tag，后者可见于已登记但所有点均被截止值过滤。 | 核对库、表、tag 及事件时间单位，再查保留时长和最近一次 Expire。 |
| 写入报告字段、范围或长度错误 | `ErrUnknownField`、`ErrIntegerRange`、`ErrTextTooLong`、`ErrStructureTooLong` 属于入队前的输入校验，可用 `errors.Is` 判断。 | 修正输入后重交整批；确需新增结构字段时，先成功 `AddFields`。 |
| 打开时报告占用、表属于托管库或文件缺失 | 检查进程是否独占该路径、调用入口、元数据和日志是否来自同一次复制。 | 结束原持有者或打开不同副本，托管表从实例根打开。缺失文件应从一致备份找回。 |
| 恢复报日志序号不连续或版本不支持 | 日志中段缺失、完整记录损坏、引擎无法解释格式，与末尾写了一半不同。 | 保留文件、错误和版本，使用匹配的读取版本或恢复完整备份；手工删除日志段会破坏其他表的恢复链。 |
| 出现 `.bad` 或查询读帧报错 | 某些在打开时已证实损坏的数据区会先保留坏副本，再从清单退役；按需解帧时的 CRC 错误可在实际查询才出现。 | 把受影响历史范围与原始采集、备份对照。隔离后的成功打开并不构成所有行完整的证明。 |
| 写入长时间等待或返回 I/O 错误 | 分清是接收前背压、库级日志同步、分区提交还是查询等发布；核对剩余空间和保留日志。持久化错误可能随后续写入、Flush、Sync 或 Close 返回。 | 预算阻塞时保留已有工作让它排干；遇持久化错误应保留首个错误及路径，恢复健康存储并从一致状态重开，对照业务数据边界。 |

对应实现和故障用例见[库级背压](../../tsdbv2/internal/engine/db_journal_test.go)、[日志断尾与损坏](../../tsdbv2/internal/wal/shared_wal_test.go)、[损坏区处理](../../tsdbv2/internal/engine/recovery.go)及[已验证的平台边界](../../tsdbv2/SYSTEM_TESTS.md)。子进程退出回归验证进程故障；实际设备掉电保障还受文件系统和磁盘写缓存影响。

## 内存表容量观测

用 `Stats(tableName)` 返回的 `Memtables` 区分活动表、刷盘积压与旧视图。`ActiveBytes` 取最近发布或回放后的活动表容量。`Sealed` 和 `SealedBytes` 包括排队、正在提交及提交失败后仍未发布的表。发布并解绑后仍被旧视图保留的表计入 `Retained` 和 `RetainedBytes`，同一代只算一次。`PeakSealedBytes` 和 `PeakRetainedBytes` 分别记录各自峰值，`PeakNonActiveBytes` 记录两者合计的同时峰值。这里按结构容量估算，排除文本正文、旧行数组、目录、工作区和垃圾回收滞留。请另查写入预算和进程工作集。[实现](../../tsdbv2/internal/engine/table_memory_stats.go)
