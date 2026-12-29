# 实例治理与写入进度

## 判断写入是否积压

通过 `stats, err := db.Stats(tableName)` 取得表统计，先检查错误，再按固定时间间隔比较 `stats.Write`。完整字段见 [WriteProgress](../../internal/engine/table_progress.go)。

- `AcceptedRows`、`PublishedRows`、`CommittedRows` 分别统计本次开表后接收、写入 WAL 并发布、随内存表提交的原始点数。含重复和随后过期的点，排除启动回放。按批看 `AcceptedBatches` 和 `PublishedBatches`。
- `UnpublishedRows` 持续增加表示接收领先于发布。`UncommittedRows` 包含未封存的活动表，需跨多次封表观察。接入之前的积压要和调用方计划到达量对照。致命写错后差额可能无法排空。
- `QueueWait`、`MemoryWait`、`WALWait` 分别累计本表调用方等待队列、内存额度和共享日志空间的时间。对应的复数形式记录休眠次数。唤醒后重新取得锁的时间也计入，并发等待可以重叠。
- `CheckpointLSN` 是本表清单提交水位。`WALSyncedLSN` 为本次打开库后确认同步的最高共享日志序号，初始可能为零。它和 `WALRetainedBytes` 都是库级值，同库各表不能相加。
- `PendingPartitions` 是等待后台检查的分区数，配合 `MergeRunning` 和已提交合并的输入、输出、值列重编码行数查看。多层合并会多次计入同一个点。

各阶段独立采样。持久性确认仍需调用 `Sync` 并检查错误。存储文件格式及写入顺序保持不变。

## 实例级资源治理

`OpenStore` 和单库 `Open` 都接受下列选项。各项可以单独启用，零值保留原行为，负值会被拒绝。

| Options 字段 | 范围与行为 |
|---|---|
| `MaxResidentTables` | 整个实例的常驻表软目标。超出时优先回收最近最少访问且空闲的表。 |
| `TableIdleTimeout` | 空闲期限，同时作为检查周期。若只按空闲时间回收，一般在一到两个周期之间开始处理，繁忙或慢盘可延后。 |
| `StoreMemtableBytes` | 跨库已发布活动表的结构容量与变长正文软目标。超出时优先刷出冷表，无需关闭它。 |
| `StoreFrameCacheBytes` | 实例查询解压帧的有效载荷总上限。每表仍受 `FrameCacheBytes` 约束，过大的帧不缓存。 |

建议先从 `store.Resources()` 观察常驻表、活动和已封表、帧缓存及累计开表次数。常驻目标要容纳经常一起访问的表。数值过小会把刷盘和重新加载目录的成本转移到下一次访问。需要控制连续轮询大量表的内存时，可以单独限制帧缓存和活动表容量。实例活动表计费量 `ActiveChargeBytes` 仅在配置活动表目标后维护，`MemtableBytes` 按原统计口径包含封存和旧视图的结构容量。不要把两项相加。忙表计数仅在启用回收或活动表目标时跟踪。

实例使用一个后台协程执行按需刷出和空闲回收。正在访问的表、已经接收的整批写入、旧视图、封存表和启动恢复都可能让用量暂时超过软目标。序列目录、解码器、临时缓冲和调用方保留的结果独立占用内存。现有单表 `WriteBufferBytes`、单库 `WALBudgetBytes` 继续生效。实例选项不限制进程总内存或操作系统句柄总数。

自动回收会排干写入并提交检查点。同表访问等待回收完成后按名称重开。同一次开库取得的 `SeriesRef` 仍能使用，跨代使用旧句柄需要重新按名称查找。长期高频采集可以重新准备句柄以恢复直接访问。表级累计计数按 `Stats.ResidencyID` 区分，代号变化时重置采样基线。单表统计接口可能打开冷表，实例统计不会。遇到回收错误请检查写入、Sync 和关闭返回值，保留整个实例并排查失败原因。

表回收后命名库仍持有共享 WAL 和登记文件。确认某库暂停使用时可调用 `store.CloseDatabase(name)` 并检查错误。成功后通过 `store.Database(name)` 重新取得库，旧库和旧序列句柄失效。关库失败时该槽保留错误直至关闭实例，禁止原地重开掩盖失败。单库 `Open` 返回的对象也可调用 `Resources()`。

[实现](../../internal/engine/store_resources.go) · [并发、回收及恢复回归](../../internal/engine/store_resources_test.go) · [多库实测与反例](../research/testdata/store_resources_20261229/README.md)
