# V2 引擎源码导航

应用从 [tsdbv2](../../tsdbv2.go) 进入。单表运行流程集中在 `engine` 包。每个处理步骤直接调用对应组件，压实使用仓库共用的 [columncodec](../../../internal/columncodec) 列编码器。

```text
tsdbv2                       公开入口
└── internal/engine          库表、写入、查询、检查点和 QVP2 正文
    ├── archive              QVA1 分区文件、暂存镜像、读写句柄和物理回收
    └── 使用 internal/disk   文件校验与目录同步
```

`archive` 只看数据区编号和正文。追加得到一个有边界的 `Span`，提交代码决定何时让它可见。读帧从这个范围内定位，归档写句柄留在归档包内。表确认最后一个旧读者退出后调用 `Retire`，归档包判断物理文件何时可以删除。

## 从哪里读

| 要查什么 | 源码路径 |
|---|---|
| 按目录打开实例、按名称打开库表 | [store.go](store.go) → [database.go](database.go) → [engine.go](engine.go) |
| 一批点怎么入库 | [write.go](write.go) → [ingest.go](ingest.go) → 回到 `write.go` 的 `ingestBlock` 和 `appendWALAndPublish` |
| 内存为什么还占预算 | [write_budget.go](write_budget.go) → [memtable.go](memtable.go) 和 [memtable_series.go](memtable_series.go) → [snapshot.go](snapshot.go) |
| 内存行怎么变成分区数据 | [flush.go](flush.go) → [commit.go](commit.go) → [flush_rows.go](flush_rows.go) → [part_writer.go](part_writer.go) |
| 怎么查范围和末值 | [query.go](query.go)、[latest.go](latest.go) → 内存表与 [part_reader.go](part_reader.go) → [query_merge.go](query_merge.go) |
| WAL 如何回放和回收 | [recovery.go](recovery.go)、[write_budget_recovery.go](write_budget_recovery.go)、[wal_recovery.go](wal_recovery.go)；命名表另见 [shared_table.go](shared_table.go) 与 [shared_wal.go](shared_wal.go) |
| 磁盘格式与编码 | [part_format.go](part_format.go) → [part_directory.go](part_directory.go) → [rowgroup.go](rowgroup.go)、[value_column.go](value_column.go) |
| 文件如何追加、换代和删除 | [archive/store.go](archive/store.go) → [archive/handles.go](archive/handles.go)；重开时见 [archive/recovery.go](archive/recovery.go) |

## 对象与生命周期

- **Store、Database、DB。** 实例持有命名库，每个库持有库级 WAL 和已打开的表。DB 是一张表的运行句柄。独立浮点表直接打开，拥有自己的 WAL。关闭实例时先结束库表的写入任务，再关闭共享日志。
- **写入块和内存表。** 写入块由用户的完整批次组成，交给写线程后整块处理。写线程追加 WAL，成功后发布内存表的行前缀。封表时活动表指针切换，旧表交给刷出任务。受预算管理时，写入块结算后把行和槽位的额度转给内存表，最后一份刷出或查询引用释放时才归还。
- **查询快照。** 表持有当前视图，查询持有独立引用。查询先等待已接收批次发布，然后取得资源与过期边界。视图切换后，旧读者仍可遍历自己持有的数据区和内存行前缀。
- **数据区和清单。** 一张封表可以按时间分区写出多个数据区。分区文件可容纳多个数据区。写入器生成行组、帧和索引，提交过程把成功写出的数据区登记到清单和快照，最后才推进日志回收。

## 三个状态由谁修改

| 状态 | 访问约定 |
|---|---|
| `DB.write` | `write.mu` 串行化活动表追加与封表。WAL 编码缓冲由写线程复用，恢复阶段由打开流程独占。写入预算计数由接入队列的锁保护。 |
| `DB.flush` | `flush.mu` 保护封表队列、任务状态与退出。取出任务后释放锁，再压缩、写盘和提交。前台通过条件变量等待队列和任务排干。 |
| `DB.view` | `view.mu` 串行切换视图和获取引用。查询遍历时无需一直持有视图锁。清单与磁盘数据可见集合的更新由 `mergeMu` 串行化。 |

## 读取顺序与验证

从 `WriteBatch` 开始，可顺着读到接收、WAL 追加、发布、封表、刷出和回收。接收、可见和持久分别发生在队列移交、WAL 追加后的发布，以及日志同步或持久检查点完成时。恢复用清单水位区分磁盘已覆盖数据和待回放记录。

在仓库根目录执行 `go test ./tsdbv2/...`。业务示例执行 `go run ./docs/v2/example`。写入额度诊断和批量矩阵仍从 [testdata/batchdiag](../../testdata/batchdiag) 运行。依赖旧版本私有字段或替换特定源码的历史原型，应按对应实验记录使用原提交复现。
