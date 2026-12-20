# V2 源码导航

应用使用 [tsdbv2](../../tsdbv2.go)。`OpenStore` 打开多库多表实例。公开时间戳使用 Unix 纳秒。完整用法见 [V2 手册](../../../docs/v2/usage.md)。

```text
tsdbv2
└── internal
    ├── engine      库表、写入队列、快照、提交、恢复和查询归并
    ├── wal         日志段、文件同步、连续性校验和回收
    ├── memtable    内存行、序列槽、读前缀、引用与容量结算
    ├── qvp         数据区头尾、索引、帧与行组、值列
    │   └── archive 分区文件追加、换代、句柄与物理回收
    ├── columncodec V2 的 QVC 值列编解码
    └── disk        校验、目录同步和两个文件格式共用的时间块
```

引擎从上面直接调用存储组件。`wal` 和 `memtable` 各自管理资源。`qvp` 通过V2 私有的 [columncodec](../columncodec/README.md) 编码值列。持久化组件收到序列号、正文范围、类型或回调，通过这些参数就能工作。

## 从哪里读

| 要查什么 | 入口与后续代码 |
|---|---|
| 打开实例、库或一张表 | [store.go](store.go) → [database.go](database.go) → [table.go](table.go) |
| 实例/库登记表与序列目录 | [registry.go](registry.go)（`CATALOG`/`TABLES`）· [series_catalog.go](series_catalog.go)（`SERIES`）· [file_lock.go](file_lock.go) |
| 一批点如何接收与发布 | [write.go](write.go) → [payload_ingest.go](payload_ingest.go) / [scalar_ingest.go](scalar_ingest.go) → [ingest.go](ingest.go) → [wal_block.go](wal_block.go) → [memtable](../memtable/table.go) |
| WAL 如何写、同步、轮转 | [日志段](../wal/wal.go) · [库级共享](../wal/shared_wal.go) · [分组同步](../wal/wal_sync.go) |
| 为什么还有写入额度被占用 | [表级内存预算](mem_budget.go) → [内存表容量](../memtable/budget.go) → [快照释放](snapshot.go) |
| 封表怎样变成磁盘数据 | [flush.go](flush.go) → [commit.go](commit.go) → [按分区组织行](flush_rows.go) → [QVP 行组和帧](../qvp/rowgroup.go) |
| 范围和末值如何查 | [query.go](query.go) · [latest.go](latest.go) → 内存行与 [读取磁盘范围](part_reader.go) → [归并结果](query_merge.go) |
| 重启与检查点如何衔接 | [表恢复](recovery.go) · [有界回放](mem_budget_recovery.go) · [日志段命名与错误](../wal/wal_recovery.go) · [共享日志恢复](../wal/shared_wal_recovery.go) |
| 哪些字节落到分区文件 | [QVP2 正文](../qvp/part_format.go) · [帧头](../qvp/frame.go) · [稀疏目录](../qvp/part_directory.go) · [QVA1 容器](../qvp/archive/store.go) |

## 生命周期

1. **接收和发布。** 调用线程校验并复制整批。写线程从队列取一个块，暂存行、组装 WAL 载荷并追加日志。追加成功后调用内存表的 `Publish`。活动内存表的可读前缀可以继续变长，旧读者已经拿到的行保持原样。同步完成前，已发布的批次仍可能只在操作系统缓存中。
2. **封表和提交。** 表交换活动内存表，并把封表交给后台。刷出过程按分区和序列整理行，写入 QVP 正文，追加到归档。表随后提交清单并切换读视图，再推进 WAL 回收。库级 WAL 按各表检查点共同确定可回收的日志段。
3. **引用和回收。** 查询开始时获取快照，结束时释放。刷出任务也持有内存表引用。最后一份引用释放时才归还内存额度。旧磁盘范围同样等最后一个读者退出后再撤销，归档包判断物理文件何时可删除。
4. **回放。** WAL 扫描确认日志头、连续性和 CRC。表用清单水位筛掉已经覆盖的记录，再按表类型和模式版本解释载荷。定长表有预算时先验证，回放期间可以提交已恢复的完整前缀，读完日志后再回收。

接入队列的锁保护准入与额度。写入状态的锁串行化追加和封表。刷出队列的锁只保护任务状态，编码和磁盘提交在队列锁外完成。快照的锁保护引用取得和视图切换，提交、合并与过期通过同一把锁串行发布。具体锁与资源交接的中文注释在对应类型及函数旁。

在仓库根目录执行 `go test ./tsdbv2/...`。应用示例执行 `go run ./docs/v2/example`。高基数容量与分区暂存诊断见 [write_budget](../../testdata/batchdiag/write_budget/README.md)。历史原型按实验记录里的提交复现。
