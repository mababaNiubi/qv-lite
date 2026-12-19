# qv-lite V2 源码内幕手册

[返回仓库](../../README_CN.md) · [旧版 V2 使用手册](../v2/README.md) · [编码研究记录](../../tsdbv2/WRITE_PATH_RESEARCH.md)

这套文档面向**读代码**，不是接口教程。目标是把 `tsdbv2` 从一次 `WriteBatch` 到磁盘字节、再到查询读回的全过程拆开，说明每一层的数据结构、字节布局、锁与不变量，并给出可核对的源码位置。

旧版 `docs/v2/` 保留不动，它回答“怎么用、行为是什么”；本手册回答“代码为什么这样写、数据在内存和磁盘上长什么样”。两份文档可以对照阅读，但以本手册中的代码事实为准。

- 对应代码：仓库提交 `73f882f`（`codex/v2-float-storage` 分支）
- 包路径：`tsdbv2`、`internal/columncodec`、`internal/valuecompress`
- 文档中的整数默认小端；`uvarint` 指 Go `binary.Uvarint` 的无符号变长整数；`varint` 指 Go `binary.Varint` 的 ZigZag 有符号变长整数；校验和除特别说明外均为 CRC32C（Castagnoli）。
- `part`/“数据区”指一次刷出产生的一个不可变逻辑区段；`QVP2` 是它的正文格式；磁盘上通常封装在 `QVA1` 归档文件中。

## 先看一张图

```text
WriteBatch
   │  校验时间戳/类型/保留期，库级 WAL 准入
   ▼
ingest 队列（每表一个 worker）
   │  调用方登记批次 → 摄取块 → 后台 worker
   ▼
内存表 memtable + WAL 帧
   │  worker 追加未发布行，构造时间/值列
   │  库日志写线程合并多表记录，分配 LSN，一次 Write
   ▼
发布 publish（查询可见）
   │
   ├── 内存表达到阈值/定时/Flush → 封表
   ▼
commit：按分区编码 QVP2 → 追加进 QVA1 → MANIFEST 记录 → 换快照
   │
   ├── 超过 MaxParts → 合并分区
   └── 检查点推进 → 回收共享 WAL 段
```

## 章节

| 章 | 内容 | 适合解决什么问题 |
|---|---|---|
| [01 架构与对象模型](01-architecture.md) | `Store`/`Database`/`DB`/`sharedTable`/`series`/`part`/`snapshot` 的字段、所有权、锁、目录树、ID 体系、生命周期 | 代码里谁持有谁，为什么有这么多层 |
| [02 写入路径](02-write-path.md) | 校验、准入、series 解析、摄取块、worker、发布屏障、Sync/Flush/Close、三处背压 | `WriteBatch` 返回时数据在哪，什么时候可见/可恢复 |
| [03 WAL 格式](03-wal-format.md) | 段头、共享记录头、载荷、HEAD、轮转、回收算法、日志预算 | 一条记录到底占多少字节，崩溃后怎么扫 |
| [04 内存表格式](04-memtable.md) | `row`、`seriesBuf`、run、`memSeries`、发布协议、封表、刷出排序去重、文本表 | 内存里一行怎么放，查询如何安全地无锁读 |
| [05 WAL 帧编码](05-wal-frame-encoding.md) | 浮点列式帧、Int/Bool/文本帧、共享记录组装、逐字节算例 | WAL 里时间和值怎么压，为什么不是 QVC |
| [06 分区文件格式](06-part-file-format.md) | QVA1、QVP2 头尾、目录、帧、行组、时间块、归档滚动 | 一个 `.qvp` 文件的每个偏移是什么 |
| [07 值编码](07-value-encoding.md) | QVC 块、Float 的 `FrameTicks` 选型、Int/Bool/String、QCX1 复合列 | 值列在文件里怎么编码，精度如何保证 |
| [08 查询路径](08-read-path.md) | 快照、内存表窗口、分区命中、帧缓存、多源归并、末值缓存 | 查四个点实际读了多少字节，重复时间戳谁赢 |
| [09 提交、合并与过期](09-commit-and-merge.md) | 提交协议六个步骤、崩溃窗口、合并去重、过期边界 | 刷出到哪一步崩溃会怎样，合并为什么只按分区 |
| [10 恢复与关闭](10-recovery-and-close.md) | Store/库/表三级打开、MANIFEST/SERIES/归档校验、WAL 回放、隔离坏区、关闭顺序 | 重开时按什么顺序恢复，哪些损坏会拒绝打开 |
| [11 元数据文件格式](11-metadata-files.md) | `CATALOG`、`TABLES`、`SERIES`、`MANIFEST`、`HEAD` 的逐字节布局与顺序约束 | 除 WAL/QVP 外的文件里到底存了什么 |
| [12 代码地图](12-code-map.md) | 文件职责、关键函数索引、测试对照、改动影响面 | 想改某个行为应该从哪读起 |
| [13 流程图与时序图](13-diagrams.md) | 写入/发布/提交/查询/末值/合并/过期/恢复/关闭时序；协程、锁、屏障、数据区与 WAL 段生命周期 | 想先看整体流转和并发关系 |

## 按任务选阅读顺序

| 你要做的事 | 建议顺序 |
|---|---|
| 第一次通读 | 01 → 02 → 04 → 03 → 05 → 06 → 07 → 08 → 09 → 10 → 11 |
| 先看全局流转 | 13（图）→ 01 → 02 → 09 → 10 |
| 只关心写入性能 | 02 → 04 → 05 → 03（日志预算/回收）→ 09（刷出成本） |
| 只关心磁盘格式 | 06 → 07 → 03 → 11（元数据）→ 09（提交顺序）→ 10（校验与恢复） |
| 排查数据不一致/丢点 | 02（可见性）→ 09（崩溃窗口）→ 10（恢复判定）→ 03（LSN/检查点） |
| 改编码器 | 06（行组/目录）→ 07（QVC/QCX1）→ `internal/columncodec/FORMAT.md` |
| 改 WAL | 03 → 05 → 10（扫描规则）→ `shared_wal_test.go`/`crash_test.go` |

## 名词对照

| 文档用词 | 代码符号 | 含义 |
|---|---|---|
| 实例 / 根 | `Store` | 一个根目录，持有 `CATALOG` 和已打开的库 |
| 库 | `Database` | 具名数据库，多表共享一条 WAL |
| 表引擎 | `DB` | 一张表的读写、内存表、归档、清单 |
| 托管表 | `sharedTable` + `DB` | 属于某个 `Database`、记录写入库级 WAL 的表 |
| 独立表 | `DB`（`shared == nil`） | `tsdbv2.Open` 打开的旧式单浮点表，自带私有 WAL |
| 序列 | `series` | 表内一个 tag 对应的点序列，`sid` 表内唯一 |
| 内存表 | `memtable` | 每序列一段 `[]row`，按发布前缀对读者可见 |
| 数据区 / 区段 | `part` | 一次刷出产生、被清单引用的不可变区段 |
| 归档 | `archiveFile` / `.qvp` | 可追加多个数据区的物理文件 |
| 行组 | row group | 一个帧内按 `(sid, ts)` 排序的一批行，最大 4096 行 |
| run | `run` | 行组内同一序列的连续行 |
| 清单 | `manifest` / `MANIFEST` | 追加式提交日志，决定哪些数据区可见 |
| 检查点 | watermark / checkpoint | 某表已落盘到的最高 LSN |
| 快照 | `snapshot` | 查询看到的不可变内存表/数据区集合 |

## 文档约定

1. **先讲数据结构，再讲流程。** 每章开头列出本层的关键结构体字段；字段含义以代码注释和实际使用为准。
2. **偏移表按当前写端为准。** 历史版本（QVP v2/v3/v4、旧 WAL 帧类型）只在读端兼容，文中会单独标注。
3. **区分“接收”“可见”“持久”。** `WriteBatch` 成功只代表入队；查询可见要等 WAL 记录写完并发布；可恢复要等检查点覆盖。三者在第 02、09 章反复出现。
4. **托管表与独立表分开说。** 两者复用同一个表引擎，但 WAL、SERIES 头、MANIFEST 严格度、同步策略不同；混淆是读代码时最常见的错误。
5. **字节算例可手算。** 第 03、05、06 章给出字段长度公式和至少一个完整算例，可用 `go test` 中的固定样例核对。

## 快速核对

```sh
# 格式与编解码
go test ./tsdbv2 -run 'TestFrame|TestDirectory|TestPart|TestShared|TestManaged' -count=1
go test ./internal/columncodec -run 'TestQVCFormatExamples' -v -count=1

# 崩溃/恢复/并发
go test ./tsdbv2 -run 'TestCrash|TestRecovery|TestSharedCheckpoint|TestConcurrent' -count=1

# 整包
go test ./tsdbv2 ./internal/columncodec -count=1
```

测试文件本身就是行为规格：`crash_test.go` 按提交步骤注入崩溃，`shared_wal_test.go` 覆盖 HEAD/回收/水位，`schema_test.go` 覆盖模式修订回放，`part_text_test.go` 覆盖变长列的帧边界。

## 维护规则

- 改动磁盘布局、WAL 记录或内存表发布协议时，必须同步修改对应章节的偏移表和“不变量”段落。
- 新增 QVC 组方式只需在 `internal/columncodec` 内增加方式号，不需要改 QVP 版本；但第 07 章的“方式号由写端记录、读端按号解码”这一条仍然成立。
- 新增表类型或复合列布局时，先确认 `scalarKind`、`variablePayload`、`payloadLimit` 三处分支，再更新第 07 章。
