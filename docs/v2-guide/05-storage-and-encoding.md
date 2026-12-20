# 05 磁盘文件与编码（人话版）

这篇不贴冗长的十六进制 dump，只用最直白的方式讲清：**磁盘上 5 类东西各自长什么样、为什么这么摆、改动时看哪个文件。** 整库字节默认全用**小端**，校验和统一用 **CRC32C（Castagnoli）**，变长整数 `uvarint` / `varint` 就是 Go 标准库 `encoding/binary` 的编码（有符号 `varint` 是 ZigZag）。

## 1. 元数据文件：谁记了什么

| 文件 | 归谁 | 存什么 | 头和记录格式 | 代码 |
|---|---|---|---|---|
| `CATALOG` | 实例 `Store` | 有哪些库、库 ID、16B 随机身份；兼实例独占锁 | 8B 头 `QVDB0001` + 记录（`len u32 \| bodyCRC u32 \| hdrCRC u32 \| JSON`） | [catalog_registry.go](../../tsdbv2/internal/engine/catalog_registry.go) |
| `TABLES` | 库 `Database` | 有哪些表、表 ID、类型、精度、分区时长、结构字段与 DDL 增量；兼库锁 | 32B 头（`QVTB0001` + `dbID u32` + `identity 16B` + `crc u32`）+ 同上 JSON 记录 | [catalog_registry.go](../../tsdbv2/internal/engine/catalog_registry.go) |
| `SERIES` | 表 `DB` | `tag <-> sid` 映射；独立表还兼进程独占锁 | 独立表无头；托管表有 16B 头（`\0\0\0\0QVS1` + `tableID u32` + `crc u32`）。每条记录：`len u32 \| crc u32 \| sid u32 \| tag` | [catalog.go](../../tsdbv2/internal/engine/catalog.go)、[shared_table.go](../../tsdbv2/internal/engine/shared_table.go) |
| `MANIFEST` | 表 `DB` | 生效 `part` 集合、检查点水位、过期线、托管表 `SERIES` 持久长度 | 记录：`len u32 \| crc u32 \| body`；`body` 依次是 `watermark`、`adds[]`、`removes[]`、可选 `expireBefore`、可选 `seriesBytes`（全是 `uvarint`）。重开超过 1024 条自动压成 1 条 | [manifest.go](../../tsdbv2/internal/engine/manifest.go) |
| `HEAD` | 库共享 WAL | 共享日志的回收起点（告诉重启从哪个段开始扫） | 两个交替的 16B 槽，每槽：`QJH1` + `firstLSN u64` + `crc u32`。写新槽不会毁坏旧槽 | [shared_wal_recovery.go](../../tsdbv2/internal/wal/shared_wal_recovery.go) |

> `TABLES` 里特意绑定了 `CATALOG` 分配的 16B 随机 `Identity`，而托管表 `SERIES` 里绑定了 `tableID`。这样做是防止备份/拷贝错目录时，把 A 库的表误认到 B 库里去。

## 2. WAL 日志文件（`.wal`）

文件名是 20 位补零的首帧序号，比如 `00000000000000000001.wal`。

### 段头（固定 20B，独立与共享共用）
```text
"QVW2"(4B) | version=1(1B) | flags=0(1B) | reserved(2B) | firstSeq u64(8B) | crc32c(4B)
```

### 两种帧头

- **独立表 WAL 帧（17B 头）**（[wal.go](../../tsdbv2/internal/wal/wal.go)、[frame.go](../../tsdbv2/internal/engine/frame.go)）：
  ```text
  n u32 (帧长-8) | crc u32 (覆盖 byte[8:]) | type u8 | seq u64 | payload
  ```
  - `type = 2`（当前写入）：列式浮点帧，依次存 `base`、`rows`、`flags`、[scale]、`sid deltas`、[time deltas]、[raw 位图]、[定标值 varint]、[raw 8B 浮点]。
    - **为啥单独拆 raw 列？** 一批里哪怕混进 1 个 `NaN`、`Inf`、`-0` 或超出 53 位精度的值，也只给这一行存 8 字节，不会把整批都打回 8 字节/点。
  - `type = 1`（只读兼容）：老格式，按序列 run 存 `TimeBlock` + 浮点块（[wal_payload.go](../../tsdbv2/internal/engine/wal_payload.go)）。

- **托管表共享 WAL 帧（29B 头）**（[shared_wal.go](../../tsdbv2/internal/wal/shared_wal.go)）：
  ```text
  n u32 | crc u32 | type=3 | lsn u64 | tableID u32 | schemaRev u32 | ^n u32 | payload
  ```
  - 多了一个 `^n`（长度按位取反）做双保险，防止损坏头伪造长度吞掉后面的记录。
  - `payload` 装的是**一整张表的一个写入块**：
    ```text
    [len u32 | 子帧 1] [len u32 | 子帧 2] ... [新序列定义: (sid u32 | tagLen u32 | tag)*] [定义区长度 u32]
    ```
    **为啥把新序列定义放在块尾部、最后再写长度？** 写的时候按顺序编码帧，边扫边知道本块碰到了哪些新序列，最后一口气补定义；恢复时先从末尾读出定义区恢复 `tag <-> sid`，再回头解子帧，一点不用回填！
  - 子帧内容按表类型分：
    - `Float64`：复用上面的列式浮点帧。
    - `Int64`：1B kind + flags + base + rows + sid/time 差 + 有符号 varint 值。
    - `Bool`：同上，值区每行只占 **1 bit**。
    - `String` / `Dynamic` / `Structure`：同上，值区每行存 `uvarint 长度 + 原始文本/打包 Cell`。

### 轮转与回收规则
- 默认单段阈值 **64 MiB**（托管库如果 `WALBudgetBytes` 较小，段阈值会缩为 `min(64 MiB, hard/4)`）。
- 当一个已经刷完检查点的活动段大小 `>= 256 KiB`（`CoveredRotateSize`），检查点时会主动切到新段并删掉老段，免得空跑时白留几十 MB 旧日志。
- 独立表靠 `wal.Log.Retire(watermark)` 删段；托管表只有当某段里**每一张出现过的表**的检查点都覆盖了它，才会先 `fsync` 后继段、更新双槽 `HEAD`，最后删旧段。

## 3. 分区归档文件（`.qvp`）

物理文件名是 `p<分区号>-<12位代号>.qvp`。一个文件里连续追加很多段 **`QVA1` 壳 + `QVP2` 正文**：

```text
┌────────────────────────────────────────────────────────────────┐
│  p472222-000000000001.qvp                                      │
│  ┌──────────┬──────────────┐ ┌──────────┬──────────────┐       │
│  │ QVA1(32B)│  QVP2 正文1  │ │ QVA1(32B)│  QVP2 正文2  │  ...  │
│  └──────────┴──────────────┘ └──────────┴──────────────┘       │
└────────────────────────────────────────────────────────────────┘
```

- **为什么要套一层 `QVA1` 壳？** 把每次刷盘的不可变 `part` 逻辑编号（`Ref{ID, Partition}`）跟物理文件解耦。平时刷盘都往当前分区文件尾部追加，免得小刷盘生成一堆碎文件；超过 **64 MiB** 目标（`archiveRollBytes`）才滚到下一代文件；合并时直接开一个新代文件，等老文件里所有 `part` 都被快照放掉再整文件删掉。
- **`QVA1` 壳（32B）**（[archive/store.go](../../tsdbv2/internal/qvp/archive/store.go)）：`QVA1`(4B) | `正文长度 u64` | `partID u64` | `分区号 u64` | `CRC32C u32`。
- **大镜像溢盘**：单个 `part` 编码完前暂存在 `archive.Image`，`<= 4 MiB` 放内存，`> 4 MiB` 自动写到 `data/.qv-extent-*.tmp`，追加完立刻删（[archive/image.go](../../tsdbv2/internal/qvp/archive/image.go)）。
- **句柄池**：读句柄槽最多 **32** 个，写句柄槽最多 **8** 个（[archive/handles.go](../../tsdbv2/internal/qvp/archive/handles.go)）。首次读文件时若写句柄空闲，会直接把句柄挪给读槽复用；写忙时读者另开描述符，不阻塞并发读。

## 4. `QVP2` 正文里面长什么样？

代码在 [part_format.go](../../tsdbv2/internal/qvp/part_format.go)、[part_directory.go](../../tsdbv2/internal/qvp/part_directory.go)、[frame.go](../../tsdbv2/internal/qvp/frame.go) 和 [rowgroup.go](../../tsdbv2/internal/qvp/rowgroup.go)。所有偏移都从 `QVP2` 正文开头算起：

```text
[80B 文件头] [帧 0] [帧 1] ... [帧 k-1] [稀疏行组目录(可选 Zstd)] [32B 文件尾]
```

### 版本号怎么分（读端兼容 v2–v7，当前写端按表类型写 v5/v6/v7）
- **v5**：Float64 表（连续值列 + 零字节标记 + `FrameTicks` QVC 值列）。
- **v6**：Int64 / Bool / String 表（头第 6 字节记录逻辑类型）。
- **v7**：Unknown（`Dynamic = 0x80`）/ Structure（`Structure = 0x81`）表（头第 6 字节记类型，尾第 20–23 字节多存 `schemaRevision u32`）。

### 帧、行组、run 三层嵌套

```text
帧 Frame（压缩和查询缓存的最小单位：13B 帧头 + 载荷）
  ├─ 13B 头：rawLen u32 | compLen u32 | rawCRC u32 | codec u8 (0=原样, 1=Zstd)
  ├─ 载荷包含 1 个或多个完整行组（行组绝不跨帧）
  │
  └─ 行组 RowGroup（按 sid 升序排列）
       ├─ 组头：base varint | 0x00(v5+ 连续值列标记) | rows | runs | 表长 | 时间区长 | 值区长
       ├─ run 目录：每条序列记 (sid差, 行数, 时间偏移, 时间长, 值列长) —— 累加值列长即可定位
       ├─ 共享时间向量区：同一组里时间轴完全相同的 run 只存一份 TimeBlock！
       └─ 连续值列区：每个 run 紧挨着存 1 段完整的稠密 QVC 列（或 QCX1 复合列）
```

几个实用尺寸阈值（在 [part_format.go](../../tsdbv2/internal/qvp/part_format.go) 和 [part_writer.go](../../tsdbv2/internal/engine/part_writer.go)）：
- 单个行组最大行数：刷盘 **512** 行，合并 **4096** 行。
- 行组提前封组大小：`32 KiB`（`GroupTarget`）。
- 封帧目标：普通刷盘且组内少于 16 个 run 时为 **16 KiB**，其余（以及合并）为 **64 KiB**（`FrameTarget`）。
- 单帧解压上限：**256 KiB**（`FrameLimit = 4 * FrameTarget`）。
- 外层 Zstd 自适应档位：默认档开始；如果上一帧原长 `>= 4 KiB` 且省下来的字节 `< 1/16`，下一帧改用快速档。压缩后没变小（包括打平）就存原样载荷（[part_writer.go](../../tsdbv2/internal/engine/part_writer.go#L110-L122)、[part_compression.go](../../tsdbv2/internal/engine/part_compression.go)）。
- 稀疏目录压缩：目录原始大小在 `1 KiB..1 MiB` 之间才试 Zstd 默认档，真的变小才用（[directory_compression.go](../../tsdbv2/internal/engine/directory_compression.go)）。

> **为什么时间向量放行组共享区？** 物联网设备经常同一采集周期齐刷刷报几百个测点。这几百条序列时间戳一模一样，共享一份 `TimeBlock` 能直接把时间开销压掉一大半。

## 5. 值列编码（`columncodec` 和 `QCX1`）

### 普通标量列（QVC v1，包 `tsdbv2/internal/columncodec`）
V2 用的是自己私有的一份 `columncodec`（详见 [FORMAT.md](../../tsdbv2/internal/columncodec/FORMAT.md)）。
- **浮点表**在 `partStore` 里固定传 `Strategy: FrameTicks`（[part_store.go](../../tsdbv2/internal/engine/part_store.go#L44)）：
  - 先检查整组数值能否按十进制刻度**逐位无损**还原。
  - 能还原就按规律选：等步长 `frameStride`、稀疏变化 `tickChanges`、单向 ±1 位图 `frameUpBits`/`frameDownBits`、等周期步进 `framePeriodicUp`/`Down`、1B 差值 `frameDelta8`、1B/2B 基值偏移 `frameOffset8`/`16`、否则走预测编码。
  - 不能按十进制还原，还会试“是不是 Float32 扩宽上来的”（`binary32Decimal`），再不行回退到 `Auto`（如 XOR / 原始直存），反正最终**严格逐位保真**。
- **整数表**：常量 / 小步长增量 / 少量状态字典或游程 / 预测编码（一阶差、二阶差、基值偏移）。
- **布尔表**：常量 / 交替游程 / 位图（谁短用谁）。
- **字符串表**：≤32 种重复值时比较字典 ID / 游程和原文直存，谁短用谁；单值上限 `65,536 B`。

### 动态值与固定结构（`QCX1`，包 `tsdbv2/internal/qvp`）
代码在 [compound_cell.go](../../tsdbv2/internal/qvp/compound_cell.go)、[compound_column.go](../../tsdbv2/internal/qvp/compound_column.go) 和 [compound_column_fields.go](../../tsdbv2/internal/qvp/compound_column_fields.go)。
- 写入时先把每行打包成二进制 `Cell`（1B 类型标签 + 数据；结构按字段 1-based 编号排序，缺失的字段直接不出现，显式 `null` 单独用 `CellNull=0` 标签）。
- 落盘进 `.qvp` 时包上 `QCX1` 头，按列拆开压缩：
  - **动态列（Unknown）**：全同类型直接写一列 QVC；混合类型先写每行 4 位（半字节）的类型流，再按类型各写一列 QVC（UInt64 也借用 Int64 的 64 位列存储，逻辑标签单独保着，不会丢高位）。
  - **结构列（Structure）**：按字段 ID 分别记 `present`（这一行有没有这个键）和 `valid`（有键的话是不是非空），非空值递归按列存。
  - **超宽/过深保底回退**：如果嵌套超过 `maxColumnarDepth = 32` 或者列头塞不进帧预算，就自动回退成紧凑的逐行元组 `packedCells = 0xff`，确保一定能安全落盘、无损读回。
