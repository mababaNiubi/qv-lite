# 06 分区文件格式（QVA1 / QVP2）

[上一章：WAL 帧编码](05-wal-frame-encoding.md) · [返回索引](README.md) · 下一章：[值编码](07-value-encoding.md)

刷出把内存表按时间分区切成若干“数据区”（part），每个数据区编码成一个 `QVP2` 正文，追加进 `QVA1` 归档文件。查询只读 `QVP2` 正文；`QVA1` 负责把多个数据区装进一个文件并标识身份。

相关源码：`archive.go`、`part_format.go`、`part_writer.go`、`part_directory.go`、`rowgroup.go`、`rowgroup_reader.go`、`part_reader.go`、`part_image.go`。

## 1. 物理文件

```text
data/
  p0-000000000001.qvp
  p0-000000000002.qvp
  p1-000000000003.qvp
```

文件名：`p<pid>-<12 位序列号>.qvp`，`pid = partitionOf(最小时间戳)`。同一个 `pid` 可以有多代文件；同一文件可含多个数据区：

```text
p0-000000000001.qvp
  ┌ QVA1 头 32 B ┐┌ QVP2 正文 A ┐
  ├ QVA1 头 32 B ┤├ QVP2 正文 B ┤
  └ ...          ┘└ ...         ┘
```

- 归档滚动阈值 `archiveRollBytes = 64 MiB`；下一次追加会超过时新建文件。
- 合并产生的新数据区使用新文件（`fresh=true`），避免和旧代混在同一物理文件里。
- 归档内未被清单引用的数据区不会单独删除；它们随整个文件在最后一个引用释放后删除。被清单引用的多个数据区共享文件，只有全部退役才删文件。

旧目录里的 `data/p=<pid>/<id>.part` 是直接存放 `QVP2` 正文的松散文件，没有 `QVA1` 头；当前写端不再生成，读端仍可打开。

## 2. QVA1 头（32 B）

`encodeArchiveHeader`（[archive.go:76](../../tsdbv2/archive.go#L76)）：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `QVA1` |
| 4 | 8 | body size | 后面 `QVP2` 正文的字节数（不含本头） |
| 12 | 8 | part id | 数据区 ID |
| 20 | 8 | pid | 分区号 |
| 28 | 4 | CRC32C | 对偏移 `0..27` |

`archiveSpan{file, off, size}` 中 `off` 指向正文起点（即头后 32 B），`size` 等于 body size；`part.f` 是一个 `SectionReader`，所以正文里的所有偏移都相对于正文起点。

## 3. QVP2 正文总览

```text
偏移 0                     80
├─ header 80 B ────────────┤
├─ frame 0: 13 B + payload ┤
├─ frame 1 ...             ┤
├─ directory               ┤  dirOff..dirOff+dirLen
├─ footer 32 B             ┤  size-32..size
└──────────────────────────┘
```

正文大小 = `80 + Σ(13 + compLen_i) + dirLen + 32`。

### 3.1 头（80 B）

`partLayout.header`（[part_format.go:52](../../tsdbv2/part_format.go#L52)）：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `QVP2` |
| 4 | 1 | version | 当前写 `5/6/7`；读端接受 `2..7` |
| 5 | 1 | frame codec | 写端记录的默认帧编码（0 none、1 zstd）；读端以每帧头里的 codec 为准 |
| 6 | 1 | kind | v6：`2=Int64,3=Bool,4=String`；v7：`0x80=Unknown,0x81=Structure`；v5 为 0 |
| 7 | 1 | reserved | 0 |
| 8 | 8 | pid | 分区号 |
| 16 | 8 | part id | 数据区 ID |
| 24 | 8 | rows | 总行数 |
| 32 | 4 | sidLo | 目录最小 sid |
| 36 | 4 | sidHi | 目录最大 sid |
| 40 | 8 | tsLo | 最小时间戳（int64 位模式） |
| 48 | 8 | tsHi | 最大时间戳 |
| 56 | 8 | dirOff | 目录在正文内的偏移 |
| 64 | 4 | dirLen | 目录存储长度（压缩后） |
| 68 | 4 | frames | 帧数 |
| 72 | 4 | dirRawLen | 目录原始长度；0 表示未压缩 |
| 76 | 4 | CRC32C | 对偏移 `0..75` |

版本与类型的关系：

| 版本 | 写端条件 | 值区 |
|---|---|---|
| 5 | Float 表 | 每个 run 一条稠密 QVC Float64；值区连续、偏移由前面长度累加 |
| 6 | Int/Bool/String 表 | 头字节 6 指定物理类型，每个 run 一条同类型 QVC |
| 7 | Unknown/Structure 表 | 每个 run 一条 `QCX1`；尾字节 20 存模式修订 |
| 2/3/4 | 历史版本 | 仅读：v2 无压缩目录，v3 zstd 目录，v4 显式值偏移 |

### 3.2 尾（32 B）

`partLayout.footer`（[part_format.go:81](../../tsdbv2/part_format.go#L81)）：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | magic `QVP2` |
| 4 | 8 | dirOff |
| 12 | 4 | dirLen |
| 16 | 4 | dirCRC（对存储的目录字节） |
| 20 | 4 | schemaRevision（仅 v7，其他版本为 0） |
| 24 | 4 | reserved |
| 28 | 4 | CRC32C（对偏移 `0..27`） |

读端要求头尾的 `dirOff/dirLen` 一致，且 `dirOff + dirLen == size - 32`；否则视为损坏。

## 4. 目录

目录是行组级的稀疏索引，按 `(sidLo, tsLo)` 升序。`encodeDirectory`（[part_directory.go:88](../../tsdbv2/part_directory.go#L88)）：

```text
uvarint n
for each group i:
  uvarint   sidLo[i] - sidLo[i-1]     // 第一项相对 0
  uvarint   sidHi[i] - sidHi[i-1]
  varint    tsLo[i]  - tsLo[i-1]
  varint    tsHi[i]  - tsHi[i-1]
  uvarint   rows[i]
  uvarint   frame[i] - frame[i-1]
  uvarint   off[i]                    // 组在帧原始内容内的偏移
  uvarint   rawLen[i]                 // 组在帧原始内容内的长度
uvarint frameCount
uvarint compLen[0]
uvarint compLen[1]
...
```

要点：

- `sidLo/sidHi/tsLo/tsHi` 是行组内所有 run 的并集边界，用于快速排除。
- `frame[i]` 是组所属帧号；`off[i]` 在该帧的**原始（解压后）内容**内，`rawLen[i]` 是组长度。
- 帧长度表让读端在知道每帧压缩长度后直接算出物理偏移：

```text
foff[0] = 80
foff[i+1] = foff[i] + 13 + compLen[i]
```

- 目录本身在 `raw >= 1 KiB` 且 `<= 1 MiB` 时尝试 Zstd，只有压缩后更小才采用；采用时 `dirRawLen` 写原长，`dirLen` 写存储长度，`dirCRC` 对存储字节计算。

`decodeDirectory` 会校验：

- 组数不超过剩余字节的 1/8；
- 每个字段的累加不溢出；
- `rows` 在 `1..4096`；
- `sidLo <= sidHi`，`tsLo <= tsHi`，`tsLo >= 0`；
- 组按 sid 非降序；
- 帧长度不超过 256 KiB 的组上限、偏移不越过帧；
- 消费完所有字节。

### 4.1 帧内顺序校验

`validateFrames`（[part_directory.go:34](../../tsdbv2/part_directory.go#L34)）在打开数据区时检查：

- 目录项的 `frame` 必须从 0 开始、逐项不降、最终等于 `frameCount-1`；
- 同一帧内 `off` 从 0 开始连续，`off+rawLen` 不越界；
- 单序列数据区的组时间范围必须递增（供二分查找）。

## 5. 帧

每帧 13 B 头 + 载荷：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | rawLen（解压后长度） |
| 4 | 4 | compLen（存储长度） |
| 8 | 4 | rawCRC（对解压后内容） |
| 12 | 1 | codec（0 none，1 zstd） |
| 13 | compLen | 载荷 |

写端 `writeFrame`（[part_writer.go:106](../../tsdbv2/part_writer.go#L106)）：

- 压缩后不小于原长时改存原样，codec 置 0；
- 每帧独立压缩，不跨帧共享字典；
- 若上一帧压缩节省不足 1/16，后续帧改用 `SpeedFastest` 档（`fastFrame`）；
- 帧可以因一个完整行组而超过目标大小，但原始长度硬上限为 `maxPartFrameRaw = 4 * 64 KiB = 256 KiB`；读端还拒绝磁盘上超过 1 MiB 的帧。

目标大小（`closeGroup`）：

```text
target = 64 KiB
if !merged && group.runs < 16 { target = 16 KiB }
```

即：普通刷出的短行组（少于 16 个 run）优先 16 KiB 帧，减少首次读放大；合并后的数据区用 64 KiB 帧，让更多相邻行共享压缩。

## 6. 行组

行组是帧内按 `(sid, ts)` 排序的一批行。`groupBuilder.appendTo`（[rowgroup.go:141](../../tsdbv2/rowgroup.go#L141)）：

```text
varint  base                 // 行组基准时间（首行时间）
u8      0                    // 标记：4 字段 run 表，值偏移连续
uvarint rows                 // 总行数
uvarint runs                 // run 数
uvarint runTableLen
uvarint vectorLen
uvarint valuesLen
runTable
vectors
values
```

### 6.1 run 表

当前格式（标记 0）每个 run 写 4 个无符号字段：

```text
varint  sid - prevSid        // 第一项相对 0
uvarint rows                 // 本 run 行数
uvarint timeOff              // 在 vectors 区内的偏移
uvarint timeLen              // 时间块长度
uvarint valueLen             // 在 values 区内的长度
```

值偏移不写，读端按前面 run 的 `valueLen` 累加；`openRowGroup` 的 `fields=4` 分支正是这样处理的（[rowgroup_reader.go:25](../../tsdbv2/rowgroup_reader.go#L25)）。

历史格式（标记非 0）每 run 多一个显式 `valueOff`；读端 `fields=5`。旧文件仍可读，新文件不再生成。

### 6.2 时间向量区

每个 run 的时间块独立编码，`base` 是行组首行时间：

| 形式 | 标志 | 布局 | 适用 |
|---|---:|---|---|
| 单点 | `2` | `varint first-base` | 只有一行 |
| 等间隔 | `1` | `uvarint rows | varint first-base | varint delta` | 所有相邻间隔相同 |
| 逐差 | `0` | `uvarint rows | varint first-base | varint Δ × (rows-1)` | 漏报、抖动、变化上报 |

解码端严格核对 `rows` 与 run 行数一致，且消耗完时间块字节。

### 6.3 值区

每个 run 一条稠密值列，按表的物理类型：

- Float → QVC Float64；
- Int → QVC Int64；
- Bool → QVC Bool；
- String → QVC String；
- Unknown/Structure → `QCX1` 复合列。

QVC 的行数必须等于 run 行数；读端用 `decodeDenseColumn` 校验类型和长度（[value_column.go:51](../../tsdbv2/value_column.go#L51)）。

### 6.4 时间向量复用

`groupBuilder.addVector`（[rowgroup.go:71](../../tsdbv2/rowgroup.go#L71)）：

1. 先与上一条向量逐项比较，相同则复用其偏移/长度；
2. 否则按 FNV 哈希查候选，再逐项 `slices.Equal`；
3. 都不命中才调用 `appendTimeBlock` 写入新向量。

这让同一采集周期的多个设备（即使值不同）只存一份时间轴。不同周期/相位的设备仍各写一份。

### 6.5 行组/帧的切分条件

| 条件 | 值 | 位置 |
|---|---:|---|
| 普通刷出行组上限 | 512 行 | `flushGroupRows` |
| 合并行组上限 | 4096 行 | `defaultGroupRows` |
| 行组编码提前关闭 | 约 32 KiB | `defaultGroupRaw` |
| 普通短行组帧目标 | 16 KiB | `closeGroup` |
| 一般帧目标 | 64 KiB | `closeGroup` |
| 帧原始硬上限 | 256 KiB | `maxPartFrameRaw` |
| 读端磁盘帧上限 | 1 MiB | `part.frame` |

一个完整行组总是整体放进帧；如果加入它会超过目标，先 `emitFrame()`，再把这个组写进新帧。因此帧可以超出目标一个组的量，但不会把组拆开。

## 7. 归档写入流程

`partWriter` 不直接写最终文件，而是先写 `partImage`：

```text
newPartImage: buf = make([]byte, 32, 512)，预留 QVA1 头
write(header placeholder 80 B)
write(frames...)
write(directory)
write(footer)
patch(header, 32)            // 回填 QVP2 头中的目录偏移/长度/帧数等
seal:
  patch(QVA1 header, 0)      // 回填正文长度/id/pid
  archive.append(ref, image, fresh, durable)
```

`partImage` 在 4 MiB 以内留在内存；超过后创建 `.qv-extent-*.tmp` 临时文件，`patch` 用 `WriteAt` 回填。`archive.append`：

```text
lock archive
retry 之前删除失败的文件
选文件：fresh、无活动文件、或 end+size > 64 MiB → 新建并分配 serial
以 O_RDWR/O_CREATE|O_EXCL 打开
image.appendTo(fd, start)
durable 时 fd.Sync()
新建文件且 durable 时 syncDir(data/)
记录 span{file, start+32, size}，更新 index、active、end、extents
```

提交前数据区只存在于这个 span 和清单记录里；清单记录持久后才对读者可见。

## 8. 完整算例

一个 Float 数据区，2 个帧，目录压缩后 60 B：

```text
QVA1 头                 32
QVP2 头                 80
frame 0                 13 + 900 = 913
frame 1                 13 + 700 = 713
directory               60
footer                  32
────────────────────────────────
正文大小 = 80 + 913 + 713 + 60 + 32 = 1798
文件增量 = 32 + 1798 = 1830
```

目录中 `compLen = [900, 700]`，读端算 `foff = [80, 993]`，`frame 1` 的物理偏移是 `993`（相对于正文），磁盘上再加 QVA1 的 32 B 和文件起点。

## 9. 打开时的校验链

`partStore.open`/`loadIndex`（[part.go:32](../../tsdbv2/part.go#L32)）：

1. 由清单 `partRef{id,pid}` 在归档索引中找 span；找不到再试旧式 `.part`。
2. 读 80 B 头：magic、CRC、版本、kind、id/pid 匹配。
3. 读 32 B 尾：magic、CRC、目录位置/长度匹配。
4. 读目录：CRC、解压长度、目录字段与帧序。
5. 由帧长度累加物理偏移，核对 `off == dirOff`、行数总和 == 头中 rows。
6. 校验数据区时间范围落在 `pid` 对应的分区内（`restoreParts`，[recovery.go:86](../../tsdbv2/recovery.go#L86)）。
7. 打开成功不代表每帧都读过；帧在首次查询时才解压并校验 CRC。损坏在打开时被隔离，查询时则返回错误。

## 10. 常见误区

1. **“一个 `.qvp` 文件 = 一个数据区”。** 不对。一个文件可追加多个 `QVA1` 块；清单按 `partRef` 引用其中一块。
2. **“目录是每帧一项”。** 不对。目录是每行组一项；帧是压缩单位，可含多个组。
3. **“组内按时间全局排序”。** 组内先按 `sid` 升序，再在每个 run 内按时间升序；不同 sid 的时间可以交错。
4. **“QVP 版本号等于目录版本号”。** v5/v6/v7 是正文版本；目录是否压缩由 `dirRawLen` 表示，v2/v3 是历史正文版本。
5. **“帧压缩失败会回退到未压缩并重写”。** 写端在压缩后比较长度，直接选择较短者写一次；不会先写再改。

下一章展开值区内部：QVC 的块头、tile 和 Float 的 `FrameTicks`，以及 `QCX1` 如何按字段拆列。
