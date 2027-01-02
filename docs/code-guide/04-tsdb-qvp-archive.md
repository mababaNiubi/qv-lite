# 04 · 分区文件格式 qvp 与归档层 archive

[← 值列编码 columncodec](03-tsdb-columncodec.md) · [返回总目录](README.md) · [Store、Database 与 Table 骨架 →](05-engine-store-and-table.md)

> **先统一一个叫法，省得后面看串行**：
> `engine` 层（和上层清单）把一份不可变数据区叫做 **part**；
> `archive` 层、错误消息和临时文件名（`.qv-extent-*.tmp`）把**同一个逻辑对象**叫做 **extent**。
> 两者用同一个编号 `archive.Ref{ID, Partition}`（`engine` 里叫 `partRef`），对应的都是一段 `QVP2` 正文字节范围。

---

## 文件清单

共 **18 个 `.go` 文件，2,850 行**。

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/qvp/part_format.go](../../tsdb/qvp/part_format.go) | 164 | 定义 `QVP2` 80B 头、32B 尾、版本 11/10、`flagFlush`/`flagShortGroups`、`ReadLayout` 校验和 `RelocateHeader` | 必精读 |
| [tsdb/qvp/part_directory.go](../../tsdb/qvp/part_directory.go) | 184 | 稀疏行组目录结构、差分+varint 编解码、`ValidateFrames` 帧连续性与单序列不重叠校验 | 必精读 |
| [tsdb/qvp/frame.go](../../tsdb/qvp/frame.go) | 47 | 13B 帧头构造和 `DecodeFrame`（解压并校验原长与解压后 CRC32C） | 必精读 |
| [tsdb/qvp/value_layout.go](../../tsdb/qvp/value_layout.go) | 31 | 定义复合列类型标记 `Dynamic(0x80)`、`Structure(0x81)` 及字节/深度上限 | 顺带看 |
| [tsdb/qvp/value_column.go](../../tsdb/qvp/value_column.go) | 80 | 包装 `columncodec.Encoder`，按类型分发到 `DecodeCompound` 或 `columncodec.DecodeRows` | 顺带看 |
| [tsdb/qvp/rowgroup.go](../../tsdb/qvp/rowgroup.go) | 257 | 普通行组构建器：run 表、时间向量哈希去重复用、值列追加、封组输出 | 必精读 |
| [tsdb/qvp/rowgroup_reader.go](../../tsdb/qvp/rowgroup_reader.go) | 211 | 普通/短行组统一读取入口 `DecodeColumns`/`DecodeRange`，按 sid 和时间窗裁剪解码 | 必精读 |
| [tsdb/qvp/short_batch.go](../../tsdb/qvp/short_batch.go) | 287 | 连续 sid 同宽（1 或 2 行）短行组：12B 头、时间模式 0/1/2、字节平面转置、回退 `expandShort` | 必精读 |
| [tsdb/qvp/merge_reader.go](../../tsdb/qvp/merge_reader.go) | 82 | 合并游标专用解码：支持长 run 值列原样搬运和十进制 `frameTicks` 直通 | 必精读 |
| [tsdb/qvp/compound_cell.go](../../tsdb/qvp/compound_cell.go) | 124 | `Cell` 七种标签与规范化字节格式、`ParseCell`、`WalkFields` 严格递增字段校验 | 必精读 |
| [tsdb/qvp/compound_column.go](../../tsdb/qvp/compound_column.go) | 357 | `QCX1` 复合列编解码：同型直存、`0xfe` 混合分流、`0xff` 兜底行存、预算防炸弹计费 | 必精读 |
| [tsdb/qvp/compound_column_fields.go](../../tsdb/qvp/compound_column_fields.go) | 253 | 结构字段递归列化：区分缺字段/null/false/空对象、`present`/`valid` 压缩编码、单行快路径 | 必精读 |
| [tsdb/qvp/archive/store.go](../../tsdb/qvp/archive/store.go) | 217 | `QVA1` 32B 归档封套、`Store` 文件滚动/追加/索引/`Retire` 延迟回收 | 必精读 |
| [tsdb/qvp/archive/image.go](../../tsdb/qvp/archive/image.go) | 79 | 普通刷盘暂存镜像 `Image`：4 MiB 内留内存，超阈值溢盘 `.qv-extent-*.tmp` 再 `appendTo` | 顺带看 |
| [tsdb/qvp/archive/direct_writer.go](../../tsdb/qvp/archive/direct_writer.go) | 185 | 合并与搬迁直写器 `DirectWriter`：256 KiB 内存懒建文件、6 步掉电安全 `Commit` | 必精读 |
| [tsdb/qvp/archive/handles.go](../../tsdb/qvp/archive/handles.go) | 96 | 32 读槽 + 8 写槽的 `os.File` 池，`RWMutex` 防读删冲突，空闲写句柄移交读槽 | 必精读 |
| [tsdb/qvp/archive/lifetime.go](../../tsdb/qvp/archive/lifetime.go) | 64 | `Seal` 停止追加、`Obsolete` 死字节记账（达 50% 触发搬迁）、`SparsePartitions`/`TakeSparse` | 顺带看 |
| [tsdb/qvp/archive/recovery.go](../../tsdb/qvp/archive/recovery.go) | 132 | `ParseName`、`Discover` 只读扫描、`Missing` 定位损坏封套、`Reconcile` 截尾与重选活跃文件 | 必精读 |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

上一层 `columncodec` 只管把一列数字或字符串压成一串字节，它不管时间戳、不管序列号 `sid`、不管文件怎么落盘、也不管崩溃了怎么办。

这一层把两件事分开包好：

- **`tsdb/qvp`**：把一批按 `(sid, ts)` 排好序的行，打成一个自包含的 `QVP2` 正文——里面有行组、压缩帧、稀疏目录、头尾校验和。复合/JSON 风格对象（`Dynamic`/`Structure`）也在这里先拆成 `QCX1` 列式字节。
- **`tsdb/qvp/archive`**：不关心正文里写的是浮点还是结构，它只管把一个个完整的 `QVP2` 正文前面贴上 `QVA1` 32B 封套，顺序塞进 `p<分区号>-<12位代号>.qvp` 文件里（默认滚到 64 MiB 换新文件），再负责查位置、管 fd、算垃圾比例和启动恢复。

举个具体例子：假设分区 `3` 刚刷下来一个小 part（`id=42`，100 KB），紧接着又刷下来一个（`id=43`，200 KB）。如果每个 part 单独建文件，小文件很快就炸了，fsync 目录和开 fd 都会变慢。于是 `archive` 把它们都追加进 `p3-000000000001.qvp`：

- `id=42` 落在 `[0, 32+102400)`，其中前 32B 是 `QVA1` 封套，正文 `Span{off: 32, size: 102400}`；
- `id=43` 紧接在 `[102432, 102432+32+204800)`，正文 `Span{off: 102464, size: 204800}`。

等后来后台合并（L1+）生成一个 20 MB 的大 part 时，就不再走 `Image` 塞进共享文件了，而是用 `DirectWriter` 直接开个独立新文件且传 `activate=false`，不让后续 L0 小刷盘混进来——免得 L0 淘汰后拖着大文件释放不掉。

```mermaid
flowchart LR
  FW["engine: partWriter (普通刷盘)"] -->|"组行/封帧/finish"| IMG["archive.Image (<=4MiB内存/否则溢盘.tmp)"]
  IMG -->|"Store.Append"| QVP["p{pid}-{serial}.qvp (QVA1+QVP2)"]
  MW["engine: partWriter (合并) / reclaimArchive"] -->|"直写"| DW["archive.DirectWriter (<=256KiB懒建文件)"]
  DW -->|"Commit(durable, activate)"| QVP
  QVP -->|"Span.Reader() -> ReadAt"| H["archiveHandles (32读槽+8写槽)"]
  H -->|"DecodeFrame"| FR["frame.go (解压+CRC32C)"]
  FR -->|"DecodeRange / DecodeMergeColumns"| RG["rowgroup_reader / short_batch / merge_reader"]
  RG -->|"定长值列"| CC["columncodec"]
  RG -->|"Dynamic / Structure"| QCX["QCX1 (compound_*.go)"]
```

---

## 二、先拆最容易看晕的雷

### 雷 1：`.qvp` 物理文件完整嵌套字节图

下面这张图把 5 层格式全部拍平，**偏移量全部来自源码逐字节核对**。注意一个最容易看错的口径：
- `QVA1` 封套里的 `size` 不包含它自己这 32B；
- `QVP2` 头和尾里的 `dirOff` 是**从 `QVP2` 第 0 字节算起**，不是从 `.qvp` 文件第 0 字节算起！

```text
文件: p<pid>-<12位十进制serial>.qvp   (例如 p3-000000000001.qvp，可顺序追加多个 extent)
+-----------------------------------------------------------------------------+
| [QVA1 封套头 32B]  [QVP2 正文 1]  |  [QVA1 封套头 32B]  [QVP2 正文 2]  ...   |
+-----------------------------------------------------------------------------+

第 1 层：QVA1 归档封套头 (archive/store.go: HeaderSize = 32, 小端, CRC32C)
  0..3   (4B)  magic = "QVA1"
  4..11  (8B)  size u64              // QVP2 正文总长度 (不含本 32B 封套)
  12..19 (8B)  ref.ID u64            // partID / extentID
  20..27 (8B)  ref.Partition u64     // 分区号 pid
  28..31 (4B)  crc u32               // disk.CRC32C(h[0:28])

第 2 层：QVP2 正文整体 (所有偏移相对 QVP2 头 byte 0)
+----------------+----------------+----------------+-----+-------------+---------------+
| QVP2 头 (80B)  | 帧 0           | 帧 1           | ... | 行组目录    | QVP2 尾 (32B) |
+----------------+----------------+----------------+-----+-------------+---------------+
 0               80                                      dirOff        size-32      size

  QVP2 正文头 (part_format.go: HeaderSize = 80, 小端, CRC32C)
  0..3   (4B)  magic = "QVP2"
  4      (1B)  version               // 当前写入 11；ReadLayout 兼容 10 和 11
  5      (1B)  codec                 // 写入时填 ZstdFrame(1)；ReadLayout 不单独校验
  6      (1B)  kind                  // 1=Float64 2=Int64 3=Bool 4=String 0x80=Dynamic 0x81=Structure
  7      (1B)  flags                 // bit0=flagFlush(1) bit1=flagShortGroups(2, 变长kind禁用)
  8..15  (8B)  ref.Partition u64
  16..23 (8B)  ref.ID u64
  24..31 (8B)  rows u64              // 正文总行数
  32..35 (4B)  sidLo u32             // 目录非空时填 d.SidLo[0]
  36..39 (4B)  sidHi u32             // 目录非空时填 d.SidHi[d.N-1]
  40..47 (8B)  minTs i64 (存u64)     // d.TimeRange() 最小值
  48..55 (8B)  maxTs i64 (存u64)     // d.TimeRange() 最大值
  56..63 (8B)  dirOff u64            // 稀疏行组目录起始偏移 (相对 QVP2 头)
  64..67 (4B)  dirLen u32            // 目录磁盘字节数 (= size-32-dirOff)
  68..71 (4B)  frames u32            // 帧总数
  72..75 (4B)  dirRawLen u32         // 0=目录未压缩；非0=解压后原长 (须 > dirLen 且 <= 1MiB)
  76..79 (4B)  crc u32               // disk.CRC32C(h[0:76])

第 3 层：单个压缩帧 (frame.go: FrameHeaderSize = 13, 帧上限 FrameLimit = 256 KiB)
  0..3   (4B)  rawLen u32            // 解压后长度 (<= FrameLimit = 4 * 64 KiB)
  4..7   (4B)  compLen u32           // payload 字节数
  8..11  (4B)  rawCRC u32            // 解压后 raw 的 CRC32C (不是对 payload 的 CRC)
  12     (1B)  codec                 // 0=PlainFrame(原样), 1=ZstdFrame
  13..   (compLen B) payload         // 解压后含 1..N 个连续行组 (普通组或短组)

第 4 层：稀疏行组目录 (part_directory.go: 可选 Zstd 压缩, 上限 DirectoryLimit = 1 MiB)
  解压后格式:
    N (uvarint)                      // 行组数
    重复 N 次:
      deltaSidLo (uvarint)           // 相对上一组 SidLo (初值 0)
      deltaSidHi (uvarint)           // 相对上一组 SidHi (初值 0)
      deltaTsLo  (varint zigzag)     // 相对上一组 TsLo  (初值 0)
      deltaTsHi  (varint zigzag)     // 相对上一组 TsHi  (初值 0)
      rows       (uvarint)           // 本组行数 (1..MergeGroupRows=4096)
      deltaFrame (uvarint)           // 相对上一组 Frame (初值 0)
      off        (uvarint)           // 本组在解压帧内的字节偏移 (0..256 KiB)
      rawLen     (uvarint)           // 本组在解压帧内的字节长度 (0..256 KiB)
    count (uvarint)                  // 帧数
    重复 count 次:
      compLen[i] (uvarint)           // 第 i 帧压缩载荷长度 (累加即可算出每帧文件偏移)

第 5 层：QVP2 正文尾 (part_format.go: FooterSize = 32, 小端, CRC32C)
  0..3   (4B)  magic = "QVP2"
  4..11  (8B)  dirOff u64            // 须与头中 dirOff 相等
  12..15 (4B)  dirLen u32            // 须与头中 dirLen 相等
  16..19 (4B)  dirCRC u32            // 目录磁盘字节的 CRC32C (由上层读目录时验)
  20..23 (4B)  schemaRevision u32    // Dynamic/Structure 必 != 0，标量必 == 0
  24..27 (4B)  reserved (4B, 填 0)
  28..31 (4B)  crc u32               // disk.CRC32C(f[0:28])
```

### 雷 2：普通行组 vs 短行组（为什么不会认错？）

一帧解压出来的 `raw` 里可能混装两种行组（但只要有哪怕一个短行组，正文头 `flags` 的 bit1 就要置上 `flagShortGroups`）：

```text
普通行组 (rowgroup.go):
  [base varint] [rows uvarint] [runs uvarint] [tableLen] [vecLen] [valLen]
  [run 表: Δsid(varint>=0) | rows | toff | tlen | vlen] * runs
  [时间区: 去重后的 TimeBlock 列表, 相对 base]
  [值区:   按 run 顺序紧挨存放的稠密 QVC 列或 QCX1 复合列]

短行组 (short_batch.go, 要求连续 sid + 每条同宽 1 或 2 行 + Float64/Int64/Bool):
  0..1   (2B)  0x00 0x00             // 普通组禁止 0 行，所以不会和普通组冲突
  2      (1B)  'S' (0x53)
  3      (1B)  kind (1/2/3)
  4      (1B)  width (1 或 2)
  5      (1B)  mode                  // 低位时间模式 0/1/2；bit7(0x80)=wholeWords
  6..7   (2B)  rows u16 LE           // 组总行数 (width * sid数)
  8..11  (4B)  firstSID u32 LE       // 组内最小 sid，查询时 O(1) 算偏移 (sid-first)*width
  [12..19](8B) step u64 LE           // 仅时间模式 2 有此字段
  时间区: 8 个字节平面 (nt = 模式0 ? rows : width)
  值区:   Bool 为 1 字节平面；数值默认 8 字节平面，mode&0x80 时改为整 8B 小端直存
```

最容易看晕的问题：**普通组第一行时间 `base` 刚好等于 0 怎么办？**
当 `base == 0` 时，普通组第 0 字节是 `0x00`，但第 1 字节是 `rows` 的 `uvarint`；普通组绝对不会有 0 行（`OpenGroup` 直接拒 `runs == 0 || runs > rows`），所以第 1 字节必然非零。因此 `IsShort(raw)` 只看 `len(raw) >= 2 && raw[0] == 0 && raw[1] == 0` 就够了。

### 雷 3：`archiveFile` 到底何时能删、何时要搬家、fd 会不会边读边关？

很多人读 `archive/` 时会把三件事混为一谈：**fd 句柄锁**、**extent 逻辑引用**、**物理死字节比例**。源码把这三者拆得很开：

```mermaid
stateDiagram-v2
  [*] --> Active: "Append 或 DirectWriter.Commit(activate=true)"
  Active --> Sealed: "Seal() / 滚到 64MiB / Reconcile 发现中部空洞"
  Sealed --> Sparse: "Obsolete() 累计 f.dead >= 活字节且 < f.end"
  Sparse --> Retired: "reclaimArchive 搬迁活 extent，旧 ref 全被 Retire"
  Active --> Retired: "全部 extent 被 Retire (f.extents == 0)"
  Sealed --> Retired: "全部 extent 被 Retire (f.extents == 0)"
  Retired --> Removed: "drop 读/写槽句柄 + os.Remove 成功"
  Retired --> Pending: "Windows 等外部占用删除失败"
  Pending --> Removed: "下次 Append / Commit / Close 重试 retryRemovals()"
```

- **不会一边读一边关 fd**：靠的不是整数引用计数！`handles.go` 里是 **32 个读槽 + 8 个写槽**，每个槽一把 `sync.RWMutex`。正在 `ReadAt` 的读者持有读槽的 `RLock` 或 `Lock`，而 `remove()` 调 `drop()` 必须抢写锁 `Lock` 才能关 fd。至于“这一次查询跨越了多个 `ReadAt` 调用”，那是上层 `engine` 用 `part.refs` 延迟调用 `Store.Retire(ref)` 兜住的。
- **`f.extents` 和 `f.dead` 不是一回事**：`f.extents` 连“已退出新清单、但仍被旧快照钉住没调 `Retire`”的数据区也算进去；`f.dead` 只在 `Obsolete(ref)`（或 `Reconcile`）时记账，用来决定要不要进 `sparse` 搬家。

### 雷 4：`QCX1` 结构字段怎么区分 4 种容易混的状态？

假设一个对象字段 `id=7`，在 4 行数据里分别是：`缺字段`、`null`、`false`、`{}`（空对象）。在 `compound_column_fields.go` 里，它用 **两层索引** 把这 4 种状态切得一清二楚：

| 行号 | 原始语义 | 是否在 `present` 里（相对全部 4 行） | 在 `present` 中的下标 | 是否在 `valid` 里（相对 `present`） | `values` 里存什么 |
| ---: | --- | :---: | :---: | :---: | --- |
| 0 | 缺字段 | 否 | — | — | 不占位 |
| 1 | 显式 `null` | 是 (`0` 之外) | 0 | 否 | 不占位 |
| 2 | `false` | 是 | 1 | 是 | `Cell{Kind: CellBool, Word: 0}` |
| 3 | 空对象 `{}` | 是 | 2 | 是 | `Cell{Kind: CellStruct, Text: ""}` |

结果：`present = [1, 2, 3]`，`valid = [1, 2]`（注意不是 `[2, 3]`！它索引的是 `present`），`values = [false, {}]`。解码时按 `present` 遍历，遇到不在 `valid` 的就补 `CellNull`。

---

## 三、逐文件精读

下面按最顺畅的理解顺序逐个过掉全部 18 个文件：先看外层包络和行组，再看合并读出和 `QCX1`，最后看 `archive` 落盘、fd 池与恢复。

### 1. [tsdb/qvp/part_format.go](../../tsdb/qvp/part_format.go)（164 行）

定义 `QVP2` 正文的常量、头尾序列化、`ReadLayout` 校验和搬迁改头函数。调用方是 `engine` 的 `partWriter.finish`、`partStore.openSpan` 和 `table_archive.go` 的 `copyArchivePart`。

关键常量（[part_format.go:24-40](../../tsdb/qvp/part_format.go#L24-L40)）：
- `Magic = "QVP2"`，`Version = 11`
- `flagFlush = 1`（bit0，L0 刷盘区），`flagShortGroups = 2`（bit1，含短行组）
- `HeaderSize = 80`，`FrameHeaderSize = 13`，`FooterSize = 32`
- `PlainFrame = 0`，`ZstdFrame = 1`
- `FlushGroupRows = 512`，`MergeGroupRows = 4096`
- `GroupTarget = 32 << 10`（32 KiB），`FrameTarget = 64 << 10`（64 KiB），`FrameLimit = 4 * FrameTarget`（256 KiB），`MaxTextBytes = FrameTarget`（64 KiB）

核心函数执行步骤：
- `Layout.Header(ref, codec, d)`（[part_format.go:58-85](../../tsdb/qvp/part_format.go#L58-L85)）：清零分配 80B，写入 `"QVP2"`、版本 11、`codec`、`kind`、组合 `flags`、`Partition`/`ID`/`Rows`。只有 `d.N > 0` 才填 `[32..55]` 的 `SidLo[0]`、`SidHi[d.N-1]`、`TimeRange()`。最后填 `DirOff`/`DirLen`/`Frames`/`DirRawLen` 并对前 76B 算 `disk.CRC32C`。
- `Layout.Footer()`（[part_format.go:87-97](../../tsdb/qvp/part_format.go#L87-L97)）：32B，写 `"QVP2"`、`DirOff`、`DirLen`、`DirCRC`、`SchemaRevision`，`[24..27]` 留零，对前 28B 算 CRC32C。
- `ReadLayout(f, size, path, ref)`（[part_format.go:101-151](../../tsdb/qvp/part_format.go#L101-L151)）：
  1. 读前 80B，先验 `"QVP2"` 和头 CRC，通不过返回 `disk.ErrCorrupt`；**通过后才敢信版本号**。
  2. 版本必须是 `11` 或 `10`，否则返回包裹 `ErrUnsupportedPartVersion` 的错误（让兼容读取器能保留原文件而不是误报损坏）。
  3. 检查 `h[7]` 不能出现 `flagFlush|flagShortGroups` 以外的位；变长类型 `VariablePayload(kind)` 不能带 `flagShortGroups`。
  4. `kind` 必须是 `Float64`/`Int64`/`Bool`/`String`/`Dynamic`/`Structure` 之一。
  5. 核对 `ref.Partition` 与 `ref.ID`（防串档）。
  6. 校验 `dirOff` 在 `[HeaderSize, size-FooterSize]` 内，且 `end-off == int64(length)`。
  7. 若 `rawLen != 0`（目录有压缩），校验 `length != 0 && rawLen > length && rawLen <= DirectoryLimit`。
  8. 读尾部 32B，验 `"QVP2"`、尾 CRC，以及尾里 `dirOff`/`dirLen` 与头部完全一致。
  9. 校验 `(kind == Dynamic || kind == Structure) == (revision != 0)`：复合列必须带非零 schema 版本号，标量列必须为 0。
- `RelocateHeader(h, old, id)`（[part_format.go:155-164](../../tsdb/qvp/part_format.go#L155-L164)）：供稀疏归档搬迁用。校验头长 80B、magic、CRC 和旧 `ref` 后，**清掉 `flagFlush`**、改写 `id`、重算 CRC。帧、目录、schema 版本全部原封不动一字节不改。

**读这里最容易问号脸的代码**：
1. `Header` 把 `codec`、`sidLo/sidHi`、`minTs/maxTs` 都写进了文件头，但 `ReadLayout`（[part_format.go:149-150](../../tsdb/qvp/part_format.go#L149-L150)）既不返回也不单独校验这些字段。它们只是被头 CRC 罩住，供外部排查或将来兼容使用。
2. `ReadLayout` 要求 `rawLen > length` 才算合法压缩目录，意味着压缩没变小（包括打平）的目录写入时必须原样存并填 `rawLen = 0`。
3. `RelocateHeader` 会悄悄抹掉 `flagFlush`（`h[7] &^= flagFlush`），搬迁后的文件不再标为 L0 刷盘区，但 `flagShortGroups` 会保留。

---

### 2. [tsdb/qvp/part_directory.go](../../tsdb/qvp/part_directory.go)（184 行）

维护 `Directory` 结构体（SOA 平行切片：每个下标代表一个行组）。

| 字段 | 类型 | 存什么 |
| --- | --- | --- |
| `N` | `int` | 行组个数 |
| `SidLo`, `SidHi` | `[]uint32` | 行组最小、最大 `sid` |
| `TsLo`, `TsHi` | `[]int64` | 行组最小、最大时间戳（注意多 sid 时未必等于首末键时间） |
| `Rows` | `[]int32` | 行组总行数（上限 `MergeGroupRows = 4096`） |
| `Frame` | `[]int32` | 所属压缩帧编号（从 0 起） |
| `Off`, `RawLen` | `[]int32` | 该行组在**解压后帧**里的起始偏移和字节长度 |

关键函数：
- `SingleSeries(sid)`（[part_directory.go:18-20](../../tsdb/qvp/part_directory.go#L18-L20)）：利用整个 part 按 `sid` 递增的性质，只需看 `SidLo[0] == sid && SidHi[N-1] == sid`。
- `TimeRange()`（[part_directory.go:22-32](../../tsdb/qvp/part_directory.go#L22-L32)）：因为多序列 part 中各组时间范围会交错，所以线性扫全表取 `min(TsLo)` 和 `max(TsHi)`。
- `ValidateFrames(count)`（[part_directory.go:35-56](../../tsdb/qvp/part_directory.go#L35-L56)）：
  - 如果整份 part 只有一条序列（`SidLo[0] == SidHi[N-1]`），要求 `TsLo[i] > TsHi[i-1]` 严格不重叠且递增（点查二分依赖它）；
  - 当 `off == 0` 时说明进入下一帧，`frame++` 且 `next = 0`；
  - 校验 `frame` 没越界、`off == next`（无缝拼接）、`size > 0 && off+size <= 4*FrameTarget`、`int(d.Frame[i]) == frame`；最后必须 `frame+1 == count`。
- `EncodeDirectory` / `DecodeDirectory`（[part_directory.go:75-184](../../tsdb/qvp/part_directory.go#L75-L184)）：
  - 编码端 `SidLo`/`SidHi`/`Frame` 用无符号差分 `AppendUvarint`，`TsLo`/`TsHi` 可能回退（多 sid 组间时间不单调），所以用有符号 zigzag `AppendVarint`；`Rows`/`Off`/`RawLen` 直接存值；最后跟 `len(compLens)` 和每帧压缩长度 `compLens`。
  - 解码端首步预检 `n > uint64(len(buf))/8`（每项 8 个 varint 至少 8B），逐项检查溢出、`rows` 在 `1..MergeGroupRows`、`off`/`rl <= 4*FrameTarget`、`sidLo <= sidHi`、`tsLo >= 0`、`tsHi >= tsLo`、`sidLo >= 上一组 SidHi`，最后要求 `len(buf) == 0` 不留尾巴。

**读这里最容易问号脸的代码**：
1. `DecodeDirectory` 里（[part_directory.go:155](../../tsdb/qvp/part_directory.go#L155)）检查了 `tsLo < 0`，也就是说磁盘格式隐含要求时间戳非负；但 `group` 写入端 `validRun` 并没有显式拒负时间戳。
2. 解码完目录并没有验证帧号连续性，也**没**验证单序列时间戳不重叠；必须再调 `ValidateFrames(count)` 才能拿给查询二分用。
3. 常量 `DirectoryLimit = 1 << 20`（1 MiB）是迁就共享 Zstd 解码器内存上限，超过 1 MiB 的目录直接原样不压缩落盘。

---

### 3. [tsdb/qvp/frame.go](../../tsdb/qvp/frame.go)（47 行）

非常短的两个函数：
- `FrameHeader(raw, payload, codec)`（[frame.go:11-18](../../tsdb/qvp/frame.go#L11-L18)）：小端写 `len(raw)`、`len(payload)`、`disk.CRC32C(raw)` 和 1B `codec`。
- `DecodeFrame(frame, scratch, decoder)`（[frame.go:21-47](../../tsdb/qvp/frame.go#L21-L47)）：校验至少 13B、`rawLen <= FrameLimit(256 KiB)`、`frame[4:8]` 与 `len(payload)` 相等。按 `frame[12]` 走 `ZstdFrame`（`decoder.DecodeAll(payload, scratch[:0])`）或 `PlainFrame`（`append(scratch[:0], payload...)`），最后比对解压后长度和 CRC32C。

**易错点**：返回的切片借用 `scratch`，下一次 `DecodeFrame` 会覆盖它；另外校验的是 `raw` 的 CRC，不是 `payload` 的 CRC，所以哪怕 Zstd 流内部没坏但解压器出 bug 也会被拦住。

---

### 4. [tsdb/qvp/value_layout.go](../../tsdb/qvp/value_layout.go)（31 行）

只放复合列的跨层标记与上限，避免把复合语义塞进标量包 `columncodec`：
- `Dynamic columncodec.Kind = 0x80`、`Structure columncodec.Kind = 0x81`（[value_layout.go:7-8](../../tsdb/qvp/value_layout.go#L7-L8)）
- `MaxStructureBytes = 2 * FrameTarget`（128 KiB）
- `VariablePayload(k)`：`String`、`Dynamic`、`Structure` 返回 `true`
- `PayloadLimit(k)`：`Dynamic` 为 `MaxTextBytes + 1 + 10`（65547B，留出 1B 标签 + 最多 10B uvarint），`Structure` 为 `128 KiB`，其余为 `64 KiB`
- `MaxStructureDepth = (10000 - 1) / 2`（4999，对齐 JSON 登记表深度上限）

---

### 5. [tsdb/qvp/value_column.go](../../tsdb/qvp/value_column.go)（80 行）

薄封装层，每个 `partWriter` 独占一个 `columnEncoder`（内部复用 `columncodec.Encoder` 和 `words []uint64` 缓冲）：
- `appendWords` / `appendFrameTicks` / `append`：写浮点切片时先转 `math.Float64bits` 放进复用缓冲 `e.words`，再调 `appendWords`。
- `DecodeDenseColumn(payload, rows, kind)`（[value_column.go:47-63](../../tsdb/qvp/value_column.go#L47-L63)）：`Dynamic`/`Structure` 直接转给 `DecodeCompound`；标量类型调 `columncodec.DecodeRows`，强制校验 `column.Kind == kind && column.Valid == nil`（稠密列不允许空位图），并对字符串逐条卡 `len(v) <= MaxTextBytes`。
- `DecodeValueWords` 拒收 `VariablePayload(kind)`；`DecodeValueColumn` 只是 `DecodeValueWords` + `FloatValues`（位模式转 `float64`）。

---

### 6. [tsdb/qvp/rowgroup.go](../../tsdb/qvp/rowgroup.go)（257 行）

普通行组构建器 `Group`（里面同时内嵌了 `batch shortBatch`，因为默认优先尝试短行组，退回时再走普通字段）。由 `engine.partWriter` 驱动写入。

`Group` 关键字段（[rowgroup.go:23-36](../../tsdb/qvp/rowgroup.go#L23-L36)）：

| 字段 | 存什么 |
| --- | --- |
| `batch` | 暂存中的短行组数据；`len(batch.times) != 0` 即表示当前处于短行组模式 |
| `valueEncoder` | 本组独占的 `columnEncoder`（非 Float64 时 `NewGroup` 会清空 `opts`） |
| `runTab`, `vecs`, `vals` | 三个顺序追加缓冲：run 目录表、去重后的时间块、连续的值列字节 |
| `tsArena` | 复制进来的历史时间向量本体，防止 `vecIndex` 引用到调用方复用的切片 |
| `vecIndex` | `map[uint64][]vecRef`，按哈希桶给时间向量去重 |
| `lastTs`, `lastOff`, `lastLen` | 上一条 run 的时间向量缓存，专门命中相邻序列同批轮询采样的快路径 |
| `base` | 第一条 run 的 `ts[0]`，作为本组所有 `TimeBlock` 的相对基准 |
| `sidLo`, `sidHi`, `tsLo`, `tsHi`, `lastSid`, `lastEnd` | 组边界与单调递增校验状态 |

执行步骤：
1. `AddFloats` / `AddWords` / `AddFrameTicks` / `AddRawValues` / `AddText`（[rowgroup.go:110-170](../../tsdb/qvp/rowgroup.go#L110-L170)、[221-238](../../tsdb/qvp/rowgroup.go#L221-L238)）：入口**第一步全都是 `g.expandShort()`**，如果前面攒的是短行组，当场展开成普通 run，之后本组不再回短模式。
2. `validRun(sid, ts, n)`（[rowgroup.go:102-107](../../tsdb/qvp/rowgroup.go#L102-L107)）：检查 `1 <= n <= MergeGroupRows`、与上一 run 相比 `sid` 非递减且同 `sid` 时 `ts[0] > lastEnd`、以及 `disk.StrictTimes(ts)`。
3. `finishRun(sid, ts, values)`（[rowgroup.go:172-186](../../tsdb/qvp/rowgroup.go#L172-L186)）：记录值区增量长度、调 `noteBounds` 更新上下界（首条 run 同时定下 `base = ts[0]`）、调 `addVector(ts)` 去重拿 `(voff, vlen)`、向 `runTab` 写 5 个 varint（`Δsid`, `len(ts)`, `voff`, `vlen`, `值字节长`）。
4. `addVector(ts)`（[rowgroup.go:82-100](../../tsdb/qvp/rowgroup.go#L82-L100)）：先比 `lastTs`，未命中再算 `hashInt64s(ts)`（乘法常数 `0x100000001B3`，初值 `0x9E3779B97F4A7C15`）查桶；还是没命中才调 `disk.AppendTimeBlock(g.vecs, ts, g.base)` 并把 `ts` 拷贝进 `tsArena`。
5. `AppendTo(dst)`（[rowgroup.go:189-207](../../tsdb/qvp/rowgroup.go#L189-L207)）：短行组走 `appendShort`；普通行组依次写 6 个头部 varint（`base`, `rows`, `runs`, `len(runTab)`, `len(vecs)`, `len(vals)`）+ 三段字节，最后调 `reset()` 复用底层容量（含 `clear(g.vecIndex)`）。

**读这里最容易问号脸的代码**：
1. `RawLen()`（[rowgroup.go:60-65](../../tsdb/qvp/rowgroup.go#L60-L65)）是个**保守上界估值**（短行组按每行 16B 估，普通行组按 `48 + 三段长度` 估），封组和分帧阈值判断都用它，不代表写出后的精确字节数。
2. `EdgeTimes()`（[rowgroup.go:214](../../tsdb/qvp/rowgroup.go#L214)）返回 `(g.base, g.lastEnd)` 而不是 `(g.tsLo, g.tsHi)`。原因是多 SID 行组里 `tsLo` 可能是中间某个 SID 的早时刻、`tsHi` 可能是另一个 SID 的晚时刻，用 `min/max` 会误判相邻行组重叠；只有首键（`base`）和尾键（`lastEnd`）能校验 `(sid, ts)` 字典序不回退。
3. `AddRawValues`（[rowgroup.go:160-170](../../tsdb/qvp/rowgroup.go#L160-L170)）**不**验证传入的 `values` 字节内容合法性，它假定调用方（比如 `merge_reader`）已经校验过了。

---

### 7. [tsdb/qvp/rowgroup_reader.go](../../tsdb/qvp/rowgroup_reader.go)（211 行）

普通行组与短行组的统一读入口。`engine/part_reader.go` 和 `merge_reader.go` 都调它。

`Scratch` 独占于一次查询或合并游标，回调 `ColumnVisitor` 拿到的 `ts` 和 `Values` 全都是**借用视图**，需要留存必须自己复制。

执行步骤：
- `OpenGroup(raw)`（[rowgroup_reader.go:42-69](../../tsdb/qvp/rowgroup_reader.go#L42-L69)）：先读 `base`（varint）和 5 个 uvarint（`rows, runs, tableBytes, vectorBytes, valueBytes`）。校验 `runs > 0 && runs <= rows && rows <= disk.MaxBlockRows`（`1<<32`）、`runs <= tableBytes/5`（每条 run 至少 5 个 varint），以及三段切片长度严丝合缝匹配剩余字节。
- `GroupReader.Next()`（[rowgroup_reader.go:71-103](../../tsdb/qvp/rowgroup_reader.go#L71-L103)）：
  - 读 `Δsid`（必须 `>= 0` 且不溢出 `uint32`）和 4 个 uvarint（`rows, toff, tlen, vlen`）。
  - **注意这里**（[rowgroup_reader.go:93-95](../../tsdb/qvp/rowgroup_reader.go#L93-L95)）：只要 `delta != 0`（换了新序列），就把 `g.order = disk.RunOrder{}` 清空，因为时间块解码顺序提示只在同一序列相邻 run 间有效。
  - 卡单条 run `rows <= MergeGroupRows`（4096）和所有切片不越界；最后一条 run 时（`g.remaining == 0`）要求 `rowsLeft == 0 && len(table) == 0 && valueOffset == len(values)`。
- `decodeColumns`（[rowgroup_reader.go:130-158](../../tsdb/qvp/rowgroup_reader.go#L130-L158)）：`DecodeColumns` 和 `DecodeRange` 的共同核心。
  - 若 `IsShort(raw)`，转给 `s.decodeShort`。
  - 否则循环 `g.Next()`：若开启 `filter`，遇到 `run.SID > sid` 直接 `break`（因为按 `sid` 升序），`run.SID < sid` 直接 `continue` 跳过（不解压时间和值）。
  - 命中目标 run 后调 `s.decodeRange`（[rowgroup_reader.go:160-181](../../tsdb/qvp/rowgroup_reader.go#L160-L181)）：
    - 时间列调 `order.DecodeWindow(..., start, end, lastOnly)` 算出匹配窗口 `[lo, hi)` 和 `ts`。
    - **定长类型**直接调 `columncodec.DecodeDenseWindow(run.Values, kind, words, lo, hi)` 只解窗口内值；
    - **变长类型**（`String`/`Dynamic`/`Structure`）只能先整条 run 调 `DecodeDenseColumn` 解完，再切片 `col.Text[lo:hi]`。

**读这里最容易问号脸的代码**：
1. 哪怕 `[start, end]` 完全没命中这条 run 的任何一行（`len(ts) == 0`），`DecodeRange` 还是会验证这条匹配 `sid` 的 run 的时间与值列（[rowgroup_reader.go:149-155](../../tsdb/qvp/rowgroup_reader.go#L149-L155)）——这是故意设计的，防止损坏数据因为没查到点而悄悄漏报。
2. `OpenGroup` 允许组总行数 `rows <= disk.MaxBlockRows`（42 亿），但 `Next()` 里把单条 run 限制在 `MergeGroupRows`（4096）。

---

### 8. [tsdb/qvp/short_batch.go](../../tsdb/qvp/short_batch.go)（287 行）

针对物联网/监控最常见的一种刷盘形态优化：很多连续 `sid`（如 `1000, 1001, 1002...`）在同一批刷盘里各自只有 **1 个或 2 个点**。走普通行组每条 run 光目录就要 5B+ 时间块头 + QVC 列头，压缩率差且查询费劲；短行组直接打包成一张二维平面表。

核心规则与执行步骤：
- `AddStoredWords(sid, ts, words)`（[short_batch.go:39-72](../../tsdb/qvp/short_batch.go#L39-L72)）：
  - 什么时候**退回普通行组**（直接转调 `g.AddWords`，由其触发 `expandShort()`）？满足任一即可：
    1. `len(ts) > 2`；
    2. `kind` 不是 `Float64`/`Int64`/`Bool`；
    3. 已有数据时：`!g.Short()`，或 `b.width != len(ts)`（异宽），或 `uint64(sid) != uint64(g.lastSid)+1`（SID 不连续）。
  - 在满足短行组前提下：校验 `validRun` 和 `g.rows+len(ts) <= MergeGroupRows`（超了直接返 `ErrColumn` 不回退）；`Bool` 校验值 `<= 1`。
  - 首条 run 锁定 `b.width` 并设 `b.shared = true`；后续只要有任意一条 `ts` 与首条不同就把 `b.shared` 置 `false`（之后不再恢复）。
- `translatedStep(ts, w)`（[short_batch.go:101-112](../../tsdb/qvp/short_batch.go#L101-L112)）：封组时，如果 `b.shared == false`，再扫一遍检查相邻 `sid` 的时间向量是不是严格平移同一个正步长 `step = ts[w] - ts[0]`（要求 `len(ts) > w+1`）。全组严格成立就选**时间模式 2**，只存首条 `width` 个时间 + 8B `step`；否则选**时间模式 0**，全部时间照存。
- `preferWholeWords(words)`（[short_batch.go:116-147](../../tsdb/qvp/short_batch.go#L116-L147)）：决定数值区是按字节平面转置还是按小端 8B 整字放。
  - 取前 `n = min(len(words), 128) &^ 3` 个字（4 的倍数）。
  - 用栈上 `[256]uint64` 哈希表（哈希 `(x * 0x9e3779b1) >> 24`，存 `uint64(x)+1` 区分空槽和值为 0 的键）。
  - 先累计整字高/低 32 位片的重复命中数 `score`；若 `score == 0` 直接返 `false`（走转置）。
  - 清表，再按 `shift = 0,8,16,...,56` 把每 4 个连续字的第 `shift/8` 字节拼成一个 32 位字去查表，每命中一次 `score--`，一旦 `score <= 0` 提前返 `false`（说明转置后重复片段更多，更利于外层 Zstd 压缩）。
- `appendShort(dst)`（[short_batch.go:153-187](../../tsdb/qvp/short_batch.go#L153-L187)）：写 12B 组头（`0, 0, 'S', kind, width, mode, rows u16, firstSID u32`），模式 2 追加 8B `step`，写时间字节平面 `appendPlanes(times, 8)`，最后写值区（`Bool` 1 字节平面；数值根据 `mode&wholeWords` 决定整字小端或 8 字节平面）。
- `planeWord(p, n, i)`（[short_batch.go:189-192](../../tsdb/qvp/short_batch.go#L189-L192)）：把 8 个间隔为 `n` 字节的平面重新拼成 `uint64`，开头 `_ = p[i+7*n]` 是经典的 Go 边界检查消除（BCE）写法。
- `decodeShort`（[short_batch.go:194-287](../../tsdb/qvp/short_batch.go#L194-L287)）：严格校验组头、`Bool` 禁 `wholeWords`、模式 2 必有 `n > width+1 && step > 0`、文件长度精确等于 `offset + 8*nt + n*size`，并提前检查 `step * (n/width-1)` 不溢出 `math.MaxInt64`。过滤特定 `sid` 时直接 `lo = int(sid-first) * width`，O(1) 定位，不扫其他序列。
- `ShortMatches(data, lo, hi, rows)`（[short_batch.go:28-35](../../tsdb/qvp/short_batch.go#L28-L35)）：供 `engine/part_reader.go` 在查短行组前核对目录里的 `(sidLo, sidHi, rows)` 和组头完全一致，确认 `(hi-lo+1)*width == rows`。

**读这里最容易问号脸的代码**：
1. 为什么 `translatedStep` 要求 `len(ts) <= w+1` 直接返回 `0`（[short_batch.go:102](../../tsdb/qvp/short_batch.go#L102)）？因为只存 1 条或 2 条序列（甚至 `width=2` 共 2 行）时，省下的时间字节不足以抵消额外写入 8B `step` 的开销，反倒更占空间。
2. 为什么 `preferWholeWords` 只用 256 槽且不做冲突链表？注释说得很直白：它只用来决定“值区字节摆放顺序”，两种顺序等长、都能按行定位，哈希冲突只影响 Zstd 压缩机会，绝不影响数据正确性。
3. 为什么 `AddStoredWords` 的 `g.rows+len(ts) > MergeGroupRows` 不触发回退而直接报错？因为上层 `partWriter.groupRoom()` 本来就该在写满前封组，超限说明调用方违反契约。

---

### 9. [tsdb/qvp/merge_reader.go](../../tsdb/qvp/merge_reader.go)（82 行）

后台合并（L0→L1+）专用读出辅助，核心目标：**能不解码就不解码，能不转浮点就不转浮点**。由 `engine/part_merge_cursor.go` 调用。

`DecodeMergeColumns(raw, kind, rawMinRows, useTicks, places, visit)`（[merge_reader.go:27-76](../../tsdb/qvp/merge_reader.go#L27-L76)）分 4 条路径：
1. 变长类型（`String`/`Dynamic`/`Structure`）或短行组（`IsShort(raw)`）：直接退回 `DecodeColumns`，回调收到 `rawValues=nil, isTicks=false`。
2. 普通定长行组，先 `decodeTimes`。
3. **直搬路径**（`rawMinRows > 0 && run.Rows >= rawMinRows`）：调用 `columncodec.DecodeDenseWindow(run.Values, kind, words, 0, 0)`——**故意传空窗口 `[0, 0)`**！它能校验所有 tile 头和字节结束位置而不把整列值解压出来。校验过了就把 `run.Values` 原样交给回调（`col.Words` 为空），让上层直接调 `Group.AddRawValues` 原样搬进新 part。如果这条长段恰好横跨过期截止线，上层再补调 `DecodeRawWords`（[merge_reader.go:22-24](../../tsdb/qvp/merge_reader.go#L22-L24)）懒解码。
4. **刻度直通路径**（`useTicks && kind == columncodec.Float64`）：试调 `columncodec.DecodeDenseFrameTicks(run.Values, places, words)`。如果底层本来就是同精度 `frameTicks` 且 `places` 对得上，直接把整数刻度交出去（`isTicks=true`），省掉浮点往返转换；不满足就掉到兜底 `decodeWords` 正常解码。

---

### 10. [tsdb/qvp/compound_cell.go](../../tsdb/qvp/compound_cell.go)（124 行）

定义动态值（`Dynamic`）与结构对象（`Structure`）的行式规范化字节格式。

七种标签（[compound_cell.go:10-18](../../tsdb/qvp/compound_cell.go#L10-L18)）：

| 常量 | 字节值 | 规范载荷布局 | 总字节数 |
| --- | ---: | --- | --- |
| `CellNull` | `0` | 无载荷 | `1` |
| `CellInt` | `1` | `Word` u64 LE | `9` |
| `CellUInt` | `2` | `Word` u64 LE | `9` |
| `CellFloat` | `3` | `Word` u64 LE（禁 `NaN`/`Inf`） | `9` |
| `CellBool` | `4` | `0` 或 `1` (1B) | `2` |
| `CellString` | `5` | 原始字节（`len <= 64 KiB`） | `1 + len` |
| `CellStruct` | `6` | 连续字段列表（整 Cell `<= 128 KiB`） | `1 + len` |

`CellStruct` 内部每个字段（`AppendFieldCell`）：`fieldID (uvarint) | packedCellSize (uvarint) | packedCell`。

**关键不变量**（`WalkFields`，[compound_cell.go:100-124](../../tsdb/qvp/compound_cell.go#L100-L124)）：
- 初始 `last = 0`，每次要求 `id > last && id <= math.MaxUint32`——所以**合法字段 ID 从 1 开始严格递增**（ID 为 0 非法！）。
- `size` 必须 `> 0` 且不超出剩余字节。
- `ParseCell` 出来的 `Text` 直接零拷贝借用输入字符串 `src[1:]`。

---

### 11. [tsdb/qvp/compound_column.go](../../tsdb/qvp/compound_column.go)（357 行）

把一个 run 的多行规范化 `Cell` 压成 `QCX1` 列式字节，或从 `QCX1` 还原回行式规范字节。

字节布局：
```text
QCX1 run 格式:
  0..3   (4B)  "QCX1" (compoundRunMagic)
  4..    (uvarint) total          // 全部输入行规范字节总长度，上限 max(GroupTarget, PayloadLimit(kind))
  接着是 body (看首字节):
    - 若首字节 == 0xff (packedCells 兜底行存):
        重复 count 次: [rowLen uvarint] [原始规范 Cell 字节]
    - 否则 (列式递归节点 node):
        * 同型: [tag 1B (1..6)] [lane]
        * 混合: [0xfe 1B] [tags: (n+1)/2 B, 偶数行放低4位/奇数行放高4位] [按 k=0..15 非空顺序的 lane...]
        标量 lane: [compLen u32 LE] [QVC 稠密列字节]
        结构 lane: 见 compound_column_fields.go
```

关键设计点：
1. **逻辑类型与物理列解耦**（`physicalCellKind`，[compound_column.go:19-32](../../tsdb/qvp/compound_column.go#L19-L32)）：`CellInt` 和 `CellUInt` 都映射到物理 `columncodec.Int64` 列无损存 64 位字；还原时再靠节点外层的 `tag`/`nibble` 贴回原本的 `CellInt` 或 `CellUInt` 标签。
2. **根节点不允许 `CellNull`**（`validRootCell`，[compound_column.go:34-39](../../tsdb/qvp/compound_column.go#L34-L39)）：`Structure` 根只能是 `CellStruct`，`Dynamic` 根只能是 4 类标量（`physicalCellKind(tag) != 0`）。
3. **何时回退 `0xff`（`packedCells`）**（[compound_column.go:69-83](../../tsdb/qvp/compound_column.go#L69-L83)）：
   - 列式节点发现 `len(b.out) >= b.limit`（`room` 预算用尽）；
   - 结构嵌套深度达到 `maxColumnarDepth = 32`；
   - `singleObject` 预估最小长度超剩余帧空间；
   - 编完发现 `len(b.out) > b.limit`。
   回退时丢掉已写的列式 body，只留 `QCX1 + total` 头，接上 `0xff` 和逐行规范字节，并用非递归栈 `ValidatePackedTree` 检查嵌套深度 `<= MaxStructureDepth`（4999）。连兜底都超 `b.limit` 才返回 `"compound archive run exceeds frame budget"`。
4. **防炸弹预算计费**（`compoundReader.budget`，[compound_column.go:169-196](../../tsdb/qvp/compound_column.go#L169-L196)、[242-244](../../tsdb/qvp/compound_column.go#L242-L244)）：解码前把 `budget` 设成头里的 `total`，每解出一个标量就扣 `PackedCellSize(v)`，每进入结构节点就扣 `n`（1B/行），每重建一个字段就扣 `header` 和 Null 的 1B。解码结束强制检查 `r.budget == 0 && len(r.data) == 0`，防止微小恶意载荷放大成巨量内存切片。

**读这里最容易问号脸的代码**：
1. `lane()` 里（[compound_column.go:305](../../tsdb/qvp/compound_column.go#L305)）解标量列时递归调的是 `DecodeDenseColumn(data, n, pk)`；没关系，`pk` 是标量类型（非 `Dynamic`/`Structure`），不会再绕回 `DecodeCompound`。
2. `mixedCells` 的 nibble 校验（[compound_column.go:260](../../tsdb/qvp/compound_column.go#L260)）：当 `n` 为奇数时，要求最后一个字节的高 4 位必须为 0（`tags[len(tags)-1]>>4 != 0` 报损坏）。
3. `CellNull` 在 `mixedCells` 的 16 个桶里也有位置，但如果真碰到 `k == CellNull`，`lane()` 会直接报 `disk.ErrCorrupt`——因为 Null 只在结构字段层面出现，不会进 `node()`。

---

### 12. [tsdb/qvp/compound_column_fields.go](../../tsdb/qvp/compound_column_fields.go)（253 行）

把一批同为 `CellStruct` 的行拆成按 `fieldID` 排序的列。

核心常数：`maxColumnarDepth = 32`（[compound_column_fields.go:13](../../tsdb/qvp/compound_column_fields.go#L13)）——超过 32 层嵌套就置 `b.full = true` 退回 `packedCells`，保用户 schema 合法同时不爆递归缓冲。

执行步骤：
- `fields(objects, depth)`（[compound_column_fields.go:20-73](../../tsdb/qvp/compound_column_fields.go#L20-L73)）：
  - 如果 `len(objects) == 1`，走 `singleObject` 快路径（[compound_column_fields.go:78-113](../../tsdb/qvp/compound_column_fields.go#L78-L113)）：不建 `map` 不排序，先扫一遍按最小下界估算（每字段至少 3B；结构 +2B；非 Null 标量 +13B）判超限，超限直接置 `b.full = true`。
  - 多行时：逐行 `WalkFields` 收集每个 `id` 的 `present`（出现行号）、`valid`（非 Null 行在 `present` 中的下标）和 `values`（非 Null 的 `Cell`）。
  - 把 `keys` 排升序，写 `len(keys)`（uvarint），然后对每个字段依次写：`Δid`（相对上一 `id`，初值 0）、`appendRowPositions(len(objects), f.present)`、`appendRowPositions(len(f.present), f.valid)`、若 `len(f.values) > 0` 递归 `b.node(f.values, depth+1)`。
- `appendRowPositions` / `positions`（[compound_column_fields.go:173-253](../../tsdb/qvp/compound_column_fields.go#L173-L253)）：
  - 先写集合元素个数 `count`（uvarint）。
  - 若 `count == 0` 或 `count == total`，**直接结束不写载荷**（注意解码端 `positions` 虽允许 `n == 0` 返回 `nil`，但调用方要求 `len(present) > 0`，`valid` 允许为空）。
  - 否则算一遍间距 `row - prev - 1` 的 varint 总字节 `bytes`：如果 `bytes < (total+7)/8`，写标记 `1` + 间距列表（稀疏省空间）；否则写标记 `0` + 位图（稠密省空间，末字节多余高位须为 0）。
- 解码端 `r.fields(n, depth)`（[compound_column_fields.go:115-166](../../tsdb/qvp/compound_column_fields.go#L115-L166)）：按字段循环还原出 `present`/`valid`/`values`，再把每个 `(id, value)` 拼回 `bodies[row]`，最后包上 `Cell{Kind: CellStruct, Text: string(bodies[i])}`。因为字段是按 `id` 升序遍历的，拼回每个 `bodies[row]` 时字段 ID 天然保持严格递增！

**易错点**：`num` 的上界校验写成 `min(len(r.data)/3, r.budget/3)`（[compound_column_fields.go:119](../../tsdb/qvp/compound_column_fields.go#L119)），因为哪怕一个字段最紧凑也要 `Δid(1B) + presentLen(1B) + validLen(1B) = 3B`。

---

### 13. [tsdb/qvp/archive/store.go](../../tsdb/qvp/archive/store.go)（217 行）

管理 `QVA1` 分区文件集合、追加边界、索引映射与物理删除。

`Store` 关键字段（[store.go:68-79](../../tsdb/qvp/archive/store.go#L68-L79)）：

| 字段 | 类型 | 谁修改 / 保护锁 | 存什么 |
| --- | --- | --- | --- |
| `dir`, `roll`, `minBody` | 不可变 | 初始化后只读 | 目录、默认滚文件阈值 `64 MiB`、合法正文最小长度 |
| `serial` | `uint64` | `mu` | 全局递增文件代号（`Name(pid, serial)` -> `p%d-%012d.qvp`） |
| `handles` | `archiveHandles` | 槽内 `RWMutex` | 32 读槽 + 8 写槽的 `os.File` 缓存池 |
| `active` | `map[uint64]*archiveFile` | `mu` | 每个分区当前可追加的活跃文件 |
| `files` | `map[string]*archiveFile` | `mu` | 磁盘上归属本 Store 的所有文件（path → 对象） |
| `index` | `map[Ref]Span` | `mu` | 所有未 `Retire` 的 extent 位置映射 |
| `sparse` | `map[uint64]map[string]struct{}` | `mu`（`SparsePartitions`除外） | 达到 50% 垃圾阈值的待搬家文件 |
| `pending` | `map[*archiveFile]struct{}` | `mu` | 已退休但删不掉（如 Windows 占锁）的文件，留待重试 |

关键函数：
- `Append(ref, img, fresh, durable)`（[store.go:118-158](../../tsdb/qvp/archive/store.go#L118-L158)）：
  1. 锁外先把 `QVA1` 32B 封套头 patch 到 `img` 的偏移 0。
  2. 持 `a.mu`，先调 `retryRemovals()` 顺手重试待删文件。
  3. 当 `fresh || f == nil || f.end+img.size > a.roll` 时新建文件（`a.serial++`，`O_CREATE|O_EXCL`）。
  4. 通过 `f.writer.use` 把 `img` 写到 `start = f.end`；若 `durable`，调 `fd.Sync()`，且若新建了文件再调 `disk.SyncDir(a.dir)`。
  5. 成功后才推进 `f.end`、`f.extents++`、更新 `index`/`files`/`active` 并返回 `Span{file: f, off: start+32, size: size}`。
- `Retire(ref)`（[store.go:168-189](../../tsdb/qvp/archive/store.go#L168-L189)）：删 `index[ref]`，`f.extents--`；只有 `f.extents == 0` 才调 `remove(f)`（先从 `active` 摘除、再 `drop` 读/写槽句柄、最后 `os.Remove` 并删 `files`）。失败了塞进 `pending` 并返回错误。
- `Close()`（[store.go:198-203](../../tsdb/qvp/archive/store.go#L198-L203)）：重试待删文件，然后关闭所有 40 个句柄槽。

**读这里最容易问号脸的代码**：
1. 注意 `Append` 的写失败分支（[store.go:147-150](../../tsdb/qvp/archive/store.go#L147-L150)）：写失败时它直接返回错误，没推进 `f.end`；如果进程不重启接着往同一个 `f` 追加，下次会用同一个 `start = f.end` 直接覆写刚才残缺的尾部；如果进程重启，则由 `recovery.go` 的 `Reconcile` 用 `Truncate` 裁掉。
2. `archiveFile.ReadAt`（[store.go:43-52](../../tsdb/qvp/archive/store.go#L43-L52)）：先试无阻塞 `f.reader.readIfOpen`，未命中再进 `f.reader.use(..., f.writer, ...)`，顺便把空闲写句柄“偷”过来复用。

---

### 14. [tsdb/qvp/archive/image.go](../../tsdb/qvp/archive/image.go)（79 行）

普通刷盘用暂存镜像，避免未算完目录和头校验的半成品直接污染共享 `.qvp`。

- 常量 `imageMemoryLimit = 4 << 20`（4 MiB，[image.go:9](../../tsdb/qvp/archive/image.go#L9)）。
- `newImage(dir)` 一开始就在内存里预留了前 `HeaderSize(32)` 字节（`size = 32`），所以紧接着 `partWriter` 的 `QVP2` 80B 占位头会写在偏移 32。
- `Write(p)` 只要没溢盘且 `size + len(p) <= 4 MiB` 就继续 `append(s.buf, p...)`；一旦超过阈值，立刻 `os.CreateTemp(s.dir, ".qv-extent-*.tmp")`，把已有 `s.buf` 写进临时文件并把 `s.buf` 置 `nil`，后续直写临时文件。
- `PatchHeader(p)` 写到偏移 `HeaderSize(32)`（QVP2 头）；内部 `patch(p, 0)` 留给 `Store.Append` 填 QVA1 封套。
- `appendTo(f, off)`：内存态一次 `f.WriteAt(s.buf, off)` 落盘；溢盘态用 `io.CopyN(io.NewOffsetWriter(f, off), io.NewSectionReader(s.spill, 0, s.size), s.size)` 搬运。
- `Close()`：关闭并删除临时文件 `.qv-extent-*.tmp`（内存态为空操作）。

---

### 15. [tsdb/qvp/archive/direct_writer.go](../../tsdb/qvp/archive/direct_writer.go)（185 行）

合并和稀疏搬迁专用直写器。它把大于 4 MiB 的合并输出“先写 `.tmp` 再整份拷贝进 `.qvp`”的双写干掉了，直接写到全新的 `p<pid>-<serial>.qvp`。

- 常量 `directWriteBufSize = 256 << 10`（256 KiB，[direct_writer.go:12](../../tsdb/qvp/archive/direct_writer.go#L12)）。
- **懒创建**：`NewDirectWriter` 不拿锁、不分配 `serial`、不开文件，只在内存留 `HeaderSize(32)` 预留头。如果合并最后发现全过期一行没写，直接 `Close()` 什么垃圾都不留。
- **溢缓冲建文件**：一旦写入字节使总长超过 256 KiB，才调 `openFile()`（短持 `Store.mu` 领 `serial`，**锁外** `O_CREATE|O_EXCL` 打开新文件），挂上 256 KiB `bufio.Writer`。
- `PatchHeader(p)`：内存态直接 `copy(w.buf[32:], p)`；文件态先 `bw.Flush()` 再 `f.WriteAt(p, 32)`。
- `Commit(durable, activate)`（[direct_writer.go:103-164](../../tsdb/qvp/archive/direct_writer.go#L103-L164)）严格按 6 步掉电安全顺序走：
  1. 内存态直接补封套、开文件、`f.Write(w.buf)`；文件态刷空 `bw` 并 `WriteAt(hdr, 0)` 补 `QVA1` 封套。
  2. `durable` 时 `w.f.Sync()`。
  3. 置空 `w.f`/`w.bw`，关闭临时写句柄 `f.Close()`（失败就删文件）。
  4. `durable` 时 `disk.SyncDir(w.store.dir)`（失败就删文件）。
  5. 短持 `Store.mu`，调 `retryRemovals()`，置 `af.end = w.size`、`af.extents = 1`，登记进 `index` 和 `files`。
  6. 只有 `activate == true` 才把 `af` 设为 `active[ref.Partition]`（分层合并 L1+ 和 `copyArchivePart` 传 `false`，防止后续 L0 小刷盘追加进大合并文件里钉死旧空间）；最后置 `committed = true`。
- `Close()`（[direct_writer.go:167-185](../../tsdb/qvp/archive/direct_writer.go#L167-L185)）：`committed == true` 时为空操作；未提交时先 `f.Close()` 再 `os.Remove(path)`（兼容 Windows 占用无法先删文件）。

---

### 16. [tsdb/qvp/archive/handles.go](../../tsdb/qvp/archive/handles.go)（96 行）

**先纠个容易产生的误解**：这个文件里**没有**整数引用计数 `refcount`，而是一个固定容量的槽位池：`readers [32]archiveHandle` + `writers [8]archiveHandle`（[handles.go:82-85](../../tsdb/qvp/archive/handles.go#L82-L85)），在 `Store.file` 里分别按 `serial % 32` 和 `serial % 8` 哈希映射。每个槽用一把 `sync.RWMutex` 保护单个 `*os.File`。

- `readIfOpen(path, p, off)`（[handles.go:52-62](../../tsdb/qvp/archive/handles.go#L52-L62)）：尝试 `TryRLock()`。抢到且文件名命中就直接并发 `ReadAt`，返回 `ok=true`（真实读错也原样返回，不会当成未命中吞掉！）；没抢到或未命中返回 `ok=false`，上层回退到 `use`。
- `use(path, flags, idleWriter, op)`（[handles.go:16-34](../../tsdb/qvp/archive/handles.go#L16-L34)）：加独占 `Lock`。若当前槽空着或打开的是别的文件（同余的另一个 `serial`），先 `closeLocked()`；如果有 `idleWriter`，调 `idleWriter.take(path)` 用 `TryLock()` 把空闲写槽里已打开的读写句柄移交给读槽，免一次 `open` 系统调用；还拿不到才 `os.OpenFile`。
- `drop(path)`（[handles.go:73-80](../../tsdb/qvp/archive/handles.go#L73-L80)）：加独占 `Lock` 关闭匹配文件。所以只要还有 goroutine 在 `readIfOpen` 或 `use` 里读这个文件，`drop` 就必须等读完才关 fd，不会一边读一边关。

**读这里最容易问号脸的代码**：
因为槽数是固定的 32 和 8，只要同时活跃的文件代号差 32（读）或 8（写），它们会碰撞到同一个槽，每次交替访问就会触发关旧文件开新文件。这也是为什么 `archive` 默认每 64 MiB 才滚动一个新文件、尽量减少同时活跃 `.qvp` 数量的物理原因。

---

### 17. [tsdb/qvp/archive/lifetime.go](../../tsdb/qvp/archive/lifetime.go)（64 行）

管文件封口和“半空”稀疏文件识别。上层调用方是 `engine/table_merge.go`、`engine/table_recovery.go` 和 `engine/table_archive.go`。

- `Seal(pid, path)`（[lifetime.go:5-11](../../tsdb/qvp/archive/lifetime.go#L5-L11)）：合并开始读前调用。只当 `a.active[pid]` 正好还是 `path` 时才删掉它，停止继续追加（不会误拆已经换代的新文件）。
- `Obsolete(ref)`（[lifetime.go:15-23](../../tsdb/qvp/archive/lifetime.go#L15-L23)）：已提交淘汰一个输入 part 时调用（此时旧快照 pin 还在，`index[ref]` 肯定还在）。累加 `f.dead += HeaderSize + s.size` 后调 `consider(f)`。
- `consider(f)`（[lifetime.go:25-37](../../tsdb/qvp/archive/lifetime.go#L25-L37)）：触发搬迁的阈值写成 `f.dead >= f.end-f.dead && f.dead < f.end`，等价于 **已死字节 >= 存活字节（即垃圾 >= 50%）且不是全死**。如果已经全死（`f.dead == f.end`），直接从 `sparse` 摘除——等所有读者退出自然 `Retire` 整删就行，不必白拷贝。
- `SparsePartitions()`（[lifetime.go:41-47](../../tsdb/qvp/archive/lifetime.go#L41-L47)）：**注意它没加 `a.mu` 锁**，只在打开阶段回放前、worker 还没启动时调用。
- `TakeSparse(pid)`（[lifetime.go:51-64](../../tsdb/qvp/archive/lifetime.go#L51-L64)）：加锁弹出一个待搬迁文件并从 `sparse` 摘掉，返回 `(path, f.dead)`；锁里不做任何 I/O。如果这次搬迁失败（如 `ENOSPC`），下次重新打开表扫描时会重新发现它。

---

### 18. [tsdb/qvp/archive/recovery.go](../../tsdb/qvp/archive/recovery.go)（132 行）

表打开时的三段恢复逻辑：`Discover` → 上层校验清单与 `Missing` → `Reconcile`。

- `ParseName(name)`（[recovery.go:13-21](../../tsdb/qvp/archive/recovery.go#L13-L21)）：按 `-` 切开检查 `p<pid>-<serial>.qvp`，最后**强制反向比对 `name == Name(pid, serial)`**，确保 `p01-000000000001.qvp` 或 `p1-1.qvp` 这类非规范名字不会被误认。
- `Discover(live)`（[recovery.go:25-43](../../tsdb/qvp/archive/recovery.go#L25-L43)）：**只读扫描**（绝不先删或截断！因为万一清单本身有问题，损坏封套后面的已提交数据区还要留着证据）。遍历目录更新 `a.serial = max(a.serial, serial)` 并逐文件调 `scan`。
- `scan(f, live)`（[recovery.go:45-81](../../tsdb/qvp/archive/recovery.go#L45-L81)）：从偏移 0 顺序读 32B `QVA1` 头。遇到 magic 不对、CRC 不对、`ref.Partition != f.pid`、`size < a.minBody`、`size > f.end-off-32` 任一情况直接 `break`。命中的 `live` ref 登记到 `a.index`（同 ref 出现两次直接报错）。扫完置 `f.broken = off != f.end, f.brokenAt = off`。
- `Missing(ref)`（[recovery.go:85-92](../../tsdb/qvp/archive/recovery.go#L85-L92)）：上层核对清单发现某个必备 extent 没扫到时调用。若该分区有 `f.broken == true` 的文件就报带损坏文件名和偏移的错误，否则返 `os.ErrNotExist`。
- `Reconcile(live)`（[recovery.go:96-132](../../tsdb/qvp/archive/recovery.go#L96-L132)）：
  1. 清掉不在 `live` 里的 `index` 项；统计每个文件的最高有效末尾 `ends[f]`、`extents` 个数和活字节总和 `used[f]`。
  2. `end == 0` 的文件（全是废 extent 或空文件）：直接 `a.remove(f)` 删除。
  3. `f.end != end`：调用 `os.Truncate(f.path, end)` 裁掉**末尾**的半截或废弃数据。
  4. 计算 `f.dead = end - used[f]`：只要 `f.dead > 0`（文件**中部**有空洞！），调 `consider(f)` 且**直接 `continue`，不选它当活跃追加目标**。
  5. 只有 `f.dead == 0` 的干净文件里，取 `serial` 最大者设为 `a.active[f.pid]`。

**读这里最容易问号脸的代码**：
1. `Missing()` 和 `Discover()`/`Reconcile()` 一样，都不加 `a.mu`（依赖表打开的单线程阶段）；而且 `Missing()` 遍历无序 map `a.files`，如果同分区有两个损坏文件，报错只会打印撞到的第一个。
2. `Reconcile()` 不会对文件中部的空洞做压缩挪动——只 `Truncate` 尾巴。如果中部空洞不足 50%，它既不能被追加、也不进 `sparse`，就安安静静等里面剩下的活 extent 以后合并淘汰或随分区过期整文件删掉。

---

## 四、合上代码自测

1. **问**：如果某个普通行组的第一条 run 恰好 `ts[0] == 0`，解码器会把它误判成短行组吗？为什么？
   - **答**：不会。`IsShort(raw)` 检查 `len(raw) >= 2 && raw[0] == 0 && raw[1] == 0`。普通组 `base=0` 时第 0 字节是 `0x00`，但第 1 字节是 `rows` 的 `uvarint`；普通组禁止 0 行，所以第 1 字节一定非零。

2. **问**：`Store.Append` 往一个已有文件追加时写了一半磁盘报错（进程还没崩），`archiveFile.end` 变了吗？如果进程崩了重启呢？
   - **答**：没崩时 `f.end` 没推进（只在写成功并 `Sync` 后才加 `img.size`），后续追加会从原 `f.end` 直接覆盖残缺尾；重启后由 `Discover` 标出 `broken=true`，再经 `Reconcile` 调用 `os.Truncate(f.path, end)` 截回最后一个有效 `live` extent 末尾。

3. **问**：为什么 `DirectWriter.Commit` 接收一个 `activate` 参数，并且分层合并（L1+）和稀疏搬迁都传 `false`？
   - **答**：`activate=true` 会把新文件放进 `Store.active[pid]`，让后续 L0 小刷盘继续往里追加。大合并文件寿命长，如果混进短命 L0，L0 淘汰后会在文件里留下空洞，拖着整文件没法 `Retire` 删除。

4. **问**：`QCX1` 复合列在编码一个 `Structure` run 时，遇到什么情况会放弃列式改写成 `0xff`（`packedCells`）？放弃后还能保证读出来么？
   - **答**：列式编码中途超过 `room` 预算、嵌套深度达到 `maxColumnarDepth(32)`、单行宽对象估算最小字节超剩余帧容量、或者编码完总长大于 `b.limit`。放弃后回退到 `0xff` + 逐行原始规范 `Cell` 字节并用 `ValidatePackedTree` 校验深度 `<= 4999`；如果连兜底都超 `b.limit` 就返回错误拒绝封入该帧。

5. **问**：`archiveFile.dead` 刚好等于文件总长 `f.end`（也就是 100% 都是死字节）时，`consider(f)` 会把它加进 `sparse` 搬迁队列吗？
   - **答**：不会。条件是 `f.dead >= f.end-f.dead && f.dead < f.end`。全死文件没有任何活 extent 需要拷贝，反而还会主动从 `sparse` 移出，等旧快照释放完调用 `Retire` 让 `f.extents` 归零后直接 `os.Remove`。
