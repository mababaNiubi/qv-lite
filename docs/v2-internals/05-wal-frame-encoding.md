# 05 WAL 帧编码

[上一章：内存表](04-memtable.md) · [返回索引](README.md) · 下一章：[分区文件格式](06-part-file-format.md)

WAL 帧的任务是**在写入路径上一次扫描完成编码**，供崩溃回放使用；它不是为查询随机访问设计的。因此它按到达顺序存行、不排序、不建目录、不做跨序列分组，只把同块的序列差、时间和值压成列。查询读的是第 06/07 章的 QVP+QVC。

相关源码：`frame.go`（浮点列式）、`scalar_ingest.go`（Int/Bool）、`text_ingest.go`（String/复合）、`shared_table.go`（共享记录组装）。

## 1. 两种帧头

| 场景 | 帧头 | 后接内容 |
|---|---|---|
| 共享 WAL 载荷内 | `u32 columnsLen`（4 B） | 列内容 |
| 独立浮点 WAL | `u32 n` + `u32 crc` + `u8 type` + `u64 seq`（17 B） | 列内容 |
| type 1（旧式） | 同上 | `base varint | runs uvarint | [sidDelta, rows, timeBlock, floatBlock]...` |

本章只讲 columnar/共享格式的列内容。type 1 的 `decodeFramePayload` 见 [wal.go:57](../../tsdbv2/wal.go#L57)，只用于读旧目录。

## 2. 浮点列式帧

`appendColumns`（[frame.go:158](../../tsdbv2/frame.go#L158)）按以下顺序写：

```text
base        varint        // 本帧第一行的时间戳，ZigZag
rows        uvarint       // 行数，必须 >0
flags       u8            // colTimeSame(1) | colScaled(2) | colRaw(4)
[scale]     u8            // 仅当 colScaled
sid deltas  varint × rows // 相对上一行的 sid（第一行相对 0）
[time deltas varint × rows]  // 除非 colTimeSame
[raw bitmap  8 B × ceil(rows/64)] // 仅当 scaled 和 raw 同时存在
[scaled vals varint × scaledRows] // 仅当 colScaled
[raw vals    8 B × rawRows]       // 仅当 colRaw
```

### 2.1 base 与时间列

- `base` 是帧的第一行时间戳；每行存 `ts - base` 的 ZigZag varint。
- 如果所有行时间都等于 base（`f.time.n == 0`），写 `colTimeSame`，时间列整列省略。
- 第一次出现非零差时，`addCoordinates` 会把之前各行的隐式零补成真实字节：

```go
if f.time.n == 0 {
    f.time.room(f.rows)
    clear(f.time.b[:f.rows])
    f.time.n = f.rows
}
f.time.varint(d)
```

这样解码端只需按 flags 判断“有没有时间列”，不需要逐行猜；代价是同一帧里如果先出现若干相同时间、再出现一个不同时间，前面那些零会补写出来。

### 2.2 sid 列

每行写 `sid - prevSid` 的 ZigZag varint，`prev` 从 0 开始。同一序列连续写点时差值为 0，只占 1 B；多序列交错时差值通常也小。解码端按行累加，得到到达顺序的 sid 序列。

### 2.3 缩放值

`roundValue`（[frame.go:40](../../tsdbv2/frame.go#L40)）在 worker 里决定每个值能否缩放：

```go
r := math.Round(v * 10^precision)
if r >= -2^53 && r < 2^53 {
    rounded = r / 10^precision
    if rounded == 0 && math.Signbit(rounded) { return rounded, 0, false } // 负零
    return rounded, int64(r), true
}
return v, 0, false
```

- 只有 `FloatPrecision > 0` 才乘倍率；精度为 0 时全部走原始位。
- 缩放值必须是 `[-2^53, 2^53)` 内的整数，保证 `float64(int64)` 能精确还原；超出、NaN/Inf、负零走原始位。
- 共享 WAL 的 scale 字段只有 1 B，且历史读端只接受 `0..7`。表精度 8–19 时，`walScaleFits=false`：内存表仍存**量化后**的 Float64 值，但 WAL 帧把它当原始 8 B 写（`scaled && walScaleFits` 为 false），回放得到同一个量化值。

### 2.4 原始值与混合位图

- 只有缩放值时：`flags=colScaled`，没有位图，所有行按顺序读 varint。
- 只有原始值时：`flags=colRaw`，没有位图，所有行读 8 B。
- 两者都有：额外写 `ceil(rows/64)` 个 u64 小端位图，**置位表示该行是原始值**；位图之后先写所有缩放值，再写所有原始值。

位图按 64 行一个字，`f.mask[f.rows>>6] |= 1 << (f.rows&63)`。解码时 `raw(i)` 只查位图；未使用的末位不参与判断。

### 2.5 解码校验

`decodeFrameColumns`（[frame.go:191](../../tsdbv2/frame.go#L191)）逐项检查：

- base/rows 的 varint 合法，`rows > 0` 且 `rows <= len(b)`（每行至少 1 B 的 sid 差）；
- flags 没有未知位，且至少有一个值区；
- scale 存在且 `<= 7`；
- sid 累加不越界（解码端用 `uint32(int64(prev)+d)`，写端保证正常范围）；
- 时间差个数正确；
- 混合位图长度足够；
- 缩放/原始值个数与行数匹配；
- 最后没有剩余字节。

任何一条不满足都返回 `errCorrupt`，由恢复层决定是尾部撕裂（可截断）还是中间损坏（拒绝打开）。

## 3. 标量帧（Int / Bool）

`appendScalarBatch`（[scalar_ingest.go:65](../../tsdbv2/scalar_ingest.go#L65)）复用浮点的坐标列，值区替换：

```text
u32 length
u8  kind          // Int64=2, Bool=3
u8  flags         // 只允许 colTimeSame(1)
varint base
uvarint rows
varint sid deltas × rows
[time deltas]     // 除非 colTimeSame
值区：
  Int64:  varint(int64(word)) × rows      // 绝对值，不是差值
  Bool:   ceil(rows/8) 字节位图，LSB 优先
```

- Int 用 ZigZag varint 存每个 64 位补码值；小正数 1 B，负数和小绝对值也短。
- Bool 每行一位，`1` 为 true；末字节未用位必须为 0（`readScalarHeader` 之后 `decodeScalarFrame` 检查）。
- `base` 必须非负（解码端检查），因为写入层已拒绝负时间戳；0 是合法起点。
- 标量帧没有 raw/scaled 标志，也没有位图以外的值区选择；类型由 `kind` 字节决定。

## 4. 文本/复合帧

`appendTextBatch`（[text_ingest.go:67](../../tsdbv2/text_ingest.go#L67)）同样写 `appendScalarHeader`，值区逐行：

```text
uvarint len | len bytes   × rows
```

- String 表：`len` 是 UTF-8 字节数，最大 `MaxTextBytes = 64 KiB`。
- Unknown/Structure：`len` 是规范 `QCX1` 行字节数；写入前已由 `compoundEncoder.pack` 校验并规范化。
- 行里的 `word` 是 `memtable.wtexts` 的下标；WAL 帧不写下标，只按行顺序写值，回放时重新分配 `wtexts`。

## 5. 共享记录组装

`appendShared`（[shared_table.go:125](../../tsdbv2/shared_table.go#L125)）把当前块的帧和新声明拼进 `walBuf`：

```text
[frame 0 length][frame 0 columns]
[frame 1 length][frame 1 columns]
...
[sid | nameLen | name] × 新序列
[u32 declarations length]
```

- 帧长度写在各帧前面；声明区长度写在最后，恢复时从后往前切。
- 声明顺序必须等于 `nextDeclared` 递增；否则 worker 失败（说明准入/处理顺序不一致）。
- 一个块的所有帧共用一条记录；记录头加 `TableID`/`Schema`，所以帧内不再重复表信息。
- 超过 `2^32-1-21` 的载荷直接报错；正常块远小于此。

## 6. 逐字节算例

沿用第 03 章的三行：

```text
sid 0,1,1；ts 1000,1010,1020；值 21.25,21.26,21.27；精度 2
```

浮点列内容：

```text
base         d0 0f                     // 1000 ZigZag
rows         03
flags        02                        // colScaled
scale        02
sid deltas   00 02 00                  // 0, +1, 0
time deltas  00 14 28                  // 0, +10, +20
scaled vals  9a 21  9c 21  9e 21       // 2125, 2126, 2127
```

共 17 B。放进共享载荷：

```text
11 00 00 00                            // 帧长 17
[d0 0f 03 02 02 00 02 00 00 14 28 9a 21 9c 21 9e 21]
00 00 00 00                            // 声明区长度 0
```

载荷 25 B；记录 29 + 25 = 54 B。若这是该序列第一次出现，声明区增加（`pump-01` 共 7 B）：

```text
00 00 00 00  07 00 00 00  70 75 6d 70 2d 30 31   // sid=0, len=7, "pump-01"
0f 00 00 00                                       // 声明区长度 15
```

记录变为 29 + 21 + 15 + 4 = 69 B。

如果值是 `21.25, -0.0, NaN`：

- `21.25` 缩放成功；
- `-0.0` 和 NaN 走原始值；
- flags = `colScaled|colRaw`，写 8 B 位图（两位置位），然后一个缩放 varint、两个 8 B 原始值。

## 7. 与 QVP 编码的差别

| 维度 | WAL 帧 | QVP 行组 |
|---|---|---|
| 顺序 | 到达顺序，按块 | 刷出时按 `(sid, ts)` 排序 |
| 单位 | 一个块的所有行，可多序列交错 | 一个行组、每个序列一个 run |
| 时间 | 相对 base 的逐行差，最多省到“全部相同” | 每个 run 独立时间块，支持等间隔 RLE/单点 |
| 值 | 缩放整数或原始 8 B，一次扫描 | 每 run 一条 QVC，按 tile 选十几种表示 |
| 索引 | 无 | 数据区目录 + 行组目录 + run 表 |
| 压缩 | 无（依赖 OS/设备） | 外层 Zstd 帧 + QVC 内部编码 |
| 目的 | 崩溃回放，低延迟 | 查询/合并，长期存储 |

因此不能用 WAL 的字节数推断最终整库大小；WAL 只是“未刷出点”的临时载体，刷出并推进检查点后会被回收。

## 8. 不变量与边界

1. 一帧内 `rows` 与 sid/时间/值区的项数严格一致；解码端任何多余字节都算损坏。
2. `colTimeSame` 时不应有时间列；`colScaled`/`colRaw` 至少有一个。
3. 混合位图的位数按 `rows` 计，末字未用位可为任意值，但未用行不能参与解码。
4. 缩放值的 scale 在共享 WAL 中只能是 `0..7`；更高精度用原始位。
5. 共享记录中的帧必须全部属于记录头声明的 `TableID` 和 `Schema`。
6. 声明区只包含本记录中首次出现的 sid；已声明的 sid 不重复写名称。

下一章进入刷出后的持久格式：QVA1 容器、QVP2 正文、目录、帧和行组。
