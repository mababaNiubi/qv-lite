# 07 值编码：QVC 与 QCX1

[上一章：分区文件格式](06-part-file-format.md) · [返回索引](README.md) · 下一章：[查询路径](08-read-path.md)

分区文件的时间列和目录在第 06 章已经讲完；本章只看“一个 run 的值列”怎样变成字节，以及复合类型怎样把结构拆成子列。完整的 QVC 组方式表和逐字节样例在 [internal/columncodec/FORMAT.md](../../internal/columncodec/FORMAT.md)，本章讲本引擎如何选用它、边界在哪里。

相关源码：`internal/columncodec/codec.go`、`frame_ticks.go`、`frame_scale.go`、`float.go`、`numbers.go`、`states.go`；`tsdbv2/value_column.go`、`compound_column.go`、`compound_column_fields.go`、`compound_cell.go`。

## 1. 值列在文件中的位置

```text
QVP2 正文
  └─ 帧
      └─ 行组
          ├─ run 表：每 run 的 sid/行数/时间偏移/长度/值长度
          ├─ 时间向量区
          └─ 值区：每个 run 一条完整的 QVC（或 QCX1）
```

每个 run 的值列是独立编码单元：

- 行数等于 run 的行数，最多 4096（合并）或 512（普通刷出）；
- 时间戳不进入 QVC，读端按 run 的时间块逐行对应；
- 值列内部可以再分 tile，tile 是选表示的单位，通常 512 或 4096 行；
- 一个 run 的 QVC 可以跨多个 tile，每个 tile 有自己的方式号。

## 2. QVC 块头

`appendColumnHeader`（[codec.go:200](../../internal/columncodec/codec.go#L200)）：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `QVC\x01` |
| 4 | 1 | kind | `1=Float64, 2=Int64, 3=Bool, 4=String` |
| 5 | 1 | flags | bit0=1 表示有有效位图 |
| 6 | varint | rows | 总行数，最多 65536 |
| ... | varint | tileRows | 每个 tile 的最大行数，1..4096 |
| ... | bytes | validity | 仅 flags bit0；长度 `ceil(rows/8)`，1 表示有值 |

随后是 `ceil(rows/tileRows)` 个 tile，每个 tile 以 1 B 方式号开头。读端按方式号解码本 tile 的有效值，再按有效位图放回物理行；缺测行的 `Words` 为 0、`Text` 为空串。

`Words` 的语义：

| kind | Words 内容 |
|---|---|
| Float64 | `math.Float64bits(v)` |
| Int64 | `uint64(int64(v))`，即二进制补码 |
| Bool | 0 或 1 |
| String | 不使用 `Words`，值在 `Text` |

`DecodeRows(data, expected)` 在分配输出前核对行数，防止损坏的长度字段造成大分配。

## 3. 本引擎如何选择 QVC 选项

`openPartStore`（[part_store.go:32](../../tsdbv2/part_store.go#L32)）为 Float 表设置：

```go
valueOptions = columncodec.Options{
    Strategy: columncodec.FrameTicks,
    Decimal:  opts.FloatPrecision > 0,
    Places:   uint8(opts.FloatPrecision),
}
```

- Int/Bool/String 使用 `Options{}`（`Auto`）。
- Unknown/Structure 的每个标量子列也使用 `Options{}`；复合列的整体布局由 `QCX1` 负责。
- `partWriter.newWriter` 只给 Float64 装上 `valueOptions`，其他类型留空。

### 3.1 Float 的 `FrameTicks`

`FrameTicks`（方式号 `0x19`）针对“同一个 Zstd 帧里多条序列”设计：它把值转成十进制整数刻度，并尽量让相邻序列的字节布局对齐，便于外层压缩。选型顺序（[frame_ticks.go:46](../../internal/columncodec/frame_ticks.go#L46)）：

```text
有精度提示（Decimal=true）：
    先按指定 Places 试 appendFrameTicks
    失败再试 Binary32Decimal（传感器先转 Float32 再扩宽）
无精度提示：
    少于 4 个有效值 → 放弃 FrameTicks，回到 Auto
    否则取首、1/3、2/3、末四个样本，试 Places=0..7
    若样本能按 Float32 扩宽还原 → Binary32Decimal
    否则按选中的 Places 走 FrameTicks
```

无论哪条路径，写端都用**原始 64 位逐值核对**；样本只用于提出候选，不决定正确性。`appendFrameTicks` 内部的布局（[frame_ticks.go:69](../../internal/columncodec/frame_ticks.go#L69)）：

| 布局 | 含义 |
|---:|---|
| 0 | 固定步长：首刻度 + 一个 varint 步长 |
| 1 / 2 | 后续每行一位，加一/减一 |
| 3 | 每行一个 ZigZag 字节差（−128..127） |
| 4 / 5 | 全组共享基数 + 每行 1 B/2 B 无符号偏移 |
| 6 / 7 | 周期性加减：首次变化行 + 间隔 |

布局字节最高位 `0x80` 表示首刻度用 int16 存；偏移布局（4/5）的首刻度始终用 varint，其余布局不置高位时也用 varint。`FrameTicks` 在 tile 内是“全组统一刻度 + 少量布局”，不是逐值写浮点。

如果 `FrameTicks` 无法精确表示（例如某行不在刻度上），`Strategy` 仍是 `FrameTicks` 时会回退到 `Auto` 的通用浮点路径：

- 有精度提示：试“只记变化位置”、整数刻度、高位 XOR + 原尾数修正、XDMI 尾数；
- 无精度提示：抽样相邻 XOR 位宽，必要时直存原始 8 B；否则比较 XOR/预测表示和原始大小；
- 常量、全零等由 `appendWords` 的更早分支处理。

`AdaptiveFrameTicks` 是显式对照选项：`FrameTicks` 失败后再抽样决定是否试 `Binary32Rows`/`TickRepairs`；本引擎的表写入器没有启用它。

### 3.2 Int

`Auto` 的整数路径（`numbers.go`）：

```text
全常量 → 方式 0x02
少量状态（≤32）→ 状态编号或连续段（0x03/0x04）
小增量（0..3 且有变化）→ 位平面（0x0f）或带例外（0x10）
一般整数 → 在相邻差、二阶差、组内偏移中按三个短窗口估成本
          → 方式 0x06 + 预测号 0x00/0x01/0x02
都不划算 → 原始 8 B（0x00）或按字节平面（0x01）
```

Int 的 64 位补码直接作为 `Words`；回绕、复位、大跳变都能逐值还原，因为每个残差/例外都有明确位置。

### 3.3 Bool

`Auto` 对 Bool：

- 全相同 → 常量；
- 否则比较“每行一位”（方式 `0x05`）和“连续段状态”（`0x04`）的字节数，取小者。

### 3.4 String

`Auto` 对 String：

- 全部原文较短 → 逐行长度 + 字节（`0x0b`）；
- 重复词多 → 建表（最多 32 项）后逐行编号（`0x0c`）或按连续段（`0x0d`）；
- 写端比较实际字节，不按“是否像枚举”猜。

单值上限 `MaxTextBytes = 64 KiB`；超过在写入/刷出时报错。

## 4. QCX1：Unknown 与 Structure

复合列不把整个对象当不可解释的字节；它按类型/字段拆成子列，子列再用 QVC 编码。

### 4.1 规范行（cell）

WAL、内存表和 `QCX1` 的 packed 回退都用同一种规范行：一个根 cell，后面是字段列表（仅 struct）。

| tag | 类型 | 载荷 |
|---:|---|---|
| 0 | null | 无 |
| 1 | int | 8 B 小端补码 |
| 2 | uint | 8 B 小端 |
| 3 | float | 8 B IEEE；NaN/Inf 在复合列中拒绝 |
| 4 | bool | 1 B，0/1 |
| 5 | string | 原始字节，≤64 KiB |
| 6 | struct | 字段列表 |

字段列表（struct body）：每个字段 `uvarint id | uvarint cellSize | cell`，id 在对象内严格递增（从 1 开始），缺字段就是没有这个 id；显式 null 是 tag 0。

- `packedCellSize`：int/uint/float 9 B，bool 2 B，string/struct `1+len`，null 1 B。
- Unknown 的根 cell 必须是标量（int/uint/float/bool/string）；Structure 的根必须是 struct。
- `MaxStructureBytes = 128 KiB`，`MaxTextBytes = 64 KiB`；`payloadLimit` 对 dynamic 是 `MaxTextBytes+1+10`，对 structure 是 `MaxStructureBytes`。

### 4.2 列式布局

`appendCompound`（[compound_column.go:44](../../tsdbv2/compound_column.go#L44)）写：

```text
"QCX1" | uvarint totalCanonicalBytes | node
```

`totalCanonicalBytes` 是本 run 所有根 cell 的规范字节总和，用于限制解码分配。`node`：

```text
全部同类型：
    tag u8                         // 0..6
    该类型的 lane

混合类型：
    0xfe
    ceil(n/2) 个 tag 字节           // 每字节两个 4 bit tag，低半字节在前
    按 tag 0..15 升序写每个非空 lane

标量 lane：
    u32 length | 一个完整 QVC（kind 由 tag 映射）

结构 lane：
    uvarint 字段数
    每个字段：
        uvarint id 差（相对上一字段）
        present positions（该字段在父行中出现的位置）
        valid positions（出现位置中非 null 的位置）
        若非空：对非空值递归写 node
```

类型映射：int/uint → QVC Int64，float → QVC Float64，bool → QVC Bool，string → QVC String。null 不占标量子列，只通过字段的 valid positions 表示。

### 4.3 位置编码

`appendRowPositions`（[compound_column_fields.go:174](../../tsdbv2/compound_column_fields.go#L174)）：

```text
uvarint count
if count == 0 || count == total: 结束（全无/全有，位置隐含）
else:
    marker u8
    0: 位图 ceil(total/8) 字节
    1: count 个行距（varint，从 -1 开始）
```

写端计算两种布局的字节数，选较小的；读端按 marker 解码，并核对 `count` 与实际置位数一致。

### 4.4 packed 回退

如果列式递归超过可用帧空间，或嵌套深度达到 `maxColumnarDepth = 32`，`appendCompound` 改用：

```text
0xff
每行：uvarint len | 规范根 cell 字节
```

回退仍然是逐行可逆的；`decodeCompound` 会重新校验根类型、每行长度和 packed 树结构。这样极深/极宽的结构不会因为字段头过多把帧撑爆，但会失去子列共享。

### 4.5 嵌套与互递归

- `compoundBuilder.fields` 对一个字段收集所有行的出现位置和非空值，再递归 `node` 编码非空值。
- `compoundReader.fields` 按字段重建每个父行的 struct body；嵌套字段的位置相对于其父节点，时间仍沿用 run 的同一组时间戳。
- 一个字段的所有子值共享父 run 的行数上限；解码预算按 `totalCanonicalBytes` 扣减，防止“短字典膨胀成大量行”。

### 4.6 例子

三个结构点：`{}`、`{"running":null}`、`{"running":false}`，`running` 的字段 ID 为 1：

```text
根节点：tag 6（struct），n=3
字段 1：present = [1,2]（第 0 行没有该字段）
        valid   = [1]  （present 的第 0 个是 null，第 1 个是 false）
        子节点：tag 4（bool），QVC Bool = [0]
```

读端：

- 第 0 行 → 空 struct；
- 第 1 行 → 字段 1 存在但非 valid → null；
- 第 2 行 → 字段 1 = false。

## 5. 解码路径

`decodeDenseColumn`（[value_column.go:51](../../tsdbv2/value_column.go#L51)）：

```text
kind 是 compound → decodeCompound
否则 → columncodec.DecodeRows(payload, rows)
        校验 Kind 与表期望一致、Valid == nil（QVP 里值列总是稠密）
        String 再检查每个值 ≤ MaxTextBytes
```

QVC 内部任何截断、非法方式、tile 行数不符、未消费字节都会变成 `columncodec.ErrFormat`，再包装为 `errCorrupt`；复合列额外核对预算和根类型。

## 6. 不变量

1. 每个 run 的值列行数等于该 run 的行数；时间块和值列一一对应。
2. QVC 的 kind 必须等于表的物理类型（或复合列的子类型映射）；读端在 `decodeDenseColumn` 统一校验。
3. tile 的方式号由写端记录，读端不重新选型；新增方式只需新编号，不升 QVC 版本。
4. Float 的十进制刻度路径必须逐值位级还原；`FrameTicks` 的样本只提议，全组验证决定采用。
5. `QCX1` 的 `totalCanonicalBytes` 是解码预算上限；任何字段/行重建都不能超过它。
6. 结构字段 ID 在对象内严格递增；字段顺序即 schema 中的稳定编号，新增字段只能追加。
7. 复合列中 Float 的 NaN/Inf 被拒绝；`FloatTable` 的 `Point` 入口允许它们并按原始位存，`ValueTable` 的 Float 路径则在写入边界拒绝。

下一章从读端看这些结构：查询如何用快照、目录和帧缓存把字节变成点。
