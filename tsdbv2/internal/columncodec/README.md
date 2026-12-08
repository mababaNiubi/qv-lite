# QVC 时序值列编解码

`tsdbv2/internal/columncodec` 把一个测点按采样顺序排列的值写成 QVC，读回时恢复每个有效值的原始位和缺测位置。时间戳由上层按行对应。

**读格式先从电网频率样例入手。** 6 个连续读数从 `50.013` 变到 `49.952 Hz`。QVC 写下首个毫赫兹读数 `50013`，接着只用 5 个字节表示五次不等幅的下降。加上块头、方式和计数，一共 28 字节。可以对着样例从第一个字节一直算回最后一个读数。[QVC v1 编码文档与逐字节样例](FORMAT.md#1-跟着一段真实电网频率读-qvc)

```text
一列值 + 有效位图 ──按原行号分组──► 组内只取有效值 ──按值的规律编码──► QVC
                                                                 │
原行序、原值、缺测位置 ◄──按位图归位── 各组有效值 ◄──按组内方式解码──┘
```

## 怎么调用

```go
func frequencyRoundTrip() (columncodec.Column, error) {
    c := columncodec.Column{Kind: columncodec.Float64, Words: []uint64{
        math.Float64bits(50.013), math.Float64bits(49.997), math.Float64bits(49.977),
        math.Float64bits(49.964), math.Float64bits(49.957), math.Float64bits(49.952),
    }}
    payload, err := columncodec.Encode(c, columncodec.Options{Decimal: true, Places: 3})
    if err != nil {
        return columncodec.Column{}, err
    }
    return columncodec.Decode(payload)
}
```

| 输入或用途 | 接口与约定 |
| --- | --- |
| 连续写许多列 | 每个并发写入方复用一个 `columncodec.Encoder`，调用 `enc.Append(dst, c, options)`。返回值包含原有 `dst` 前缀和本次追加的一个完整 QVC。 |
| 已有带符号整数刻度 | `enc.AppendDecimalTicks(dst, ticks, places)` 接受 `uint64(int64(q))`。读回为 `float64(int64(q)) / 10^places`。要保留负零或上游 Float64 的细微偏差，用 `Append` 传原始位。 |
| 读一个完整 QVC | `columncodec.Decode(payload)`。上层还保存了行数时，用 `columncodec.DecodeRows(payload, rows)` 在分配输出前核对。 |
| 保存独立压缩记录 | 将 QVC 交给 `internal/valuecompress`。已有段文件组帧时也可直接接收 QVC。[二阶段包与调用示例](../../../internal/valuecompress/README.md) |

`Words` 存 Float64 原始位、Int64 的二进制表示或布尔值 0/1。字符串放在 `Text`。`Valid == nil` 表示全列有效。传入位图时，1 表示有值，0 表示缺测。每列最多 65,536 行，QVC 上限 64 MiB。[输入类型与边界](codec.go)

## 默认怎样判断数据特性

`Options{}` 使用 `Auto`。默认每 512 行一组。超过 512 行、没有提供缺测位图且满足少变化浮点或小增量整数条件时，可以扩大到 4,096 行。下表是写端的判断，读端按实际写进每组的方式编号还原。[块头与分组](FORMAT.md#2-块头分组和缺测) · [全部方式的字段顺序](FORMAT.md#5-组方式编号速查)

| 当前组的值 | 编码依据 |
| --- | --- |
| 数值完全相同，或状态重复 | 数值常量写一次。开关比较位图与连续段。对少量整数状态或重复字符串计算字典、逐行编号和连续段的字节数。 |
| 整数增量小或有趋势 | 至少 32 个值、增量都在 0～3 且大小有变化时，每步写一或两位。一般整数会比较三个短窗口里的相邻差、二阶差、距组内基值的偏移，用选中的算法算整组。 |
| 指定小数位的浮点 | 少变化时先试记录变化位置，再试把每个值乘倍率转成整数。用原始 64 位验证能否还原。给出非零小数位时还可拆开高位和尾数，为少量偏离的行写原尾数。 |
| 浮点保留完整位模式 | 让相邻值做 XOR，相同位变成零。抽样中至少半数 XOR 仍需 54 位以上，或不足四个有效值时走直存。其余情况比较编码和直存的实际一阶段长度。 |

调用方已知等间隔周期、采样经过 Float32 或均值等信息时，可以显式启用相应策略。`TickRepairs` 的作用是一边编码参考整数，一边保存偏离参考值的**精确位差**。在格式文档的例子里，16 个值只需修正第 4 个。[带精度偏差的算例](FORMAT.md#刻度外的一行怎样精确还原)

## 验证与存储接入

在仓库根目录运行 `go test ./tsdbv2/internal/columncodec -run '^TestQVCFormatExamples$' -v -count=1` 可以逐例打印字节，并用文档中的字节解码。运行 `go test ./tsdbv2/internal/columncodec -count=1` 可覆盖完整的一阶段测试。[样例输入与断言](format_test.go)

接入段文件或独立值流时，按容器选择帧的所有者，并在重开后核对查询可见值。[存储接入指南](../../../docs/encoding/README.md) · [固定数据与复测命令](../../../cmd/tscompressbench/README.md) · [研究记录索引](../../../docs/encoding/archive/README.md)
