# 时序值列编码接入指南

开发 V2 存储引擎时，可先读[分区文件与列编码](../v2/encoding.md)，查看托管浮点、定型标量、动态值和固定结构在整份分区文件中的位置。下文保留独立浮点后端的接入例子。

要把一列读数写进存储，先确定**查询应当读回哪个值，以及压缩帧由谁来写**。QVC 负责把一列值编码并逐位还原。有精度设置的存储先确定查询可见值，再把这些值交给 QVC。段文件已有自己的压缩帧时，直接交付 QVC 字节。需要独立保存一条值记录时，使用 `valuecompress`。

| 你要做的事 | 直接读这里 |
| --- | --- |
| 看一个真实读数怎样变成字节，又怎样解回来 | [QVC 格式、布局图和可执行样例](../../internal/columncodec/FORMAT.md) |
| 给 Go 代码接一列 Float64、Int64、Bool 或 String | [一阶段输入、选项和编解码 API](../../internal/columncodec/README.md) |
| 单独保存、压缩和校验一份载荷 | [二阶段记录格式与完整读写示例](../../internal/valuecompress/README.md) |
| 用固定数据复测，和已有结果比较 | [验证命令、数据准备与对照值](../../cmd/tscompressbench/README.md) |
| 评估下一次编码改动，了解已经踩过的坑 | [时序编码研究与优化经验](LESSONS_LEARNED.md) |

## 值从哪里写入

```text
一列值       ── Encoder.Append ──────────────┐
已量化的刻度 ── Encoder.AppendDecimalTicks ──┴─► QVC 值载荷
                                                 │
              ┌──────────────────────────────────┼────────────────────────┐
              ▼                                  ▼                        ▼
      tsdbv2 单表后端                   tsdb 标量刷段试接         valuecompress 独立记录
      QVC 放进行组的值区                标记 12 + QVC 放进逻辑段  Encoder.AppendRecord
      行组随部件帧一起压缩              时间、值按块压缩          保存原文或较短的 Zstd 帧
              │                                  │                        │
            .qvp                                .tsb                 QVP v1 记录
```

QVP v1 是独立记录的协议，`QVP2` 是 V2 分区文件内数据区正文的标识，二者各有自己的帧和读入口。[独立记录读写](../../internal/valuecompress/packet.go) · [V2 部件结构](../../tsdbv2/README.md#二进制布局)

### 在现有存储里接

| 入口 | 当前代码怎样写、怎样读 |
| --- | --- |
| **Go 单表后端 `tsdbv2`** | 浮点表刷出和合并默认用 `FrameTicks` 写 QVC。每个部件 writer 复用一个一阶段编码器，每段连续的同一序列值写一个 QVC。行组目录保存行数、偏移和长度，部件层负责时间向量、帧压缩与校验。读端从命中的行组取载荷，用 `DecodeRows` 核对行数，再检查是无缺测的 Float64 列。`FloatPrecision=0` 保留输入位，1～7 使用表写入时的精度规则。[值列适配代码](../../tsdbv2/internal/qvp/value_column.go) · [写入、刷出和重开的完整例子](../../tsdbv2/README.md#动手看一批数据入库) |
| **历史 HTTP 服务的 V1 试接** | 独立分支 `codex/v1-workspace-snapshot` 保存了按 tag 试写 QVC 的 V1 实现、服务配置和回归。查看源码可运行 `git show codex/v1-workspace-snapshot:tsdb/segment_compression_columncodec.go`。试接的精度条件、标记 12 的使用和读回语义见[段格式记录](archive/storage/SEGMENT_FORMAT_DESIGN.md)。 |

### 给新调用方接一列值

1. **确定还原目标。** 有原始 Float64 时把 `math.Float64bits(v)` 放入 `Column.Words`。只有上游已经确定有符号整数刻度、且查询语义就是 `q/10^p` 时，才传 `AppendDecimalTicks`。传了 `Decimal: true, Places: p` 的普通浮点路径仍会检查原始位。缺测由 `Valid` 位图表示，有效的零值照常编码。[输入约定与示例](../../internal/columncodec/README.md#怎么调用)
2. **决定谁保存边界。** 已有文件容器记录载荷的长度、对应的时间行数，并将一个完整 QVC 交给 `DecodeRows`。如果是单独导出的值流，用 `AppendRecord` 写，再用 `DecodeRecord` 取回 QVC 和行数。每个并发一阶段写入方各用一个 `columncodec.Encoder`，两阶段使用不同的输出缓冲。[QVC 块头与缺测](../../internal/columncodec/FORMAT.md#2-块头分组和缺测) · [两阶段调用示例](../../internal/valuecompress/README.md#和-qvc-一起用)
3. **按真实读写链路验收。** 独立 QVC 使用 `Auto` 作为基线。V2 整库使用存储写端配置的 `FrameTicks` 作为基线。换设备或时段时，在相同行序、精度、缺测和块边界下编码，重开文件再比对时间、有效位和数值原始位。V2 的最终整库大小按数据全部压缩、合并和回收后的文件集合计量，包含目录和索引，WAL 单列。速度分别看持续写入和实际查询。接到边缘网关还要在目标设备上量写入吞吐、峰值内存和查询读取量。[现成用例与复跑入口](../../cmd/tscompressbench/README.md)

### 后续要在 HTTP 服务启用时

可先从一个已有三位小数精度的浮点测点接起。入口就在刷段选择该测点值编码器的位置，WAL、时间编码和段索引可以沿用现有实现。例如输入 `50.0012`，现有三位精度的 XDMI 路径读回 `50.002`。试接传入整数刻度 `50002`，QVC 也应读回 `50.002`。同一个原始数如果直接交给独立的 `columncodec.Encode`，其还原目标则是 `50.0012` 的原始位。[量化与试接边界](archive/storage/SEGMENT_FORMAT_DESIGN.md#怎样保证直写和原查询值相同)

若要把这个试接变成公开功能，下一处改动是给测点提供显式选择入口。可用同一份采集数据分别写两套目录，比较 `.tsb + .idx` 总字节、刷段耗时和峰值内存，再重开执行相同查询。部署时还要核对所有读端对标记 12 的支持。停止试写只影响以后刷出的块，已经写出的块继续按自身标记读取。回归可用 `git show codex/v1-workspace-snapshot:tsdb/segment_compression_columncodec_test.go` 查看。

## 哪些收益已有证据

英国电网的 6 个连续频率样本，用一个整数起点和五次变化写成 **28 B 的 QVC**，原值直存的 QVC 为 58 B。这解释了精确刻度为什么有用。评估第二阶段时，应看整批最终记录。固定 39 个实采窗口、962,205 行、每种设置 273 条独立记录，含窗口文件头，普通 Zstd 为 **927,433 B**，多试 Huffman 为 **917,697 B**。6 个窗口变小，33 个持平，9,736 B 的差额里有 8,666 B 来自一列瞬时电压。[频率样例的实际字节](../../internal/columncodec/FORMAT.md#1-跟着一段真实电网频率读-qvc) · [逐窗口结果](../../cmd/tscompressbench/feature_review/encoder_replay_results.json)

同批数据在含时间列的 `.tsb` 探针中，两种设置分别为 996,876 B、995,071 B。值与时间一起压帧会改变可复制的字节串。桌面内存基准中，一阶段加普通 Zstd 编码为 100.60 CPU 周期/行，多试 Huffman 为 121.90，计时不含记录组装、CRC 和磁盘 I/O。独立记录默认使用普通 Zstd，有代表性的最终文件和 CPU 实测可作为切换依据。[文件与计时口径](archive/storage/TWO_STAGE_VALUE_PACKETS.md#8-进入编码器的两项改动)

需要追查某个算法为何保留、哪个样本退化，或重做原提案中的对照时，可按问题找到原报告、数据清单和脚本。[实验与过程文档归档](archive/README.md)
