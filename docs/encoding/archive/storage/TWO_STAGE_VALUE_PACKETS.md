# 一阶段留下的规律，二阶段怎样利用

这项试验直接编码一列有序的值，输出一串可以独立解码的值包。衡量的是这些值包的总字节数，包含方式标记、长度、编码表、浮点修正与校验。时间戳、文件索引、写入缓存和物理块属于上层。不同时段的有效值分别起包，保留每个读数的原始位。

## 1. 为什么从二阶段入手

差分会把连续测量的变化压到几个常见字节上。若某个字节经常出现，却很少连续几个字节都重复，寻找整串重复的办法可能提前停止。此时单个字节的频率仍有价值。交流波形又有另一种规律，同一段字节会反复出现，复制整段往往比逐个编码便宜。这两种情况可以出现在同一个传感器的不同部分。

项目使用的 `klauspost/compress` v1.19.2 默认会在缺少有效匹配时跳过一部分字面量压缩。`WithAllLitEntropyCompression(true)` 允许编码器在这种情况下仍然尝试 Huffman，让常见字节用较短的码表示。其余参数和压缩级别固定，仍生成普通 Zstd 数据。另一条试法用 FSE 直接编码字节频率。它用一个有限状态和一张频数表连续表示多个符号，频繁符号的平均成本可低于一位。写出这张表的字节及最后的编码状态都算进结果。[本项目锁定的依赖](../../../../go.mod) · [Zstd 选项的实现](https://github.com/klauspost/compress/blob/v1.19.2/zstd/encoder_options.go) · [所用 FSE 实现](https://github.com/klauspost/compress/tree/v1.19.2/fse)

VictoriaMetrics 可借鉴的是两阶段怎样配合。以 `v1.120.0` 为例，值列先识别常量、等步长、普通测量与计数器，后两类用不同差分。中间结果至少 128 B 才尝试 Zstd，压后超过原载荷的 90% 则保存差分原文。这里的门槛属于 VM 自己的取舍。该版本非 cgo 构建调用 `klauspost/compress/zstd`，cgo 构建调用 `gozstd`。下文用 qv-lite 自己的数值和完整值包判断收益。[VM 值列实现](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.120.0/lib/encoding/encoding.go#L109-L157) · [纯 Go 路径](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.120.0/lib/encoding/zstd/zstd_pure.go) · [cgo 路径](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.120.0/lib/encoding/zstd/zstd_cgo.go)

## 2. 两阶段交给对方什么

```text
有序值  ──→  一阶段（同一项对照中的输出逐字节固定）
              ├─ 当前值编码器，浮点保留完整精度
              ├─ columncodec.Auto，浮点给已声明的小数精度
              └─ 精确整数参考 + 前值差分，每 512 行重新记首值
                       │
                       ├─ 整段字节，可以直接交给二阶段
                       └─ 也可按用途交付同一批字节
                            [组头和首值] [差值低字节或直存原值]
                            [超宽行距]   [超宽高位]   [浮点修正]
                                         │
                          二阶段按重复串或字节频率编码
                                         ↓
             [行数][一阶段原长][存储长度][校验][方式及数据]
                                         ↓
              解二阶段 → 拼回一阶段原字节 → 逆差分或现有值解码
```

一列只写一次版本、第一阶段方式、标量类型、精度和总行数。分成五部分时只需记录前四份的长度，第五份延伸到包末。需要分开解时，每个非空部分带自己的方式。组成部分和完整中间结果都允许直存。自定义实验格式由随附读端解码，原有 Zstd 路径继续使用标准解码器。[值包写入与整列读取](../../../../cmd/tscompressbench/value_packet_study_test.go) · [同一套规则拆开和拼回五部分](../../../../cmd/tscompressbench/value_packet_roles_test.go)

几个对照分别回答不同问题。对三种一阶段都先比较默认 Zstd、允许全字面量压缩的 Zstd、整段 FSE，三者都能直存。对差分再保持原字节完全一致，或按用途重新排列后只压一次 Zstd，或各部分按自己的频率写 FSE。前一对用于看字节位置，后一对用于看共享一张频数表的代价。运行时判断的成绩按它实际写出的结果另计。

## 3. 一次判断要不要拆、要不要找重复串

**先算单独描述各部分是否划算。** 例如行距大多很小，差值低字节却分布很广，那么两部分共用一张频率表就会抬高编码成本。反过来，只有几个字节的头信息再建一张表也要花钱。原型同时计算整段和各部分的预估位数。它用一种已有的概率估计方法，假设每种字节一开始出现过半次，已经看过 `n` 个字节，其中 `b` 出现 `c` 次，就按 `(c+0.5)/(n+128)` 估计下一次出现 `b` 的概率。每个新开的部分都从头积累统计，因此天然要为新模型付费。将预估位数相加并计入长度和标记，足以省钱时才分开。该方法通常称为 Krichevsky–Trofimov 估计，实际写出的是 FSE 或 Zstd 自己的表。

**再算复制一段能省多少位。** 相同的四个字节在前面出现过时，向后比较能延续多长。对命中的每个字节，按它在本部分的实测频率 `p` 计 `−log₂(p)` 位。把总数和记一次复制所需的三个数比较，即复制前有多少个普通字节、往前多远、复制多长。一串本来就极便宜的零，即使经常匹配，也可能不足以支付这些数。估计能覆盖复制指令和帧头时采用 Zstd，否则采用 FSE，编码器只生成选定的一种。这里用变长整数近似指令成本，实际 Zstd 的序列编码与之有差异。整段候选仍按实际字节与直存比较。

判断只用包内字节统计。实现用 1,024 项表，每个四字节前缀只查一个历史位置，每次最多向后确认 256 B。这些上限约束研究代码的搜索成本。[两项判断的代码](../../../../cmd/tscompressbench/value_packet_model_test.go) · [二阶段各方式的实际编解码](../../../../cmd/tscompressbench/value_packet_codec_test.go)

## 4. 哪些真实数据变小，哪些应该保留已有编码

共 10 套公开数据、39 个列和时段组合，962,205 个有效读数。37 个数值窗口有 949,573 个值，另两个是定时记录的状态。每包最多 4,096 行，并保留短尾包。下表都使用同一阶精确差分，只改变二阶段。统计的是完整独立值列字节。

| 二阶段 | 37 个数值窗口合计 B | 相对默认 Zstd | 变小 / 持平 / 变大窗口数 |
| --- | ---: | ---: | ---: |
| 默认 Zstd，可直存 | 807,937 | 基准 | 0 / 37 / 0 |
| 允许无匹配时也尝试 Huffman | 778,062 | 省 3.70% | 7 / 30 / 0 |
| 整段直接用 FSE 或直存 | 962,895 | 多 19.18% | 17 / 0 / 20 |
| 按用途重新排列，再整体用上述 Zstd | 773,848 | 省 4.22% | 23 / 0 / 14 |
| 各部分独立用 FSE 或直存 | 906,506 | 多 12.20% | 24 / 0 / 13 |
| 按第 3 节判断是否分开，以及复制或频率编码 | **757,838** | **省 6.20%** | **31 / 0 / 6** |

其中只有 **2.60%** 是相对于已允许全字面量压缩的 Zstd 再省下的。换成 `columncodec.Auto` 的一阶段输出，仅开启这个 Zstd 选项，39 个窗口的合计由 927,433 降为 917,697 B，省 1.05%。换成当前标量值编码器则由 2,550,843 降为 2,549,403 B，只省 0.06%。收益依赖于一阶段究竟留下什么。[逐列字节、字面量与实际采用的方式](../../../../cmd/tscompressbench/feature_review/value_packet_results.json)

| 实采列 | 一阶差分 + 默认 Zstd | 一阶差分 + 本次判断 | 本次测得的参考路线最小值 | 原因和取舍 |
| --- | ---: | ---: | ---: | --- |
| 加热器瞬时电压，另一住家，163,000 行 | 70,304 | **61,309** | 68,995，浮点字典策略 | 40 个包的超宽高位都选择了串复制，行距与精确浮点修正都选择了 FSE。若把每部分一律交给 FSE，结果为 131,441 B。 |
| 不规则成交价，27,559 笔 | 10,159 | **8,107** | 8,978，精确刻度加 Simple8b | 七个包都选择整段 FSE。原来能用复制指令覆盖许多字节，但这些字节本来就能按频率很便宜地写出。 |
| 住宅有功，2010 年 10 月第一周 | 9,508 | **8,983** | 9,508，一阶差分 | 跳变行距和高位分别都占 1,382 B，单独编码后各为 689 和 576 B，已含各自方式标记。主体 10,060 B 编成 7,524 B。 |
| 纽约潮位 | 3,903 | 3,413 | **2,457**，历史二阶差分 | 仅放开全字面量 Huffman，已经能把这份一阶差分压到 3,401 B。此列从改进步长预测中获益更多。 |
| 变压器站 2 油温，2018 年 1 月 | 5,795 | 5,390 | **3,010**，浮点字典策略 | 混合方法能压缩当前差分留下的修正，但这份数据的完整浮点字典策略本身提供了更好的起点。这里的字典是显式策略，可在组内采用既有回退写法。 |
| 住宅 3 购电累计表 | **6,239** | 6,629 | **6,239**，一阶差分 | 两个包都选了整段 FSE，放弃了原本有用的重复串。这个错判也计入合计。 |

以加热器电压为例，高位流的 **225,688 B** 中有 **219,890 B** 被 Zstd 匹配覆盖，该流连方式标记只需 **33,586 B**。行距的 56,422 B 用 FSE 降到 19,290 B，浮点修正的 20,500 B 降到 4,594 B。高位序列适合复制整串，出现在哪一行这一问题则用频数表示更省。同一列可以同时有这两种规律。秒级电网频率的两个包又都选择整段 FSE，整体由 3,275 降到 3,068 B。

表中的“参考路线最小值”在每个窗口事后取最小，范围包括当前值编码、`Auto`、本轮的固定一阶差分，以及适用时的完整浮点字典策略、精确刻度加 Simple8b 和历史二阶差分，二阶段均比较两种标准 Zstd 设置并允许直存。9 个不能逐位回转的精确刻度对照单独记为 `rejected`。37 个数值窗口用上述各自最小值合计 **701,628 B**。每列再允许选用新判断，22 个窗口还能改善，理想合计 **683,344 B**，多省 **2.61%**。这一数字衡量在本次现有选项之上的机会，线上提前判断能得到多少需要另行验证。

## 5. 换时段、设备和包长后还成立吗

原实采集的 31 个窗口沿用上一轮的导出规则。普通 Zstd、全字面量和独立 FSE 的首次对照另留 2010 年 7 月住宅电表。形成第 3 节的判断后，再用 2010 年 10 月 1–7 日的住宅表和 ETT 第二站 2018 年 1 月检查，期间固定包长和判断公式。三个住宅字段共用同一台表。ETT 给出另一数据来源，其负荷与油温也属于同一个站点。时间坐标仅用于选取连续窗口，测量的是值编码。[住宅电表的字段与时间范围](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption) · [ETT 发布数据](https://github.com/zhouhaoyi/ETDataset) · [窗口与源文件校验](../../../../cmd/tscompressbench/feature_review/temporal.py)

- **住宅表留出周。** 10 月有功、无功和分钟电压分别为 `9,508 → 8,983`、`6,823 → 6,502`、`10,875 → 10,632 B`，三列合计省 4.00%，均优于本次能逐位还原的参考路线。
- **不同来源。** 同一阶差分下，ETT 两列合计由 16,806 降到 15,676 B。不过既有字典策略合计只需 8,777 B，优先保留它。
- **包长。** 以 2010 年 7 月住宅有功为例，将“允许全字面量的 Zstd / 新判断”并排比较，1,024 行包为 `8,621 / 8,665 B`，4,096 行为 `7,985 / 7,512 B`，8,192 行为 `7,879 / 7,327 B`。包小时每张表可摊到的读数少，结果能反转。这三个行数是实验变量，数值预测仍每 512 行重置。

## 6. 速度与取舍

下表是同一阶差分下的 CPU 周期/行，每格为“编码 / 解码”。编码从原值计算到写完值包，解码从值包还原原值，两边都含校验。单线程在内存里重放整列，每次运行取五次测量的中位数，再取三个独立运行的中位数。测试机各次波动较大，原始三次读数一并保存。计时适合判断代价的量级，网关整机吞吐和工作内存还需在目标硬件上测量。[三次原始 CPU 数据](../../../../cmd/tscompressbench/feature_review/value_packet_cpu.tsv)

| 列 | 默认 Zstd | 允许全字面量的 Zstd | 按用途和重复成本判断 |
| --- | ---: | ---: | ---: |
| 纽约潮位 | 67 / 43 | 70 / 44 | 110 / 51 |
| 住宅冬季有功 | 137 / 62 | 137 / 52 | 147 / 68 |
| 加热器电压，另一住家 | 132 / 58 | 134 / 59 | 189 / 80 |
| 成交数量 | 98 / 38 | 119 / 52 | 173 / 68 |

**可直接吸收的是二阶段的全字面量选项。** 对已经产生偏斜字节分布的差分，标准解码器即可获得收益。值本身大量重复时，已有字典或相邻步长预测可能更重要。**值得保留的联合编码候选是由一阶段提供字节用途，由二阶段估算复制和频率编码各自的代价。** 目前原型先写出一阶段的完整字节，再拆出五部分，是为了让对照使用逐字节相同的输入。这会增加扫描和复制。按已有最小文件和实测 CPU 衡量，目前证据支持用它处理确有不同字节规律的列，作为全局默认仍缺少收益依据。

## 7. 怎样复跑与核对

```powershell
$env:QV_VALUE_PACKET_INPUT = Join-Path $env:TEMP 'qv-value-packets'
python -B cmd/tscompressbench/feature_review/temporal.py --fetch --packet-holdout --export $env:QV_VALUE_PACKET_INPUT --out "$env:TEMP/value_packet_profiles.json"
$env:QV_VALUE_PACKET_RESULT = Join-Path $env:TEMP 'value_packet_results.json'
$env:QV_VALUE_PACKET_CPU = Join-Path $env:TEMP 'value_packet_cpu_run1.tsv'
$env:GOMAXPROCS = '1'
go test ./cmd/tscompressbench -run '^(TestStandaloneValuePackets|TestValuePacketRoundTripBoundaries)$' -count=1 -timeout 10m
```

已有源文件缓存时可去掉 `--fetch`。`QV_VALUE_PACKET_CPU` 指向单次运行的计时输出，未设置时只核大小和正确性。用不同计时文件名再运行两次，即可对照仓库中保存的三轮中位数。数据准备仅需 Python 标准库，源文件固定校验和。本轮重开 684 个独立值列文件，共检查 5,656 个包。每包先比较解出的完整一阶段字节，再核对原始值的位模式。另查 1、2、511、512、513、4,097 行，负零、NaN 载荷、小数修正、截断与校验损坏。样本的时间戳只用于划定窗口和有效段，数值文件大小只计有效值。[完整实验驱动](../../../../cmd/tscompressbench/value_packet_study_test.go) · [逐窗口记录](../../../../cmd/tscompressbench/feature_review/value_packet_results.json)

## 8. 进入编码器的两项改动

### 默认值列编码少做哪些计算

旧程序要估算「每行写几个低字节，超出的高位另存」。假设有 512 个差值，每行 1 字节连同例外共需 530 B。试到每行 2 字节时，仅主体和例外计数至少要 1,025 B。宽度再增加，这个下界只会更高。代码现在到这里就结束比较，保留已经找到的布局。写主体时预留准确的字节数，宽度为 1 就连续写各行的低字节，按字节位置重排时则直接填入每一段。读回时，宽度为 0 的主体先清零，再把例外行的高位接回。[一阶段实现](../../../../internal/columncodec/residuals.go)

```text
同一批原始值 → 现有预测与差值 → 定宽主体 ＋ 少数超宽值 → QVC
                                                       │
                              调用方选择二阶段写法       │
                              ├─ zstd          缺少可复制的长串时可直接存字节
                              └─ zstd-literals 此时仍尝试按字节频率写 Huffman 码
两者都读作标准 Zstd 帧 → 恢复相同的 QVC 字节 → 原始值
```

复测沿用固定的 39 个实采验证窗口，共 962,205 行，按最多 4,096 行得到 273 个独立值包。用两版常规编码器处理整批输入，按顺序对每个包的长度和 QVC 原文取 SHA-256，摘要完全相同。每个包都解码，并逐行比较浮点位模式、整数或布尔值。宽度 0～8 的字节顺序另有固定样例，读写都覆盖有旧内容的缓冲区。[宽度布局回归](../../../../internal/columncodec/codec_test.go) · [正常编码器的实采重放](../../../../cmd/tscompressbench/value_encoder_replay_test.go)

### 哪里值得多试一次 Huffman

下表固定一阶段，只换二阶段设置。`columncodec.Encoder.Append` 产出 QVC。`valuecompress.Encoder.AppendRecord` 计入方式、长度和 CRC，每包在原文与完整压缩帧中取较短者。读取时 `valuecompress.DecodeRecord` 校验长度和 CRC，`columncodec.DecodeRows` 核对行数。另两行是用实际 `BlockFile` 重开的探针文件，含探针段头、时间列和索引。服务端的 `-compression zstd-literals` 选择标准帧的编码设置，与独立记录共用同一套 Zstd 写入代码。[一阶段格式与字节样例](../../../../internal/columncodec/FORMAT.md) · [二阶段记录格式](../../../../internal/valuecompress/README.md) · [共用帧编码器](../../../../internal/valuecompress/zstd.go) · [落盘重开试验](../../../../cmd/tscompressbench/temporal_shape_probe_test.go)

| 39 个窗口合计 | zstd | zstd-literals | 变小 / 持平 / 变大 |
| --- | ---: | ---: | ---: |
| Auto 独立值包 | 927,433 B | 917,697 B | 6 / 33 / 0 |
| Auto 连时间写入 .tsb | 996,876 B | 995,071 B | 1 / 38 / 0 |
| 现有标量编码连时间写入 .tsb | 2,436,685 B | 2,436,279 B | 1 / 38 / 0 |

拆包后重放同一份 `check` 数据。每种设置各有 273 条 `AppendRecord` 记录，与原试验独立构造的记录逐字节相同，包括长度字段、CRC、方式和正文。解包后先比较 QVC 的所有字节，再逐行比较解码值与输入，覆盖 39 个窗口的 962,205 个读数。第一行的大小还计入每个窗口一个 QVP 文件头，包内 API 直接返回单条记录。[包内实现与原试验的配对复测](../../../../cmd/tscompressbench/value_encoder_replay_test.go)

这次重放还按清单顺序，把每个 QVC 的变长字节数与完整正文送入同一个 SHA-256。所得 `bb2bffdfad7171f1e93f1c5911aea233e8e871d712a66059ea9ed7994a52d58d` 与拆包前保存的摘要一致，39 个窗口各自的行数和两种记录字节数也全部对应。[原始摘要与逐窗口对照表](../../../../cmd/tscompressbench/feature_review/encoder_replay_results.json)

独立值包省下的 9,736 B 中，8,666 B 来自 PLAID 的一列瞬时电压。混合帧里的字节排列和分包边界都发生了变化，Zstd 能复制的串也会随之变化。Auto 的 .tsb 中只有冬季住宅有功从 12,155 降到 10,350 B。数据支持在有收益的值流上启用这个设置，通用写入默认继续用 `zstd`。两种设置按需各初始化一个单工作线程编码器，共用解码器。服务端、Go 的 `CompressorByName("zstd-literals")` 和 `ZstdCompressor{CompressLiterals: true}` 都可以使用。[逐窗口字节和五次计时原值](../../../../cmd/tscompressbench/feature_review/encoder_replay_results.json)

没有可复制的长串时，64 个等概率字节的理论成本是每字节 6 位，256 个等概率字节则是 8 位。用固定伪随机顺序做 64 KiB 对照，64 种取值的帧从 65,550 降到 49,215 B，编码中位耗时从 50.1 升到 202.3 微秒。256 种取值的帧两次都是 65,550 B，耗时从 31.2 升到 74.8 微秒。频率表的统计有成本，只有省下的位足以支付表头时才有空间收益。[随机字节对照与标准解码器互读](../../../../tsdb/block_compressor_test.go)

### 速度与复跑

单线程在内存中重放全部窗口，表中为每行 CPU 周期的五次中位数。前两行比较一阶段本身，第三、四行固定默认 Zstd 比较整条编解码路径，最后两行在新一阶段上更换 Zstd 设置。计时包含值编码和所选压缩器调用，解码到原始值，文件 I/O 和外层记录的组装在计时之外。测量机为 Windows amd64、i5-1135G7、Go 1.26.5。五轮之间有波动，数字用于比较这台机器的工作量，网关写入吞吐和常驻内存需在目标设备上测量。

| 调用路径 | 编码周期/行 | 解码周期/行 |
| --- | ---: | ---: |
| 原一阶段，单独处理 QVC | 55.59 | 33.03 |
| 新一阶段，单独处理 QVC | 52.64 | 32.78 |
| 原一阶段 ＋ 默认 zstd | 110.40 | 43.34 |
| 新一阶段 ＋ 默认 zstd | 100.60 | 41.44 |
| 新一阶段 ＋ zstd-literals | 121.90 | 60.62 |

先用第 7 节的 `temporal.py` 导出数据，然后在仓库根目录运行下列命令。第一个基准用正常编码器并列测两个 Zstd 设置。`-v` 会打印每个验证窗口的值包字节数。最后两次重放会重开 .tsb，校验时间和值。

```powershell
$env:GOMAXPROCS = '1'
$env:QV_VALUE_PACKET_INPUT = Join-Path $env:TEMP 'qv-value-packets'
go test ./cmd/tscompressbench -run '^TestPackagedValuePackets$' -count 1 -v
go test ./cmd/tscompressbench -run '^$' -bench '^BenchmarkValueEncoderReplay$' -benchtime 300ms -benchmem -count 5 -v
go test ./tsdb -run '^TestZstdLiteralCompatibility$' -bench '^BenchmarkZstdLiteralInputs$' -benchtime 300ms -count 5
$env:QV_TEMPORAL_INPUT = $env:QV_VALUE_PACKET_INPUT
foreach ($setting in '0','1') {
    $env:QV_TEMPORAL_ZSTD_LITERALS = $setting
    $env:QV_TEMPORAL_RESULT = Join-Path $env:TEMP "qv-frames-$setting.json"
    go test ./cmd/tscompressbench -run '^TestTemporalShapeFiles$/.*/^check$' -count 1
}
```

重测旧一阶段时，可以在临时目录还原旧函数，通过 Go overlay 编译。这样两次运行使用同一批数据、测试代码和 Zstd 设置，只替换差值打包与解包函数。上表的五轮测量交替运行旧版与新版，逐轮数据随结果保存。[复测原定宽实现的补丁](../../../../cmd/tscompressbench/feature_review/columncodec_width_before.patch)

```powershell
$ab = New-Item -ItemType Directory -Path (Join-Path $env:TEMP ("qv-width-" + [guid]::NewGuid()))
$src = (Resolve-Path 'internal/columncodec/residuals.go').Path
$old = Join-Path $ab.FullName 'residuals.go'
Copy-Item -LiteralPath $src -Destination $old
$patch = (Resolve-Path 'cmd/tscompressbench/feature_review/columncodec_width_before.patch').Path
git -C $ab.FullName apply --no-index $patch
if ($LASTEXITCODE) { throw 'The patch does not match this source revision.' }
$replacement = @{}
$replacement[$src] = $old
$overlay = Join-Path $ab.FullName 'before.json'
[IO.File]::WriteAllText($overlay, (@{Replace=$replacement} | ConvertTo-Json))
go test -overlay $overlay ./cmd/tscompressbench -run '^$' -bench '^BenchmarkValueEncoderReplay$' -benchtime 300ms -count 5 -v
```
