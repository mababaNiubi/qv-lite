# 跨时序库压缩机制对照与 V2 可借鉴方向（2026-12-23）

- 范围：只读源码/文档 + 既有研究记录的二次分析；本次**未跑数据库、未跑基准、未测任何跨库比率**。**[事实]** 可由文末来源核对；**[推测待测]** 是假设，不当作收益。
- 基线：qv-lite `2d82f59`（当前 HEAD `9f7a79a` 只多 2026-12-23 内存优化；默认写入/压缩路径未改，见 `../memory_layout_20261223/README.md`）。VM 源码/文档取自 master `902a7d89c61648426ddf12cf2630e2fda417a92c`（2026-12-22 快照，2026-12-23 读取）；VM 细节会随版本变化。
- V2 已有终态整库（含 SERIES/MANIFEST、完成最终合并、WAL 另列）B/点：小时电表 2.4936、日采气象站 1.5380、浮标 0.5453、室内传感器 0.4481、车位状态 4.5065、季度电表 2.398（7,620,118 B / 3,177,493 点）。它们只是 V2 基线，不是同数据 VM 对照。

## 先看结论

- **不是单一“压缩算法”差距。** 应拆成五层：①精度/口径（VM 用毫秒时间、默认约 12 位有效十进制存值）；②布局/块密度/合并（VM 单 TSID ≤8192 行块并靠合并填满；V2 是 512/4096 行共享行组）；③编码（VM 全浮点列先转十进制整数，再选 gauge/counter 的一/二阶残差；V2 `FrameTicks` 只在能逐位完美还原时走十进制刻度）；④Zstd 参数/流分离（VM 时间流与值流独立压缩，按条数/平均块行数选档；V2 整帧一个 Zstd 流，klauspost `SpeedDefault`/`SpeedFastest`）；⑤元数据与统计范围。
- **默认 VM 不是 float64 逐位无损，V2 默认是。** keyConcepts 明说“整数最多 12 位十进制、浮点最多 12 位有效十进制，超出可能丢低位”；`-precisionBits=64` 默认只关闭 nearestDelta/2 的尾位截断，不等于保留任意 float64 位模式。默认 VM 与默认 V2 比字节时，必须先扣掉这部分信息损失。[事实]
- **时间 ms vs ns 可能是最大的单一“口径”因素**：V2 输入是 Unix 纳秒；若上游把毫秒×1e6、或直接传 `time.Now().UnixNano()`（带亚毫秒抖动），V2 必须保这些位；VM 到毫秒常退化为常量步长/`deltaConst`。这是产品精度决策，不是无损技巧。[事实+推测]
- **稠密长序列**上，VM 的 8192 行块、二阶残差和逐列 Zstd 更有机会胜出；**大量短序列**上，V2 的共享行组/共享时间向量/轻 run 目录正是为了避免 VM 式“每序列每块头+索引”，不能照搬。[事实+推测]
- **无损优先方向**：先做同口径拆解；再试更大合并组/值 tile（整库+读放大验收）、不规则时间精确二阶差、Zstd 档位/流分离；全精度浮点新候选优先级最低（旧试验已有强反例）。
- **必须产品接受才做的有损选项**：ms/更粗时间、表精度/VM 式约 12 位有效十进制、`precisionBits<64` 式尾位截断、间隔去重、降采样、TSZ/SZ3 类误差界浮点。V2 已有 `FloatPrecision`（写入按表精度舍入，0–19 位）这一现成有损旋钮，但改变的是接收值。
- **不要预设 VM 必然更高**：V2 实采终态已在 0.45–4.51 B/点；没有同点集、同精度、同阶段、同文件集的对照，不能给机制排序百分比。

## VictoriaMetrics 源码核对（事实）

- **块与文件**：`maxRowsPerBlock=8*1024`、`maxBlockSize=8*maxRowsPerBlock`；每块只含一个 TSID，行按时间升序。按月分区（`data/{small,big}/YYYY_MM`），每分区 `parts.json`；每 part 有 `metadata.json`、`timestamps.bin`、`values.bin`、`index.bin`、`metaindex.bin`；`indexdb/` 另有自己的 part/文件。`blockHeader` 含 TSID、Min/MaxTimestamp、FirstValue、两列 Offset/Size、RowsCount、Scale、两列 MarshalType、PrecisionBits，序列化进 index/metaindex，两者用同一 `compressLevel` 做 Zstd。[block.go, block_header.go, block_stream_writer.go, docs Storage/IndexDB]
- **rawRow → block**：`rawRow.Timestamp` 是 Unix **毫秒**；按 `(TSID, Timestamp)` 排序，每 TSID 最多 8192 行一组；每组 `decimal.AppendFloatToDecimal` 得共享 scale 与 int64，再 `Block.Init(..., scale, precisionBits)`。内存 part 用 Zstd level **-5**（以后合并会重压）；落盘/合并按 `getCompressLevel(rowsPerBlock)` 取 -5/-2/-1/1/2/3。[raw_row.go, block.go, partition.go]
- **时间编码走通用 int64 路径**：`MarshalTimestamps`→`marshalInt64Array`。`isConst`→Const；`isDeltaConst`→只存首值+固定步长；否则单调非负时间被 `isGauge` 判为 counter→`nearestDelta2`（先存 d1，再逐行二阶残差）并按条数 Zstd。**不规则时间不是 V2 式逐行一阶差**；只有原流≥128 B 且压缩后 ≤原流 90% 才保留 Zstd，否则存无 Zstd 的 nearestDelta/2。[encoding.go]
- **值编码与选型**：`isConst`→Const，`isDeltaConst`→DeltaConst；否则 `isGauge`（负值、单次下降超过前值 1/8、或重置次数 > len/8 判 gauge；少量复位仍按 counter）→gauge 用 `nearestDelta`（一阶差；pb<6 时 pb+2），counter 用 `nearestDelta2`（二阶差）。`precisionBits==64` 时残差原样 varint，否则按有效位截尾（有损）。之后按条数选 Zstd **level 1–5**：≤64→1、≤256→2、≤1024→3、≤4096→4、>4096→5（8192 行块才到 5）；同样只有 ≥128 B 且至少节省 10% 才保留压缩。整体是 **十进制整数 + 一/二阶残差 + 逐列 Zstd**。[encoding.go, nearest_delta.go, nearest_delta2.go, decimal.go]
- **十进制精度**：`AppendFloatToDecimal` 对整块取共同最小指数并防 int64 溢出，慢路径 `conversionPrecision=1e12`；keyConcepts 明确“至多 12 位十进制整数 / 12 位有效数字浮点”，超出者低位可丢。`-precisionBits` 默认 64，降低它则再丢尾位（文档明确“以精度换压缩”）。故默认 VM 不承诺任意 float64 位模式逐位还原。[decimal.go, keyConcepts, vmstorage_common_flags.md]
- **合并填满块**：后台 in-memory→small→big 多级合并；一次最多选 `defaultPartsToMerge=15` 个 part；`mergeBlockStreams` 把同 TSID 的 pending 块与后续块合并（重叠也合并，去重开启时在合并中丢重），超 8192 行就切块，直到块满/不再连续；合并时 `PrecisionBits=min(两块)`、需校准 Scale；输出按 `rowsPerBlock` 重选 Zstd level。合并同时做保留期/删除、去重、降采样（企业版）。[merge.go, partition.go, docs Storage]
- **去重（可选，非默认）**：`-dedup.minScrapeInterval` 为正才生效，所有样本先摄入，在合并和查询时去重：每离散区间留时间戳最大的样本，同时间戳留值最大；等价 `-downsampling.period=0s:D`。`-streamAggr.dedupInterval` 才做摄入时去重；降采样为 Enterprise。默认关闭，不计压缩收益。[docs Deduplication]
- **元数据/校验**：每 part `metadata.json`、每分区 `parts.json`、index/metaindex、独立 indexdb 都是最终库必需项；官方文档明确数据块**无 checksum**，靠解码/校验启发式发现问题。V2 每帧 CRC32C + 目录/头尾 CRC，可靠性成本不同。

## 关键常量速查（事实）

| 项 | V2 当前（默认/源码） | VictoriaMetrics master |
|---|---|---|
| 时间戳 | Unix 纳秒 int64 | Unix 毫秒 int64 |
| 行数上限 | 行组 512 普通 / 4096 合并，编码约 32 KiB 提前封组；QVC tile 默认 512、上限 4096（生产默认 `Decimal=false` 时浮点 tile 通常 512） | 单 TSID 块 ≤8192 行；`maxBlockSize=8*8192` |
| 帧/压缩单元 | 行组不跨帧；帧目标 16 KiB（L0 且 <16 runs）或 64 KiB；FrameLimit=4×FrameTarget；整帧一个 Zstd 流 | 每块时间流、值流各自 Zstd；每流 <128 B 或压缩节省不足 10% 则不压；part 合并按平均块行数取 -5/-2/-1/1/2/3 |
| Zstd 档位 | klauspost `SpeedDefault`；上一帧 raw≥4 KiB 且节省 <1/16 则下一帧 `SpeedFastest`；窗口 1 MiB、lower mem、编码并发 1 | 列流 libzstd 1–5（按条数 ≤64/256/1024/4096/>4096）；内存 part -5；无 cgo 时 klauspost 回退 |
| 合并 | MaxParts=32；tier-k8-r8 连续 8 区、最大 ≤4×第 4 小；单后台协程；输出 4096 行组 | 一次最多 15 part；同 TSID 块合并填到 8192 行；多级 small→big；合并时顺带去重/保留期/降采样 |
| 值精度/口径 | 默认 float64 逐位；`FloatPrecision` 0 保留原精度、1–19 为写入十进制舍入 | 十进制整数共享 scale（约 12 位有效十进制）；`precisionBits` 默认 64、再低有损 |
| 校验/元数据 | 帧 CRC32C + 头尾/目录 CRC；每行组目录项；整库计入 SERIES/MANIFEST/CATALOG/TABLES/wal HEAD/全部 `.qvp` | 数据块无 checksum；整库须计 index/metaindex/metadata.json/parts.json/indexdb；index/metaindex 本身 Zstd |

## V2 vs VM 机制对照（归类与影响）

| 维度 | V2 当前（源码/文档） | VictoriaMetrics 默认/源码 | 归类 | 差异对压缩率的含义 |
|---|---|---|---|---|
| 时间戳单位 | int64 Unix 纳秒（`docs/v2/usage.md`） | 输入/存储为 Unix 毫秒 | 精度/口径 | VM 可自然丢掉亚毫秒抖动；V2 保真。先把 V2 输入取整到 ms 才能同信息比较；否则不是编码差距。 |
| 值精度 | 默认逐位保存 float64；可设表 `FloatPrecision` 1–19 位（写入舍入） | 十进制整数按块共享 scale，约 12 位有效十进制；`precisionBits=64` 仅关闭尾位截断 | 精度/口径 | 高精度/ULP 级/带噪浮点：VM 默认丢低位→显得小；V2 保真→更大。这不是 VM 编解码器带来的无损优势。 |
| 时间编码 | 单点 / 恒定步长 / 逐行一阶 varint 差；同组 run 仅整条向量完全相等才共享 | const / deltaConst；否则单调非负→nearestDelta2 二阶残差 + Zstd | 编码 | VM 对抖动、常见步长夹例外、平滑变速更有利（二阶差）；V2 只有一阶，但 Zstd 已能吃掉大量重复一阶差；共享向量是 V2 独有优势。 |
| 值编码 | QVC `FrameTicks`：4 点抽样试 0–7 位小数、Float32 回转、固定步长/±1 位图/窄差/偏移/变化位置；必须全 tile 逐位可还原，否则回退精确 `Auto`（XDMI/XOR/尾数修正、TickRepairs、尖峰、字典、原始位等） | 所有浮点先转十进制整数；gauge→nearestDelta，counter→nearestDelta2；三态常量直存；逐列 Zstd | 编码 | VM 对“非精确刻度、高精度或 ULP 变化”的序列也能整数差分（代价是精度）；V2 对这类序列只能精确 XOR/修正，熵可能更大。反过来，V2 的刻度例外/Float32/字典路径比 VM 的单一近似十进制更细，精确十进制数据不一定输。 |
| 行组/块密度 | 按 `(sid,ts)` 排序共享行组；普通 ≤512 行、合并 ≤4096 行；编码长约 32 KiB 提前封组；多 run 共享组；每 run 一条 QVC 列；QVC tile 默认 512、上限 4096；生产默认 `Decimal=false` 时浮点 tile 走 512（`codec.go:181-186`） | 每块一个 TSID、≤8192 行；每块独立时间流/值流；稀疏短序列会有许多小 block | 布局/块密度 | 稠密长序列：VM 一个块可达 8192 行（V2 合并组 4096、默认值 tile 512），预测器和 Zstd 看到更长连续流；稀疏短序列：V2 一个组共享多序列，省掉每序列块头/索引，VM 反而更碎。 |
| 合并 | tier-k8-r8：MaxParts=32、连续 8 区窗口、最大≤4×第 4 小才选；单后台协程，合并输出 ≤4096 行组与 64 KiB 帧；直写归档、可直搬部分值列/帧 | 最多 15 part；同 TSID 块合并填到 8192；多级 small→big 合并；每次重压 | 布局/合并 | VM 合并后块更长、重压更充分；V2 4096 封顶且 32 KiB GroupTarget 可能提前封组。扩大 V2 合并组是直接候选，但会增加读帧/解码行与合并成本。 |
| Zstd 参数 | `klauspost/compress v1.19.2` 纯 Go；`SpeedDefault`；上一帧 raw≥4 KiB 且节省 <1/16 则下一帧 `SpeedFastest`；`WithWindowSize(1 MiB)`、`WithLowerEncoderMem(true)`、编码并发 1；压缩不更小则 Plain；帧头 13 B + CRC32C | 默认 cgo `valyala/gozstd`（无 cgo 时 klauspost）；列流由 libzstd level 1–5（按条数）；合并 part 由 -5..3（按平均块行）；节省不足 10% 则退回未压缩 | Zstd 参数/流分离 | VM 的 1–5 是 libzstd 数字级，V2 的 `SpeedDefault/Fastest` 是 klauspost 档位，不能直接对号入座。V2 固定默认档在超大块上可能低于 VM 大块的 4–5 级；但高于默认档的 CPU 代价未测。 |
| 流分离 | 每帧把 run 表、时间向量、各 run 值区/QVC tile 头顺序拼接后整帧 Zstd；时间/值不单独压 | 每块 `timestampsData`、`valuesData` 各自 Zstd；index/metaindex 另压 | Zstd 参数/流分离 | 分离使时间流、值流熵更纯、各自选档；整帧则让多条短 run 共享字典窗口、少一层帧头，且 1 MiB 窗口大于 V2 最大帧(256 KiB)，窗口不是限制。净效果数据相关。 |
| 元数据/统计粒度 | 每行组目录项：sid 范围、时间范围、行数、帧号、帧内偏移/长度（目录仅 [1 KiB,1 MiB] 且更小时 Zstd）；run 表在组内；QVA1 32 B/归档成员、QVP2 80 B 头+32 B 尾、13 B 帧头；另有 CATALOG/TABLES/SERIES/MANIFEST/wal HEAD | 每块 `blockHeader` 在压缩 index.bin/metaindex.bin；每 part metadata.json、每分区 parts.json；独立 indexdb | 元数据/统计范围 | VM 统计每 8192 行块，V2 每 4096/512 行组；L0 目录更密。VM indexdb 高基数开销大（官方 FAQ 也承认）且必须计入；V2 有 CRC 开销、VM 数据块无 checksum。 |
| 去重/降采样/保留 | 同表同 tag 同时间戳保留最后写入；无区间去重/降采样；分区级过期 | 可选 `-dedup.minScrapeInterval`（合并/查询去重）；降采样 Enterprise；合并丢弃过期 | 口径/语义 | 仅开启时产生收益；HA 重复样本可被 VM 去掉，不能当作默认压缩能力。 |
| 整库计量 | 文档口径：CATALOG、TABLES、wal/HEAD、SERIES、MANIFEST、全部最终 `.qvp`（含 QVA/QVP 头尾、帧头、目录、空洞）；`.wal`、tmp、旧快照另报；另报文件系统分配 | 需计入 timestamps+values、index+metaindex、metadata.json、parts.json、indexdb 全套；只报两列 bin 会高估 VM 优势 | 元数据/统计范围 | 跨库“压缩率”必须同阶段同文件集；是否含索引、旧代、WAL 不同可使结论反转。 |

## 其他库只取与 V2 相关的核心机制

| 库 | 核心机制（事实） | 对 V2 的可借鉴/边界 |
|---|---|---|
| TDengine | 列存块，一级按类型编码（时间差分、布尔位、整数 ZigZag、浮点 delta-delta、字符串字典），二级通用 LZ4/ZLIB/ZSTD/XZ；3.3 起可按列配 simple8b/bit-packing/delta-i/delta-d/disabled/bss 与 lz4/zlib/zstd/tsz/xz；TSZ 是浮点**有损**预测编码 | 与 VM 同属“专用编码+通用压缩”两级，说明 V2 整帧 Zstd 不是唯一做法；TSZ 必须产品接受误差界。每块一张子表，不适合 V2 高基数短序列直接照搬。 |
| Prometheus TSDB | 每序列 chunk，约 120 样本；XOR 块把时间 delta-of-delta 与值 XOR 变长位打包在同一 chunk；2 小时不可变 block + 后台 compaction；无通用 Zstd | 给 V2 的启发：时间 delta2、完整浮点 Gorilla 位打包可作为**低优先**候选；但 interleaved chunk 不如 V2/VM 列分离利于十进制刻度与 Zstd，120 样本上限也小于 V2 合并 run；先看整帧 Zstd 后是否仍赢。 |
| InfluxDB TSM (1.x) | 每序列每字段 block 最多 1000 点（`DefaultMaxPointsPerBlock=1000`）；时间 delta+缩放+RLE/simple8b；float 用 Gorilla XOR；int ZigZag+simple8b/RLE；bool 位打包；string Snappy；TSM 多级 compaction 重写填满 block；全部无损 | “合并把块填满到固定点数”与 VM 相同；V2 已是共享行组+QVC，直接照搬 per-series block 会回到 v1 高基数痛点。可把 RLE/simple8b 时间差编码与 Gorilla 位打包留作对照，而非默认路线。 |
| QuestDB | 原生列式二进制（NATIVE）默认**不做通用压缩**；压缩主要来自 Parquet 分区：默认 `lz4_raw`，可选 ZSTD/SNAPPY/GZIP/BROTLI，并有 `min.compression.ratio=1.2` 丢弃低收益压缩页；原生仍是行写入列读取 | 列存 ≠ 高压缩率；QuestDB 的强项是扫描/写入/去重。V2 已有整帧 Zstd+低收益回退，不需要为此改架构；其“列级 Parquet 编码/压缩+比率熔断”可作为冷数据格式参考，而非 V2 默认写入路径。 |
| ClickHouse MergeTree | 插入生成排序不可变 part，后台合并；稀疏主索引默认每 8192 行一个 granule；列级 `CODEC(...)` 管线：默认 LZ4（自管）/ZSTD（Cloud），可选 `Delta/DoubleDelta/Gorilla/ALP` 预处理 + 通用压缩；`ALP` 是无损十进制缩放+FOR+位打包+原始例外，`ALP(RD)` 为高位字典+低位位打包；另有 SZ3 误差界**有损**浮点；ZSTD 默认 level 1 | 最值得借鉴的是“列级专用预处理→通用压缩+按列选型+可配级数”，但 V2 QVC 已相当于预处理器；ALP-STD/RD 与 V2 FrameTicks/XDMI 思路重合，旧 `frame_fallback` 已暴露选择退化风险。8192 granule/大 part 适合分析型扫描，V2 边端点查须把读放大算进去。 |

## 可测试后续方向（按收益/风险排序；均为待测假设）

### P0：先做口径与成分拆解（零生产改动，必须先做）
- **H0**：取用户用于对比的同一批可见点与同一阶段（全部刷出+最终合并+旧代清理）。在 V2 默认无损路径上分别输入：原始 ns/float64；时间戳取整到 ms；值按 VM 口径预舍入到约 12 位有效十进制（另按业务表精度再跑一组）。记录整库 B/点及拆分：时间/值 QVC 原始字节、Zstd 后帧、帧头、目录、QVA/QVP 头尾、SERIES/CATALOG/MANIFEST。VM 侧同数据同精度、显式记录 dedup/downsampling 关开，并把 index/metaindex/metadata/parts.json/indexdb 全部计入。比较“原始 V2→取整 V2 的缩小量”与“V2→VM 的差距”。
- 判别：若取整后 V2 接近 VM → 主因是精度口径；若仍差距大 → 查布局/编码/Zstd；若差距只在索引/元数据 → 查统计范围/元数据布局。**未做这一步前，不把 VM 的字节优势归因于编码器。**

### P1：无损候选（先原型 overlay，不动生产默认）
- **H1 扩大稠密 run 的行数**（可能收益最高、风险中）：VM 为 8192 行块，V2 合并组 ≤4096、默认无损浮点 QVC tile=512。先试合并组 4096→8192（需同时评估 `GroupTarget=32 KiB` 是否提前封组）；再试把 `maxTileRows`/tile 选择放宽到 4096 或更大（改 QVC 格式上限）。验收：六组实采+稠密合成长序列上整库 B/点下降；高基数短序列不变差；逐位精确；写/合并 CPU 与读放大在预算内。反证：`frame_cost` 已测长序列四点查询平均解码 710–6,543 行（电表/浮标/室内），更大组/帧可能放大读帧和解码量，若 P99 或解码行显著上升即否决。
- **H2 不规则时间精确二阶差**（复杂度低、收益不确定）：新增 `timeDelta2` 标志（首时间、d1、逐行二阶差；int64 回绕/溢出与全边界测试，逐位还原）。它与 `clock_steps` 的“常见步长+显式例外”不同：不记例外位置，只用二阶残差的零值让 Zstd 压缩；不沿用旧原型的新格式，正常帧格式扩展。验收：抖动/缺报/规则夹例外数据的整库 B/点下降，规则数据不退化，读时间解码/CPU 在噪声内；**若只在帧前时间区变小而整库不降，按旧结论否决**。
- **H3 Zstd 档位/流分离**（改动中、CPU 风险）：(a) 只在最终合并帧或大帧上试 `SpeedBetterCompression`/更高档；(b) 同帧内把 run 表/时间区/值区分成独立 Zstd 流，与单流对照，逐帧取较小者。窗口 1 MiB 已大于最大帧 256 KiB，不是变量。不要与已否决的 1/8 快速档阈值混淆。验收：整库 B/点、最终合并耗时/CPU、持续写入 CPU、读 P99/解压量、内存；入不敷出或仅有合成收益即否决。
- **H4 全精度浮点/宽 XOR 的新精确候选**（复杂度高、旧反例多，仅当 H0 显示高精度浮点是主要成分才做）：VM 对任意浮点都近似十进制+1/2 阶残差；V2 在 0–7 位精确刻度失败后只能 XOR/尾数/字典/原始位。可试精确十进制刻度+逐位例外残差、或 ALP-STD/RD 式高位/低位拆分；不得降低到有损。必须带 ULP ramp 等反例与留出集，不能把 `AdaptiveFrameTicks` 原样默认化。

### P2：需要产品接受的有损/口径选项（不是无损压缩）
- 候选：时间截到 ms 或更粗；表 `FloatPrecision`/约 12 位有效十进制；类似 `precisionBits<64` 的尾位截断；`-dedup.minScrapeInterval` 式间隔去重；降采样；TDengine TSZ / ClickHouse SZ3 式误差界浮点编码。每一项都要先定义并验证误差契约（最大绝对/相对误差或有效位、counter 复位/边界、±0/NaN/Inf、写入后回读），并由产品决定业务可接受；验证数据可用现有 `FloatPrecision` 与输入预取整估计上界，不需要先造新编码。**不得把舍入/丢低位后的字节数当“V2 无损压缩率”。**

### 已否决/不要原样重做（含理由）
- `clock_steps`（常见步长+例外）：6 组中仅 2 组真的启用该时间向量（50/238、65/112）；整库只有浮标 -1.9% 字节，小时电表另一周 +1.1%（变差），其余 0%；季度持续写入 7,620,118→7,730,667（+1.5% 字节，变差）。原因之一是外层 Zstd 已利用重复的一阶差。**不要原样重做；只把新的 delta2 当独立假设并按整帧验。**
- `zstd_policy_20261222`：1/8 阈值未过全场景门禁（mixed/field CPU 回归），不默认；skip4 仅 opt-in；skip16 否决。**不要再调低档/跳窗阈值当默认。** 本笔记的更高档/流分离是未测的另一问题。
- `frame_fallback`：`AdaptiveFrameTicks` 仅显式选项，提示修复已入默认；留出集虽在 ETT/EC2/湿度有整库收益，但 `ulp-ramp` 从 4,651 变 126,207 B（约 27×），批量读也有退化。**任何新回退必须含 ULP ramp、missed-outlier 与留出源，先验最大退化。**
- `merge_schedule`：latest16/留大旧区被否决，随后 `tier-k8-r8` 已落地；不要重提旧策略。
- QVC/列编码旧研究：宽 XOR 抽样至少半数 ≥54 位或短组(<4)直接原值；`BytePlanes`/位面/局部 XOR 重排/周期/历史参考/完整浮点字典/P98 分位宽(PFOR) 等多为数据相关或 Zstd 后反转（ETT 部分 XOR 变体一阶段变小、整文件输给保留原值边界者；完整浮点字典在部分留出窗 0/2 块命中，个别源比当窗最佳大 17.1%；XDMI 在 NOAA 46042 比当窗最佳大 82.1%）。**不要按一阶段字节数重做；必须整帧/整库、留出验收。**
- `value_split` 为归档/暂停，无采纳记录；不要原样重启“值分流+双时间轴”。

### 验收口径（所有后续实验共同）
- **字节**：同点集、同精度、全部刷出+约定最终合并+旧代清理后逐文件求和（CATALOG、TABLES、wal/HEAD、各表 SERIES、MANIFEST、全部 `.qvp`，含 QVA/QVP 头尾/帧头/目录/空洞；`.wal`、tmp、旧快照另报峰值）。主指标**整库 B/点**；同时列纯数据部分、目录/元数据、文件系统分配、L0 与最终合并后、临时盘峰值。跨库时逐项对齐 VM 的 `timestamps.bin/values.bin/index.bin/metaindex.bin/metadata.json/parts.json/indexdb`。
- **写**：调用方线程 CPU、总 CPU、墙钟分开；覆盖持续写入（含后台刷出/合并）与最终强制合并；报每百万点与每点、峰值 RSS、写放大；交错/配对比较，同轮内对比；不跨时段比绝对值。
- **读**：四点窗口 P50/P99/最大、每请求实读帧/解压字节/解码行数（沿用 `frame_cost`）、千序列首次末值合计/P99、长范围吞吐；帧缓存 4 MiB 与关闭分别报告；注明 OS cache 状态。
- **精度**：默认路径重开后逐点逐位相等（时间戳与 float64 位；含 ±0、NaN payload、负/边界时间、缺测、重复覆盖、崩溃恢复）。有损选项单独报误差上界与十进制/ULP 契约，不混入无损回归。
- **预先否决规则**：整库 B/点不降，或只降原始数据/帧前字节而整库不降；读解码量/读 P99 或写 CPU 超预登记预算；仅合成/单数据集收益、留出退化；任何精度不符 → 拒绝。收益要同时看收益/风险，不能只看单列 QVC 块变小。

## 待验证数据与建议优先级

1. **P0 缺数据**：用户对比所用版本/输入点集/VM flags（`precisionBits`、`dedup.minScrapeInterval`、downsampling、时间转换）、是否最终合并、统计包含哪些文件（indexdb/parts.json/metadata/旧代）；没有这些不能解释“VM 更高”。
2. **P0 可立即做**：对六组实采现有终态库做成分拆解（时间区、QVC 值区、Zstd 后帧、QVC tile 头、目录、容器头尾、SERIES/MANIFEST/CATALOG），并统计实际 QVC tile 行数、FrameTicks 模式分布；用于判断优先改时间、值编码、Zstd 还是元数据。
3. **P1**：H0 取整/精度对照 → 量化精度口径占比；若占比大，先把“是否允许有损”交产品决定，不先改编解码。
4. **P1**：H1 大组/大 tile 的每数据集整库与读放大（先稠密电表/浮标/室内，再稀疏车位/高基数短序列）；**P2**：H2、H3、H4 按上表前置条件推进。
5. **仍未测**：VM 每种编码在相同数据上的实际字节分布（需 VM 探针/指标，本次未跑）、V2 各成分占比、FrameTicks 真实模式分布；不得用未测数字排序机制。

## 来源（本地均相对本目录；远端为 2026-12-23 可访问地址）

- V2 格式/口径：[encoding.md](../../../../../docs/v2/encoding.md)、[usage.md](../../../../../docs/v2/usage.md)、[STORAGE_V2_DESIGN_REVIEW.md](../../../../../docs/STORAGE_V2_DESIGN_REVIEW.md)、[QVC FORMAT](../../../../internal/columncodec/FORMAT.md)。
- V2 源码：[time_block.go](../../../../internal/disk/time_block.go)、[codec.go](../../../../internal/columncodec/codec.go)、[float.go](../../../../internal/columncodec/float.go)、[frame_scale.go](../../../../internal/columncodec/frame_scale.go)、[part_format.go](../../../../internal/qvp/part_format.go)、[part_writer.go](../../../../internal/engine/part_writer.go)、[part_compression.go](../../../../internal/engine/part_compression.go)、[part_store.go](../../../../internal/engine/part_store.go)、[table_merge.go](../../../../internal/engine/table_merge.go)。
- V2 既有研究：[clock_steps/RESULTS.md](../clock_steps/RESULTS.md)、[frame_cost/RESULTS.md](../frame_cost/RESULTS.md)、[frame_fallback/README.md](../frame_fallback/README.md)、[zstd_policy_20261222/README.md](../zstd_policy_20261222/README.md)、[value_split/README.md](../value_split/README.md)、[merge_schedule/RESULTS.md](../merge_schedule/RESULTS.md)；旧列编码：[COLUMN_CODEC_RESEARCH_NOTES.md](../../../../../docs/encoding/archive/columns/COLUMN_CODEC_RESEARCH_NOTES.md)、[ENCODING_METHOD_AND_EVIDENCE.md](../../../../../docs/encoding/archive/columns/ENCODING_METHOD_AND_EVIDENCE.md)、[two_stage_tsdb_compression_spec.md](../../../../../docs/encoding/archive/baseline/two_stage_tsdb_compression_spec.md)。
- VM 源码（commit `902a7d8`）：[block.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/block.go)、[block_header.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/block_header.go)、[raw_row.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/raw_row.go)、[merge.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/merge.go)、[partition.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/partition.go)、[block_stream_writer.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/storage/block_stream_writer.go)、[encoding.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/encoding/encoding.go)、[nearest_delta.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/encoding/nearest_delta.go)、[nearest_delta2.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/encoding/nearest_delta2.go)、[decimal.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/decimal/decimal.go)、[compress.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/encoding/compress.go)、[zstd_cgo.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/lib/encoding/zstd/zstd_cgo.go)、[vmstorage_common_flags.md](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/902a7d89c61648426ddf12cf2630e2fda417a92c/docs/victoriametrics/vmstorage_common_flags.md)。
- VM 官方文档：[Key concepts（raw samples/12位/ms）](https://docs.victoriametrics.com/victoriametrics/keyconcepts/#raw-samples)、[Single-node Storage/IndexDB/Deduplication/Common flags](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#storage)、[The Life of a Metric（v1.147.0 叙述）](https://victoriametrics.com/blog/the-life-of-a-metric/)、[vmstorage merging/dedup 说明](https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/)。
- TDengine：[数据压缩（一级/二级/TSZ）](https://docs.taosdata.com/3.3.6/tdinternal/compress/)、[按列压缩配置](https://docs.taosdata.com/tdengine-sql/data-write/compress/)、[TSZ 2.4](https://docs.taosdata.com/2.4/tdinternal/tsz-compress/)。
- Prometheus：[storage](https://github.com/prometheus/prometheus/blob/a207b18efa17111cde9efef8db1ed63fe5d22f8c/docs/storage.md)、[chunks format（XOR/120 样本）](https://github.com/prometheus/prometheus/blob/a207b18efa17111cde9efef8db1ed63fe5d22f8c/tsdb/docs/format/chunks.md)、[xor.go](https://github.com/prometheus/prometheus/blob/a207b18efa17111cde9efef8db1ed63fe5d22f8c/tsdb/chunkenc/xor.go)、[head_append.go（samplesPerChunk=120）](https://github.com/prometheus/prometheus/blob/a207b18efa17111cde9efef8db1ed63fe5d22f8c/tsdb/head_append.go)。
- InfluxDB TSM：[v1 存储引擎](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/)、[encoding.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/engine/tsm1/encoding.go)、[timestamp.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/engine/tsm1/timestamp.go)、[float.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/engine/tsm1/float.go)、[int.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/engine/tsm1/int.go)、[string.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/engine/tsm1/string.go)、[config.go](https://github.com/influxdata/influxdb/blob/v1.8.10/tsdb/config.go)。
- QuestDB：[native storage](https://questdb.com/docs/architecture/storage-engine/)、[Parquet/压缩](https://questdb.com/docs/concepts/parquet/)。
- ClickHouse：[CODEC](https://clickhouse.com/docs/reference/statements/create/table/codec)（[文档源](https://github.com/ClickHouse/ClickHouse/blob/91b044d1980df254df04a749f9fc9bda078c1a18/docs/reference/statements/create/table/codec.mdx)）、[granule 默认 8192](https://clickhouse.com/docs/reference/settings/merge-tree-settings/index-granularity)、[part merges](https://clickhouse.com/docs/concepts/core-concepts/merges)。
