# 03 · 列值编码器 tsdb/columncodec

[← 底层三件套 disk/memtable/wal](02-tsdb-primitives.md) · [返回总目录](README.md) · [分区文件与归档 qvp/archive →](04-tsdb-qvp-archive.md)

## 文件清单（共 17 个 `.go` 文件，总计 3,580 行）

按推荐阅读顺序分成 5 组排列：

| 组别 | 文件 | 行数 | 一句话职责 | 建议优先级 |
|---|---|---:|---|---|
| 1 · 入口与分发 | [tsdb/columncodec/codec.go](../../tsdb/columncodec/codec.go) | 412 | `QVC\x01` 块头、`Kind`/`Strategy`/`mode` 枚举、瓦片切分、`Encode`/`Decode` 总入口与 `reader` | 必精读 |
| 1 · 入口与分发 | [tsdb/columncodec/dense_decode.go](../../tsdb/columncodec/dense_decode.go) | 102 | 稠密数值列直解、窗口跳行读取 `DecodeDenseWindow` 与合并用头部检查 `ValidateDenseHeader` | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/frame_scale.go](../../tsdb/columncodec/frame_scale.go) | 94 | 四点抽样猜倍率、精确整数刻度换算、等差步长校验与批量转刻度 | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/frame_ticks.go](../../tsdb/columncodec/frame_ticks.go) | 217 | `frameTicks` 编码选择器、`0x80` 窄基准头、等差/位图/周期/单字节增量/偏移布局 | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/frame_ticks_decode.go](../../tsdb/columncodec/frame_ticks_decode.go) | 114 | `frameTicks` 全部 9 种布局的解码与窗口跳行读取 | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/frame_ticks_merge.go](../../tsdb/columncodec/frame_ticks_merge.go) | 314 | 合并直通路径：直接解出整数刻度、直接从刻度重编码，绕过浮点往返 | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/frame_fallback.go](../../tsdb/columncodec/frame_fallback.go) | 32 | `RepairFrameTicks` 用的 16 点抽样倍率探测 `repairPlaces` | 顺带看 |
| 2 · 十进制刻度 | [tsdb/columncodec/tick_repairs.go](../../tsdb/columncodec/tick_repairs.go) | 246 | 参考刻度（嵌套 `Int64` 列）+ `word - reference` 精确位差修补（稀疏/字典/位图） | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/tick_set.go](../../tsdb/columncodec/tick_set.go) | 284 | `frameSet` 定宽低位 + 异常表 + 模 100 剩余类排名压缩与快速除法还原 | 必精读 |
| 2 · 十进制刻度 | [tsdb/columncodec/binary32_decimal.go](../../tsdb/columncodec/binary32_decimal.go) | 68 | 识别并还原“先舍入成 `float32` 再扩宽成 `float64`”的十进制读数 | 顺带看 |
| 3 · 常规浮点 | [tsdb/columncodec/float.go](../../tsdb/columncodec/float.go) | 340 | 浮点回退总调度、老式 `ticks`（XOR 修补）、XDMI 尾数裁切与纯 XOR | 必精读 |
| 4 · 整数与慢变 | [tsdb/columncodec/numbers.go](../../tsdb/columncodec/numbers.go) | 213 | 数值瓦片编解码总分发、`constant`/`rawWords`/`wordPlanes`、补丁列表与保序位映射 | 必精读 |
| 4 · 整数与慢变 | [tsdb/columncodec/residuals.go](../../tsdb/columncodec/residuals.go) | 416 | 6 种预测器与 4 类残差编码（定长低字节+异常、字节平面、Simple8b、单值游程、变宽字节流） | 必精读 |
| 4 · 整数与慢变 | [tsdb/columncodec/noise.go](../../tsdb/columncodec/noise.go) | 67 | 稀疏尖峰检测与移除（`impulse` 模式），配合 `secondDifference` 与 XOR 补丁 | 顺带看 |
| 4 · 整数与慢变 | [tsdb/columncodec/slow.go](../../tsdb/columncodec/slow.go) | 271 | 慢变化抽样判断、`tickChanges` 事件编码与 `smallSteps` 1/2 位小步进计数器 | 必精读 |
| 4 · 整数与慢变 | [tsdb/columncodec/counter_exceptions.go](../../tsdb/columncodec/counter_exceptions.go) | 119 | 带大跳变例外的 1/2 位小步进计数器 `smallStepExceptions` | 顺带看 |
| 5 · 布尔与文本 | [tsdb/columncodec/states.go](../../tsdb/columncodec/states.go) | 271 | 文本/整数字典与游程（上限 32 项）、布尔 `stateRuns` 与位图 `boolBits` | 顺带看 |

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

`tsdb/columncodec` 只管一件事：把**一列**按时间排好序的值（最多 65,536 行，外加可选的 `Valid` 有效位图）打成一段自带魔数 `QVC\x01` 的字节块，再原样解出来。

这里的“原样”是逐位无损。就算是 `Float64` 里的 `-0.0` 和 `+0.0`，或者不同负载的 `NaN`，解完之后 `math.Float64bits` 必须一模一样。唯一允许调用方自己提前量化的情况是上游传入的值已经量化好，本包里的 `Decimal` 只是“允许拿某个十进制倍率去试一试，但每一行必须验到比特完全一致，差 1 个最低位都要修补或退回”。

举个具体例子：假设有一块 512 行温度读数（`Float64` 原始 4,096 字节），数值在 `23.5, 23.5, 23.6, 23.6, 23.7...` 之间以 0.1 往上爬。走 `FrameTicks` + `Decimal: true, Places: 1` 后，先转成整数刻度 `235, 235, 236, 236, 237...`，再落入 `frameUpBits`（首值 `int16` 占 2 字节 + 511 位单调位图占 64 字节）。算上 3 字节头，整块 4,096 字节压缩成 **69 字节**，而且还没算外层整帧 Zstd 压缩。

调用方（上游分区写入/归档/合并）只通过几组导出入口打交道：
- 通用写入：`Encode` / `(*Encoder).Append`
- 专用刻度直写：`(*Encoder).AppendFrameTickValues`、`(*Encoder).AppendDecimalTicks`
- 通用读取：`Decode` / `DecodeRows`
- 稠密快路径：`DecodeDenseWords`、`DecodeDenseWindow`、`DecodeDenseFrameTicks`、`ValidateDenseHeader`

### 总决策树：一个瓦片（Tile）进来怎么走

下面这张图按真实调用顺序画出 `Append` -> `appendTile` -> 各编码器的完整路由、逐位无损校验点和回退方向：

```mermaid
flowchart TD
    IN["Encoder.Append(dst, col, opts)"] --> VAL{"校验 opts / validColumn / 非Float64禁usesFrameTicks"}
    VAL -->|失败| ERR["返回 ErrColumn, dst 不变"]
    VAL -->|通过| TR["选 tileRows: 默认 512; Periodic/SparseSpikes 或满足无空洞自动升 4096"]
    TR --> HDR["写 QVC\\x01 头 + 可选 Valid 位图"]
    HDR --> LOOP["逐瓦片 appendTile (每片剔除空洞值)"]

    LOOP --> K{"col.Kind"}
    K -->|String| S1{"Strategy != Raw ?"}
    S1 -->|是| S2["appendTextStates (<=32种且比原文小)"]
    S2 -->|成功| ST["textIDs(0x0C) / textRuns(0x0D)"]
    S2 -->|失败| SR["textRaw(0x0B)"]
    S1 -->|否| SR

    K -->|"Float64 / Int64 / Bool"| W0{"len == 0 或 Raw/BytePlanes"}
    W0 -->|len==0| EMP["写 0 字节"]
    W0 -->|"Raw / BytePlanes"| RAW["rawWords(0x00) / wordPlanes(0x01)"]
    W0 -->|其他| CONST{"瓦片全等?"}

    CONST -->|是| C1{"Float64且usesFrameTicks?"}
    C1 -->|是| C1A{"Decimal且2..16行且int16刻度?"}
    C1A -->|是| C1B["frameTicks(0x19) frameUpBits全0位图"]
    C1A -->|否| CSTD["constant(0x02)"]
    C1 -->|否| C2{"Int64且Auto/CounterExceptions且varint<7B?"}
    C2 -->|是| C2A["smallSteps(0x0F) planes=0"]
    C2 -->|否| CSTD

    CONST -->|否| K2{"Kind"}
    K2 -->|Bool| BL["appendBoolStates: stateRuns(0x04) 或 boolBits(0x05)"]

    K2 -->|Int64| I1{"Auto / CounterExceptions?"}
    I1 -->|是| I2["appendSmallSteps (len>=32, 步进0..3且非全等)"]
    I2 -->|成功| IS["smallSteps(0x0F) planes=1/2"]
    I2 -->|失败| I3{"CounterExceptions?"}
    I3 -->|是| I4["appendSmallStepExceptions (例外<=n/4, <1B/行)"]
    I4 -->|成功| ISE["smallStepExceptions(0x10)"]
    I4 -->|失败| IW
    I3 -->|否| IW
    I1 -->|否| IW["wordStates (<=32种, 64行采样<=8, 体积<原始50%)"]
    IW -->|成功| IWS["stateIDs(0x03) / stateRuns(0x04)"]
    IW -->|失败| INUM["numeric(0x06) 采样选predictor + keepOrRaw"]

    K2 -->|Float64| F0{"Strategy.usesFrameTicks()?"}
    F0 -->|是| FF["appendFramedFloats"]
    FF --> FFD{"o.Decimal?"}
    FFD -->|是| FFT1["appendFrameTicks (逐行exactFrameTick校验)"]
    FFT1 -->|成功| FOUT1["frameTicks(0x19) / tickChanges(0x0E) / rawWords(0x00)"]
    FFT1 -->|失败| FB32["appendBinary32Decimal (逐行float32扩宽校验, <2+4n)"]
    FFD -->|否| FSCALE{"len>=4 且 4点抽样frameScale命中?"}
    FSCALE -->|widened| FB32
    FSCALE -->|exact| FFT1
    FSCALE -->|未命中| FFAIL["frame路径失败"]
    FB32 -->|成功| FOUT2["binary32Decimal(0x16)"]
    FB32 -->|失败| FFAIL

    FFAIL --> RFT{"RepairFrameTicks && !Decimal?"}
    RFT -->|是| RFT1["先编 Auto fallback 作基准, 再 16点 repairPlaces + appendTickRepairs, 更小才替换"]
    RFT -->|否| FFB
    F0 -->|否| FFB["appendFloatFallback (若从Frame失败进入则先置Strategy=Auto)"]

    FFB --> FP{"Periodic 且 len/Period>=2?"}
    FP -->|是| FP1["Decimal先试 appendTicks(period,可修补), 否则 periodXOR(0x09) + keepOrRaw"]
    FP -->|否| FS{"SparseSpikes?"}
    FS -->|是| FS1["appendImpulses (len>=16, 补丁<=n/16) -> impulse(0x0A) 或退回 Auto"]
    FS -->|否| FD{"o.Decimal?"}
    FD -->|是| FD1["Auto或XOR回退策略先试 appendTickChanges -> tickChanges(0x0E)"]
    FD1 -->|失败| FD2{"Strategy == TickRepairs?"}
    FD2 -->|是| FD2A["appendTickRepairs -> tickRepairs(0x17) 或 ticks(0x07)"]
    FD2 -->|否| FD3{"Strategy != SplitTail?"}
    FD3 -->|是| FD3A["appendTicks (逐行tickFor, 仅IntegerTicks允许<=n/8补丁) -> ticks(0x07)"]
    FD3 -->|否| FD4["Places>0 试 appendFloatTail (XDMI尾数裁切) -> floatTail(0x08)"]
    FD2A -->|失败| FD4
    FD3A -->|失败| FD4
    FD4 -->|失败| FXOR
    FD -->|否| FXOR["纯XOR分支: 采样24对相邻值, >=一半>=54位或len<4 -> rawWords(0x00)"]
    FXOR -->|否则| FXOR2["floatTail(0x08, places=0, cut=0) + previousXOR + keepOrRaw"]
```

---

## 二、先拆最容易看晕的雷

### 雷 1：全部 `mode` 编号查字典速查表

编码号写在每个瓦片的第一个字节（[codec.go:119-143](../../tsdb/columncodec/codec.go#L119-L143)）。注意 **`0x11–0x15` 和 `0x18` 是历史保留号**，现行解码器直接判损坏。

| 编号 | 枚举名 | 适用 `Kind` | 瓦片体写什么（紧跟 1 字节 `mode` 后） | 哪个文件写 | 哪个文件解 |
|---:|---|---|---|---|---|
| `0x00` | `rawWords` | F64/I64/Bool | `8*n` 字节小端原始 `uint64`（行序） | `numbers.go` (`appendRaw`) | `numbers.go` / `dense_decode.go` |
| `0x01` | `wordPlanes` | F64/I64/Bool | `8` 个字节平面，每面 `n` 字节（从低字节到高字节） | `numbers.go` (`appendRaw`) | `numbers.go` (`readWordsWidth`) |
| `0x02` | `constant` | F64/I64/Bool | `8` 字节小端常量值 | `numbers.go` / `float.go` / `frame_ticks_merge.go` | `numbers.go` / `dense_decode.go` |
| `0x03` | `stateIDs` | I64/Bool | `dictLen(1B)` + `dictLen*8B` 字典 + `n` 字节行 ID | `states.go` (`wordStates`) | `states.go` (`readWordStates`) |
| `0x04` | `stateRuns` | I64/Bool | `dictLen(1B)` + `dictLen*8B` 字典 + `runs(uv)` + `runs` 字节 ID + `runs` 个游程长度`(uv)` | `states.go` (`wordStates`/`appendBoolStates`) | `states.go` (`readWordStates`) |
| `0x05` | `boolBits` | Bool | `(n+7)/8` 字节位图，尾部未使用位必须为 0 | `states.go` (`appendBoolBitmap`) | `numbers.go` (`readWords`) |
| `0x06` | `numeric` | I64 | `predictor(0..2)` + 可选 `base(8B)` + 种子值 + 残差流 | `numbers.go` -> `residuals.go` | `numbers.go` -> `residuals.go` |
| `0x07` | `ticks` | F64 | `places(1B)` + `predictor(0..3)` + 可选 `period/base` + 种子 + 残差 + XOR 补丁列表 | `float.go` (`appendTickPrediction`) | `float.go` (`readFloats`) |
| `0x08` | `floatTail` | F64 | `places(1B)` + `cut(1B)` + `previousXOR(4)` + 1 种子 + 残差 + 低位补丁（`cut==0` 时补丁数必须为 0） | `float.go` (`appendFloatTail`/`appendFloatFallback`) | `float.go` (`readFloatTail`) |
| `0x09` | `periodXOR` | F64 | `samePhaseXOR(5)` + `period(uv)` + `period` 个种子 + 残差 | `float.go` (`appendFloatFallback`) | `float.go` (`readFloats`) |
| `0x0A` | `impulse` | F64 | `secondDifference(1)` + 2 种子(`ordered`变换) + 残差 + XOR 补丁列表 | `noise.go` (`appendImpulses`) | `float.go` (`readFloats`) |
| `0x0B` | `textRaw` | String | `n` 个 `len(uv) + raw bytes` | `states.go` (`appendText`) | `states.go` (`readText`) |
| `0x0C` | `textIDs` | String | `dictLen(1B)` + `dictLen` 个字符串 + `n` 字节行 ID | `states.go` (`appendTextStates`) | `states.go` (`readText`) |
| `0x0D` | `textRuns` | String | `dictLen(1B)` + `dictLen` 个字符串 + `runs(uv)` + `runs` 字节 ID + `runs` 个游程长度`(uv)` | `states.go` (`appendTextStates`) | `states.go` (`readText`) |
| `0x0E` | `tickChanges` | F64 | `places(1B)` + `zigzag(first)(uv)` + `(count<<2 \| submode)(uv)` + `count` 个行间隔`(uv)` + 符号位图或增量 | `slow.go` (`appendTickEvents`) | `slow.go` (`readTickChanges`) |
| `0x0F` | `smallSteps` | I64 | `planes(0/1/2)` + `zigzag(first)(uv)` + `planes * ((n-1+7)/8)` 字节位平面 | `slow.go` (`appendSmallSteps`) / `numbers.go`(0) | `slow.go` (`readSmallSteps`) |
| `0x10` | `smallStepExceptions` | I64 | `planes(1/2)` + `zigzag(first)(uv)` + 位平面 + `count(uv)` + `count` 对 `(gap(uv), zigzag(delta)(uv))` | `counter_exceptions.go` | `counter_exceptions.go` |
| `0x11`–`0x15` | 保留 | — | 已废弃，现行解码器直接判 `ErrFormat` | — | — |
| `0x16` | `binary32Decimal` | F64 | `places(1B)` + 一整个嵌套 `Int64` 瓦片（无外层 `QVC\x01` 头） | `binary32_decimal.go` | `binary32_decimal.go` |
| `0x17` | `tickRepairs` | F64 | `places(1B)` + 嵌套 `Int64` 瓦片 + `layout(0..2)` + 位差修补数据 | `tick_repairs.go` | `tick_repairs.go` / `dense_decode.go` |
| `0x18` | 保留 | — | 已废弃，现行解码器直接判 `ErrFormat` | — | — |
| `0x19` | `frameTicks` | F64 | `places(1B)` + `layout(0..8, 可带 0x80)` + `first(2B int16 或 uv)` + 布局体 | `frame_ticks.go` / `frame_ticks_merge.go` / `tick_set.go` | `frame_ticks_decode.go` / `frame_ticks_merge.go` |

顺手把 4 套“二级子布局字节”也列在一起，省得翻文件来回找：

| 所属 `mode` | 子布局/标记值 | 含义 | 定义位置 |
|---|---|---|---|
| `frameTicks (0x19)` | `0` `frameStride` / `1` `frameUpBits` / `2` `frameDownBits` / `3` `frameDelta8` / `4` `frameOffset8` / `5` `frameOffset16` / `6` `framePeriodicUp` / `7` `framePeriodicDown` / `8` `frameSet` | 9 种整数刻度布局；高比特 `0x80` (`frameNarrowBase`) 表示首刻度走 `int16` 小端（禁用于 `offset8/16`） | `frame_ticks.go:9-20`, `tick_set.go:13-14` |
| `tickRepairs (0x17)` | `0` `sparseTickRepairs` / `1` `dictionaryTickRepairs` / `2` `bitmapTickRepairs` | 稀疏 `(gap, zigzag(diff))` / 1..255 项字典 + 每行 1B ID / 位图 + 逐项 `zigzag(diff)` | `tick_repairs.go:10-14` |
| `tickChanges (0x0E)` | `0` `mixedDelta` / `1` `allUp` / `2` `allDown` / `3` `unitSigns` | 混合增量 / 全 `+1` / 全 `-1` / `±1` 符号位图（`0` 代表 `+1`，`1` 代表 `-1`） | `slow.go:48-53` |
| `residuals.go` 残差体 | `0x00..0x08` / `0x12..0x18` / `0x20` / `0x21` / `0x22` | 行序定宽低字节+异常 / 字节平面(`0x10\|width`, `width>=2`) / `residualPacked`(Simple8b) / `residualRun`(全等游程) / `residualWidths`(每行1B宽度+有效低字节) | `residuals.go:88-93` |

注：`uv` 表示无符号变长整数 `binary.AppendUvarint`。

### 雷 2：`QVC\x01` 块与瓦片字节布局（没有瓦片偏移表！）

```text
+------------+------+-------+----------+--------------+--------------------+---------+---------+---
| "QVC\x01"  | kind | flags | rows(uv) | tileRows(uv) | valid bitmap(可选) | Tile #0 | Tile #1 | ...
|   4 bytes  |  1B  |  1B   |  uvarint |   uvarint    | flags&1: (rows+7)/8| 变长    | 变长    |
+------------+------+-------+----------+--------------+--------------------+---------+---------+---
```

两个设计事实必须先记住：
1. **没有瓦片偏移索引表**。哪怕 `DecodeDenseWindow` 只要最后 10 行，也得从 Tile #0 一路往后吃字节，顺便校验前面每个瓦片格式合法。
2. **全空瓦片占 0 字节**。如果某个瓦片的 `Valid` 位图全是 0（`count == 0`），编码器跳过不写，解码器 `decode` 看到 `count == 0` 直接 `continue`（[codec.go:322-324](../../tsdb/columncodec/codec.go#L322-L324)）。

### 雷 3：浮点十进制有 4 条路，别混成一锅

| 模式 | 目标场景 | 误差怎么处理 | `DecodeDenseWindow` 能跳吗 | `DecodeDenseFrameTicks` 接吗 |
|---|---|---|---|---|
| `frameTicks (0x19)` | 外层还要过整帧压缩（如 Zstd），优先字节对齐 | 不修补；必须每行 `float64(q)/10^p` 逐位相等 | 能（按布局部分或完全跳过） | **接**（要求 `places` 一致） |
| `binary32Decimal (0x16)` | 原始传感器先转 `float32` 再扩宽成 `float64` | 不修补；必须 `float64(float32(float64(q)/10^p))` 逐位相等 | 不能，全瓦片解 | 不接，退回浮点路径 |
| `ticks (0x07)` | 老路/指定 `IntegerTicks`/周期浮点 | 用 `word ^ reference` 的 **XOR 补丁**（仅 `correct=true` 允许） | 不能，全瓦片解 | 不接 |
| `tickRepairs (0x17)` | 接近某十进制网格但带少量或重复固定位差 | 用 `word - reference` 的**整数减法差值** + 嵌套 `Int64` 参考列 | 半能（参考列全解，按子布局省掉部分浮点除法） | 不接 |

### 雷 4：写完代码最容易踩的 4 个坑

1. **`ValidateDenseHeader` 放过了一批非法 mode**：[dense_decode.go:62](../../tsdb/columncodec/dense_decode.go#L62) 只判断 `mode(r.data[0]) > frameTicks`。保留号 `0x11–0x15`、`0x18`，甚至 `textRaw..textRuns`（`0x0B..0x0D`）或配错 `Kind` 的首字节都会通过 `ValidateDenseHeader`，只有真正解码时才报错。
2. **`FrameTicks` 策略不一定只写 `frameTicks` 字节**：它还会发出 `tickChanges (0x0E)`、`constant (0x02)`、`binary32Decimal (0x16)` 或 `rawWords (0x00)`。而合并快路径 `DecodeDenseFrameTicks` 只接收 `frameTicks` 和能精确转刻度的 `constant`；遇到 `tickChanges` 会返回 `(false, nil)`，让上层退回 `DecodeDenseWords`。
3. **`RepairFrameTicks` 在 `Decimal: true` 时不会走 `repairPlaces`**：看 [float.go:21](../../tsdb/columncodec/float.go#L21)，判断写的是 `if o.Strategy == RepairFrameTicks && !o.Decimal`。带着 `Decimal: true` 调 `RepairFrameTicks`，两路 `frame` 失败后直接落入 `Auto` 回退，压根不尝试 `tickRepairs`。另外列里有空洞（`c.Valid != nil`）时，[codec.go:259-261](../../tsdb/columncodec/codec.go#L259-L261) 会把 `RepairFrameTicks` 降级成 `FrameTicks`。
4. **`floatTail (0x08)` 一号两用**：`places > 0 && cut > 0` 是 XDMI 尾数裁切；`places == 0 && cut == 0` 是不裁尾数的全精度 `previousXOR`。解码时强校验 `(cut == 0) == (places == 0)`（[float.go:302](../../tsdb/columncodec/float.go#L302)）。

---

## 三、逐文件精读

### 第 1 组：总入口、格式头、tile 切分和解码分发

#### 1. `codec.go`（412 行）

**职责**：定义公共类型（`Kind`、`Column`、`Strategy`、`Options`、`Encoder`）、内部 `mode` 常量、`QVC\x01` 编解码框架和防越界 `reader`。

**关键常量与类型**：
- `MaxRows = 65536`、`defaultTileRows = 512`、`maxTileRows = 4096`、`maxBlockBytes = 64 << 20`、`magic = "QVC\x01"`（[codec.go:12-19](../../tsdb/columncodec/codec.go#L12-L19)）。
- `Kind`：`Float64=1, Int64=2, Bool=3, String=4`（[codec.go:29-34](../../tsdb/columncodec/codec.go#L29-L34)）。注意 `0` 非法。
- `Strategy` 共 13 个值（`0..12`）：`Auto`、`Raw`、`BytePlanes`、`IntegerTicks`、`SplitTail`、`Periodic`、`SparseSpikes`、`CounterExceptions`、`XORRowFallback`、`XORWidthFallback`、`TickRepairs`、`FrameTicks`、`RepairFrameTicks`（[codec.go:59-73](../../tsdb/columncodec/codec.go#L59-L73)）。
  - `usesFrameTicks()` 只含 `FrameTicks` 和 `RepairFrameTicks`。
  - `usesFloatXORFallback()` 含 `XORRowFallback`、`XORWidthFallback`、`TickRepairs`。

| `Encoder` 复用字段 | 存什么 | 谁改 | 并发安全性 |
|---|---|---|---|
| `repairBuf []byte` | `RepairFrameTicks` 试编 `tickRepairs` 的独立输出 | `appendFloats` | 非并发安全，每个调用方独享一个 `Encoder` |
| `words []uint64` | 稀疏列剔除空洞后的紧凑瓦片，或 `appendRawTicks` 的临时浮点位 | `appendTile` / `appendRawTicks` | 同上 |
| `values []uint64` | 缩放后的整数刻度、`ordered` 浮点字或裁尾后的高位字 | `appendFrameTicks` / `appendRepairBody` / `appendBinary32Decimal` / `appendTicks` / `appendFloatTail` / `appendImpulses` | 同上 |
| `residuals []uint64` | 预测器算出的残差数组 | `appendPrediction` | 同上 |
| `packed []uint64` | 传给 `simple8b.EncodeAll` 的可写切片 | `appendResiduals` | 同上 |
| `text []string` | 稀疏字符串列剔除空洞后的切片（用完 `clear` 防持有引用） | `appendTile` | 同上 |
| `patches []patch` | 各类异常补丁 / 变化事件 | `appendRepairBody` / `appendTicks` / `appendFloatTail` / `appendImpulses` / `appendTickChanges` | 同上 |
| `repairIDs map[uint64]byte` | `tickRepairs` 字典模式的值->ID 表（每次 `clear`） | `appendRepairIDs` | 同上 |

**核心流程**：
- `Options.tileRows()`（[codec.go:104-116](../../tsdb/columncodec/codec.go#L104-L116)）：校验 `Strategy <= RepairFrameTicks`、`0 <= TileRows <= 4096`、`Places <= 19`、`0 <= Period < 4096`，且 `Periodic` 必须 `Period >= 2`。`TileRows == 0` 时，`Periodic` 和 `SparseSpikes` 直接取 `4096`，其余取 `512`。
- `(*Encoder).Append`（[codec.go:161-183](../../tsdb/columncodec/codec.go#L161-L183)）：
  1. 校验选项、`validColumn(c)`（含 `Bool` 有效行 `<= 1`、`String` 有效字节总数 `<= 64MiB`、`Valid` 尾位全 0），且 `c.Kind != Float64` 禁用 `usesFrameTicks()`。
  2. 当 `TileRows == 0 && c.Valid == nil && c.Rows() > 512` 时，两类情况自动把瓦片扩大到 `4096`：
     - `Float64 && Decimal && (Auto || usesFrameTicks() || usesFloatXORFallback()) && fewSampledChanges(c.Words)`
     - `Int64 && Auto && smallCounterBlock(c.Words)`
     （注意：`CounterExceptions` **不会**触发自动升到 4096。）
  3. 写头，逐瓦片调 `appendTile`。若总字节超 `maxBlockBytes`，返回 `(dst, ErrColumn)`（`dst` 切片长度保持调用前不变）。
- `appendTile`（[codec.go:235-264](../../tsdb/columncodec/codec.go#L235-L264)）：有空洞时先把有效行拷到 `e.text`/`e.words` 紧凑前缀；`RepairFrameTicks` 降级为 `FrameTicks`；如果本片确实有缺失行（`len(words) != end-first`），`Periodic` 降级为 `Auto`（因为剔除空洞后下标不再等距采样）。
- `decode`（[codec.go:286-347](../../tsdb/columncodec/codec.go#L286-L347)）：校验魔数、头字段、可选 `expected` 行数（提前拦截恶意分配）。逐瓦片先解到紧凑前缀 `dst[first:first+count]`，再调用 `scatter`（[codec.go:351-358](../../tsdb/columncodec/codec.go#L351-L358)）**倒序**搬回原下标并把缺失行清零。字符串累计长度也受 `maxBlockBytes` 限制，防字典放大炸弹。最后要求 `len(r.data) == 0`，不允许多余尾字节。
- `reader`（[codec.go:366-412](../../tsdb/columncodec/codec.go#L366-L412)）：粘性错误标记 `r.bad`，越界/负数/坏 uvarint 都置 `r.bad = true` 返回零值，外层只在关键节点和结尾检查一次，少写很多重复 `if err != nil`。

**读这里最容易问号脸的地方**：
- `String` 的 `appendText(dst, ..., o.Strategy != Raw)`（[codec.go:238, 246](../../tsdb/columncodec/codec.go#L238)）：只要策略不是 `Raw`，哪怕你传了 `BytePlanes` 或 `Periodic`，字符串都会启用字典/游程。
- `scatter` 必须从后往前填，否则会覆盖前面还没读的紧凑前缀值。

#### 2. `dense_decode.go`（102 行）

**职责**：为没有空洞（`flags == 0`）的数值列提供零拷贝式缓冲解码 `DecodeDenseWords`、窗口解码 `DecodeDenseWindow` 和合并阶段头部校验 `ValidateDenseHeader`。

**核心流程**：
- `DecodeDenseWindow`（[dense_decode.go:16-46](../../tsdb/columncodec/dense_decode.go#L16-L46)）：
  - 入参 `lo, hi` 只定义成功后的 `dst[lo:hi]`，其余位置可能被预测器当草稿改写（全列仍然必须完整校验）。
  - 对每个瓦片算交集 `[a, b]`。如果请求整片（`a == 0 && b == len(tile)`）、或 `kind == Bool`、或 `len(r.data) == 0`（防止下面 `r.data[0]` 越界 panic），走 `readWords`；否则走 `readWindow`。
- `readWindow`（[dense_decode.go:70-102](../../tsdb/columncodec/dense_decode.go#L70-L102)）：决定能不能跳过不需要行的数值重建。

**窗口读取到底能跳什么、不能跳什么**：

| 条件 / `mode` | 行为 | 省掉了什么 | 仍然全瓦片做什么 |
|---|---|---|---|
| `kind == Bool`（任意 `mode`） | 直接走 `readWords` | 什么都不省 | 全部解码并检查每行 `<= 1`（[numbers.go:163-169](../../tsdb/columncodec/numbers.go#L163-L169)） |
| `rawWords (0x00)` | 切出 `8*len(tile)` 字节，只读 `[lo, hi)` | 跳过窗口外小端解包与写内存 | 消费并校验总长度 |
| `constant (0x02)` | 读 8B 常量，只填 `dst[lo:hi]` | 跳过窗口外赋值 | 消费 8B 常量 |
| `frameTicks (0x19)`（仅 F64） | 进 `readFrameWindow` | 见第 2 组 `frame_ticks_decode.go` 细表 | 消费并校验布局头、位图尾位、异常表 |
| `tickRepairs (0x17)`（仅 F64） | 进 `readRepairWindow` | `dictionaryTickRepairs` 跳过窗口外浮点转换与加表；`sparse`/`bitmap` 跳过窗口外浮点转换 | **嵌套 `Int64` 参考列永远全解**；`sparse`/`bitmap` 仍执行 `dst[i] += unzigzag(value)`；`dictionary` 仍校验全量 `ids <= count` |
| 其他全部 mode（`wordPlanes`、`stateIDs`、`stateRuns`、`numeric`、`ticks`、`floatTail`、`periodXOR`、`impulse`、`tickChanges`、`smallSteps`、`smallStepExceptions`、`binary32Decimal`） | 回退 `readWords` | 什么都不省 | 全部解码与校验 |

**读这里最容易问号脸的地方**：
- 当一个瓦片跟 `[lo, hi)` 完全没交集时，`a == b`，[dense_decode.go:34](../../tsdb/columncodec/dense_decode.go#L34) **还是会调 `readWindow`**（而不是直接跳过），就是为了把这段载荷消费掉、验完整性，并推进 `r.data` 到下一个瓦片。
- `ValidateDenseHeader`（[dense_decode.go:50-66](../../tsdb/columncodec/dense_decode.go#L50-L66)）只做浅校验（`magic`、`kind`、`flags==0`、`rows==expectedRows`、`tileRows>=1`、`len(r.data)>0` 且 `mode(r.data[0]) <= frameTicks`），不检查后续瓦片和保留号 `0x11–0x15`、`0x18`，供合并路径直搬整段原样字节时当快速闸门。

---

### 第 2 组：浮点十进制刻度体系（8 个文件）

这组是整个包代码量最大、也最容易看绕的地方。核心思想很简单：**如果一列 `float64` 其实是从整数除以 `10^places` 来的，把它还原成整数 `q`，就能用字节对齐的小步长/位图/定宽集合压紧，甚至在合并时直接拿整数 `q` 重编码，完全绕开浮点乘除。**

#### 3. `frame_scale.go`（94 行）

**职责**：给 `frameTicks` 提供倍率猜测、单值精确刻度校验、等差校验和整数数组填充。

- `frameScale(words)`（[frame_scale.go:7-29](../../tsdb/columncodec/frame_scale.go#L7-L29)）：没有 `Decimal` 提示时，只抽 **4 个点**：`0`、`len/3`、`2*len/3`、`len-1`。
  1. 先判断这 4 个点是否全部满足 `word == widenedFloat32(float64frombits(word))`，记录 `mayWiden`。
  2. 从 `places = 0` 试到 `7`（只试到 7 位小数！），用 `tickReference(word, 10^places)` 检查 4 个点是否全部精确等于原位模式（`exact`），或全部精确等于转成 `float32` 再扩宽后的位模式（`asFloat32`）。
  3. 找到的第一个 `places` 立刻返回 `(places, !exact, true)`——优先选更小的 `places`，优先 `exact` 而不是 `widened`。
  4. **抽样永远不放行有损**：返回后写入器还会逐行核对每一比特。
- `exactFrameTick(word, scale)`（[frame_scale.go:31-46](../../tsdb/columncodec/frame_scale.go#L31-L46)）：
  - `product := math.Float64frombits(word) * scale`
  - 用开区间 `!(product > -0x1p62 && product < 0x1p62)` 一次排除超界、`NaN`、`±Inf`。
  - 如果 `|product| >= 2^52`（此时 `float64` 已经没有小数部分），直接截断 `int64(product)`；否则加/减 `0.5` 四舍五入（远离零取整）。
  - 最后**硬核对** `math.Float64bits(float64(q)/scale) == word`。这一步顺便挡住了 `-0.0`（因为 `float64(0)/scale` 是 `+0.0`，位模式不同）。
- `matchesTickStride(words, first, step, scale)`（[frame_scale.go:48-61](../../tsdb/columncodec/frame_scale.go#L48-L61)）：先验最后一个点 `last`（失败得最快），再从第 2 项累加 `step` 逐点验到 `last-1`。
- `fillFrameTicks(values, words, scale, prefix)`（[frame_scale.go:69-94](../../tsdb/columncodec/frame_scale.go#L69-L94)）：前两项已验好，若 `directByteSteps` 之前已经验过一段 `prefix` 字节增量，就直接 `unzigzag` 还原进 `values`，不用再做浮点乘法！从 `max(2, len(prefix)+1)` 开始，遇到与前一行位模式相同的读数直接复用 `values[i-1]`，同样跳过浮点乘法。顺手统计 `frameTickRange{low, high, minStep, maxStep}`。

**读这里最容易问号脸的地方**：
- `fillFrameTicks` 里用 `prefix` 还原时**没有更新 `minStep`/`maxStep`**（[frame_scale.go:72-78](../../tsdb/columncodec/frame_scale.go#L72-L78)）：因为能走到 `prefix != nil`，说明紧跟 `prefix` 的下一步就已经超过 `uint8` ZigZag 范围（不在 `[-128, 127]` 内），单调位图和 `frameDelta8` 反正都没戏了，算不算 `prefix` 的步长极值完全不影响后续选布局。

#### 4. `frame_ticks.go`（217 行）

**职责**：`frameTicks (0x19)` 的编码总控。

**头格式 `frameTickHeader`（[frame_ticks.go:22-31](../../tsdb/columncodec/frame_ticks.go#L22-L31)）**：
- `layout != frameOffset8 && layout != frameOffset16 && first ∈ [-32768, 32767]`：写 `0x19 | places | (layout | 0x80) | int16_LE(first)`，共 **5 字节定长**，让相邻通道的增量 payload 对齐，方便外层整帧压缩器抓跨列规律。
- 否则写 `0x19 | places | layout | uvarint(zigzag(first))`。

**核心函数**：
- `appendShortFrameConstant`（[frame_ticks.go:34-44](../../tsdb/columncodec/frame_ticks.go#L34-L44)）：`o.Decimal && 2 <= rows <= 16` 且刻度在 `int16` 范围内时，把短常量写成 `frameUpBits` + `(rows+6)/8` 个全 0 字节（注：`rows-1` 位占用 `((rows-1)+7)/8 = (rows+6)/8` 字节，例如 10 行写 2 个零字节，总长 7 字节，比 9 字节的 `constant` 还短，且和邻居 `frameUpBits` 对齐）。
- `appendFramedFloats`（[frame_ticks.go:46-69](../../tsdb/columncodec/frame_ticks.go#L46-L69)）：
  - `o.Decimal == true`：先试 `appendFrameTicks(dst, words, o.Places)`，失败再试 `appendBinary32Decimal(data, words, o.Places)`（因为失败时 `appendFrameTicks` 返回的是原 `dst`，长度没变）。
  - `o.Decimal == false`：长度 `< 4` 直接退回；否则 `frameScale` 猜倍率，按 `widened` 分流给 `appendBinary32Decimal` 或 `appendFrameTicks`。
- `appendFrameTicks`（[frame_ticks.go:75-148](../../tsdb/columncodec/frame_ticks.go#L75-L148)）：
  1. 验 `words[0]`、`words[1]`，算出 `step = second - first`。
  2. 全片等差（`matchesTickStride`）-> `frameStride(0)` + `varint(step)` + `keepOrRaw`。
  3. **快路径**：若 `directByteSteps(step, words)` 为真（即 `step` 不在 `{-1, 0, 1}`、能放进单字节 ZigZag `[-128, 127]`、且 `fewSampledChanges` 为假——慢变列要留给 `tickChanges`），一边转刻度一边直接往 `dst` 写 `frameDelta8(3)` 字节流，不分配/不填 `e.values`。一旦中途碰到超过 `uint8` 的 ZigZag 增量，把已写好的前缀 slice 当 `prefix` 交给 `fillFrameTicks` 继续，不浪费前面的校验！
  4. 调 `fillFrameTicks` 填完 `e.values` 和 `span`。
  5. 试 `appendTickChanges(dst, values, places, true)`（注意这里 `alreadyScaled = true`，成功会直接发出 `mode = 0x0E`！）。
  6. 按 `span` 选布局：
     - `minStep >= 0 && maxStep <= 1` -> `appendFrameSteps(..., frameUpBits, ...)`
     - `minStep >= -1 && maxStep <= 0` -> `appendFrameSteps(..., frameDownBits, ...)`
     - `minStep >= -128 && maxStep <= 127` -> `frameDelta8(3)`
     - 其余 -> `appendIrregularTicks`（在 `frameOffset8`/`frameOffset16`/`frameSet`/老式 `ticks` 之间挑），最后 `keepOrRaw`。
- `appendFrameSteps` / `regularStepChanges`（[frame_ticks.go:150-189](../../tsdb/columncodec/frame_ticks.go#L150-L189)）：长度 `>= 32` 时先检查变化点是否严格等距（如每 10 行变 1 次）。如果 `gap > 0 && last+gap >= len(values)`，改写 `framePeriodicUp(6)` 或 `framePeriodicDown(7)`，只存 `first(uv)` 和 `gap(uv)`！否则写 `(n-1+7)/8` 字节位图。
- `offsetLayout` / `appendFrameOffsets`（[frame_ticks.go:191-217](../../tsdb/columncodec/frame_ticks.go#L191-L217)）：跨度 `<= 255` 用 1 字节 `frameOffset8(4)`，否则 2 字节 `frameOffset16(5)`。如果 `span.low >= 0 && span.high < 1<<(width*8)`，**故意把 `base` 拉回 `0`**，让不同瓦片里的相同物理读数编成相同的字节值，方便整帧压缩。

#### 5. `frame_ticks_decode.go`（114 行）

**职责**：解码 `frameTicks (0x19)` 并尽量在 `[lo, hi)` 窗口外省掉计算。

- 开头先解析 `places`、`layout`、可选 `frameNarrowBase (0x80)`（若带 `0x80` 却配了 `frameOffset8/16`，直接判坏）。要求 `places <= 19` 且 `len(dst) >= 2`（单行瓦片应该走 `constant`，不会是 `frameTicks`）。
- 如果 `lo == hi`（空窗口），归一化为 `lo, hi = 0, 0`，**不写 `dst[0]` 但仍然继续消费并校验布局体**（[frame_ticks_decode.go:30-33](../../tsdb/columncodec/frame_ticks_decode.go#L30-L33)）。

**9 种 `frameTicks` 布局的窗口跳过能力**：

| `layout` | 跳过 `[0, lo)` 累加？ | 跳过 `[hi, n)` 累加？ | 跳过窗口外浮点除法？ |
|---|---|---|---|
| `frameStride (0)` | 是，直接算 `q + i*step` | 是 | 是 |
| `frameOffset8 (4)` | 是，直接下标读 `data[i]` | 是 | 是 |
| `frameOffset16 (5)` | 是，直接读 `data[i*2:]` | 是 | 是 |
| `frameSet (8)` | 是，只解包 `[lo, hi)` 低位 | 是 | 是（但全量校验所有异常位置和 `high`） |
| `frameUpBits (1)` / `frameDownBits (2)` | 否，需累加 `q` 到 `lo` | 是（循环停在 `hi-1`） | 是（仅 `i+1 >= lo` 算 `word(q)`） |
| `framePeriodicUp (6)` / `framePeriodicDown (7)` | 否，需推进 `q/next` 到 `lo` | 是（循环停在 `hi`） | 是（仅 `i >= lo` 算 `word(q)`） |
| `frameDelta8 (3)` | 否，先跑完 `1..lo-1` 累加 `q` | 是（循环停在 `hi`） | 是（仅 `max(lo,1)..hi-1` 算 `word(q)`） |

#### 6. `frame_ticks_merge.go`（314 行）

**职责**：合并旧分区时，如果参与合并的稠密 `Float64` 列本身就是同一 `places` 的 `frameTicks`（或可精确转成该 `places` 刻度的 `constant`），**直接解出整数刻度 `q`，拼起来再直接编回 `QVC\x01`**，跳过 `float64(q)/scale` 和 `exactFrameTick` 的双向往返。

- `tickBound = 1 << 62`、`validTick(q)` 校验 `int64(q) ∈ (-2^62, 2^62)`（[frame_ticks_merge.go:9-14](../../tsdb/columncodec/frame_ticks_merge.go#L9-L14)）。
- `DecodeDenseFrameTicks(data, places, dst)`（[frame_ticks_merge.go:24-72](../../tsdb/columncodec/frame_ticks_merge.go#L24-L72)）有**三种返回约定**：
  - `(true, nil)`：全列每个瓦片都精确解成整数刻度写入 `dst`，且全在 `(-2^62, 2^62)` 内。
  - `(false, nil)`：**不是数据损坏**，而是遇到了别的 `mode`（如 `tickChanges`、`binary32Decimal`、`rawWords`）、`places` 不一致、`constant` 是 `NaN/-0.0`/精度不符、或刻度累加溢出 `tickBound`。调用方回退 `DecodeDenseWords`。
  - `(false, ErrFormat)`：载荷头或内部结构损坏。
- `readFrameTickValues`（[frame_ticks_merge.go:74-193](../../tsdb/columncodec/frame_ticks_merge.go#L74-L193)）：
  - 与 `readFrameWindow` 不同，这里不做浮点除法，但每一步累加都要做 `validTick` 边界检查；`frameStride` 甚至额外防了 `int64` 加法回绕（[frame_ticks_merge.go:108-113](../../tsdb/columncodec/frame_ticks_merge.go#L108-L113)）。
  - 遇到 `frameSet` 时调用 `readTickSet(r, dst, 0, len(dst), q, 0)`——把 `scale` 传成 `0`，`readTickSet` 就直接把整数刻度 `x + base` 写进 `dst`！
- `(*Encoder).AppendFrameTickValues(dst, ticks, places, options)`（[frame_ticks_merge.go:197-216](../../tsdb/columncodec/frame_ticks_merge.go#L197-L216)）：
  - 强校验 `options.Strategy.usesFrameTicks() && options.Decimal && options.Places == places && len(ticks) <= MaxRows`。
  - 同样支持 `TileRows == 0 && len(ticks) > 512 && fewSampledChanges(ticks)` 自动升 `4096`。
  - 调用 `appendFrameTickTile`（[frame_ticks_merge.go:226-283](../../tsdb/columncodec/frame_ticks_merge.go#L226-L283)）：
    - 全等瓦片：2..16 行且在 `int16` 内写短 `frameUpBits` 全 0 位图，否则写 `constant`（只做一次 `float64(first)/scale`）。
    - 等差瓦片：`frameStride`（太长则 `appendRawTicks` 转回 `rawWords`）。
    - 慢变化瓦片：`appendTickChanges(..., true)`（`alreadyScaled = true`）。
    - 单字节增量快路径：`directByteSteps` 为真时直接打包，途中遇到超范围 ZigZag 值就丢弃半截输出，回退到原 `dst` 调 `appendWideTickTile`（[frame_ticks_merge.go:285-314](../../tsdb/columncodec/frame_ticks_merge.go#L285-L314)）。
  - 只有最终退回 `rawWords`（`appendRawTicks`）或写 `constant` 才碰一次浮点除法，其余路径全程纯粹整数运算。

**读这里最容易问号脸的地方**：
- `appendFrameTickTile` 在 `directByteSteps` 分支里一旦发现某个步长 `z > 255`，是靠把原始未改长度的 `dst` 传给 `appendWideTickTile` 来“回滚”的——它往 `dst` 的备用容量里写了字节，但没改 `dst` 本身的 `len`，所以逻辑安全（前提是调用方不会去偷看 `cap` 里的脏字节）。

#### 7. `frame_fallback.go`（32 行）

**职责**：只有 1 个函数 `repairPlaces(words)`（[frame_fallback.go:6-32](../../tsdb/columncodec/frame_fallback.go#L6-L32)），给 `RepairFrameTicks` 且没有 `Decimal` 提示的列猜一个最合适的参考小数位数 `0..7`。

- 要求 `len(words) >= 64`（`4 * 16`）。
- 均匀取 16 个样本，对 `p = 0..7` 逐一统计 `zigzag(word - ref) < 128`（即原值与十进制网格的整数位差只需 1 字节）的命中数。
- **早停**：如果某个 `p` 哪怕后面全中也凑不到 `8` 次（`samples/2`），跳过该 `p`；第 2 个样本（`i == 1`）就 0 命中，或当前最高分后面全中也到不了 `8` 次，直接返回 `(0, false)`。
- 平局选更粗的网格（`p < best`）。

#### 8. `tick_repairs.go`（246 行）

**职责**：实现 `tickRepairs (0x17)`——当浮点读数整体贴着某个 `10^places` 网格，但因为漂移/传感器偏移/单位换算带着固定的“差几个最低比特”的偏移时，用**整数减法差值 `diff = word - reference`** 代替 XOR 修补。为什么用减法不用 XOR？因为在不同参考值上，同样的 +3 个最低比特偏移，减法结果永远是 `3`，而 XOR 一旦发生借位/进位就会翻掉一长串高位，字典和 Zstd 都压不动。

- `appendTickRepairs`（[tick_repairs.go:18-24](../../tsdb/columncodec/tick_repairs.go#L18-L24)）：长度 `< 8` 时直接走老式 `appendTicks(..., 0, false)`。否则组 2 字节头 `[0x17, places]` 调 `appendRepairBody`。
- `costlyTickRepairs`（[tick_repairs.go:85-109](../../tsdb/columncodec/tick_repairs.go#L85-L109)）：剪枝器。`len >= 128` 时均匀抽 16 点；若任意一点 `tickReference` 失败直接拒；若 16 点的参考刻度不全相同（`varied`），且每一个样本的 `zigzag(word - reference)` 都 `>= 1<<28`（至少 5 字节）并且互不重复，说明修补太贵，跳过全扫。
- `appendRepairBody`（[tick_repairs.go:26-81](../../tsdb/columncodec/tick_repairs.go#L26-L81)）：
  1. 逐行算 `tickReference` 和 `diff = word - reference`，非零项记进 `e.patches`，同步累计 `positionBytes`（差值下标 varint 长度 + 总数 varint 长度）和 `repairBytes`（`zigzag(diff)` varint 长度）。
  2. 如果零修补（`len(e.patches) == 0 && header[1] <= 19`），改走 `appendTickPrediction`——**注意此时发出的是 `mode = ticks (0x07)`，不是 `0x17`**。
  3. 写 2 字节头后，直接递归调 `e.appendWords(..., Int64, e.values, Options{})` 编码参考刻度列！（这很安全，因为 `Int64` 编码不碰 `e.values`。）
  4. 算剩余预算 `budget := 8*len(words) - (len(dst) - start)`。
  5. 先算 `directBytes = repairBytes + min(positionBytes, bitmapBytes)`。若 `directBytes > len(words)+1`，试 `appendRepairIDs`（`dictionaryTickRepairs = 1`：1B count + 1..255 个非零字典项 + 每行 1B ID，ID `0` 表示精确无需修补），能打赢 `min(budget, directBytes)` 就用字典。
  6. 若 `directBytes >= budget`，回滚 `dst[:start]` 返回 `false`。
  7. 否则在 `bitmapTickRepairs (2)`（`bitmapBytes < positionBytes`）和 `sparseTickRepairs (0)`（调 `appendPatches`）间二选一。
- `readRepairWindow` / `readRepairBitmap` / `readRepairIDs`（[tick_repairs.go:153-246](../../tsdb/columncodec/tick_repairs.go#L153-L246)）：
  - 先用 `readWords(r, Int64, dst, true)` **完整解出参考整数刻度列**（借助整个 `dst` 瓦片切片当缓冲）。
  - `dictionaryTickRepairs`：先验所有 `ids[:lo]` 和 `ids[hi:]` 都不越界（`<= count`），只对 `[lo, hi)` 做浮点除法 + 加 `table[ids[i]]`。
  - `sparseTickRepairs` / `bitmapTickRepairs`：只对 `[lo, hi)` 做 `float64(int64(dst[i]))/scale` 转换，然后 `readPatches` / `readRepairBitmap` 逐补丁执行 `dst[i] += unzigzag(value)`（所有非零补丁校验 `value != 0`）。**注意**：窗口外的 `dst[i]` 也会被原地加上 `unzigzag(value)`，但不影响契约（`DecodeDenseWindow` 本就只保证 `dst[lo:hi]` 有效）。

#### 9. `tick_set.go`（284 行）

**职责**：处理“不够单调、也不在单字节增量里，但值域或模 100 小数尾数很有规律”的不规则刻度，编码成 `frameTicks` 的第 8 号布局 `frameSet`。典型数据：值域很大但大多数点落在同一个小区间，偶尔跳出几个大值；或者读数只出现 `.00, .25, .50, .75` 这 4 个尾数（模 100 只有 4 个剩余类）。

**格式布局**：
- `flag(1B)` = `width(1..32) | setRank(0x40)`（`bit 7` 必为 0，否则解码时 `w > 32` 拦截）
- `exceptions(2B uint16 LE)`
- 若带 `setRank`：`mask(13B)`，标记 `0..99` 哪些余数出现过（`mask[12]` 高 4 位必为 0，即 `<= 15`）
- `data`: `(len(v)*w + 7)/8` 字节紧凑位流，存每个值（或排名后值）的低 `w` 位，尾位必须为 0
- `exceptions` 个异常项：按行号严格递增存放 `(row uint16 LE, high uvarint)`（`high = x >> w`，要求 `high != 0` 且不超出 `uint32`）

**编码逻辑 `appendIrregularTicks`（[tick_set.go:65-177](../../tsdb/columncodec/tick_set.go#L65-L177)）**：
1. 资格限制 `eligible`：`len(v) >= 32`、值域 `span.high - span.low <= MaxUint32`，且 `span.low <= tickBound - 1 - MaxUint32*100`（保证解码端不会溢出 `int64`/`tickBound`）。
   - 不够资格时：跨度 `<= 65535` 退 `appendFrameOffsets`，否则退老式 `appendTickPrediction`（`mode = 0x07`）。
2. 若跨度 `<= 65535`，先把 `plan.bytes` 初始化成 `frameOffset8/16` 的精确字节数作擂主；否则初始化为 `MaxInt`，同时顺手用 `tickFloor` 算一个老式 `ticks` 的下界（`tickUnits` 按 `1/240` 个 8B 字对 Simple8b 估算下界，`13 + min(bytes, 8*((units+239)/240))`）。
3. `plan.consider(hist, n, header, false)`：遍历位宽 `w = 1..32`，用直方图后缀和 `tail[w]` 算出“低 `w` 位 + 每个异常 `2B row + uvarint(high)`”的总字节数，挑最小组合。
4. 模 100 剩余类排名压缩：如果 `100` 个余数中只出现了 `k < 100` 个，且按乐观估计 `int(100-k)*len(v)*2 > 13*8*int(k)` 值得花 13 字节位图，就构造 `rank[0..99] -> 0..k-1`，把每个偏移 `x` 压成 `x/100 * k + rank[x%100]`，重新跑一遍 `plan.consider(..., true)`！
   - 举个具体例子：假设读数全以 `.00, .25, .50, .75` 结尾（`k = 4`），偏移原本按 100 步跳，`x` 值被放大了 25 倍（多占约 4.6 个比特）；排名压缩后值直接缩小 25 倍，每行稳定省 4~5 位！
5. 决策收尾：
   - 跨度 `<= 65535` 且没挑出更小的 `plan.width == 0` -> 用 `appendFrameOffsets`。
   - 跨度 `> 65535` 且（`minStep == maxStep` 或 `plan.bytes >= floor.size()`）-> 实编一次 `appendTickPrediction` 比实际大小，赢了才用 `frameSet`。
6. 写紧凑低位时用 `uint64` 累积器 `acc`，凑够 32 位就小端写 4 字节；末尾不足 4 字节逐字节吐出。

**解码端最巧妙的两处（[tick_set.go:181-284](../../tsdb/columncodec/tick_set.go#L181-L284)）**：
1. **无排名无异常快路径**（`n == 0 && k == 0 && scale != 0`）：直接从 `data` 解 `[lo, hi)` 低 `w` 位，一步算出浮点位模式写进 `dst`，中间不用二次遍历。
2. **用乘法代替除以 `k`**：`inverse = ((1 << 40) + k - 1) / k`，然后：
   ```go
   hi, low := bits.Mul64(x, inverse)
   group := hi<<24 | low>>40
   x = group*100 + uint64(residues[x-group*k])
   ```
   为什么不会算错？因为把 `2^40 / k` 向上取整最多多加了 `< 1`；乘以 `x < 2^32` 再右移 40 位，误差严格 `< 2^32 / 2^40 = 1/256`。而 `k <= 100`，相邻商的距离至少是 `1/100 > 1/256`，所以绝对跨不过商边界！
- `packedOffset`（[tick_set.go:273-284](../../tsdb/columncodec/tick_set.go#L273-L284)）：一个最多 32 位的未对齐偏移最多横跨 5 个相邻字节。剩余字节 `>= 8` 时直接 `LittleEndian.Uint64` 一次读完再移位掩码；末尾不足 8 字节时倒序拼字节，不越界。
- 若 `scale == 0`（被 `frame_ticks_merge.go` 调用），跳过 `float64(int64(x))/scale`，直接把整数刻度 `x` 写入 `dst`。

#### 10. `binary32_decimal.go`（68 行）

**职责**：很多工控采集链路先把十进制小数塞进 `float32` 再转 `float64`，直接除以 `10^places` 对不上原比特（因为 `float32` 只有 24 位有效尾数），但多走一步 `float64(float32(float64(tick)/scale))` 往往能 100% 逐位还原！

- `appendBinary32Decimal`（[binary32_decimal.go:11-38](../../tsdb/columncodec/binary32_decimal.go#L11-L38)）：
  - 长度 `< 8` 直接放弃。
  - 先抽 3 个点（`0`、`len/2`、`len-1`）快速过滤，再逐行校验 `binary32Tick`（内部调 `tickReference` 并要求 `word == widenedFloat32(float64frombits(reference))`）。
  - 写头 `[0x16, places]` 后递归调 `e.appendWords(dst, Int64, e.values, Options{})`。
  - 体积门槛：`len(dst)-start >= 2 + 4*len(words)` 就回滚放弃（因为如果真存成 `float32` 也就每行 4 字节，压缩完连 `float32` 都没打赢就不值得用了）。
- `readBinary32Decimal`（[binary32_decimal.go:54-68](../../tsdb/columncodec/binary32_decimal.go#L54-L68)）：校验 `places <= 19`，调 `readWords(r, Int64, dst, true)` 全解整数刻度，再逐行转回 `widenedFloat32(float64(int64(tick))/scale)`。

---

### 第 3 组：常规浮点 XOR 与尾数裁切

#### 11. `float.go`（340 行）

**职责**：浮点的总调度器 `appendFloats`、老式回退栈 `appendFloatFallback`、老式 `ticks (0x07)`、`AppendDecimalTicks` 导出入口，以及 XDMI 尾数裁切 + 纯 XOR 的共载体 `floatTail (0x08)`。

**`appendFloats` 与 `appendFloatFallback`（[float.go:16-99](../../tsdb/columncodec/float.go#L16-L99)）**：
- `appendFloats` 先处理 `usesFrameTicks()`；如果失败，只有 `RepairFrameTicks && !o.Decimal` 会先编 `Auto` fallback 作基准，再调 `repairPlaces` + `appendTickRepairs` 进 `e.repairBuf`，只有严格更短才替换。其余情况统一降成 `Auto` 调 `appendFloatFallback`。
- `appendFloatFallback` 的优先级顺序：
  1. `Periodic && len(v)/o.Period >= 2`：`Decimal` 先试带修补的 `appendTicks(..., o.Period, true)`，否则 `periodXOR (0x09)` + `samePhaseXOR`，最后 `keepOrRaw`。
  2. `SparseSpikes`：转 `appendImpulses`（`noise.go`）。
  3. `Decimal == true`：
     - `Auto` 或 `usesFloatXORFallback()` 先试 `appendTickChanges`（`slow.go`，要求无修补、慢变化）。
     - `TickRepairs` 试 `appendTickRepairs`。
     - 其他非 `SplitTail` 策略试 `appendTicks(..., 0, o.Strategy == IntegerTicks)`——注意**只有显式 `IntegerTicks` 才允许 `appendTicks` 打 XOR 补丁**（最多 `(len(patches)+1)*8 <= len(v)`，即补丁率 `< 1/8`），`Auto` 在 `appendTicks` 里要求零补丁。
     - 若 `o.Places > 0`，再试 `appendFloatTail`。
  4. 纯 XOR 兜底：采样 2 个窗口（行 `1..12` 和 `mid-6..mid+6`，最多 24 对相邻值）。只要超过一半（`wide*2 >= sampled`）满足 `bits.Len64(v[i]^v[i-1]) >= 54`，或 `len(v) < 4`，直接写 `rawWords (0x00)` 走人。
  5. 否则写 `[floatTail(0x08), 0, 0]` + `previousXOR` + `0` 个补丁 + `keepOrRaw`。三种 `layout` 标志差异如下：
     - `Auto` 等常规策略：`allowPlanes`（宽残差可转字节平面）。
     - `XORRowFallback` / `TickRepairs`：`0`（只许行序低字节+异常）。
     - `XORWidthFallback`：`allowByteWidths`（额外比对 `residualWidths = 0x22`）。

**`tickReference` vs `tickFor`（[float.go:101-118](../../tsdb/columncodec/float.go#L101-L118)）**：
- `tickReference` 用 `math.Round(math.Float64frombits(word) * scale)`，同样以开区间 `(-2^62, 2^62)` 拦 `NaN`/`Inf`/溢出。
- `tickFor` 返回 `word ^ reference`（给 `ticks` 和 `tickChanges` 用）；而 `tick_repairs.go` 直接用 `word - reference`！

**`AppendDecimalTicks`（[float.go:160-195](../../tsdb/columncodec/float.go#L160-L195)）**：
- 导出函数，给已经量化成 `uint64(int64Tick)` 数组的调用方用，固定 `tileRows = 512`。每片依次试 `constant` -> `appendTickChanges(..., true)` -> `appendTickPrediction(..., 0, false)` -> 太长则转回 `rawWords`。

**XDMI 尾数裁切（[float.go:12-14, 197-250, 300-340](../../tsdb/columncodec/float.go#L12-L14)）**：
- `xdmiPrecision` 是 20 项表（`places = 0..19`）：`0, 4, 7, 10, 14, 17, 20, 24, 27, 30, 34, 37, 40, 44, 47, 50, 54, 57, 60, 64`（大致 `ceil(places * log2(10))`）。
- `tailCut` 遍历所有规格化浮点数（跳过 `exponent == 0` 和 `0x7ff`），按 `retain = xdmiPrecision[places] + exponent - 1023` 算出可砍掉的最小尾部比特数 `cut = min(52 - retain)`。一个都没命中返回 `0` 放弃。
- `restoreXDMI(high, scale)`：由于右移 `cut` 再左移清零是**向零截断**，还原时乘以 `scale` 后，正数向上取整 `math.Ceil(product - 1e-9)`，负数向下取整 `math.Floor(product + 1e-9)`，再除以 `scale`。
- 哪一行还原不等于原比特，就把低 `cut` 位写进 `patches`（预算 `(len(patches)+1)*8 <= len(v)`）。
- 解码端 `readFloatTail` 用栈上 64 个 `uint64` 位图（`maxTileRows/64 = 64`，恰好覆盖 4,096 行）标记哪些行被补丁精确覆盖；只对**没打补丁**的行调用 `restoreXDMI`。

**读这里最容易问号脸的地方**：
- `readFloatTail` 先校验 `high <= math.MaxUint64 >> cut`，确保高字左移回填不会丢最高位，再校验补丁值 `low < 1 << cut`（[float.go:319-332](../../tsdb/columncodec/float.go#L319-L332)）。
- 同样叫 `ticks` 逻辑，`frame_scale.go` 的 `exactFrameTick` 用的是手写 `±0.5`（大数 `>=2^52` 不加），而 `float.go` 的 `tickReference` 用的是 `math.Round`。两边结果在 `(-2^62, 2^62)` 内一致，只是写法没合并。

---

### 第 4 组：整数通用、预测残差、脉冲、慢变化、小步进例外（5 个文件）

#### 12. `numbers.go`（213 行）

**职责**：`Float64`/`Int64`/`Bool` 三类数值瓦片的编解码总路由器，外加通用补丁编码和 IEEE-754 保序双射。

- `appendWords`（[numbers.go:8-58](../../tsdb/columncodec/numbers.go#L8-L58)）：
  - 空瓦片写 0 字节；`Raw`/`BytePlanes` 直接走 `appendRaw`（连全等常量也不压缩）。
  - 全等瓦片有两个“偷空间”的特例：
    1. `Float64 && usesFrameTicks()` 调 `appendShortFrameConstant`（短常量写成 `frameUpBits`）。
    2. `Int64 && (Auto || CounterExceptions) && varintSize(zigzag(v[0])) < 7` 写成 `smallSteps(0x0F)`、`planes = 0`、`zigzag(v[0])`（最多 8 字节，比 `constant` 的 9 字节省 1~6 字节）。
  - `Int64 && (Auto || CounterExceptions)` 先试 `appendSmallSteps`，失败且是 `CounterExceptions` 再试 `appendSmallStepExceptions`。
  - `Bool` 直接去 `appendBoolStates`。
  - `Int64` 剩下的走 `wordStates`（字典/游程），失败走 `numeric (0x06)`（`samplePredictor` + `allowSimple8b|allowPlanes`）+ `keepOrRaw`。
  - `Float64` 交 `appendFloats`。
- `keepOrRaw`（[numbers.go:68-73](../../tsdb/columncodec/numbers.go#L68-L73)）：只要编码后长度 `>= 1 + 8*len(values)`，立刻丢掉编码结果改成 `rawWords`。
- `readWords`（[numbers.go:83-171](../../tsdb/columncodec/numbers.go#L83-L171)）：按 `mode` 和 `kind` 严格配对分发，末尾对 `kind == Bool` 统一加一道全行 `<= 1` 检查（连 `rawWords` 和 `constant` 都不放过）。
- `ordered` / `unordered`（[numbers.go:203-209](../../tsdb/columncodec/numbers.go#L203-L209)）：经典 IEEE-754 位模式转无符号单调序映射（正数只翻符号位，负数全位取反），让 `impulse` 能对跨零浮点做 `secondDifference`。

#### 13. `residuals.go`（416 行）

**职责**：给 `numeric`、`ticks`、`floatTail`、`periodXOR`、`impulse` 提供统一的“预测器 + 残差编码”引擎。

**6 种预测器（[residuals.go:14-21, 31-61](../../tsdb/columncodec/residuals.go#L14-L21)）**：
- `0` `firstDifference`（1 种子）：`zigzag(v[i] - v[i-1])`
- `1` `secondDifference`（2 种子）：`zigzag(v[i] - 2*v[i-1] + v[i-2])`
- `2` `blockOffset`（0 种子，头带 `base 8B`）：`v[i] - base`
- `3` `periodDifference`（`period` 种子，头带 `period uv`）：`zigzag(v[i] - v[i-period])`
- `4` `previousXOR`（1 种子）：`v[i] ^ v[i-1]`
- `5` `samePhaseXOR`（`period` 种子，头带 `period uv`）：`v[i] ^ v[i-period]`

注意所有减法都在 `uint64` 模 `2^64` 空间算，哪怕 `int64` 跨过 `MaxInt64`/`MinInt64` 发生回绕，解码端加回去依然逐位无损。`samplePredictor`（[residuals.go:65-86](../../tsdb/columncodec/residuals.go#L65-L86)）从 `firstDifference`、`blockOffset`、`secondDifference` 三者里取 3 个窗口（每窗最多 12 行）按有效字节数挑赢家。

**残差编码 `appendResiduals`（[residuals.go:169-253](../../tsdb/columncodec/residuals.go#L169-L253)）**：
1. 空数组写 `0, 0`。
2. 所有残差全等且 `(len(v) > 2 || v[0] == 0)`：写 `residualRun (0x21)` + `uvarint(v[0])`。
3. 按宽度直方图 `widths[0..8]` 枚举主干低字节宽度 `w = 0..7`（如果设了 `preserveLowByte`，跳过 `w = 0`，避免全放进异常破坏对齐），计算主干字节 `n*w` + 超宽项 `uint16 row + uvarint(high)` 的总代价，选出 `(width, best)`。一旦 `n*w + 1 >= best` 提前停。
4. 若开 `allowByteWidths`（仅 `XORWidthFallback`）：计算 `residualWidths (0x22)`（每行 1B 宽度 + 实际低字节）的精确大小 `n + sum(w*widths[w])`，若小于 `min(best, 8*n)` 直接采用。
5. 若开 `allowSimple8b` 且最大值 `<= simple8b.MaxValue` 且 `len(v) >= 8`：调用外部包 `github.com/jwilder/encoding/simple8b` 编码；若 `8*len(packed) + varintSize(len(packed)) < best`，写 `residualPacked (0x20)`。
6. 否则写主干字节：如果 `allowPlanes && width > 1`，置位 `residualPlanes (0x10)` 按字节平面切开写；否则按行序写低 `width` 字节。若 `width < 8`，紧跟 `patchCount(uv)` 和严格递增行号的 `(uint16 row, uvarint high)`。

**解码端严校验（[residuals.go:255-341](../../tsdb/columncodec/residuals.go#L255-L341)）**：
- `residualPacked` 按最多 240 项一块解包，要求总长度严格等于 `len(dst)`。
- `residualWidths` 拒绝 `width > 8` 和非最简表示（`width != 0 && data[width-1] == 0`）。
- 低字节+异常路径拒绝 `planes && width < 2`、乱序/重复行号、`high == 0` 和 `bits.Len64(high) > 64 - width*8`。

#### 14. `noise.go`（67 行）

**职责**：专门抓平稳波形里的单点尖峰（`impulse = 0x0A`，仅在显式 `Strategy == SparseSpikes` 时触发）。

- `typicalStep`（[noise.go:48-67](../../tsdb/columncodec/noise.go#L48-L67)）：3 窗口各取最多 10 个有限相邻差值，排序后取 **75 分位** `samples[n*3/4]`；全是非有限数就返回 `+Inf` 放弃抓尖峰。
- `appendImpulses`（[noise.go:8-46](../../tsdb/columncodec/noise.go#L8-L46)）：
  - 长度 `< 16` 直接 `rawWords`。
  - 对每个中间点 `i`（左右相邻点都在有限域内），满足以下 3 条才算尖峰：
    1. `a = center - left`、`b = center - right` 同号（尖峰朝同一侧突出）。
    2. `span = |right - left| <= 2 * typical`（两边本来平缓）。
    3. `distance = min(|a|, |b|) > 8 * max(typical, span)`（凸出得足够狠）。
  - 替换成 `body := math.Float64bits(left/2 + right/2)`（拆成先除 2 再相加，防大数相加溢出成 `Inf`），存 XOR 补丁 `words[i] ^ body`，然后 `i++` 跳过右邻居（右邻居刚被用来当“正常证据”）。
  - 如果补丁数 `len(e.patches)*16 > len(words)`，放弃 `impulse`，退回 `e.appendFloats(dst, words, Options{})`（即 `Auto` 且 `Decimal: false`）。
  - 编码时全数组过 `ordered()`，使用 `secondDifference` + `allowPlanes|preserveLowByte`（保留 1 个低字节给外层抓重复规律）。

#### 15. `slow.go`（271 行）

**职责**：三件事——慢变化采样函数、`tickChanges (0x0E)` 事件编码、`smallSteps (0x0F)` 小步进计数器。

1. **两个抽样器**：
   - `fewSampledChanges(values)`（[slow.go:10-26](../../tsdb/columncodec/slow.go#L10-L26)）：取 3 个窗口，每窗宽度 `width = min(24, len-1)`，总变化上限 `limit = width * 3 / 16`（**注意**：`count` 是 3 个窗口**累计**的！当 `width=24` 时，总共 72 对相邻点里最多只允许 `4` 次变化，约 5.5%）。
   - `smallCounterBlock(values)`（[slow.go:30-46](../../tsdb/columncodec/slow.go#L30-L46)）：先 3 窗口快检，再全量扫一遍；要求全块每一对相邻模 `2^64` 差值都在 `0..3` 内，才允许 `Append` 把 `Int64` 瓦片自动从 512 扩到 4,096。
2. **`tickChanges (0x0E)`**（[slow.go:57-201](../../tsdb/columncodec/slow.go#L57-L201)）：
   - 门槛：`len >= 32`、`fewSampledChanges` 通过、若 `!alreadyScaled` 必须零误差转成整数刻度、变化次数满足 `(len(patches)+1)*16 <= len(values)`（变化率 `< 1/16`）。
   - 按所有变化量的分布选 4 种 `submode`：`allUp(1)`（全 `+1`）、`allDown(2)`（全 `-1`）、`unitSigns(3)`（全 `±1`，写 1 位符号位图，**`0` 表示 `+1`、`1` 表示 `-1`**，因为 `zigzag(+1)=2` 末位是 0、`zigzag(-1)=1` 末位是 1）、`mixedDelta(0)`（uvarint ZigZag 增量）。
   - 布局上故意把所有行间隔 `event.row - last` 连续放在前面，再放符号位图/增量，让外层 Zstd 看到成串的间隔和成串的符号。
   - 解码端用固定栈数组 `var rows [maxTileRows/16]uint16`（256 项），强制校验 `n <= 256` 和 `n*16 <= len(dst)`。
3. **`smallSteps (0x0F)`**（[slow.go:205-271](../../tsdb/columncodec/slow.go#L205-L271)）：
   - 门槛：`len >= 32`、所有相邻无符号差值 `<= 3`，且**步长不能全相等**（`!varied` 返回 `false`！比如每秒固定 +1 的等差序列故意让给 `numeric` + `residualRun`，只占几个字节）。
   - 动态扩面：默认先开 1 个低位平面（装 0/1）；一旦碰到 `change >= 2`，临时补加第 2 个高位平面（并回填头字节 `dst[at+1] = 2`）。
   - 解码端同时支持 `planes == 0`（就是 `numbers.go` 塞进来的小 `Int64` 常量）。

#### 16. `counter_exceptions.go`（119 行）

**职责**：显式选择 `CounterExceptions` 时，允许计数器里偶尔掺杂大跳变/归零复位（模 `2^64` 差值为负数或 `>= 4`），用 `smallStepExceptions (0x10)` 编码。

- `counterExceptionPlan`（[counter_exceptions.go:8-49](../../tsdb/columncodec/counter_exceptions.go#L8-L49)）：
  - `n = len(values) - 1`，要求 `n >= 31`（即 `len >= 32`）。
  - 一次遍历同步给两种方案记账：1 平面（例外是 `delta > 1`）和 2 平面（例外是 `delta > 3`）。
  - 硬上限：例外数不能超过 `n/4`；且总字节数必须严格小于 `n`（1 字节/增量）。只要两平面下界都超了 `n`，立刻早停。
  - 注意：`delta` 按无符号减法算，所以归零/回退会变成接近 `2^64` 的巨大数，自动计入例外并用 `zigzag(delta)` 存成紧凑负 varint。
- `appendSmallStepExceptions` / `readSmallStepExceptions`（[counter_exceptions.go:51-119](../../tsdb/columncodec/counter_exceptions.go#L51-L119)）：
  - 位平面里，例外行对应位置留 `0`（解码端据此校验 `dst[row] != 0` 必报错，防位平面和例外表自相矛盾）。
  - 必须 `count > 0`、`gap > 0`、`delta >= 1<<planes`，最后从 `first` 做前缀和还原。

---

### 第 5 组：布尔与字符串状态/字典/连续段

#### 17. `states.go`（271 行）

**职责**：统一提供字典/游程工具（上限 `maxStates = 32`）给 `String`、`Bool` 和低基数 `Int64`。

- **文本编码 `appendText` / `appendTextStates` / `readText`（[states.go:7-87](../../tsdb/columncodec/states.go#L7-L87)）**：
  - `allowDictionary` 为假（仅 `Raw`）直接写 `textRaw (0x0B)`。
  - 用泛型 `stateTable[string]` 收集最多 32 个去重字符串、行 ID 切片和游程段数 `runs`。
  - 计算 `dictBytes + min(len(ids), runBytes(ids, runs)) < rawBytes` 才启用字典；再比较 `encodedRuns < len(ids)` 选 `textRuns (0x0D)` 还是 `textIDs (0x0C)`。
  - `readText` 里用 `string(r.take(n))` 拷贝成独立 Go `string`，避免解码结果引用调用方的原始字节切片。
- **泛型字典工具 `stateTable` / `runBytes` / `appendIDs` / `appendRunLengths` / `readIDs`（[states.go:89-174](../../tsdb/columncodec/states.go#L89-L174)）**：
  - `readIDs` 解码游程时强制检查 `runs > 0`、`id < len(dict)`、每段 `length >= 1` 且不能超出剩余行数，结尾要求 `out == len(dst)`。
- **布尔编码 `appendBoolStates`（[states.go:179-219](../../tsdb/columncodec/states.go#L179-L219)）**：
  - 到这里时常量已处理完，所以 `0` 和 `1` 都出现过。1 字节/ID 必然比位图亏，因此**永远只比较 `stateRuns` 和 `boolBits`**。
  - 2 项字典固定头 `runHeader = 2 + 8*2 = 18` 字节。位图大小 `1 + (n+7)/8 <= 23`（即 `n <= 176` 行）直接走 `boolBits (0x05)`，不用数游程。
  - 游程更小时不用哈希表，字典直接写 `[values[0], values[0]^1]`，每段 ID 按 `byte(i & 1)` 交替输出！
- **整数低基数 `wordStates` / `readWordStates`（[states.go:222-271](../../tsdb/columncodec/states.go#L222-L271)）**：
  - 先扫前 `min(64, len(values))` 行，超过 8 个不同值直接放弃，省掉建 map。
  - 建表成功（总去重数 `<= 32`）后还过两道门槛：`len(dict) > 8` 时要求 `runs*4 <= len(values)`（字典大了还频繁跳变就不划算）；总大小必须小于原始的 **一半**（`(header + min(idBytes, encodedRuns))*2 < len(values)*8`）。
  - 满足就在 `stateIDs (0x03)` 和 `stateRuns (0x04)` 里挑小的；`readWordStates` 直接复用 `readIDs`。

---

## 四、合上代码自测（5 题）

1. **`frameTickHeader` 在 `first ∈ [-32768, 32767]` 且不是 `offset8/16` 时，为什么要置位 `0x80` 改用 2 字节定长 `int16`，而不是一律用 ZigZag varint？**
   - 答：不是只为了省 1 字节，而是让相邻通道/瓦片的增量流起点字节对齐，方便外层整帧压缩器抓跨列重复模式；`offset8/16` 已经常把 `base` 拉回 `0`（同样对齐），所以不需要走 `0x80` 分支（[frame_ticks.go:22-31, 196-198](../../tsdb/columncodec/frame_ticks.go#L22-L31)）。

2. **分别写出下面两块瓦片的第一个 `mode` 字节和完整字节长度：**
   - **(a) 1,000 个全等于 `5` 的 `Int64`（`Strategy: Auto`）**
   - **(b) 10 个全等于 `1.5` 的 `Float64`（`Strategy: FrameTicks, Decimal: true, Places: 1`）**
   - 答：
     - (a) `zigzag(5) = 10`，`varintSize(10) = 1 < 7`，走 `smallSteps (0x0F)`、`planes = 0`、`uvarint(10)`，瓦片体共 **3 字节**（`0x0F 0x00 0x0A`）。
     - (b) `exactFrameTick(1.5, 10) = 15`，`2 <= 10 <= 16` 且在 `int16` 内，走 `appendShortFrameConstant`：`frameTicks (0x19)`、`places = 1`、`frameUpBits|0x80 = 0x81`、`int16_LE(15) = 0x0F 0x00`、`(10+6)/8 = 2` 个零字节，瓦片体共 **7 字节**。

3. **`DecodeDenseWindow` 只请求 `[100, 110)` 时，遇到以下两种瓦片分别会跳过什么、不能跳过什么？**
   - **(a) `Float64` 的 `tickRepairs (0x17)` 瓦片（512 行，`dictionaryTickRepairs`）**
   - **(b) `Bool` 的 `rawWords (0x00)` 瓦片（512 行）**
   - 答：
     - (a) 嵌套 `Int64` 参考列必须**全瓦片解码**；字典外所有行的 `ids` 也必须校验 `<= count`；只有 `[100, 110)` 这 10 行做 `float64(int64(tick))/scale + table[ids[i]]`（[tick_repairs.go:160, 226-245](../../tsdb/columncodec/tick_repairs.go#L160)）。
     - (b) **什么都不跳过**！`DecodeDenseWindow` 对 `kind == Bool` 一律走完整 `readWords`，逐行验 `word <= 1`（[dense_decode.go:34](../../tsdb/columncodec/dense_decode.go#L34)、[numbers.go:163-169](../../tsdb/columncodec/numbers.go#L163-L169)）。

4. **`DecodeDenseFrameTicks` 遇到某个瓦片是 `tickChanges (0x0E)`，或 `frameTicks` 的 `places != wantPlaces`，会返回什么？和载荷字节损坏怎么区分？**
   - 答：两种情况都返回 `(false, nil)`，表示“载荷可能好好的，只是不符合直通整数刻度条件，调用方回退 `DecodeDenseWords`”；只有载荷头/长度/位图尾位/非法 `layout` 等损坏才返回 `(false, ErrFormat)`（[frame_ticks_merge.go:20-23, 56-66](../../tsdb/columncodec/frame_ticks_merge.go#L20-L23)）。

5. **`tick_set.go` 模 100 排名解码用 `inverse = ((1<<40)+k-1)/k` 和 `group = hi<<24 | low>>40` 代替整数除法 `x / k`，在 `x < 2^32`、`1 <= k <= 100` 时为什么保证不出错？**
   - 答：向上取整给 `2^40/k` 最多加不到 `1`；乘上 `x < 2^32` 再除以 `2^40`，对 `x/k` 的正偏差严格 `< 2^32/2^40 = 1/256`。而 `k <= 100`，`x/k` 的小数部分距离下一个整数至少差 `1/k >= 1/100 > 1/256`，所以绝对不会多进 1（[tick_set.go:254-264](../../tsdb/columncodec/tick_set.go#L254-L264)）。
