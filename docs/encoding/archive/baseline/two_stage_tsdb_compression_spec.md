# 两阶段自适应时序列式压缩算法设计规范（评审交割版）

> **文档目的**：本文档面向架构与算法评审 Agent，完整阐述一套面向时序数据库（TSDB）的**“自适应一阶段编码 + 二阶段通用无损压缩（Zstd/LZ4）”**协同算法方案。文档除给出具体的二进制格式、算子定义与编解码逻辑外，重点说明每项设计背后的**第一性原理与工程取舍**，便于评审方评估其压缩率上限、鲁棒性、CPU/内存局部性与精度边界。

---

## 1. 核心设计哲学与“为什么这么做”（Design Rationale）

传统时序压缩（如 Gorilla、Simple-8b、LEB128）主要针对**无二阶段压缩**的流式场景设计，核心思路是“在比特级别能省 1 bit 是 1 bit”。但在引入 **Zstd / LZ4** 作为二阶段通用压缩引擎后，一阶段继续做传统的极简 bit 打包往往会出现**负协同效应**。本方案围绕二阶段引擎的底层工作机制（**LZ77 字节滑动窗口 + FSE/Huffman 字节级熵编码**），确立以下四项核心设计原则：

### 1.1 字节对齐与留白优于跨字节 Bit-packing（为何二阶段用 Zstd 时不选用 `Simple-8b`）
* **为什么**：LZ4 / Zstd 的最小匹配粒度是字节（通常要求连续 3~4 字节完全一致），Zstd 的 FSE/Huffman 也是按 `0..255` 单字节符号统计概率分布。如果一阶段采用传统 `Simple-8b`（4-bit selector + 跨字节 3-bit/5-bit/7-bit 打包）或变长 Gorilla XOR，原本高频出现的数值（如 `0`）会落在字节的不同 bit 偏移（0~7）上，裂变成多种杂乱字节值，**直接打平二阶段的概率直方图并切断 LZ77 匹配链**；同时 `Simple-8b` 已经自己做过一遍位紧凑打包，再喂给 Zstd 只能再省 5%~10% 却要承担双份解压 CPU。
* **本方案做法**：宁可将 9~15 bit 数据向上对齐到 `16-bit (2B)` 留白，再做**字节位面拆分（Byte-Split）**（或仅在 `0..15` 值域使用固定 4-bit 半字节对齐的 `NIBBLE_4BIT`）。多出的高位零比特会聚集为连续的 `0x00` 字节流，由 Zstd 的 RLE + FSE 压到远低于 1 bit/byte（例如 95% 为 `0`、5% 为 `1` 时，FSE 可压至 0.3 bit/数以下，优于 `Simple-8b` 且无 16 路 Selector 分支跳转）。

### 1.2 瓦片化字节拆分（Tiled Byte-Split）兼顾窗口与 Cache
* **为什么**：若对一个 10MB 的大列块一次性做全局 Byte-Split，各字节面（MSB 到 LSB）之间在内存中会相距数 MB——这会直接**超出 LZ4 的 64KB 滑动窗口**，也会在解压重组时引发大量 CPU L2/L3 Cache Miss。
* **本方案做法**：按 **Tile（如每 4096 行，原始数据约 32KB）** 在局部内部分拆字节位面再依次拼接。既能让每个字节面在局部内保持数千字节的同质连续性以触发长 LZ77/RLE 匹配，又能把工作集严格锁在 **64KB L1/L2 Cache 和 LZ4 窗口** 内。

### 1.3 严格分流与 NULL 前值填充，避免污染概率分布
* **为什么**：
  1. 将变长控制头（如长度、异常标志）交错插入数据载荷中间，会直接切断相邻相似数值的 4 字节 LZ77 匹配。
  2. 将 NULL 位置填 `0` 或魔数（`-1`/`NaN`）会在平滑曲线上人为制造剧烈的正负跳变尖峰，导致差分残差暴涨。
  3. 对有符号小残差（如 `-1, +1`）直接输出二进制补码，`+1` (`0x0001`) 与 `-1` (`0xFFFF`) 高位字节在 `0x00` 与 `0xFF` 间剧烈切换，破坏高位连续性。
* **本方案做法**：`ControlStream` / `MainDataStream` / `PatchStream` **三流物理分离**；NULL 剥离至 `NullBitmap` 后在数据位**填充前一个有效值**；所有有符号残差强制做 **ZigZag 映射**集中到 `0x00` 附近。

### 1.4 负收益熔断与非平稳数据兜底
* **为什么**：`Delta` 和 `XOR` 并非免费午餐。对于独立同分布随机白噪声，统计学上一阶差分的方差是原值的两倍（$\text{Var}(X_t - X_{t-1}) = 2\text{Var}(X)$），硬做差分会**扩大值域与熵**；对于跨 $2^k$ 二进制边界的浮点抖动（如 `15.999 -> 16.001`），原生 XOR 会导致高位大面积翻转；对于 1% 偶发毛刺/丢包断档，普通编码会被迫拉宽整块位宽。
* **本方案做法**：引入**抽样成本路由 + 负收益熔断**、**保序浮点算术差分**、**PFOR 异常值剥离**以及**不规则时间戳专用 `StreamVByte`**。

---

## 2. 存储粒度与二进制块格式（Block Binary Layout）

### 2.1 预处理与分块约定
* **入块前聚簇**：在写入列式文件或后台 Compaction 时，默认已按 `(SeriesKey/Tag, Timestamp)` 排序聚簇，使单时间序列在物理上连续分布。
* **块大小建议**：每块行数 $N \in [4096, 65536]$，未压缩原始体积目标控制在 **`32KB ~ 256KB`**。太小会导致 Zstd 帧头和 FSE 码表占比过高；太大会拖累单点/小范围查询的解压延迟。

### 2.2 块结构布局

```text
+-----------------------------------------------------------------------+
| BlockHeader (固定头 + 变长扩展元数据)                                  |
|  - MagicVersion   (2B)                                                |
|  - RowCount       (4B, uint32 N)                                      |
|  - DataType       (1B: TS / INT / FLOAT / BOOL / STRING)              |
|  - Flags          (1B: HasNull, IsByteSplit, HasDict, HasPatch, ...)  |
|  - Stage1CodecID  (1B: 具体一阶段路由分支编号)                           |
|  - Stage2CodecID  (1B: NONE / LZ4 / ZSTD / ZSTD_DICT)                 |
|  - Stage1Size     (4B, 一阶段输出总字节数，用于解压预分配缓冲)            |
|  - MetaLen        (2B) + Stage1Meta (FOR_Min / Scale_K / Step /       |
|                    TileRows / Stream1Len / Stream2Len / PatchCount)   |
+-----------------------------------------------------------------------+
| NullBitmap (仅当 HasNull == 1 时存在，ceil(N / 8) 字节，可选独立压缩)     |
+-----------------------------------------------------------------------+
| Payload (经 Stage-2 压缩后的字节块；若 Stage2 == NONE 则为 Stage-1 原文)  |
|   解压后内部严格按如下顺序拼接：                                          |
|   [Stream 1: Control / TileMeta / Lengths / DictTable / EraseMeta]    |
|   [Stream 2: MainData (经 Tile 混合 / Byte-Split / Nibble / Bitset 对齐)]|
|   [Stream 3: PatchTable (PFOR 异常点: row_idx + raw_value)]           |
+-----------------------------------------------------------------------+
```

---

## 3. 一阶段核心基础算子（Primitives）

### Op-1：`NullNormalize(values, bitmap)`
* **逻辑**：若存在空值，将有效性存入 `NullBitmap`；遍历 `values`，若 `bitmap[i] == 0`，令 `values[i] = values[i-1]`（若 `i == 0` 为空，则向后找到第一个有效值填充；若全为空，直接标记 `Stage1CodecID = ALL_NULL` 并跳过后续所有步骤）。
* **目的**：使空值位置与前值差分/XOR 结果恒为 `0`，不破坏邻域平滑性。

### Op-2：`FloatToOrderedUint64(f)` / `OrderedUint64ToFloat(u)`（保序浮点双射）
* **为什么用算术差分取代部分场景的原生 XOR**：当浮点在 $2^k$ 边界附近波动（如 `15.999` 到 `16.001`）时，二进制指数位和尾数高位发生进位全翻，XOR 结果极差；而将 IEEE-754 映射为保序无符号整数后做**算术减法**，其差值依然微小。
* **编码（$2^{64}$ 全模式严格无损双射，含 `-0.0` 与 `NaN`）**：
  ```c
  uint64_t float_to_ordered_u64(double f) {
      uint64_t bits;
      memcpy(&bits, &f, 8);
      // 若符号位为0(正数): 仅翻转符号位(0x8000...); 若为1(负数): 全按位取反
      uint64_t mask = (uint64_t)((int64_t)bits >> 63) | (1ULL << 63);
      return bits ^ mask;
  }
  ```
* **解码**：
  ```c
  double ordered_u64_to_float(uint64_t u) {
      uint64_t inv_mask = (uint64_t)((int64_t)(~u) >> 63) | (1ULL << 63);
      uint64_t bits = u ^ inv_mask;
      double f;
      memcpy(&f, &bits, 8);
      return f;
  }
  ```
  *(注：`float32` 同理，使用 `int32_t` 与 `1U << 31`。)*

### Op-3：`ZigZag(x)`（无符号集中映射）
* **编码**（使用无符号转型避免 C/C++ 有符号左移 UB）：
  $$\text{ZigZag}(x) = (\text{uint64}(x) \ll 1) \oplus \text{uint64}(x \gg_{\text{arith}} 63)$$
* **解码**：
  $$\text{UnZigZag}(u) = \text{int64}((u \gg 1) \oplus -(u \& 1))$$

### Op-4：`TryPseudodecimalScale(floats)`（伪十进制无损整型化）
* **设计思路**：`13.1`、`13.2`、`13.3` 在十进制下步长为 `0.1`，但在 IEEE-754 二进制下分别带有截然不同的无限循环小数尾数（`.000110011...` vs `.001100110...`）。若能整块无损转为 `int64`（`131, 132, 133`），一阶差分即变为 `1, 1, 1`，高 56 bit 全为 `0`，对二阶段压缩极为友好。
* **判定逻辑**：依次探测 $k \in \{0, 1, 2, 3, 4, 5, 6\}$（先测 2% 样本，通过再测全块）：
  1. 对每个元素 $x$ 检查：`isfinite(x)` 且 $|x \cdot 10^k| < 2^{62}$（防溢出）；
  2. 计算 `v = llround(x * POW10[k])`；
  3. 严格检查回转：**`bit_equal((double)v / POW10[k], x)`**（必须按二进制比特完全一致，确保无损）。
  4. 全块命中则记录 `Scale_K = k`，转入整型编码通道；只要有一行不满足即放弃，回退浮点通道。

### Op-5：`DecimalMantissaErase(floats)`（基于小数位的动态尾数擦除 + 二阶段适配改造）
* **背景与改造动机**：原方案“按十进制小数位动态计算可去除的低位尾数比特数 + 前导 XOR 变长打包”在单阶段很强，但**变长 bit 打包会破坏字节对齐，使二阶段（Zstd/LZ4）失效**。本方案保留“按小数位去尾数”的核心能力，同时重构其输出形态以适配二阶段：
  1. **编码流程**：
     * Step 1（尾数擦除）：依据目标小数精度或各点安全可擦除位数，生成掩码并清零低位冗余尾数比特，得到保留定长（4B/8B）的 `f_erased[]`。（**注意**：必须先量化擦除，再做后面的差分/XOR，严禁先差分后有损擦除导致误差积分漂移。）
     * Step 2（元数据分离）：若解码进位还原需要逐点记录擦除参数（如 `d_i` 或 `beta_i`），将其**单独写入 `EraseMetaStream`**（对齐到 4-bit 半字节或 1-byte，不混入数据区）；若整块共用固定小数进位规则，则只需在 `Stage1Meta` 记录 1 个全局参数。
     * Step 3（替换 bit 级前导 XOR）：**不做 Gorilla 变长 bit 裁剪**，而是对 `f_erased[]` 做**定长保序算术差分 + ZigZag** 或 **定长全宽 XOR**，保持完整 4B/8B 宽度，交给后续 `TiledByteSplit`。
  2. **解码与进位还原**：先经二阶段解压与一阶段无损逆变换恢复出 `f_erased[]`，最后结合 `EraseMetaStream`（或全局精度参数）做进位四舍五入还原。
  3. **精度契约提示（供评审重点核查）**：在二进制截断后按固定十进制位“进位还原”依赖数值量级（当数值指数很大导致 1 ULP 接近或大于 $0.5 \times 10^{-d}$ 时可能引入进位偏差）。因此若要求**严格比特无损**，须像 Elf 算法那样逐点校验逆向还原性；若用于**可控有损压缩**，建议以“保留有效二进制位数”或“标注可接受相对误差界”为契约。

### Op-6：`PFOR_Extract(arr, W)`（异常值剥离）
* **逻辑**：根据统计分位数（如 P98）确定主体可容纳的安全字节宽 $W \in \{1, 2, 4\}$。
* 扫描数组：若 `arr[i]` 能放入 $W$ 字节无符号范围，直接截断写入 `MainDataStream`；若越界，在 `MainDataStream` 写入 `0`（或前值保持连续性），同时将 `(uint32_t row_idx, uint64_t full_val)` 追加至尾部 `PatchStream`。

### Op-7：`TiledByteSplit(arr, W, TileRows=4096)`（瓦片化字节位面转置）
* **逻辑**：将长度 $N$ 的 `W` 字节数组按每 `TileRows`（默认 `4096` 行）切分为若干个 Tile；在每个 Tile 内部，依次输出所有元素的第 `0` 字节、第 `1` 字节……第 `W-1` 字节。
* **效果**：高位的 `0x00` 字节聚成连续千字节级纯零块，完美触发 Zstd RLE 与 FSE 压缩，且整体跨度不超过 `32KB`，利于 SIMD 解压。

### Op-8：`StreamVByte(arr)`（字节对齐流式变长编码）
* **逻辑**：专门替代打碎字节边界的 LEB128。每 4 个整型元素为一组，用 2 bit 表示每个元素实际需要的最小非零字节数（`1/2/3/4B` 或 `1/2/4/8B`），将这 4 个 2-bit 凑成 `1 byte` 写入 `ControlStream`；纯数据字节按小端序紧缩写入 `DataStream`。

### Op-9：`Nibble4BitPack(arr)`（4-bit 半字节对齐打包）
* **为什么**：当局部残差完全落在 `[0, 15]`（如均匀分布的小幅随机抖动）且二阶段使用无强熵编码的 **LZ4/Snappy**（或希望将喂给 Zstd 的数据量先减半）时，存 `uint8` 会浪费高 4 bit。
* **逻辑**：将相邻 2 个 `[0, 15]` 无符号整数直接拼入 `1 byte`（`(arr[2i] & 0x0F) | ((arr[2i+1] & 0x0F) << 4)`）。
* **与 `Simple-8b` 的本质区别**：固定 4-bit 边界、无 Selector 状态切换、不跨字节错位，可用极简 SIMD 位移掩码向量化解码，同时保持半字节局部规律对二阶段友好。

---

## 4. 自适应路由与分类型编码主流程（Stage-1 Pipeline）

```mermaid
flowchart TD
    Start["输入 Column Block (N行, 按 Series+TS 聚簇)"] --> NullNorm["Op-1: NullBitmap 剥离 + 前值填充"]
    NullNorm --> Probe["2% 均匀抽样特征探测"]
    Probe --> TypeSwitch{"按数据类型路由"}

    TypeSwitch -->|TIMESTAMP| TS["比较: 线性步长残差 / 二阶差分 / 一阶差分"]
    TS --> TSRule{"P98 能否进 1B/2B?"}
    TSRule -->|是| TSPeriodic["ZigZag + PFOR + TiledByteSplit"]
    TSRule -->|否/不规则| TSIrreg["一阶差分 + StreamVByte / FOR+ByteSplit"]

    TypeSwitch -->|FLOAT| FLow{"NDV / N < 0.05?"}
    FLow -->|是| DictPath["Dictionary + 整型路径"]
    FLow -->|否| FPseudo{"Op-4 伪十进制无损命中?"}
    FPseudo -->|是| IntPath["无损转 int64 走整型路径"]
    FPseudo -->|否| FErase["Op-5 小数位去尾数 + 多路竞速<br/>(保序二阶预测 / 保序一阶 / 历史XOR / Raw熔断)"]
    FErase --> ByteSplit["Op-7: TiledByteSplit(4或8)"]

    TypeSwitch -->|INT| IntPath
    IntPath --> IntRule{"Block级低基数? / 否则切分 Tile(1024~4096行)混合编码"}
    IntRule -->|整块低基数| DictPath
    IntRule -->|按Tile局部自适应| IntHybrid["Tile内独立路由:<br/>ALL_CONST / RLE / NIBBLE_4BIT /<br/>(FOR|Delta1|Delta2 + PFOR + ByteSplit)"]

    TypeSwitch -->|BOOL| BoolRule["稀疏则 RLE + StreamVByte; 否则字节对齐 Bitset"]
    TypeSwitch -->|STRING| StrRule["低基数 Dictionary; 半结构化前缀/FSST; 自由文本分离 Lengths + RawBytes"]

    TSPeriodic & TSIrreg & DictPath & ByteSplit & IntHybrid & BoolRule & StrRule --> Gate{"防呆门: Stage1 是否显著降熵?"}
    Gate -->|是| Stage2["拼接分流载荷 -> Stage-2 (Zstd / LZ4)"]
    Gate -->|否| Fallback["回退 RAW + TiledByteSplit 或纯 RAW -> Stage-2"]
```

### 各分支竞速裁决标准（Sample Cost Model）
为了避免“多种编码全块试压一遍导致写入 CPU 爆炸”，所有路由仅在 **2% 均匀样本**（或 Tile 级轻量扫描）上进行极轻量计算：
1. **时间戳竞速**：直接统计候选变换后的 **P98 所需最小字节宽 $W$** 与 **L1 绝对值和（$\sum |r_i|$）**；若 `Delta` 后的 L1 绝对值和反而大于 `FOR(v - min)` 的 L1 和，触发**负收益熔断**，直接选用 `FOR`。
2. **整数列深度设计：Tile 级局部混合自适应（对比传统 `Delta + Simple-8b + RLE`）**：
   * **为何不全局选单一模式**：真实序列往往前半段停机全等、中段单调爬坡、后段随机毛刺，整块只选一种编码会被最差的一段拖垮。
   * **为何不用 `Simple-8b` 接 Zstd**：`Simple-8b` 是面向**单阶段直出**设计的 64-bit 字内变长 bit 打包（16 种 selector），会打碎字节对齐并消耗双份解压 CPU；若二阶段用 `Zstd`，Zstd 的 FSE 比 `Simple-8b` 更紧凑且无分支开销。
   * **本方案的 Tile 级混合路由**：若整块未命中低基数 `Dictionary`，则按 **`1024 ~ 4096` 行为一个 Tile**，每个 Tile 在 `TileMeta` 中用 `1 byte` 独立选择以下 4 种模式之一，并将同类型输出分别归并到 `MainDataStream` / `PatchStream`：
     1. **`ALL_CONST`**：Tile 内所有值全相等 $\rightarrow$ 仅存 1 个基准值，载荷为 **0 字节**；
     2. **`RLE`**：连续相等率 > 50% $\rightarrow$ 输出 `(vals[], run_lens[])`，`run_lens` 走紧凑整型；
     3. **`NIBBLE_4BIT`**：Tile 内经 `FOR` / `Delta1+ZigZag` / `Delta2+ZigZag` 最优变换后，最大值落入 `[0, 15]`（且全值有效或二阶段为 `LZ4` / 期望减少进入 Zstd 的原始带宽）$\rightarrow$ 执行 `Op-9` 4-bit 半字节对齐打包；
     4. **`BYTE_ALIGNED_PFOR_BS`**：常规数值，对比 `FOR` / `Delta1+ZigZag` / `Delta2+ZigZag` 的 L1 幅值与 P98 位宽（若差分幅值反增则熔断选 `FOR`），按 P98 选定 $W \in \{1, 2, 4, 8\}$，用 `PFOR_Extract` 剥离异常毛刺至 `PatchStream`，主体在 Tile 内做 `TiledByteSplit(W)`。
3. **浮点竞速**（伪十进制失败后）：在样本上比较以下 4 条候选变换后经过一次轻量化 Byte-Split 的**单字节频次熵（或样本内零字节比例 + 相邻字节相等率）**：
   * 候选 A：`FloatToOrderedUint64` $\rightarrow$ 二阶线性预测（$\hat{u}_i = 2u_{i-1} - u_{i-2}$）+ `ZigZag`（适配正弦波、斜坡、振动信号）；
   * 候选 B：`FloatToOrderedUint64` $\rightarrow$ 一阶差分 + `ZigZag`（适配一般渐变与跨 $2^k$ 边界波动）；
   * 候选 C：历史窗口匹配 XOR（从最近 8 个值中取异或前导零最多者，记录 3-bit 索引于 `ControlStream`，适配周期多态切换如方波）；
   * 候选 D：负收益熔断直通（不做差分/XOR，仅保留去尾数后的 `f_erased` 或原值做 `TiledByteSplit`，适配独立白噪声）。
3. **字符串分流规范**：
   * 低基数（`NDV < 256` 或 `NDV/N < 0.05`）：字典独立存放（`dict_lengths[] + dict_bytes[]`），数据区整数 ID 走整型路径。
   * 半结构化（如设备编号、URL）：提取相邻公共前缀（或块内 **FSST** 符号替换），输出 `prefix_lens[] + suffix_lens[] + suffix_bytes[]`。
   * 自由文本/长日志：严禁拆碎字符，拆成 `lengths[]`（走整型路径）+ 连续 `raw_bytes[]`（直接保留原文给二阶段 LZ77 跨行匹配）。

---

## 5. 二阶段调度与冷热分层协同策略（Stage-2 Policy）

将一阶段输出的有序拼接流 `[Stream1 | Stream2 | Stream3]` 整体交付二阶段压缩器：

1. **冷热分层差异化引擎（结合传统混合编码优势）**：
   * **热写 / L0 MemTable 落盘层（极致写入吞吐，可选单阶段模式）**：
     * 方案 A（统一接口轻压）：直接跑轻量一阶段 + **`LZ4`**（或 `Zstd Level 1~3`），整型在 `0..15` 区间走 `NIBBLE_4BIT` 帮 LZ4 省掉一半带宽。
     * 方案 B（纯热写极致精简，参考 InfluxDB TSM / TDengine）：若业务要求写入延迟极低、不走二阶段 CPU，热层整型/时间戳允许直接走 **`Delta + Simple-8b/BP128 + RLE`（设 `Stage2CodecID = NONE`）** 单阶段直出，跳过探测与 Byte-Split。
   * **冷存 / 后台 Compaction 层（追求极致压缩比与向量化快读）**：
     * 统一解压重排并转为本方案的 **Tile 级混合编码 + `TiledByteSplit` + `Zstd (Level 9~15)`**（`Payload > 512KB` 可按需开启 `LDM`）。由于 Zstd 的特性是高 Level 只增加压缩端（Optimal Parsing）耗时，**解压速度仍稳定在 GB/s 级别**，非常适合时序读分析。
   * **小块文本/Tag 字典增强**：对于自由文本或 `< 32KB` 的半结构化小块，可离线按表/列训练一个 `32KB~64KB` 的 `Zstd Dictionary`，通过 `Stage2CodecID = ZSTD_DICT` 挂载。
2. **裁剪冗余开销**：若外层存储文件（如 TsFile/Parquet/自研块尾）已维护 CRC32/xxHash 校验，关闭 Zstd 内部 Frame Checksum，可节省约 5%~10% 解压开销。
3. **二阶段防膨胀熔断**：若 `len(Stage2Out) >= len(Stage1Out) * 0.98`，丢弃二阶段输出，设 `Stage2CodecID = NONE`，直接落盘 `Stage1Out`。

---

## 6. 完整编解码核心伪代码

```python
# ==============================================================================
# 编码主入口：encode_column_block
# ==============================================================================
def encode_column_block(values, null_bitmap, data_type, storage_tier):
    n = len(values)

    # 1. 空值剥离与前值填充（防止零值/魔数污染后续差分）
    has_null = any_null(null_bitmap)
    if has_null:
        if all_null(null_bitmap):
            return serialize_block(n, data_type, codec="ALL_NULL", stage2="NONE")
        values = null_normalize_fill_prev(values, null_bitmap)

    # 2. 均匀抽样探测 (约 2% 行)
    sample = uniform_sample(values, ratio=0.02)

    # 3. 分类型自适应一阶段编码
    #    所有数值主输出均保持字节对齐，且内部完成 TiledByteSplit 与三流分离
    if data_type == "TIMESTAMP":
        codec_id, meta, streams = encode_timestamp_adaptive(values, sample)

    elif data_type == "FLOAT":
        if ndv_ratio(sample) < 0.05:
            codec_id, meta, streams = encode_dictionary_column(values)
        elif (k := try_pseudodecimal_scale(values, sample)) is not None:
            # 伪十进制无损命中：转成 int64 走整型高压缩链路
            int_vals = [llround(v * POW10[k]) for v in values]
            codec_id, meta, streams = encode_int_adaptive(int_vals, uniform_sample(int_vals, 0.02))
            meta.scale_k = k
            meta.is_pseudodecimal = True
        else:
            # 执行基于小数位的尾数擦除（先量化，再无损差分/XOR，防止误差积分）
            f_erased, erase_meta_stream = decimal_mantissa_erase(values)
            codec_id, meta, data_streams = encode_float_erased_adaptive(f_erased, sample)
            streams = [erase_meta_stream] + data_streams

    elif data_type == "INT":
        codec_id, meta, streams = encode_int_adaptive(values, sample)

    elif data_type == "BOOL":
        codec_id, meta, streams = encode_bool_adaptive(values, sample)

    elif data_type == "STRING":
        codec_id, meta, streams = encode_string_adaptive(values, sample)

    # 4. 一阶段拼接与负收益防呆检测
    stage1_payload = concat_streams(streams) # [Stream1 | Stream2 | Stream3]
    if is_entropy_worse_than_raw(stage1_payload, values):
        # 熔断回退：直接原值做 TiledByteSplit（或纯 RAW）
        codec_id = "RAW_BYTESPLIT"
        stage1_payload = tiled_byte_split(as_raw_bytes(values), width_of(data_type), tile_rows=4096)

    # 5. 二阶段通用压缩与防膨胀熔断
    if storage_tier == "HOT":
        s2_id, s2_payload = ("LZ4", lz4_compress(stage1_payload))
    else:
        dict_opt = get_zstd_dict_if_applicable(data_type, len(stage1_payload))
        s2_id = "ZSTD_DICT" if dict_opt else "ZSTD"
        s2_payload = zstd_compress(stage1_payload, level=12, dict=dict_opt, checksum=False)

    if len(s2_payload) >= len(stage1_payload) * 0.98:
        s2_id, final_payload = ("NONE", stage1_payload)
    else:
        final_payload = s2_payload

    return pack_block(n, data_type, has_null, null_bitmap, codec_id, s2_id, meta, len(stage1_payload), final_payload)


# ==============================================================================
# 整数 Tile 级局部混合自适应编码：encode_int_adaptive
# ==============================================================================
def encode_int_adaptive(int_vals, block_sample, tile_rows=4096):
    # 1. 块级低基数快速判断
    if ndv_count(block_sample) < 256 and ndv_ratio(block_sample) < 0.05:
        return encode_dictionary_column(int_vals)

    tile_meta_stream, main_stream, patch_stream = bytearray(), bytearray(), bytearray()

    # 2. 按 Tile 切分，各自独立选取最优一阶段模式（同 Block 内可异构混排）
    for tile_offset, tile in iter_tiles(int_vals, tile_rows):
        if all_equal(tile):
            write_tile_meta(tile_meta_stream, mode="ALL_CONST", base=tile[0])
            continue

        if consecutive_equal_ratio(tile) > 0.50:
            vals, counts = rle_encode(tile)
            write_tile_meta(tile_meta_stream, mode="RLE", run_count=len(vals))
            append_compact_int_pair(main_stream, vals, counts)
            continue

        # 竞速对比 FOR / Delta1+ZigZag / Delta2+ZigZag 的 L1 幅值与最大值
        best_xfm, best_arr, base_val = pick_best_int_transform(tile) # 含负收益熔断(L1增大则选FOR)
        max_val = max(best_arr)

        if max_val <= 15:
            # 4-bit 半字节对齐打包，既减半进入二阶段的带宽，又避免 Simple-8b 跨字节错位
            write_tile_meta(tile_meta_stream, mode="NIBBLE_4BIT", xfm=best_xfm, base=base_val)
            main_stream += nibble_4bit_pack(best_arr)
        else:
            width = min_byte_width_by_p98(best_arr) # 1, 2, 4, or 8 bytes
            body, patches = pfor_extract(best_arr, width, tile_offset)
            write_tile_meta(tile_meta_stream, mode="PFOR_BS", xfm=best_xfm, width=width, base=base_val)
            main_stream += byte_split_single_tile(body, elem_width=width)
            patch_stream += serialize_patches(patches)

    return "INT_TILE_HYBRID", Meta(tile_rows=tile_rows), [tile_meta_stream, main_stream, patch_stream]


# ==============================================================================
# 浮点多路竞速子流程：encode_float_erased_adaptive
# ==============================================================================
def encode_float_erased_adaptive(f_erased, raw_sample):
    # 在样本上评估 4 种定长编码对二阶段 Byte-Split 的友好度（零字节率 + 单字节熵）
    u_vals = [float_to_ordered_u64(v) for v in f_erased]
    candidates = {
        "FLOAT_ORD_LPC2": lambda arr: [zigzag(arr[i] - (2*arr[i-1] - arr[i-2])) for i in ...],
        "FLOAT_ORD_D1":   lambda arr: [zigzag(arr[i] - arr[i-1]) for i in ...],
        "FLOAT_WIN_XOR":  lambda arr: history_window_xor_with_idx(arr, window=8),
        "FLOAT_RAW_BS":   lambda arr: arr, # 白噪声熔断：不做差分
    }
    best_codec = select_lowest_byte_entropy_on_sample(candidates, u_vals, tile_rows=4096)
    transformed, ctrl_stream = candidates[best_codec](u_vals if best_codec != "FLOAT_WIN_XOR" else f_erased)
    main_stream = tiled_byte_split(transformed, elem_width=8, tile_rows=4096)
    return best_codec, Meta(tile_rows=4096), [ctrl_stream, main_stream]


# ==============================================================================
# 解码主入口：decode_column_block
# ==============================================================================
def decode_column_block(raw_block):
    hdr, null_bitmap, payload = parse_header_and_bitmap(raw_block)
    if hdr.stage1_codec == "ALL_NULL":
        return make_all_null_vector(hdr.row_count)

    # 1. 二阶段还原（无分支高速解压）
    if hdr.stage2_codec == "NONE":
        stage1_payload = payload
    elif hdr.stage2_codec == "LZ4":
        stage1_payload = lz4_decompress(payload, out_len=hdr.stage1_size)
    elif hdr.stage2_codec in ("ZSTD", "ZSTD_DICT"):
        dict_opt = load_zstd_dict(hdr) if hdr.stage2_codec == "ZSTD_DICT" else None
        stage1_payload = zstd_decompress(payload, out_len=hdr.stage1_size, dict=dict_opt)

    # 2. 按 Meta 中记录的长度切分流
    s1, s2, s3 = split_streams(stage1_payload, hdr.meta)

    # 3. 按 Stage1CodecID 还原数据列
    if hdr.stage1_codec == "INT_TILE_HYBRID":
        # 逐 Tile 按 s1(tile_meta_stream) 解码: ALL_CONST / RLE / NIBBLE_4BIT / PFOR_BS(含逆ByteSplit与补丁)
        values = decode_int_tile_hybrid(s1, s2, s3, hdr.meta.tile_rows, hdr.row_count)
        if hdr.meta.is_pseudodecimal:
            values = [v / POW10[hdr.meta.scale_k] for v in values]
    else:
        # 3.1 逆 TiledByteSplit（SIMD 转置回行序）
        main_arr = untiled_byte_split(s2, hdr.meta.elem_width, hdr.meta.tile_rows) if hdr.flags.is_byte_split else s2

        # 3.2 PFOR 异常点补丁覆盖
        if hdr.flags.has_patch:
            main_arr = apply_patches(main_arr, s3, hdr.meta.patch_count)

        # 3.3 一阶段数值逆变换（积分还原 / UnZigZag / OrderedUint64ToFloat / 进位还原）
        values = inverse_stage1(hdr.stage1_codec, hdr.meta, s1, main_arr, hdr.row_count)

    # 4. 结合 NullBitmap 恢复空值语义
    return attach_null_bitmap(values, null_bitmap) if hdr.flags.has_null else values
```

---

## 7. 交割评审清单（Reviewer Checklist）

请评审 Agent 重点从以下 6 个维度对本方案进行审查与压测验证建议：

1. **浮点“尾数擦除 + 进位还原”的精度边界**：
   * 评审 `Op-5` 在高量级数值（如 `131072.1`）下是否会因为 ULP 变大而导致固定小数位进位失真；确认业务侧需要的是**严格比特无损（应引入 Elf 逆向校验）**还是**可配置误差有损（应改为按有效二进制位数截断）**。
2. **伪十进制探针（`Op-4`）的 CPU 开销与溢出控制**：
   * 检查全块验证 `bit_equal((double)v / POW10[k], x)` 在写入热路径的耗时占比，评估是否仅在后台 Compaction 阶段开启，热写层直接走低开销路径。
3. **Tile 尺寸（`TileRows=4096`）与二阶段窗口的匹配度**：
   * 对于 `Int64/Float64`，4096 行 $\times$ 8B = `32KB`，刚好在 LZ4 64KB 窗口内；但对于 `Int16`（4096 行仅 `8KB`），建议考虑按**固定字节预算（如 `TargetTileBytes = 32KB`）**动态计算 `TileRows`，而非固定行数。
4. **“先去尾数、再差分”顺序的数值稳定性**：
   * 核查在 `FLOAT_ORD_LPC2`（二阶线性预测）和 `PFOR` 混合使用时，主体被剥离为毛刺的位置在差分链中的状态一致性（建议在 `PFOR` 之前先做完预测残差，即**对残差序列做 `PFOR_Extract`**，避免异常点把下一个正常点的预测值带偏）。
5. **点查与过滤算子下推兼容性**：
   * 当前结构中 `NullBitmap` 未与 `MainData` 混编，且 `RLE`/`Dictionary` 独立成流，评估是否需要增加 Block 级 `Min/Max` ZoneMap 跳过无需解压的冷块。
6. **整数 Tile 级混合路由 vs 热层 `Simple-8b` 分层策略**：
   * 评审 `INT_TILE_HYBRID`（每 1024~4096 行逐 Tile 竞速 `FOR/Delta1/Delta2` 与 `RLE/Nibble`）在写入端的 CPU 占比，确认“热层直出 `Simple-8b/BP128`（无 Stage-2）+ 冷层 Compaction 转为 `Tile混合 + ByteSplit + Zstd`”的双态架构是否优于全链路统一形态。
