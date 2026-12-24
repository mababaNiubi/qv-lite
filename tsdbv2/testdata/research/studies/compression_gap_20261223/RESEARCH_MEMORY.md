# 压缩研究记忆路线（给后续 Agent 的决策记忆）

**快照：2026-12-23；最后提交见 git log（本记忆更新后）。生产未改。**
**先读**：[`SESSION_RESEARCH_SUMMARY_20261224.md`](SESSION_RESEARCH_SUMMARY_20261224.md)、[`RESEARCH_HARVEST_20261224.md`](RESEARCH_HARVEST_20261224.md)（硬收获/负结果/理解/跨域新方向）；[`CONCLUSION_20261224.md`](CONCLUSION_20261224.md)：当前实现本质是“最短十进制文本 + 现成bzip2”强基线（+共享时间/流分组），不是独立新编码理论；研究曾长期绕在换外壳/字节微调，用户多次提出的浮点位域/表示变换/多维结构/AI共性未做深。
这不是给人看的图表，而是：接手时先读的“我为什么走到这里、哪些别再试、下一步从哪开始”的记忆。

## 0. 一眼状态

- 任务：找能真正缩小 V2 整库、且可验证的下一代时序编码；目标不是再调一个小模式。
- 起始事实：field-20m V2 终态 **55.11MB** vs VM **43.39MB**；BDG V2 **38.23MB** vs VM **30.95MB**。差距主因是 V2 `FrameTicks` 失败后走 `floatTail`（值字节60%）。
- 旧候选 `FrameTicksRepair`（自动小数位+精确 TickRepairs）真实整库 **36.35/24.49MB**，但选路/双编码保险/历史模型被否，**未入生产**。不要把 H5 或任何新原型的“值域字节”与这个“完整整库”混为一谈。
- 当前结论：**还没有任何新格式通过“完整真实整库 + 写CPU/解压 + 查询 + 独立留出”**；生产保持旧默认。
- 最强的新信号只有两条：① **值→最短十进制文本(series-major)→bzip2/BWT**（值域 field29.50/BDG20.27/building0.326/all-five0.262/room0.028/buoy0.113MB）；② **二进制固定点/指数-尾数**（buoy全值在2^-28；building/all-five例外8% vs十进制30/42%）。都还没做完整容器/实际码流。

## 1. 用户偏好与禁区（违反就会被打回）

- 要**大胆、跨领域、有自己大思考**，不要只围着现有论文/旧QVC模式归纳；但必须“大胆假设、小心求证”，不能想当然。
- 不想听“配置用法/再调一个阈值”；不要拿估算/值域/理想熵冒充真实整库。
- 不要只看时序特性：也要从**浮点位域（指数+尾数）、数据表示变换（复杂浮点→简单整数）、多步变换+通用压缩、二维面板/模板/共享生成模型**等多角度想。
- 不要一加新思路就把旧候选全丢；保留候选库存，按适用域和实际总码长选。
- 已明确否决/不要再提：全数据双编码取短当正式架构、tag 历史统计画像、用抽样决定选路（全量检查/verification可以）。
- 每阶段好坏结果都要记录总结，失败也是研究资产。
- 用户要的是**我能读懂并执行的决策记忆**（本文件 + `research_state.json`），其次才是给人看的路线图。

## 2. 证据等级（不要把下面的级别混用）

### A. 实际整库/实际位流·可当依据
- `FrameTicksRepair` overlay：field 55.11→36.35MB、BDG38.23→24.49MB；ULP/交替异常/留出核过；未采用。
- 时间 GCD 接入当前整帧 Zstd：原始时间区−80%，但**整库反增 +0.24%/+0.17%**（field/BDG）→ 单列停止。
- H5 共享残差字典+在线Dirichlet+算术编码：静态实际值域 field27.04/BDG18.51MB；动态增长字典（31天分区）**28.73/19.45MB**，残差0错、sideOK。仅值域+side（含字典/例外/行元数据），不含时间/块头/目录/查询。
- H5 固定p4独立留出：room-jitter 0.032MB 正；building-all 0.948（候选整库0.753）负；all-five0.838（0.501）负；buoy1.067（0.139）负。
- 基线：差分+simple8b按序列选p：field33.97/BDG22.36MB；Gorilla XOR117/75MB；H5在field/BDG更好。buoy Gorilla0.614仍远差当前0.139；selector of S8B/Gorilla不是银弹。
- 文本+通用压缩（值域）：最短十进制文本 series-major → bz2：field29.495/BDG20.267/building0.326/all-five0.262/room0.028/buoy0.113MB（Python repr精确roundtrip、全量压缩字节）。
- 值字典+名次差（全量实际varint/静态Huffman估算，非实际位流）：building0.524、all-five0.307、room0.043、buoy0.115MB（值+字典+表）；field/BDG高基数失败。

### B. 全量码长/理想熵估算·只能当上界/先导
- q4残差每序列理想熵+例外：field21.24/BDG13.89MB；静态Huffman+码表31.68/22.3；位分解38.09；topK256字典逃逸32.87 → “简单熵模型抓不到理想余量”。
- 字段/增量低秩：field log值 top10 PCs解释79%方差；增量rank50解释62.7%，残差std0.156 vs时间差分0.256，rank20=0.179；但anchor回归/因子AR1未净赚。
- 二进制固定点：buoy全值在2^-28格点；building/all-five最佳s例外8.2%/7.8%；q差分理想0.285/0.219/0.115MB；room十进制0%更好。
- 完整库估算30.2/20.4MB（动态值域+实测时间骨架+估算目录元数据）**不是实际容器，勿引用为已实现结果**。

### C. 纯想法/未实测
- 指数+尾数分字段、仿射/分段标定/radix/ordered-IEEE整数化、2D小波、波形模板+运动补偿、共享AI/生成模型。不要称有效。

## 3. 路线（为什么这样转向）

```
目标/差距
  ├─ 时间列 GCD → raw省80% 但整库变差 → 停（整帧Zstd已利用冗余）
  ├─ 值表示/熵
  │   ├─ 最短十进制 → 1.21×更差 → 停
  │   ├─ 十进制刻度+例外 → 旧候选真实整库收益；保留
  │   ├─ 理想熵余量→静态Huffman/位分解失败→H5共享字典+在线Dirichlet+算术
  │   │     实际值域28.73/19.45，field/BDG最强；但固定p4异质源失败→需换值域
  │   ├─ 精确值字典+名次差 → 低基数正；码本成本/高基数失败 → 降级为离散专用
  │   └─ 二进制固定点/指数尾数 → 真实精确率证据（buoy/building/all-five）→ 下一步P0
  ├─ 多维度/结构
  │   ├─ 二维低秩/动态因子：有结构信号；简单anchor/AR未净赚 → MDL gate
  │   └─ 模板+运动补偿、2D小波、共享生成模型/AI → 长线/未测
  └─ 多步变换+通用压缩
      ├─ 文本/token→Zstd：series-major优于time-major；高Zstd档仍一般
      └─ 同一文本→bz2/BWT：field29.50等，显著强；新候选→需实际容器/解码/CPU
```

## 4. 死路/不要再绕（除非条件明确改变）

| 死路 | 证据 | 何时才重开 |
|---|---|---|
| 单换时间 GCD 编码 | 整库+0.24%/+0.17% | 与新外层共享/熵布局联合设计，不再单列 |
| 最短十进制作为核心 | field 1.21×更差 | 变精度/无统一刻度源另测 |
| 每序列静态Huffman/整码表 | 码表10.3MB，收益被吃 | 无需整表的新模型才做 |
| 全数据集字典当流式方案 | 分区字典值域31.5（Δ+4.46） | 跨块共享码本/增量字典已实现并实测 |
| 固定p4 H5当通用方案 | building/all-five/buoy 30/42/81%例外，值域暴涨 | 有按全量选择的十进制/二进制/文本候选组合 |
| 简单selector(S8B/Gorilla)当通用银弹 | buoy Gorilla0.614仍差0.139；all-five oracle0.605>0.501 | 候选族含强位域+现有V2能力且总账胜 |
| 值字典当通用颠覆 | field/BDG 52.95/36.37MB，字典8.5/7.3 | 仅低基数离散专用/调色板+连续尾混合 |
| 双编码取短/抽样选路/tag历史模型 | 用户明确否决 | 不再提为正式架构 |
| 只看值域/理想熵宣布胜利 | 时间/头/目录/CPU/查询未计 | 等完整容器实测 |

## 5. 活候选库存（不要丢）

| 候选 | 状态/证据 | 下一步/适用 |
|---|---|---|
| 十进制刻度/FrameTicksRepair | 真实整库36.35/24.49（旧候选未采用）；room正 | field/BDG/room基线；选路/guard未解 |
| H5 共享残差字典+在线Dirichlet+算术 | 实际值域28.73/19.45；0错/sideOK；CPU高 | field/BDG值域最强；需容器/时间/CPU |
| **最短十进制文本+bz2/BWT** | 值域field29.50/BDG20.27/building0.326/all-five0.262/room0.028/buoy0.113 | **P0** 实际原型/容器/CPU；series-major；token+bz2仅buoy略好 |
| **二进制固定点/指数尾数** | buoy全值2^-28；building/all-five例外8%；理想qdiff0.285/0.219/0.115 | **P0** 实际算术码/例外side/解码 |
| 值字典+名次差 | 低基数实际varint/表估算好；field/BDG失败 | 离散专用；与文本+bz2/二进制比较 |
| 差分+simple8b/Gorilla | field S8B选p33.97/Gorilla117；buoy Gorilla0.614 | 保留为基线 |
| 二维低秩/动态因子 | 结构信号79%/62.7%；简单模型未净赚 | MDL总账后再定 |
| 模板+运动补偿/2D小波 | 未测 | 后续探索 |
| 共享生成模型/AI | 未测、CPU高 | 长线/冷数据；不先上热路径 |
| 仿射/标定/radix整数化 | 待测 | 用全量精确率+总码长筛 |

## 6. 下一步（第一个动作与停止条件）

1. **P0 文本+BWT 实际原型**：最短精确文本（series-major）→bzip2→实际字节流/解码；加时间骨架/块头/CRC/目录；测整库字节、压缩/解压CPU、内存、随机访问。若解压/读路径不可接受→仅冷归档路径。
2. **P0 二进制固定点/指数尾数实际码流**：per-series s、q差分算术、例外side、0错；building-all/all-five/buoy vs文本+bz2/H5/当前。不优则停。
3. **P1 完整容器同口径对照**：field/BDG/独立面板整库 vs 当前候选/VM；写CPU、解压、查询；未过不升格。
4. 保留 H5（field/BDG），保留 decimal/FrameTicksRepair 与 simple8b/Gorilla 基线；二维/模板只做一次MDL；AI/仿射长线。

## 7. 关键文件/资产

- 细数据/实验：`design_validation_20261223.json`、`README.md`、`CONCLUSION_20261223.md`、`DESIGN_NEXT_ENCODING.md`、`results.json`、`heldout-real-summary.json`。
- 路线图/时间线：`RESEARCH_ROADMAP.md`（图 `research_route.png` 是辅助，不是记忆本体）；机器状态：`research_state.json`。
- 原始运行：`bin/audit/vm-compare-20261223/`（git忽略）：`field-v2-final`、`bdg-base-final`、`h5_arith.go`、`h5_dynamic.go`、`codec_compare.go`、`text_zstd_probe.go`、`text_orders.go`。
- 旧起点：`docs/v2/encoding.md`、`internal/columncodec/README.md`、`frame_fallback`、`value_split`、`clock_steps` 等研究。
- 当前提交：`14984cd`（路线/图/索引收口）；本记忆随后补充并另提交。


## 8. 最新阶段更新（2026-12-23 晚）：文本+BWT 实际完整容器

- `text_bwt_global.py` / `text_bwt_container.py` 已实际构建并逐位解码验证：含 tags、时间骨架、行元数据、块头、CRC、目录。
- **global bz2 value stream** 整容器：field **30.81MB**、BDG **21.12MB**、building **0.326MB**、all-five **0.446MB**、room **0.038MB**、buoy **0.250MB**；当前候选整库36.35/24.49/0.753/0.501/0.083/0.139MB。field/BDG/building/room/all-five低于当前候选；**buoy失败（时间0.137MB+值0.113）**。20M/13.25M值与时间0错。
- **块级 bz2**：field35.21/BDG23.63（较global多4.4/2.5MB，仅略低于当前候选）；BWT全局流收益与访问粒度强耦合。
- CPU：field压缩28.5s/解压5.1s/构建53s；BDG14.8/3.1/27.9s（Python原型）；写入太慢，查询/内存/WAL/恢复未测。
- 这是第一个实际完整容器口径低于当前候选的候选；下一步：①文本+BWT生产级实现/CPU/查询/分块BWT；②H5完整容器；③二进制固定点/指数尾数实际码；④保留buoy/time失败等反例。


## 9. 最新更新：自适应时间骨架

- 文本+BWT容器现在按块在“唯一时间向量”与“主时间轴+压缩presence位图”中选短者：field时间1.279→0.103MB、BDG0.816→0.067、buoy0.1365→0.0246；容器 field **29.64MB**、BDG **20.37MB**、building0.326、all-five0.446、room0.038、buoy0.1382MB；**六个真实面板全部低于当前候选整库**（buoy仅0.8KB余量）；全值/时间戳0错。
- 仍未过：Python压缩写CPU（field25.3s/解压6.2s/构建54.6s）、全局bz2随机访问、查询/索引、WAL/恢复/FS分配、生产实现。H5值域28.73/19.45仍小0.8MB但无完整容器。
- 下一步：H5完整容器同口径对比；文本+BWT随机访问/CPU/字符化/BWT块；buoy值域用二进制固定点/指数尾数；all-five时间0.182待优化。


## 10. 最新更新：二阶段并行加速与极端边界

- 同一文本+BWT流水线分8MB独立字节块、8进程并行：field压缩阶段26.6→8.8s、解压3.8→2.6s；BDG15.2→7.2s、3.5→3.2s；块和29.474/20.241MB几乎不变/略小；文本构建另11.2/4.1s。这是二阶段后端并行，不是选择器。
- 规范最短float token（repr/F32/hex/raw）收益混合，不采纳；保留最短repr+NaN/Inf/raw回退。
- 极端控制ULP/outliers bz2 0.001–0.006MB；均匀随机0.504、随机walk0.519、随机bits0.610 vs raw0.524（1.16×），NaN payload需verbatim；没灾难膨胀。
- 下一步：把分块BWT接入容器（按序列边界/块目录）以兼顾并行、随机访问、CRC；继续H5完整容器/二进制固定点对照。


## 11. 最新突破：每序列独立文本+BWT容器

- 每序列文本单独BWT（per-series bz2 streams）+每序列值索引+自适应时间骨架+tags/行/头/CRC/目录：field **27.34MB**（值27.187）、BDG **18.75MB**（18.630）、building0.340、all-five0.437、room0.0387、buoy0.1357MB；当前候选36.35/24.49/0.753/0.501/0.083/0.139，六面板全低于；逐值/时间0错。
- 比全局流更小（field27.19 vs29.50 value）且序列级访问：3序列查询40KB/5.2ms（field）、31.6/4.6ms（BDG）。顺序Python构建仍field35.5s/BDG21.8s；并行/时间查询/范围/内存/生产未做。
- 下一步：并行per-series压缩+完整查询路径（带时间）、H5完整容器、buoy值优化、raw/NAN兜底。


## 12. 最新：与V2直接对照/并行构建

- 实际文件字节：field V2基线55.114、cr2候选36.349、新per-series容器**27.342MB**（−50.4%/−24.8%）；BDG38.231/24.494/**18.748MB**（−51.0%/−23.4%）；VM43.39/30.95；独立面板均低于候选（buoy0.1357 vs0.139，余量小）。
- 新容器含值流/每序列索引/自适应时间/tags/行/头/CRC/目录；值/时间0错。
- per-series 8worker并行构建：field35.5→26.9s（完整验证另17.2s）、BDG21.8→17.0s（另11.5s）；3序列查询值流5.2/3.3ms；未计时间向量解码/范围/内存/生产Go路径/WAL/恢复；CPU不能与V2 Go实现直接比。
- 下一步：Go/生产级实现并同机CPU/查询对照；完整查询带时间+范围+P99；buoy/极端raw回退；H5容器对照。


## 13. 最新：多形态留出——global胜所有，per-series长序列专用

- 11个真实面板（电表/建筑/时钟/停车/气象/浮标）完整V2（QVP+SERIES+MANIFEST）对照：**global自适应文本+BWT容器全部低于V2候选**：field29.637 vs36.349、BDG20.372 vs24.494、hourly-strict468,396 vs500,405、hourly-mixed488,083 vs507,403、daily315,897 vs441,688、parking535,596 vs1,229,365、ghcn578,203 vs844,079、building326,478 vs753,473、all-five445,738 vs501,202、room38,126 vs83,520、buoy138,203 vs139,268。
- **per-series不是通用**：hourly-strict/mixed/daily/ghcn比候选差+7.5/+10.4/+32.7/+81.1%；只在field/BDG等长同质序列好。上轮结论过拟合，已记录反例。
- 方向：同一流水线按序列长度/文本量自动分组（长独立流、短共享流），属于流粒度参数不是数据集族选择；下一步实测阈值。CPU/查询/WAL仍未做。


## 14. 最新：长度分组统一global/per-series

- 规则：序列点数≥2048单流，其余短序列共享一流；同一文本+BWT。
- T2048值字节：field27.187、BDG18.631（恢复per-series最优）；hourly-strict428,719/hourly-mixed446,693/daily245,913/parking6,259/ghcn350,872（恢复global）；building339,304/room28,147（略高但远低候选）；11面板估算完整容器均低于V2候选（field~27.34/36.35,BDG~18.75/24.49）。
- hybrid容器未实际写；下一步写容器+查询/CPU同口径V2；不按源选择codec。


## 15. 最新：T2048 hybrid实际完整容器

- `text_bwt_hybrid_container.py`：长≥2048点独立bz2流，短序列共享流；自适应时间骨架+索引+tags/行/头/CRC/目录；逐值/时间0错。
- 实际容器：field27.339/BDG18.746（V2候选36.349/24.494，−24.8/−23.5%；基线55.114/38.231，−50.4/−51.0%）；building0.340、all-five0.437、room0.0387、buoy0.1357、hourly-strict0.4684、hourly-mixed0.4881、daily0.3159、parking0.5356、ghcn0.5782；**全部11面板低于V2候选整库**。
- 这是实际容器字节对照；CPU仍Python原型（field构建45.6s/验证21.9s等），short组查询解压共享流80-92ms；未做WAL/恢复/FS/P99/Go同机对照；下一步。


## 16. 最新：短序列64分组hybrid

- 短序列每64个一组流，长≥2048独立；实际容器/值时间0错：hourly-strict0.4645、hourly-mixed0.4830、daily0.3179、parking0.5393、ghcn0.6026；field27.339、BDG18.746不变（全部< V2候选）。
- 查询读放大：hourly-strict356B/0.5ms、ghcn1.9KB/1ms、daily6KB/1ms、parking173B vs此前共享流数百KB/80-90ms；字节小幅+/-；查询未计时间解码/范围。
- 下一步：查询带时间/范围、Go/CPU同机V2对照、raw/NaN回退。


## 17. 查询路径实测（值+时间）

- hybrid64查询：只解压目标值流+扫描时间块；field/hr/building/ghcn共12抽样0错。field总读109–126KB/43–57ms（时间扫描103.6KB占大头）、building9–32KB/29–32ms、hourly5–25KB/3.7–6.2ms、ghcn43KB/11–15ms。
- 时间块索引未做（field/ghcn查询主要成本）；P99/范围/Go同机V2未做。


## 19. 最新：Go token cache + 同机V2查询

- Go per-word cache：field文本5.5→2.4s、build16.3→15.2s；bytes不变。
- 同机V2查询：field首次53.88ms/warm median1.14ms；BDG35.25/0.60ms。新Go无cache一次查询field16.5–19ms、BDG8–12ms：冷快、warm V2缓存快约10×；需值流cache+时间索引。
- Go构建仍15–17s vs V2写2.5–3.4s（5–6×）；下一步profile/查询缓存/时间索引；CPU仍未过关。


## 20. Go第二轮优化/查询cache

- token cache：field build13.56s（text2.36/compress6.24/time2.70）、BDG8.37s（text1.81/compress3.64/time1.60）；verify5.92/4.09s；bytes不变。V2写wall2.5–3.4/1.7–2.6s；仍4–5×/3–5×。
- 冷查询field16–18ms、BDG10.7–11.2ms vs V2首次53.9/35.3ms：冷更快。V2 warm frame cache1.14/0.60ms；新每序列结果cache≈0ms（160KB/序列，非公平frame cache），range缓存0–0.5ms。
- 下一步：Go profile（bz2/时间）、frame/流cache+时间块索引、同口径P99；WAL/恢复未做。


## 21. 编码逻辑新进展：整数差分文本+BWT

- 对十进制主导源：q=round(v*1e4)；文本=首个q+一阶差分整数（十进制定长行）；例外位差side；BWT/bz2。
- field值27.187→delta25.154+side0.499=**25.653MB**（−1.53）；BDG18.630→17.076+0.330=17.406（−1.22）；hourly-strict0.429→0.354；room持平。
- building/all-five/buoy p4例外30–81%导致delta+side反差；ghcn/parking无收益。需每序列尺度/二进制固定点选择后delta文本；还未入Go容器。


## 22. 数据变性普查第一轮

- 十进制/二进制格点互补：building30→8.2%、all-five42→7.8%、buoy81→0%、room0→26.5%、field/BDG十进制。
- 十进制整数差分文本+BWT：field值27.187→25.653、BDG18.630→17.406、hourly−17%；building/allfive/buoy例外爆炸变差。
- 二进制差分文本buoy0.132>0.113；building/allfive部分行有信号但跳过宽指数系列，不能算；指数+尾数朴素估计building/allfive/hourly略好、buoy/room/parking/ghcn差，切换点开销大。
- 下一步补全每序列尺度选择/指数分段，完整总账需比text基线低≥10%才做Go码流。


## 23. 数据变性普查结论（第二轮）

- 二进制固定点+差分文本全量（补宽指数）：building0.508、all-five0.335、buoy0.132、hourly0.801、ghcn0.829、room0.114、parking0.010，全部差于原文本（building0.326/allfive0.262/buoy0.113/hourly0.429/ghcn0.351...）；之前部分行好数据是假信号。
- field条件熵：pooled uncond29.11→prev2Bucket24.54MB（−15.7%）；per-series20.74→11.59（过拟合）；24.54 vs delta text25.65仅低1.1MB、未计表/模型，不能宣布。
- 当前实际值域提升=十进制整数差分文本+BWT：field−5.6%、BDG−6.6%、hourly−17%；未入容器。达到≥10%只能：①做完整十进制差分容器（约5–6%整库）；②真正上下文概率编码原型（实测能否拿条件熵余量；拿不到就停）。


## 24. 跨域实验第一轮（PBWT/bitshuffle）

- PBWT灵感：field残差符号面板按前缀排序测线，符号bz2 8.541→8.430MB（−1.3%），run−1.7%，排序表36KB；building无改善。1%级不足；真正动态PBWT匹配长度/逆成本尚未做。
- 原始bitshuffle+bz2全变差（building0.565→2.230、buoy0.207→0.585等）；不能把HPC bitshuffle直接配BWT。
- 后续变体：动态PBWT匹配长度熵、枚举编码组合秩（mask/例外/零支撑实际字节）、自适应位轴排列（整数化/差分后）、神经压缩长线。详见CROSS_DOMAIN_PBWT.md。


## 25. PBWT适配性修正实验（无差分/无bzip2）

- 绝对symbols+共同时间网格：building runs−1.9%、buoy−0.2%、room−7.8%、hourly−11.1%、ghcn−93.8%；但ghcn排列side0.82MB+RLE67KB>text值0.351MB（99%行每列换位），无净；parking/all-five无共同网格。
- 结论：纯PBWT不适合，停。下一步：simple8b直测、枚举编码组合秩、位面直接编码、上下文模型实测（不拿bzip2当裁判）。


## 26. 枚举编码实测/simple8b直测

- 例外位置组合秩：field493,509→399,239B(−19%)、building−11%、buoy−16%、hourly−33%；存在位图field无赢；可作side小优化。
- simple8b直接：field33.97/BDG22.36/building1.117/allfive0.951/room0.055/buoy1.083全差于文本基线；不成立。
- 下一步：位面直接编码（RLE/bitpack/熵，不套bzip2）、上下文模型实测；PBWT停。


## 28. 上下文概率模型成本实测 → 跨域结构线收口

- 49桶静态上下文表：field条件熵26.64+表8.41=35.05MB；BDG17.76+6.82=24.58MB；vs文本27.187/18.630；远差。prev2理想24.54仅比delta文本25.65低1.1MB且表更大；每序列11.59过拟合。位分解低bit原样field31.24/BDG20.62已超文本。
- 结论：PBWT、raw bitshuffle、位面直接RLE/打包/熵、simple8b直测、上下文概率全部无净收益；跨域结构线收口。只有十进制整数差分文本+BWT（field−5.6%/BDG−6.6%/hourly−17%，未入容器）和枚举例外side（−19%/-11%/-16%）真实小赢，但非≥10%本质提升；生产未改。


## 29. 修正：文本只是压缩率基线，不可生产；后续候选本质未变

- 文本+BWT写约4–5×慢于V2、热查靠结果cache；不是生产候选，撤回“先合入Go容器”。
- Lorenzo2D/3D仍是预测残差；参考复制/模板、SEQUITUR、BOA仍是共性/预测族；只有枚举组合秩是真不同的side小赢。
- 结论：没有同时满足≥10%本质提升+性能可接受的方案；研究结论未找到，不进入生产。


## 30. 时间相位重排（轴排列）负

- 按hour-of-day/weekday-hour重排每序列值+文本BWT：building0.339→0.427/0.474、room0.028→0.039/0.052、buoy0.110→0.154、hourly0.486→0.489、parking0.191→0.23；全部变差。便宜的轴排列也不一定有用；自然时序+BWT会吃局部连续模式。


## 31. Haar小波基变换预检负

- 4层整数Haar：差分理想→Haar理想：building0.27→0.34、room0.03→0.05、buoy0.09→0.12、hourly0.17→0.32；parking0.03→0.02但文本0.0063。基变换未降低系数熵，预检即止。


## 32. 枚举零/非零支撑负

- q4残差零位置组合秩+非零文本：field零15.3%，0.829+24.609=25.438 vs完整差分25.148（+0.29）；building/room/hourly/allfive持平，parking差，buoy小赢0.006。主值域不成立；仅例外位置枚举稳定小赢。


## 33. 精确线性约束/不变量预检

- building/room满秩、无常数差/和、行和非常数；buoy/allfive无；hourly-strict/mixed有110条同形+常数偏移组，但改“参考+偏移”仅省4.6KB（原groups 4730→95B，总0.406/0.427MB）；收益~0.005MB，不成立。精确不变量机制不同但数据几乎无可用约束。


## 34. 参数化几何残差编码实测负

- q4残差块1024零膨胀几何+均值尺度：field38.897 vs27.187、BDG25.596 vs18.630，其余全部差；模型header+side已计。残差非几何（重尾/混合/峰值），简单参数少模型错配；primary方向未成立。若继续需更灵活小模型；否则停。


## 35. 几何混合模型仍无改善 → 参数概率线停

- K=12 log尺度几何混合、每块EM、权重8bit头；field bits38.371（单几何38.312）total38.917 vs38.897；building1.062 vs1.061、room0.078 vs0.075、hourly0.477 vs0.467；全部远差文本。参数模型（单/混合）无可落地收益；主方向停。


## 36. 新思路验证：共享坐标/场浮点低秩全负；XOR基预检不支持

- 值空间低秩：room K1 324KB vs28KB、hourly740 vs425、building1.537MB vs339KB；增量低秩：room200 vs29、hourly670 vs406；模型+残差+side全计；残差文本远大于原delta，低秩毁稀疏模式。
- GF2秩：room30/buoy28/building58/hourly58/field59(64)，无稀疏低维XOR基证据。
- 结论：新思路无收益，停；不调K。生产不改。


## 37. XOR共享基+前后导0原型全负

- field p4/B1024：exp bz1.338MB、anchor payload45.826+4bit width10=57.218MB；prev split64.39、fixed52.803；文本27.187/V2候选36.349。room0.227 vs0.028、hourly0.662 vs0.425；未计patch/side。
- 结论：sign/exp拆流便宜（0.5bit/值），但tailcut后尾数payload18.3bit/值+width元数据；bit位XOR不如文本/BWT；无收益，停。


## 38. CDVF非IEEE表示预检无收益

- sign×M×10^(e-L+1)最短十进制变精度；全值逐位0错。
- field avgL4.17，digit-columns理想32.79+exp4.51+L7.2=44.49 vs文本27.19/V2候选36.35；building0.89 vs0.326（105k个15位值）；room0.17 vs0.028。字段列打破时序相关；无收益，停。


## 39. 进制→tree/DAG/graph预检负

- field decimal trie nodes2.64M/shared79.1%，但叶H0 38.99MB、转移边11.3M、边序H51.96/边表58.33，文本27.19；building叶0.50/边0.62 vs0.326；room0.11 vs0.028、buoy0.23 vs0.113。前缀共享有，路径/边流爆炸；停。


## 40. 时序感知树第一测负

- 上一字符串lcp+后缀粗估：building dec1.13MB vs0.326、room0.19 vs0.028、buoy1.14 vs0.113、hourly0.66 vs0.425；叶级路径delta不够。下一步：trie前缀深度状态图+条件后缀，不是叶ID/字符串delta。


## 41. 高层前缀状态图+条件后缀预检负，树图时序停

- building最佳0.598 vs0.326、room0.108 vs0.0281、buoy0.233 vs0.113。状态/边流H0接近叶H0，一阶转移不抓长时序；后缀条件归零也不够；树/图/时序预检不成立。


## 42. 条件熵复核：时序条件降熵但CDVF仍不够

- H(digit|上一值同位digit)：field32.79→26.55 vs文本27.187；building0.78→0.50 vs0.326；room0.09→0.03 vs0.0281；buoy0.96→0.65 vs0.113。条件降熵真实；digit-only已接近/超文本，加exp/L/模型必超；需更强条件（前缀/多值/邻测线/时间相位）大幅再降才可能，否则表示不成立。


## 43. 强条件CDVF：field打平未胜，building边际

- field：digit H0 32.79→prev26.55→C_kt23.74/D_kt23.19/E_kt23.73；D+exp0.56+L3.44=27.19 vs文本27.187，未计sign/zero/header，实际略超。building digit D0.22+L0.08≈0.30 vs0.326（边际）；room0.03 vs0.0281；buoy0.25 vs0.113。条件建模有效、field近打平但无通用净收益；只为building做实际算术原型是否值得待定。


## 44. CDVF强条件算术原型：building实赢、room输

- 真算术码：sign/L(prev)/exp(prev)/digit D上下文+KT α.5；building322,932B decode0错 vs current hybrid值339,304（−4.8%）/raw global325,641（−0.8%）/文本容器340,326（约−4.8%）；V2候选753k。room46,840 vs28,147→输；field估计27.19平/输未实跑。首个非V2真实小赢，但非通用，继续。


## 45. CDVF算术实际扩10面板：3赢6输1未跑

- building322,932 vs339,304(−4.8%)；hourly-strict377,468 vs424,607(−11.1%)；hourly-mixed392,759 vs441,422(−11.0%)；全部decode0错；近似同meta整库−4.8%/−10.1%/−10.1%。
- 输：room+66%、buoy2.4x、parking、ghcn+7.3%、allfive+58%、daily+10.6%；field未实跑估计平/输；BDG未知。首个非V2多面板真实小赢但非通用；下一步Go加速field/BDG+模型成本。


## 46. Go CDVF强条件算术码全11面板：6赢5输，field/BDG/hourly/building真实赢

- Go原型（study/go_cdvf）全部decode0错：field26,530,843 vs27,186,920（−2.41%，总−2.40%）；BDG18,032,113 vs18,631,101（−3.21%，总−3.19%）；building300,998 vs339,304（−11.29%）；hourly-strict328,977 vs424,607（−22.52%）；hourly-mixed343,902 vs441,422（−22.09%）；parking4,644 vs9,592（−51.6%值/总−0.9%）。
- 输：ghcn+6.7%、allfive+53.8%、daily+10%、room+13.8%、buoy+127%。非通用；首个非V2多源真实赢；性能field编码27.3s/BDG18.8s；full container/时间索引未接；Go好于Python原型需清理差异。


## 47. 变基数CDVF验证：base16/256无收益，base10最优

- building301,000(base10)/845,298(base16)/1,131,141(base256)；buoy250,691/158,296/286,549（base16改善仍>text110,412）；ghcn399,315/486,039/808,199；allfive389,018/649,987/1,024,579；daily272,275/345,258/602,831；room32,020/85,542/124,634。全decode0错。radix adaptivity淘汰，保留base10 CDVF。


## 48. CDVF后续待办执行情况

- 已有：Go 11面板decode0错(6赢5负，field−2.4%/BDG−3.2%/building−11.3%/hourly−20~22%/parking值−51.6%)；radix16/256无收益base10最优。
- field全容器前缀(hybrid)=141,580B+CDVF26,530,843=26,672,423 vs27,343,340(−2.45%)；其余近似同meta。性能CDVF field27.3s/BDG18.8s vs文本13.6/8.4s。
- 未完成：物理完整CDVF容器+combined decoder/index/CRC；模型速度/内存优化；负panel救援(ghcn/allfive/daily/room/buoy)；同机V2公平性能；生产不改。
