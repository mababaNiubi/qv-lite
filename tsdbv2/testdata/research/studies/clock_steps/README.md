# 压实时间块的常见步长与例外

该研究对应 V2 基线 `37ae5ee`。原型由 Go overlay 构建，普通刷出写 v5，只有合并写出使用试验数据区版本 8。两版使用同一 `FrameTicks` 值编码、分区容器、稀疏索引、帧压缩、校验和提交协议。逐批吞吐、最终文件大小和三类查询见[测量结果](RESULTS.md)。

## 本次实测

浮标的时间区从 842,940 B 降至 13,379 B，最终整库少 2,329 B。自然周电表的时间区从 55,576 B 降至 5,585 B，最终整库反而多 7,294 B。逐帧重放确认 5 帧从默认档切到了快速档。对室内的 30/31 秒抖动，52 个向量全部触及试写预算。车位留出数据有 2,520 个长向量没有多数步长，另有 1,334 个短向量，整库大小持平。

短输入的单格耗时波动较大。严格定时电表的帧大小、查询实读字节和返回行数均相同，四点 p99 仍会变化。季度长写复核同时列出每一对的写入改善率，十档中有七档在交换顺序后方向相反。本机结果不足以确认总体写速提升。 一季度完整窗口有 82/231 帧改用快速档，按基线档位重压时原型帧正文多 393 B，实际选档又增加 110,108 B。最终整库多 110,549 B。

## 写入格式与切点

同组时间向量完全相等时先复用已有向量。新向量至多 34 点走现有编码。更长的向量在首尾之间均匀取 17 个相邻间隔，用多数投票提出步长，复核这 17 个间隔中的绝对多数。对提名失败的向量使用原有时间编码。固定间距已由现有 RLE 表达。

试验块依次写标记 3、行数、组基准到首点的有符号偏移、正步长，随后为每个例外写行号与上个例外行号的差，以及实际间隔减步长的有符号差。向量长度由 run 目录给出。编码时逐间隔检查，零修正省略，估算的原有相邻差字节数包括各 varint 的实际长度。试写的例外区超过每个输入点一字节的总预算，或新表示未缩小完整时间块时，立即回到现有格式。采样偏差只影响选型。读取时核对例外位置递增、修正后间隔为正、时间累加无溢出。时间和值沿用同一行号。[编码与解码](clock.go.in) · [格式、异常和刷出边界测试](clock_unit_test.go.in)

同一个 64 KiB 目标值可能产生不同的实际帧边界。原型计算基线向量长度、共享引用的基线偏移及 run 表 varint 长度，再补偿组头记录各区长度的 varint。行组和帧按这些基线长度封口，文件索引使用各版的实际物理偏移。该记账在原型计时内。每次刷出和合并按分区记录行组的序列范围、起止时间、行数和帧序号指纹。重开最终库再逐个 run 比对帧号、组号、序列、点数、首末时间及完整 QVC 字节指纹，并逐点核对源数据的时间与浮点位。[切点记账](geometry.go.in) · [写出检查](observer.go.in) · [重开检查](read_test.go.in)

## 实采输入

- **小时电表**来自 BDG2 原始电表。2016 年 1 月 1–7 日取完整的 1,474 条小时序列，保留 247,632 点。1 月 11–17 日保留所有有读数的 1,522 条序列，共 254,658 点。其中 58 条超过 34 点并且有内部非一小时的间隔。两个窗口均保留原始列名、时间和值。[BDG2 数据说明](https://github.com/buds-lab/building-data-genome-project-2/wiki/Meters-data-features) · [归档源指纹](../archive_profile/field_series.json)
- **日采有缺报**来自 NOAA GHCN-Daily 2024 年第一季度的日最高气温。从 91 天中有 82–90 个有效观测且至少有一个内部缺日的站点中取全部 3,018 站，共 264,233 点。31 天分区内的单个 run 至多 31 点，这组直接检查短向量路径。[台站记录与质量字段](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/readme-by_year.txt)
- **浮标**来自 NOAA 46026 在 2022 年的 5 个实采通道，共 219,911 点。气温缺失的通道沿用原输入的筛选。风速、阵风、海温和气压的典型间隔是 600 秒，有整数倍缺口。波高有半小时和一小时两种常见间隔。[原始数据与回放指纹](../value_split/panel-inputs.json)
- **室内时钟抖动**使用 UCI Room Occupancy Estimation 全部 10,129 个现场记录时间，7 个无线节点的 15 个实际温度、光照、声音、CO₂ 和 PIR 通道共 151,935 点。去掉派生斜率和标注。源系统名义 30 秒采集，原始相邻间隔中有 6,373 个 31 秒、3,614 个 30 秒及 131 个 61 秒，也有更长间隔。实验使用记录的时钟，不做规则化。[UCI 采集说明](https://archive.ics.uci.edu/dataset/864/room+occupancy+estimation) · [抖动输入与同矩阵入口](jitter_study.py)
- **变化上报留出**使用墨尔本市 2019 年路侧车位埋设传感器事件。取当地 2 月 5–7 日，2 月 4 日用作识别首个状态变化的前序。序列用原始 BayId，时间用区间起点，值用原始车辆在位标志。仅保留相邻已知状态确有变化的行，同状态连报不增加点数，同一时刻冲突后重新建立前序，剔除无正时长区间。最终为 3,799 个车位的 240,693 次实际状态变化。编码规则冻结后用这段数据作对照。[墨尔本市及维多利亚州数据说明](https://discover.data.vic.gov.au/dataset/on-street-car-parking-sensor-data-2019) · [归档 ZIP](https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/7pgd-bdf2.zip) · [选取代码](panels.py)

## 计时与整库口径

每种输入逐点、16、128、256、512、2,048、8,192、65,536 点、循环变长和四写入者各 512 点均跑四对。变长批依次取 3、17、65、257、513、2,049、8,193、16,387 点，碰到封存边界及输入末尾按剩余行数截断。两版同机串行，每格两次基线先跑、两次原型先跑，轮内随机化各格次序。四写入者先用每条序列的第一个真实点按顺序建立 ID，计入时间，其余原始点由四个调用方并发提交。所有表均为 31 天分区、精度 0、Synced、GOMAXPROCS=4。[写入负载](study_test.go.in) · [轮次与次序](run_study.py)

持续写入从第一笔调用前计到末尾 Flush 和 Sync 完成。每 65,536 点等待接入发布，再用生产封存路径切换内存表，随即继续写入，后台可同时刷出、合并。设置 MaxParts=1 以让持续阶段包含重写和背压。记录期间的合并次数、归档写入量和封存等待。随后单独计时，将每个分区经现有合并器统一至一个有效数据区，关闭并压实清单。重开检查每分区只有一个有效数据区、每个文件只有这个数据区、WAL 水位覆盖全部写入。整库字节为全部分区文件、SERIES 和 MANIFEST 的实际文件长度之和，另记文件系统分配字节。WAL 长度及分配空间另列。批量间清单水位 varint 的长度可以不同。

每类查询单独重开，使用相同种子。256 次随机四点范围查仅从有四个连续观测的序列选窗口。首次末值对最多 1,000 个不同序列各查一次。长查覆盖最多 128 个不同序列各自的完整历史。浮标只有 5 条、室内只有 15 条，这两组的末值与长查覆盖全部实际序列。用 Windows 高精度性能计数器逐次计 API 耗时，结果核对在本次调用的计时之外。默认 4 MiB 解压帧缓存与关闭缓存分别测，操作系统页缓存可用。计数器在数据库帧缓存下方观测实际文件读取。

## 计时波动与文件退化的复核

短输入每库持续写入阶段经历 3–5 次提交。相同文件字节的对照组也出现墙钟波动，因此额外用已保留的 BDG2 一季度整段数据按原顺序写入同一张表。1,531 条真实序列共 3,177,493 点，每档包含 49 次提交，单写入者触发 48 次自动合并，四写入者因先登记首次观测而触及不同分区，共触发 50 次。十档各跑两对并反转次序，观察更长写入窗口的墙钟时间与 Windows 进程 CPU 时间。写入、值编码、时间选型和切点与主矩阵相同。其余查询和整库口径也沿用同一套验证。[一季度原始测量](sustained.json.gz) · [持续写入复核](sustained.py)

对时间区缩小、整库反增的现象，读取 512 点批量第一轮最终库的副本，每帧分别按生产默认档和快速档重压。先验证各版实际档位可以复现原始文件中的载荷长度，再对齐帧号并用基线档位计算原型的载荷长度。离线逐向量核对选型原因，结果与落盘标记交叉验证。[逐场景归因](outer_frames.json) · [帧复核](explain/frame_test.go)

## 复现

原始源文件和数据库保存在本机忽略目录 `bin/audit/v2spike`。先按既有记录准备 BDG2 的一月、GHCN 的一季度和浮标的 PAN1 输入。把墨尔本 ZIP 放在缓存的 `sources/melbourne-2019.zip`，将 [UCI 下载包](https://archive.ics.uci.edu/static/public/864/room+occupancy+estimation.zip)放在 `sources/uci-room.zip`。从仓库根目录执行。三个计时矩阵依次运行以避免争用。测量原件、来源和编译指纹见 [五组配对读数](measurements.json.gz) 和 [真实抖动配对读数](jitter.json.gz)。

```powershell
$clockStudy = 'tsdbv2/testdata/research/studies/clock_steps'
$clockCache = 'bin/audit/v2spike/clock-steps-v5'
python -B "$clockStudy/panels.py" $clockCache hourly-strict hourly-mixed daily-gaps buoy parking
python -B "$clockStudy/run_study.py" --cache $clockCache --output "$clockStudy/measurements.json.gz"
python -B "$clockStudy/jitter_study.py" --source "$clockCache/sources/uci-room.zip" --cache "$clockCache/jitter" --output "$clockStudy/jitter.json.gz"
python -B "$clockStudy/sustained.py" --cache $clockCache --output "$clockStudy/sustained.json.gz"
python -B "$clockStudy/explain.py" --cache $clockCache --output "$clockStudy/outer_frames.json"
python -B "$clockStudy/report.py"
```
