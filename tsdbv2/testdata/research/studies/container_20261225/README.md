# 整库对照 2026-12-25

## 事前约定
02a62dd 原版 V2 精度 0 FrameTicks 对照独立研究版。假设长测线的压密收益经外层帧压缩后仍能节省整库 20%，写入及热查询耗时增幅在 10% 内。若短测线头部、随机尾数、合并重编码抵消收益或速度明显退化，否决通用替换。阈值是研究目标。沿用已有 11 个 PAN1，冻结参数，另测未选型的合成混合数据。31 日分区、MaxParts=1 使 Flush 背压等到每分区至多一份，128 MiB 内存表，Synced，4096 点批。关闭、重开验证分区与可见点，整库按全部非 WAL 文件求和，另列分配空间。用同机独立进程、交换顺序辨别运行波动。测写入到关闭、热短窗和整线、进程峰值，所有点核对时间和浮点位。仅研究目录，禁止打开既有库。

## 实现与复现

- run.py 用 Go overlay 从 integer_batch_20261224/codec.go 和 low_bits_20261224 的 fast、streams、split 编译独立 ib 包，新增 QVC 瓦片模式 240。原版直接编译，无替换。浮点稠密无损列最多 1024 点一块，启用 rank 与 repair，块内携带 12 B 头和 CRC，外面仍有模式字节和原列头。无需外部模型。复用原 QVP 的时间列、帧、Zstd、目录、索引、快照、WAL 和合并。新格式原版无法解码，临时目录每次新建，验证后释放，不支持生产迁移。本轮未做断电或损坏注入。
- Windows amd64，i5-1135G7，Go 1.26.5，GOMAXPROCS=4，压缩默认调用协程，帧缓存默认 4 MiB。源文件已存在于本地 bin/audit。每轮独立进程按 PAN1 原顺序写一张精度 0 表。表龄刷盘关闭，默认 WAL 预算。写入从 Open 前到 Close 后，含建表、流式读取输入记录、写批、Flush、Sync、合并及关闭，排除加载 tag 和校验。写进程和查询进程分别读取 PeakWorkingSetSize，含运行时，不含独立验证进程。累计堆分配为 TotalAlloc 差。CPU 为补测两轮写进程用户与内核用时之和。
- 重开查询，按原 tag 顺序等距取至多 64 条线，先读整线，再按工作负载各预热一遍，轮转 512 次。短窗从每线约 1/3 位置取最多 64 点，整线覆盖全部时段。QPC 计时，记录 P50/P95 和返回数量。预热不保证帧全命中，未测冷盘或并发。另启进程全线回读，按时间稳定排序、同时间末值可见，核对时间、数量与 Float64bits。两轮试跑发现普通时钟可能为零、GetCompressedFileSizeW 返回逻辑长度，废弃这两类初测数据后重跑。
- 以重开校验关闭后的文件清单为准。每分区一份有效 part，核对分区数、PartCount、物理 QVP 数。计入 CATALOG、TABLES、MANIFEST、SERIES 和所有 QVP 各一次。分配字节取 FileStandardInfo.AllocationSize。运行中每约 50 ms 抽样 WAL、全部 QVP、其他文件的长度，短暂峰值可能漏采，写入中 QVP 含旧代，无法单列旧代瞬时大小。关闭清单及 WAL 单列见原始 JSON。样本只代表此分区、合并和缓存配置。
- mixed 是固定种子生成的额外反例，32 条线含随机双精度、两位小数、正弦、复位计数、三态、Float32 扩宽、正负零、稀疏超大值。11 个旧面板都在早期研究中见过。本次不按名称选码，不调参数，合成集不能代替未知现场设备。

在仓库根目录用 PowerShell 复现，OUTPUT 会追加记录，以下另存复测文件。原始 final.jsonl 为 R0/R1，cpu.jsonl 为 R2/R3。两组均按偶数轮 V2 先、奇数轮候选先执行。report.py 默认读取原始文件。

~~~powershell
$w = 'tsdbv2/testdata/research/studies/container_20261225'
$env:OUTPUT = 'repeat.jsonl'
$env:START = 0
$env:ROUNDS = 2
python -B $w/run.py building-all field bdg all-five buoy daily-gaps ghcn-2024-01 hourly-mixed hourly-strict parking room-jitter mixed
$env:START = 2
$env:ROUNDS = 4
python -B $w/run.py field bdg
python -X utf8 $w/report.py
~~~

## 结果与决策

[实测表](tables.md) 和原始 final.jsonl、cpu.jsonl 共 56 次独立写库、查询、全量校验。11 份实测库 35,631,158 点及另加的 262,144 个合成点逐点时间和值位模式一致。无数据丢失。8/11 实测库缩小，field、BDG 约减半，11 库中位字节之和减少 46.3%，两大库占原体积约 94%。基线为当前精度零的 V2，不能套用到此前的 TickRepairs 候选。field V2 首轮比其余轮小 80,728 B，原因未隔离，影响不足 0.15%，不改变判断。

写入墙钟波动大，field 和 BDG 同轮变化中位为 -8.5% 和 +4.0%，两轮 CPU 中位约 +0.2% 和 +13.6%。没有稳定写入提速证据。累计分配约减一成，工作集峰值方向不一致。两个大面板四轮短窗 P50 全部变慢，整线全部加快。同轮比值中位的短窗增幅 109%/92%，整线降幅 36%/24%。代码 part_reader.visitColumns 到 qvp.DecodeColumns 按 SID 跳过无关 run，命中后 decodePartColumn 解整个 run。新块解码需要 CRC、概率表和整数还原，短窗也承担这些工作。整线可能受益于更小的帧，未单独测缓存命中与解码归因。

daily-gaps、ghcn、parking 和混合合成分别增大 53.5%、54.9%、6.4%、5.7%。GHCN 平均每线仅 28.1 点，仅 13 B 固定模式与块头按每线一块估算已约 0.46 B/点，未含频表或跨分区切块，也未扣外层压缩，不能直接解释全部膨胀。短线和混合反例否决无条件替换。下一项待评估为只用块长度与已有统计选择是否走新格式，并验证短窗能否绕过整段解码。尚未实施，需用户评估。
