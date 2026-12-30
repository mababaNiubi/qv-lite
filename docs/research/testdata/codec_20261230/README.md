预期长线压密后节省整库，短记录不变。若写入、窗口读持续退化或收益依赖分区和分布，否决默认替换。固定当前引擎，仅切换无损数值列，重开逐位核验。

## 复原范围与取舍

当前 767df80。历史 c4a162e 的 tsdbv2/testdata/research/studies 目录已通过 git archive 还原到本机 _audit/codec30。三方比较 three_way_20261226/bench.py 调用 hit_cost_20261226/trial/audit.py，再到 decode_path_20261226/measure.py 的 build(t,0)，实际用 layout_cost_20261225/run.py 的 budget。M 还设置 Policy=15。只复用值列，不替换引擎、QVP、缓存和调度。旧三方对照 field 55.80→29.10 MB、BDG 38.66→19.68 MB，不能拿旧 A 和今天的 B 比。

|环节|当前 V2 与研究版的差异|决策|
|---|---|---|
|写入及聚集|WAL、内存表、发布、时间列和外层 Zstd 完全相同。连续等宽一至两点走 qvp/short_batch.go。异宽、断号或三点以上可回普通列|保留。6 万单点负对照完全相同，三点已可受值列影响|
|数值表示|A 在 engine/part_store.go 使用 RepairFrameTicks。B 在 columncodec.Encoder.Append 接管无精度、无空值掩码的 Float64。先试普通或 Float32 扩宽还原，乘一万取整，存逐位修正或退原始，求跨度与公约数|禁止用固定四位替换全局。百分位与百万分位输入为同一随机整数轨迹，两者 A 都约 1.52 MB，B 分别 1.73 和 6.38 MB。先沿用 A 的精确性验证和原始回退|
|整数压密|B 可将模 100 的尾数集合映射成连续排名，掩码 104 bit，用位宽和尾数数量估能否摊销。另有常量、等步、稀疏、定宽及超宽例外|值得保留候选，先按可验证的实际节省剪枝。规则步进 A 已很小，勿强行改写|
|概率编码|1024 点组内分最多四个 256 点段，普通段按位宽直方图共享归一到 1024 的频表，低位另存，各段独立 rANS 状态。不是对全部浮点直接做熵编码|可作为普通长段候选。历史 fused_20261225/ablation.md 单独合表仅省 0.011/0.0105 B 每点，不能归因全部收益。没有单独证明排名或 rANS 各自贡献|
|选型|budget 限制额外试算，部分候选仍先物化低位，再按估计字节和手工解码代价选布局。局部最短不保证 Zstd 后最短|复用统计和整数计价方式，不固化代价权重。候选和 A 共同竞争，整帧须核算实际空间及额外 CPU，不建议生产双写所有候选|
|查询|现有 DecodeDenseWindow 保留全列验证。B 对 241 组走 ib.Read，窗口外整组仍完整读，末段基础对照走 Last，合并复核接回 ib.Window。当前缓存与历史 M 不同|缩小工作集能帮助部分跨帧访问，但热窗多付查表、段还原成本。这里只测端到端，未把原因定量拆分。禁止跳校验换速度|
|合并与恢复|B 只在 overlay 放行临时标签，沿用当前合并、解码和重开。没有给临时格式分配永久协议|正式引入前先覆盖损坏输入、非法长度和模式、跨段验证、合并直搬和崩溃重放。旧 property.final.log 的 46090 例不覆盖当前适配层。临时库只供隔离试验|

## 测量边界

[常规关闭](tables.md) · [每分区一个 Part](fold.md) · [逐轮数据](results.jsonl) · [合并复核](fold.jsonl)

Windows amd64、Go 1.26.5、CGO 关闭、GOMAXPROCS 4，单写者 4096 点一批，Synced，128 MiB 活动表软阈值，关闭定时刷表，默认帧缓存。A/B 各自在新目录运行，ABBA。真实小时电表沿用历史 31 日分区，主表内部上限 32，另两边同改内部上限为 1 复核。合成组一小时分区。不能把 31 日收益套给默认一小时分区的小时读数。field 和 BDG 同源且时间重叠，不能合计当独立样本。

写入含打开、建表、读取本地 PAN1、接收、Flush、Sync、Close。吞吐按点数除平均用时。重开抽最多 64 条线，预读后每种查询预热再计 512 次，固定窗取线长三分之一处起至多 64 点，移动窗循环九个位置。未清 OS 缓存，不代表冷启动、并发或持续写入上限。内存为独立进程峰值工作集，不含另起进程全量校验的输入副本。统计重开校验关闭后的全部非 WAL 文件及实际分配，WAL 单列，未采集运行中临时文件与旧快照峰值。合成初轮与本地文件搜索有重叠，小规模耗时只作方向参考。

edge、mixed 复用历史边界特殊值与混合生成器。grid、near、fine 分别为百分位随机游走、向正无穷偏一浮点间隔、百万分位。step 为等步，noise 为随机浮点，short 为 6 万线各三点，single 为各一点。所有点按时间和 Float64 位模式核对，另查边界窗口。

## 结论

48 次完整写库和重开，共核验 243,956,276 点次，包含重复运行，零位差。常规关闭两组电表省 20.7% 和 20.8%，折叠为每分区一个 Part 后省 21.48% 和 21.23%。常规关闭 field 写 7.09/7.06 → 8.55/8.15 秒，BDG 8.48/4.95 → 6.86/4.59 秒。BDG 轮间差大，强制合并后吞吐方向反转。两种条件下研究版两库写 CPU 均上升。移动和整线 P50 下降，固定短窗 P50 持续上升。强制合并时写峰值增加约 91/69 MiB，查询峰值减少约 11/0.5 MiB；常规关闭写峰值方向不一致。不承诺省内存。

否决整套默认替换。若推进，优先把可逆整数排位与定宽例外作为现有无损列内部候选，保留原时间、短批、精确刻度和回退。以已有位宽、尾数覆盖、修补长度做保守剪枝，避免每段必建概率表。再用同一组固定输入单独开关 rANS，只有增量整库收益覆盖写 CPU、热点读与额外内存时才引入。尚未证明精简组合能保留 21%。不增加用户选项。

## 复现

从仓库根目录运行，使用空的试验目录和新的结果目录副本，结果按行追加。历史源文件取 [BDG2 固定提交](https://media.githubusercontent.com/media/buds-lab/building-data-genome-project-2/9b97ccbe90096aff42ed4fd6493bf7ae692d7118/data/meters/raw/electricity.csv)，存为 _audit/codec30/source.csv。两个 PAN1 指纹已分别核对历史 write_pprof/results.json 和 ingest_waits/receipt.json，见 [field](field-input.json) 与 [BDG](forecast.json)。

    $d='docs/research/testdata/codec_20261230'
    $w='_audit/codec30'
    New-Item -ItemType Directory -Force $w
    git archive -o $w/src.tar c4a162e tsdbv2/testdata/research/studies
    tar -xf $w/src.tar -C $w
    python -X utf8 $d/panels.py
    python -X utf8 $d/compare.py build
    python -X utf8 $d/compare.py edge mixed grid near noise step fine short single
    python -X utf8 $d/compare.py build month
    python -X utf8 $d/compare.py field-20m bdg-2017
    python -X utf8 $d/compare.py build month fold
    python -X utf8 $d/compare.py fold field-20m bdg-2017
    python -X utf8 $d/report.py
    python -X utf8 $d/report.py fold
