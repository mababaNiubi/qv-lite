# V2 单表浮点系统测试

数据从公开的 `Write`、`WriteBatch` 进入，经过查询可见性屏障、WAL、刷出、合并和重启，再通过 `Query`、`QueryLatest` 核对。平时的 Go 测试包含参考模型和故障回归。全天负载、混合负载与完整批量矩阵单独运行。

## 已复现的系统问题

| 复现条件 | 修复后的行为 |
|---|---|
| 关闭后重开，新增 tag，再次重开。原有 tag 名被覆盖。含 4,098 字节 UTF-8 或 8,192 字节 ASCII 名称的目录也会被误截断。 | 恢复后从最后一条完整记录末尾追加，写入和恢复共用目录记录的长度约束。连续三轮新增 tag 后逐个读回。[序列目录回归](internal/engine/catalog_recovery_test.go) |
| 设置小数精度后写入最大有限浮点数，旧实现将其变成无穷大。 | 缩放超出可表示范围时保存原始位。正负有限极值、无穷、两种 NaN 载荷、负零和负次正规数经内存、WAL、刷出、合并与重开逐位核对。[浮点极值回归](internal/engine/float_limits_test.go) |
| 换用与已有数据冲突的分区时长重开，精确时间查询漏点。 | 打开时校验每个非空数据区的时间上下界，返回 `ErrPartitionInterval`。用原配置重开继续读取。[分区回归](internal/engine/partition_reopen_test.go) |
| `Synced` 下新序列的目录同步失败，刷出仍可推进水位，后续调用还会接收写入。 | 先同步序列目录，成功后才能发布检查点。显式同步或刷出失败后保存原始 I/O 错误。测试核对水位、数据区数、被拒写的 tag 和重启后已接收的数据。[持久化错误回归](internal/engine/durability_test.go) |
| 同一目录在两个 DB 实例或两个进程中同时打开，两者都能写日志。 | 恢复前获取表锁，释放所有数据句柄后解锁。测试覆盖路径别名、第二个进程、正常关闭后重新接管，以及写进程退出后重开。[独占打开](internal/engine/ownership_test.go) · [子进程退出](internal/engine/crash_test.go) |
| 移走三段 WAL 的中段，旧实现返回缺一段的结果。中段损坏或格式未知时，恢复还会删除后面的好段。 | 重放检查清单水位后的连续序号。缺段、重复、非末段破损或已校验的格式不受支持时拒绝打开。测试逐字节比较 WAL，补回原段后读回三条记录。另测末段断尾后只回放完整批次。[多段 WAL](internal/engine/wal_recovery_test.go) · [批次断尾](internal/engine/wal_coalesce_test.go) |
| 迁移漏拷 `MANIFEST`，原恢复流程会按空清单删除已归档的分区。漏拷 `SERIES` 会重建空目录，使原 tag 无法查询。 | 从序列目录、清单、编号 WAL 或分区文件识别已有表，缺少必要元数据即报告缺失路径。回归比较失败前后所有文件的 SHA-256，补回文件后核对已归档行与仅在 WAL 中的行。首次建表在创建空目录后中断仍可重试。[不完整迁移和首次打开](internal/engine/metadata_recovery_test.go) |

已由旧版本覆盖的 tag 名，或已按无穷大写入的有限值，需要从完整备份或原始采集数据恢复。

## 读写一致性

| 场景 | 核对内容 |
|---|---|
| 六组确定性参考模型 | 三个随机种子各做 24 轮，分别覆盖原始精度、缓冲 WAL、无帧缓存，以及两位小数、同步 WAL、默认缓存、两个压缩 worker。独立 map 保存每个 tag 和时间戳最后一次写入。每轮在写入后和状态转换后核对范围与末值，最后重开再核对全部 tag。[参考模型](internal/engine/lifecycle_model_test.go) |
| 批次与时间边界 | 生成乱序、同批和跨批覆盖、晚到数据、空 tag、大小写不同的 tag 和 Unicode 名称。检查闭区间、反向区间、分区边界、最大时间戳和过期边界。混有负时间戳或过期点时，整批拒绝。[参考模型](internal/engine/lifecycle_model_test.go) · [刷出与过期交错](internal/engine/expiry_test.go) |
| 并发范围与末值 | 三个写入者用不同值整批覆盖 32 个时间戳，横跨四个分区。两个读取者与刷出并发，返回的 32 行必须属于同一批。16 轮分别核对静止后的末值，确认实际发生合并，再重开核对最后一批。[并发整批覆盖](internal/engine/atomic_batch_test.go) |
| 提交中断 | 在封存、编码完成、追加分区、发布清单、切换快照和回收 WAL 六个位置分别让子进程实际退出，父进程重开核对。另测 WAL、清单、序列目录、归档的残尾，以及损坏数据区的隔离。[中断与残尾](internal/engine/crash_test.go) · [归档恢复](internal/engine/archive_recovery_test.go) |

## 批量、负载与空间

| 负载 | 组合数 | 校验范围 |
|---|---:|---|
| 容量 | 63 | 单序列线性、随机值、千序列交错、按序列分组、局部乱序、重复覆盖、十万短序列，各九档批宽 |
| 四路写入 | 18 | 四个写入者分写不同序列，或并发写同一序列的不同时段 |
| 同时写查 | 18 | 千序列和十万序列，持续写入时执行四点范围与末值查询 |
| 批宽边界 | 9 | 单序列、千序列、十万序列，每批 2,047、2,049、100,000 点 |
| 真实采集 | 9 | NOAA 41001 浮标 2023 年的 50,428 个风速点，各批宽重开后逐点核对 |

九档为逐点、16、128、256、512、2,048、8,192、65,536 点和变长批。变长批从 3 到 16,387 点循环。合成场景重开后检查 32 组四点范围和末值，并核对最多八条抽样序列的完整历史。运行器记录提交耗时、吞吐、查询延迟和关闭后的整库文件长度。[历史 V1/V2 三轮对照](PERFORMANCE.md) · [负载与期望值](testdata/research/harness/fixture.go) · [重开校验](testdata/research/harness/run.go)

2026-12-06 在提交 `9b2860d`、Windows x64、i5-1135G7、Go 1.26.5、`GOMAXPROCS=4` 上串行执行，每个组合使用一个新目录。本轮 117 个组合共提交 94,695,132 点，重开后的完整序列校验合计 32,144,988 点，另校验 3,456 次四点范围和 3,456 次末值，全部匹配。每批 512 点时，关闭后的整库为线性单序列 0.011 B/输入点、千序列周期采集 0.090 B/输入点、两位小数随机值 2.504 B/输入点、十万短序列 2.655 B/输入点、真实风速 0.788 B/输入点。风速按 31 天分区写成 12 个数据文件。[各组合的实测行](testdata/research/harness/system_runs.jsonl.gz)

### 单序列全天读写

每档独立建表三次，每次写入 86,400,000 个毫秒采样点，值每次增加 0.01。写入时间到最后一次调用返回，查询时间包含等待已接收的批次可见和物化完整结果。九次共逐行核对 777,600,000 个时间戳和值。重开在两种缓存设置下也都通过，三轮共 36,864 个计时四点窗口，超过 5 ms 的有 0 次。下表各列取三轮中位数，磁盘字节在正常关闭后统计。[全天基准](internal/engine/e2e_bench_test.go) · [各轮读写、大小与短窗口耗时](testdata/research/harness/system_runs.jsonl.gz)

| 每次写入点数 | 写入秒 | 全量查询秒 | 数据文件 B | 整库 B |
|---:|---:|---:|---:|---:|
| 1 | 9.00 | 2.04 | 914,443 | 915,283 |
| 512 | 6.01 | 1.59 | 913,189 | 914,027 |
| 8,192 | 5.06 | 1.52 | 912,338 | 913,137 |

### 本轮修复前的同步写查延迟

每批最多 512 点，启用 `Synced`，定期显式刷出，同时执行两个查询流。耗时从查询计划到达算起，包含等待。写速、B/点和 p99 取三轮中位数，最大值与超时次数覆盖三轮全部查询。千序列每轮写 4,096,000 点，十万序列每轮写 1,600,000 点。写速计预写完成后的点，整库 B/点计全部输入。在十万序列负载中，每一轮范围查询的 p99 都超过了 5 ms。[混合负载](internal/engine/mixedload_test.go) · [逐轮统计](testdata/research/harness/system_runs.jsonl.gz)

| 序列数 | 写入点/s | 整库 B/点 | 查询 | p99 ms | 最大 ms | 超过 5 ms / 总数 |
|---:|---:|---:|---|---:|---:|---:|
| 1,000 | 449,482 | 0.068 | 四点范围 | 3.48 | 28.24 | 126 / 13,002 |
| 1,000 | 449,482 | 0.068 | 末值 | 3.62 | 31.24 | 135 / 13,002 |
| 100,000 | 933,990 | 3.435 | 四点范围 | 11.215 | 21.32 | 99 / 2,880 |
| 100,000 | 933,990 | 3.435 | 末值 | 11.215 | 21.32 | 84 / 2,880 |

### 高基数同步写查修复

在 Windows x64、i5-1135G7、Go 1.26.5、`GOMAXPROCS=4` 上，用同一份计时测试驱动修复前 `bf4a148` 和最终版 `dee02ad`。两个预编译程序每轮交替先后顺序，各自使用新进程和新表目录。十万序列先写 40 万点，再按 100 万点/秒提交 120 万点，每批至多 512 点，每 40 万点等待一次 `Flush`。四点范围和末值查询各按每秒 800 次计划到达，两个版本都使用 `Synced`。千序列沿用每秒 45 万个写点、每类 480 次查询的同一场景。[混合测试](internal/engine/mixedload_test.go) · [逐轮样本](testdata/research/harness/mixed_latency_runs.jsonl.gz)

表内依次给出修复前和修复后。端到端从计划到达算到结果返回，调用耗时从实际进入 API 算起。p99 和写速取各轮中位数，最大值和超过阈值的次数取全部样本。十万序列跑 13 对，千序列跑 3 对。[分段统计口径](internal/engine/mixedload_test.go)

| 序列数 | 查询 | 端到端 p99 ms | 调用 p99 ms | 端到端最大 ms | 超过 5 ms 次数 | 每版样本 |
|---:|---|---:|---:|---:|---:|---:|
| 100,000 | 四点范围 | 19.09 / 3.07 | 2.51 / 1.22 | 165.15 / 20.14 | 1,596 / 119 | 12,480 |
| 100,000 | 末值 | 18.47 / 3.34 | 2.59 / 1.20 | 156.08 / 20.64 | 1,524 / 119 | 12,480 |
| 1,000 | 四点范围 | 2.52 / 1.55 | 0.68 / 0.67 | 19.69 / 22.14 | 81 / 85 | 13,002 |
| 1,000 | 末值 | 2.46 / 1.56 | 0.67 / 0.66 | 15.75 / 34.07 | 69 / 75 | 13,002 |

十万序列的写速从 937,091 提高到 951,364 点/秒，两版整库均为 3.435 B/点，各有一个归档数据文件。修复后的 13 轮中，两类查询各有 10 轮的端到端 p99 在 5 ms 以内。从实际进入 API 算起，每类 12,480 次调用中各有 4 次超过 5 ms。千序列的写速为 449,573 / 449,504 点/秒，整库均为 0.0684 B/点。[每轮写入、延迟和大小](testdata/research/harness/mixed_latency_runs.jsonl.gz)

#### 定位与修复

1. **刷出后重建短序列。** 四千零九十六个稀疏 ID 各写四行，堆分配从 8,256 次降到 97 次。序列缓冲按块取得，自带前四行，连续 ID 直接索引，稀疏 ID 按实际数量建映射。单独比较加入连续索引前后的五对基准，创建并释放十万序列的中位耗时，连续 ID 从 33.98 降到 21.62 ms，稀疏 ID 从 29.35 降到 27.74 ms。[短序列基准和 ID 边界](internal/memtable/short_series_test.go) · [内存索引](internal/memtable/index.go)
2. **首查分区。** 原实现三次首次打开只读文件花了 9.51、21.26、11.43 ms。首个读取者现在接管空闲的归档写句柄，后续追加独立取写句柄。若首次读取恰好遇到追加，读取者直接打开独立句柄。回归分别阻住这两种时序下的写入，校验已提交行仍能读回。[归档句柄](internal/qvp/archive/handles.go) · [并发读回归](internal/qvp/archive/read_handle_test.go)
3. **WAL 分组同步。** 同步先固定段和帧水位，再释放追加锁。后续批次可以发布，下一组才确认它们的持久化。仅放开 Go 锁后，Windows 追加与同句柄同步仍有 4.22–9.32 ms 的系统调用重叠。改用 `ReOpenFile` 从原句柄取得同一文件的独立同步句柄后，五轮均未观测到与同步重叠的慢追加，探针阈值为 0.5 ms。独立打开失败时同步原句柄。回归覆盖句柄的路径标签指向另一个文件、独占打开、同步时轮转、检查点回收、下一批新增序列和重开恢复。[分组水位](internal/wal/wal_sync.go) · [交错回归](internal/engine/wal_sync_test.go) · [文件身份与退路](internal/wal/wal_sync_windows_test.go) · [Windows 文件重开](https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-reopenfile) · [Windows 文件同步](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers)
4. **写入线程和追赶期间的积压。** 此前正常写入也会绑定操作系统线程并采集 CPU 时间和周期。一个点的普通写入就填入了原本用于成本测试的周期计数器。独立诊断里，范围请求因上一个请求尚未返回形成的积压 p99 为 11.58–28.01 ms。九轮原型对照中，关闭线程绑定与采样使范围 / 末值端到端 p99 从 12.36 / 11.53 降到 6.85 / 6.85 ms，写速为 95.19 / 94.92 万点/秒。同时试验了读屏障期间暂停后续写入的方案，单独使用时写速为 93.31 万点/秒。最终版保留现有写入队列，只有成本测试绑定线程和采样。原来的 `TestWorkerBreakdown` 和 `TestBlockTimes` 都已复跑。[工作线程](internal/engine/ingest.go) · [采样回归](internal/engine/ingest_profile_test.go) · [原型逐轮对照](testdata/research/harness/mixed_latency_runs.jsonl.gz)

不同测试时段的基线波动很大。两个中间版本的对照中，基线范围 p99 中位数分别是 14.78 和 64.77 ms。第一轮实验中内存索引版有一次范围最大值 196.05 ms，单轮 677 次超过 5 ms。当时只记录了端到端时间。后续混合测试同时保留计划到达至实际调用的等待和调用本身的耗时。[中间版和最终版原始记录](testdata/research/harness/mixed_latency_runs.jsonl.gz)

#### 全天与批量复验

每档独立跑三对全天测试，每次写入同一序列 86,400,000 点并逐行核对。下表取每档中位数。重开后每种帧缓存配置分别读取 2,048 个四点窗口，每版累计 36,864 个窗口。[全天测试](internal/engine/e2e_bench_test.go) · [各轮写、查、空间与短窗口](testdata/research/harness/mixed_latency_runs.jsonl.gz)

| 每批点数 | 写入秒，前 / 后 | 全天查询秒，前 / 后 | 整库 B，前 / 后 |
|---:|---:|---:|---:|
| 1 | 8.74 / 8.82 | 1.86 / 1.82 | 915,291 / 915,466 |
| 512 | 6.46 / 6.08 | 1.37 / 1.35 | 914,103 / 914,032 |
| 8,192 | 5.24 / 5.01 | 1.34 / 1.24 | 913,137 / 913,137 |

全天短窗口超过 5 ms 的次数为 0 / 0。另在最终版重跑容量、四写入者、混合读写、边界批长和真实风速共 117 个组合，合计 94,695,132 个输入点，重开后核对 32,144,988 行。每个组合都匹配参考模型。[批量矩阵与校验数](testdata/research/harness/mixed_latency_runs.jsonl.gz)

#### 同机 V1 对照

相同的十万序列、160 万输入点和两位小数，逐点、512 点和 8,192 点各跑三对。V1 使用浮点表、Zstd 和异步刷出，V2 使用缓冲 WAL。完整归档吞吐从第一笔写入计至归档并关闭，整库字节包括数据文件、索引、元数据和剩余 WAL。这里的持久化配置和上面同步压力测试不同。[两版配置](testdata/research/harness/backend.go) · [计时边界](testdata/research/harness/load.go) · [36 次逐轮结果](testdata/research/harness/mixed_latency_runs.jsonl.gz)

| 每批点数 | 完整归档万点/秒，V1 / V2 | 整库 B/点，V1 / V2 |
|---:|---:|---:|
| 1 | 130.63 / 244.21 | 5.226 / 2.655 |
| 512 | 139.87 / 317.34 | 5.226 / 2.655 |
| 8,192 | 136.60 / 341.25 | 5.226 / 2.654 |

每批 512 点的混合查询按实际调用计时。范围 p99 为 9.56 / 1.34 ms，最大 29.90 / 9.51 ms，每版 2,880 次里超过 5 ms 的有 1,730 / 1 次。末值 p99 为 2.25 / 1.09 ms，最大 19.92 / 10.85 ms，每版 2,880 次里超过 5 ms 的有 9 / 1 次。[混合读写结果](testdata/research/harness/mixed_latency_runs.jsonl.gz)

### 千序列末值查询长尾复查

34.07 ms 出现在上表千序列测试的第二轮。逐请求复查记录了调用前的延迟、先前写入的可见性等待、归档帧读取，以及同序号空定时器的唤醒时间。三个版本的同机对照、各批长的写入和查询、整库字节及复跑命令见[末值查询长尾复查](QUERY_LATENCY.md)。

## 复跑

在 `dee02ad` 的验证中，全仓常规测试通过 483 个顶层用例，另有 28 个按重负载或子进程条件跳过。V2 和列编码器的完整 race 检测通过 109 个顶层用例。列解码器的 `FuzzDecode` 实际执行 501,504 次。V2 和编码器的 `go vet`、全仓 `go build` 均通过。全天、同步混合负载与完整批量矩阵单独运行。末值查询修复后的结果见[本轮验证与复跑](QUERY_LATENCY.md#验证与复跑)。

```powershell
$env:GOMAXPROCS = '4'
go test -p=1 ./... -count=1 -timeout=30m
go test -race -p=1 ./tsdbv2/... -count=1 -timeout=30m
go test -race ./tsdbv2/... -run '^Test(SeriesLifecycleModel|ConcurrentReplacementBatches)$' -shuffle=98431 -count=3 -timeout=10m
go test ./internal/columncodec -run '^$' -fuzz '^FuzzDecode$' -fuzztime=15s -parallel=2
go vet ./tsdbv2 ./internal/columncodec
go build ./...

python tsdbv2/testdata/research/harness/run.py --engine v2 --suite capacity --suite writers4 --suite mixed --suite edge --suite wind --wind-csv "$env:TEMP\qv-lite-public-column-data\41001h2023.csv" --rounds 1 --out system-local.jsonl
python tsdbv2/testdata/research/harness/run.py --suite capacity --suite mixed --shape cardinality --batch 1 --batch 512 --batch 8192 --rounds 3 --out v1-v2-cardinality-local.jsonl
$env:QV2_AB = '1'
1..3 | ForEach-Object {
    go test ./tsdbv2/... -run '^TestStorageMixedLoad$' -count=1 -v
    go test ./tsdbv2/... -run '^$' -bench '^BenchmarkE2E_(WriteAndQuery|WriteBatchAndQuery)$' -benchtime=1x -count=1 -timeout=15m -v
}
Remove-Item Env:QV2_AB
```

## 验证边界

本机是 Windows x64 本地磁盘。V2 测试二进制另通过 Linux/amd64 和 macOS/amd64 交叉编译。交叉编译还发现原四点窗口测试文件误用 `_windows_test.go` 后缀，已更名，使所有平台的全天基准都能引用同一套窗口检查。[四点窗口基准](internal/engine/e2e_short_range_test.go)

目录锁在 Windows 使用字节范围锁，在 Linux、macOS、FreeBSD、NetBSD、OpenBSD、DragonFly BSD、illumos 使用 `flock`。其余 Go 平台的实现只保护同进程内的多个实例。同步错误测试使用真实文件句柄注入失败。整盘写满、整机断电、网络文件系统锁和跨日持续压测仍需相应环境实测。WAL 能利用后续帧识别缺口。如果所有未提交的尾段都被外部删除，且没有留下更高序号的记录，现有格式无法自行推断丢失行数。[Windows 目录锁](internal/engine/table_lock_windows.go) · [Unix 目录锁](internal/engine/table_lock_unix.go) · [其他平台](internal/engine/table_lock_other.go)
