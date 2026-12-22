# 多表 WAL 验收驱动

同一份二进制、同一套表和点，分别走独立浮点表入口和具名数据库的共享 WAL 入口。输出保存在指定工作目录，包含每格的数据库、原始结果、核对后的文件分类及总报告。驱动只通过 Go overlay 引入诊断入口。

| 场景 | 表、序列和每序列点数 | 客户端批量 | 总点数 |
| --- | --- | --- | --- |
| 单热表 `single` | 1 表 × 1000 条 × 512 点 | 512 | 512000 |
| 多热表 `many` | 8 表 × 125 条 × 512 点 | 16 | 512000 |
| 冷热混合 `cold` | 1 热表 × 1000 条 × 512 点，16 冷表 × 8 条 × 8 点 | 热 512、冷 16 | 513024 |

输入为合成的 1 秒定时、可精确还原的阶梯数值。跨表复用 tag 名，数值包含表号。两种后端每张表都有一个写者。冷表先各发布一个批次，热表接收一半输入后冷表提交余量。其余场景写者共同起跑。每表内存阈值 4 MiB，时间分区一小时，按年龄封表关闭，MaxParts 为 32，Synced 的同步周期为 50 ms。默认 GOMAXPROCS 为 8，GOGC 为 100，GOMEMLIMIT 为 off。

## 执行

在仓库根目录执行。第一条命令只编译，第二条才开始采样。传入新的结果路径，已有结果会保留。

```powershell
python -B tsdbv2/testdata/research/studies/managed_store/measure.py --out bin/audit/managed-store-build
python -B tsdbv2/testdata/research/studies/managed_store/measure.py --binary bin/audit/managed-store-build/managed.test.exe --run --out bin/audit/managed-store-run
```

`--cases single many cold` 选择场景，`--rounds` 默认为一轮，`--procs` 设置并行度。同一格的两种后端串行运行。相邻场景及相邻轮次交换先后次序。仅复核冷热场景时可以用相同二进制加 `--cases cold --first shared --procs 4` 交换首跑入口。跨平台编译时使用脚本输出的二进制文件名。[本次结果与适用范围](../../../../WRITE_PATH_RESEARCH.md#实测与适用范围)

## 指标

- 造点、建库、建表和准备写者在计时外。持续写入从放行首批开始，到所有表并发完成 Flush 和 Sync 截止，单位是纳秒。`AcceptedNS` 记录接收完成，`PublishedNS` 记录此前各表的数据均已发布，`DrainedNS` 是包含后台排干的累计墙钟。点数除以 `DrainedNS / 1e9` 得到持续写入吞吐。
- 所有点发布后、最终 Flush 之前，逐 WAL 目录对仍可见的日志段文件长度做一次采样。自动检查点可能同步回收旧段。这一时刻的观测写入 `BeforeFlushWALBytes`，采样开销单列 `CaptureNS` 并计入 `DrainedNS`。本驱动没有连续采集 WAL 峰值。
- 计时后把每个非空分区通过生产合并逻辑重写为单个最终数据区，完成回收，关闭表后把清单收敛至一条记录，再重开。核对清单可见部件数、分区容器中的存活数据区偏移和长度、存活行数、QVP 文件数与落盘总长。本轮每表一个非空分区。`FinalizeNS` 单列最后的合并、关闭与清单收敛。
- 重开后首先做千路末值。每次只查一个此前未访问的表与 tag 组合，共 1000 个。操作系统页缓存可能已热。`FirstLatestSweepNS` 是整轮墙钟，`FirstLatestPerCall` 是单次耗时分布。随后各做 128 次四点窗口和单序列全范围（512 点），再逐表逐序列核对每个时间戳和浮点原始位，生成数据 SHA256。两种后端的可见数据一致才出报告。
- 尺寸按文件统计并核对。最终整库包含所有 `.qvp`、SERIES、MANIFEST、CATALOG、TABLES 以及实际生成的 HEAD。HEAD 和 WAL 段分别列出，只有 `.wal` 排除在最终整库之外。除逻辑字节和摊到每点的字节数，还给出实际分配字节。Windows 复用 archive_profile 驱动的 FileStandardInfo.AllocationSize 方法。意外出现的临时文件或额外 QVP 文件会使验收失败。
