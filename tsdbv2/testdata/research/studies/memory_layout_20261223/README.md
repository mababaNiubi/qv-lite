# 内存占用优化：高基数短序列 48 行容量档（2026-12-23，已采纳）

目标：降低引擎实时内存占用（不是配置/用法建议）。基线 `2d82f59`；20M 点、32MiB表、默认无
WriteBufferBytes；堆采样 `GOMEMLIMIT=off`，A/B `GOMEMLIMIT=512MiB`、`GOGC=100`、Windows amd64、
`GOMAXPROCS=4`、512点/批、Synced；原始数据 `bin/audit/v2-memoryopt-20261223/`。

## 定位

feed 结束、Flush 前抓实时堆：`dense-dec2` 总 inuse 60.5MB，其中 `Buffer.appendRow` 51.5MB（85%）；
`high-dec2-handles` 总155.7MB，appendRow109MB（70%）、`memSeries.alloc`槽位22.1MB（14%）；
`high-noise-nomerge` 总190.5MB，appendRow131MB（69%）、槽位33.4MB（17.5%）。高基数每序列每表约
33–42 行，Go append 的 `4→8→16→32→64` 让40行占 cap64（38%空余）；`seriesSlot=200B` 也是固定开销。

## 实验

| 候选 | 内存结果 | A/B（配对CPU/峰值WS） | 采用 |
|---|---|---|---|
| 1.5× 小切片增长（4→6→9→13→19→28→42） | handles appendRow109→71MB、总inuse156→120、峰值286→243；noise峰值477→432 | dense CPU **1.103**、handles **1.130**（更频繁小分配/拷贝） | 回退 |
| 仅加48行容量档（4→8→16→32→48→64），无门控 | handles峰值286→213、noise477→394；appendRow 109→49.5MB | handles CPU0.934，但 **dense CPU1.060（+6%）**（长序列多一次扩容拷贝） | 改为门控 |
| **48行档 + 高基数门控**：仅无预算表且活动表已登记序列>64 | handles：appendRow109→49.5MB、总inuse约156→85MB（采样波动）；noise appendRow131→116MB、总inuse约190→178MB | **handles 峰值236.9→223.9MB（−5.5%）、总分配1.27→1.13GB（−11%）、CPU0.863（−13.7%，逐对5个方向3胜1平1噪声）**；**noise 峰值480.3→416.4MB（−13.3%）、CPU1.009中性、GC19→19**；dense门控不触发、行为/峰值不变 | **采纳** |

改动：只改 `internal/memtable/table.go` 的 `Buffer.appendRow`：对 `writeChunkSlots==0` 且已登记序列数
`len(bufs.dense)+bufs.pagedSeries > 64` 的表，在 `len==cap` 且 cap 为32/48时分别扩到48/64，其余交回
Go append；预算表仍用 `appendBudgeted`。不改变行值、顺序、格式、锁、提交。对 ≤48 行序列不增加分配次数，
仅每序列每表少留16行（256B）；低基数长序列不触发，避免 dense 额外拷贝。

## 验证与边界

- `go test ./tsdbv2/internal/memtable ./tsdbv2/internal/engine -count=1` 通过；
  `go test -race ./tsdbv2/internal/memtable -count=1` 通过；A/B 每次24项重开校验0错。
- 只测20M单表、512点/批、同步模式；目标为高基数短序列（约33–42行/表）。高基数更长序列、field实采
  （1,574序列）、混合基数（64附近）、多表/查询快照、60M/120M未测；门控阈值64是工程取值。
- 原始：`bin/audit/v2-memoryopt-20261223/{heapprobe.test.exe,growth15-heap.test.exe,cap48-heap.test.exe,heap-feed pb.gz}`
  及 `bin/audit/v2-microopt-20261222/{ab-cap48h-gc512-summary.json,ab-growth15-gc512-summary.json,ab-cap48-gc512-summary.json}`；
  精简摘要在本目录 JSON。
