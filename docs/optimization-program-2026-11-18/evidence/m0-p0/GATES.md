# M0 + P0 落地记录（2026-11-18）

- 分支：`feat/perf-p0`
- 基线：`961ccea`（`main` 上的 `codex/tsdb-write-memory-validation`）
- 范围：M0-1（持久化契约）+ P0-1 / P0-2 / P0-3 / P0-4 / P0-5 / P0-6
- 磁盘格式：**未变更**（旧版本可读新库，新版本可读旧库）

## 1. 提交清单（每项一个提交）

| # | 提交 | 内容 | 测试门 |
|---|---|---|---|
| 1 | `docs(program)` | 架构评估 + 测试方案 + 开发计划 | — |
| 2 | `test(tsdb)` | 持久化契约 T-CONTRACT-01..04 + `DURABILITY.md` | G0/G2 |
| 3 | `perf(tsdb)` | 列时间编码器惰性 simple8b + 单时间戳快路径 | G1/G2/G6 |
| 4 | `perf(tsdb)` | 自适应列编码器 schema 切片按需创建 | G1/G6 |
| 5 | `fix(tsdb)` | `BlockFile.Rebind` 自死锁 | G4 |
| 6 | `perf(tsdb)` | BlockFile 单槽解压块缓存 + 顺序读修正 | G2/G3/G6 |
| 7 | `perf(tsdb)` | 稀疏段读取判据 `\|\|` → `&&` | G6 |
| 8 | `fix(server)` | 流式入库不再每表保留 50k 缓冲 | G5 |
| 9 | `fix(server)` | 驻留表条数/字节双预算 | G5 |
| 10 | `fix(server)` | 所有端点统一 `MaxBodyBytes` | G5 |
| 11 | `feat(tsdb)` | 查询护栏默认开启（1M 点 / 60s） | G5 |
| 12 | `perf(tsdb)` | 查询可见性屏障只推 WAL 不刷段 | G4/G6 |
| 13 | `perf(tsdb)` | 刷段共享 simple8b 时间戳工作区 | G1/G2/G4/G6 |

## 2. 量化结果

### 2.1 内存（10 万 tag × 8 点 = 80 万点，GC 后存活堆）

探针：临时用例 `TestMemProbeCardinality`（未提交，逻辑见 §4），基线用 `git worktree` 在
`961ccea` 上跑同一份代码。

| 环境 | 基线常驻 | 改造后常驻 | 每 tag | 变化 |
|---|---:|---:|---:|---:|
| 默认 GOGC | 536.0 MB | **306.3 MB** | 5620 B → **3211 B** | **-229.7 MB（-42.9%）** |
| `GOMEMLIMIT=512MiB` | 535.3–537.9 MB | **305.2–307.0 MB** | 5614 B → **3200 B** | 同左 |

### 2.2 写入墙钟（同一探针，含最后的可见性屏障）

| 环境 | 基线（中位） | 改造后（中位） | 加速 |
|---|---:|---:|---:|
| 默认 GOGC | 1578 ms | 1328 ms | 1.19× |
| `GOMEMLIMIT=512MiB` | 4816 ms | 1417 ms | **3.40×** |

> 与 `docs/write-performance-2026-11-05/simple8b-round/README.md` 的 3.3–5.5× 一致：
> 收益主要来自"不再为每个 warm tag 保留 ~2KB simple8b 工作区"后 GC 压力的下降，
> 因此内存上限越紧、收益越大。

### 2.3 其它确定性指标

| 指标 | 基线 | 改造后 | 来源 |
|---|---:|---:|---|
| 每列时间编码器分配 | 2896 B | **567 B** | `TestColumnTimeEncoderRetainedBytes` |
| 每列自适应编码器分配 | 817 B | **676 B** | `TestAdaptColumnEncoderAllocatedBytes` |
| 顺序扫 6 个物理块的解压次数 | 48 | **≤6** | `TestBlockFileSingleSlotCache` |
| 10 万块段命中 101 块的读取模式 | 整段顺序读 | **索引随机访问** | `TestScanWholeSegmentDecision` |

## 3. 测试执行记录

| 套件 | 结果 | 耗时（本机，负载相关） |
|---|---|---|
| `go test ./...` | **全绿** | 45.9s（基线 82.6s；机器负载不同，不作性能判据） |
| `go test -race ./tsdb ./server ./container` | **全绿**（P0-1/2/4/6） | 267.9s |
| `go test -race ./tsdb ./server ./container`（含共享工作区，最终态） | **全绿** | 223.3s |

新增用例：

- `T-CONTRACT-01..04`：写后可见（8 种配置组合）、查询屏障后崩溃、Close 后崩溃、删除 WAL 后段自包含
- `T-ENC`：惰性、字节级一致（6 形态）、单时间戳帧、raw 回退、常驻字节
- `T-BF`：单槽缓存命中率、commit/truncate/rebind 失效矩阵、CRC 仍校验、NoCompressor 别名、Rebind 死锁回归
- `T-QUERY`：可见性屏障不刷段、扫描判据 10 个边界、查询护栏默认值
- `T-SRV`：千表 pending 缓冲、首表 hint、驻留双预算、端点 body 上限

## 4. 复现方式

```powershell
# 内存/写入对照（两棵 worktree 上跑同一探针）
git worktree add $env:TEMP\qv-base 961ccea
# 把下面的探针放到两边的 tsdb/zz_memprobe_test.go 后：
#   go test ./tsdb -run TestMemProbeCardinality -v -count=1
#   $env:GOMEMLIMIT='512MiB' 后再跑一遍
```

探针要点：10 万 tag × 8 点、按 tag 轮询写入、每批 4096 点、结束时 `QueryLatest` 作
可见性屏障、GC 后读 `HeapAlloc` 增量、计时覆盖写入循环 + 屏障。

## 5. 未完成 / 后续

| 项 | 状态 | 说明 |
|---|---|---|
| P0-4d 单请求表数上限 | 未做 | 表缓冲放大已消除，OOM 向量已关闭；上限属于额外的运维旋钮 |
| P1-1 字节预算 + `Stats()` | 未开始 | 下一步（M3），是所有后续内存治理的地基 |
| P1-3 WAL 单副本 | 未开始 | 在飞字节 85–95B → ≤60B |
| P1-6 可见性水位 / 引用计数 | 部分 | 查询已不触发段编码；flush 长锁与段引用计数仍未做 |
| P2-1 合并 | 未开始 | 高基数块密度与索引常驻的终极解 |

## 6. 已知行为变更

1. `MaxQueryPoints` 默认 1_000_000、`QueryTimeout` 默认 60s；负值表示不限制。
2. 查询不再顺带触发一次段编码（可见性语义不变）。
3. `BlockFile.Rebind` 从"必然死锁"变为可用（修复）。
