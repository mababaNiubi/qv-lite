# 01 · 端到端四条主流程（先跑通脑内调试器）

[← 返回总目录](README.md) · [返回总目录](README.md) · [底层三件套 disk/memtable/wal →](02-tsdb-primitives.md)

读单文件之前，先把四条主线串起来跑一遍。这样后面打开任何 `.go` 文件时，你都知道它处于哪一棒、上下游是谁、出了错往哪退。

本文涉及的所有函数名、常量、魔数、超时和行号都来自真实 Go 源码。先提前打两个预防针：

- 线上协议是 **HTTP/2 + JSON / 私有小端二进制协议**，不是其他旧文档里写的 RPC 框架。
- `QVS1`（流式写入协议）线上**没有** `"QVS1"` 魔数，开头直接就是 16 字节帧头；查询协议魔数是 **`"QWQ1"` / `"QWR1"`**，不是 `QVQ1`。

---

## 主线 1：一条温度点从 `Writer.Append` 到收到 `StreamAck`

举个具体例子：网关对表 `plant.temperature`（`float`）调用 `w.Append([]client.Point{{Tag: "pump-01", Time: t0, Value: 23.5}})`。

它不会立刻发一次 HTTP 请求，而是要依次穿过 **SDK 合批 → QVS1 流 → 服务端准入与 `syncGroup` → 引擎写队列 → 共享 WAL → 内存表 `Publish` → 合并刷盘确认**：

```mermaid
sequenceDiagram
    participant App as "业务协程"
    participant W as "client.Writer"
    participant L as "tableLane (plant.temperature)"
    participant S as "writeStream (sendLoop / recvLoop)"
    participant SRV as "server.serveStream / streamRead"
    participant SG as "server.syncGroup"
    participant ENG as "engine.Table (ingestLoop)"
    participant WAL as "wal.Shared"

    App->>W: "Append(pump-01, t0, 23.5)"
    W-->>App: "拷入 segItem 进 slots(4) 即返回"
    L->>W: "pumpJobs() 拉进 l.stageRows"
    L->>L: "flushStage() 编 QVB1 入 l.pending (stUnwritten)"
    L->>S: "trySend() 分配 attemptID 置 stQueued"
    S->>SRV: "16B 头(StreamData=1, seq=k) + QVB1 正文"
    SRV->>SRV: "waitBatchQuota(120ms) + dataSlots(8) + finalWriteCheck"
    SRV->>ENG: "appendView() -> WriteFloatBatch"
    ENG-->>SRV: "接收成功 (返回接受序号)"
    SRV->>SRV: "立刻归还 dataSlots，保留 quotaTicket"
    SRV->>SG: "submitRows() 挂入 active[tableSync].next"
    ENG->>WAL: "AppendFramed(tableID, rev, frame) 拿 LSN"
    WAL-->>ENG: "追加成功"
    ENG->>ENG: "memtable.Publish() + publication.advance()"
    SG->>ENG: "SyncPoint + db.Sync() (SyncThrough)"
    ENG-->>SG: "WAL 持久化覆盖目标 LSN"
    SG->>SRV: "doneCh 通知主循环"
    SRV->>S: "16B 头(StreamAck=2, seq=k, len=0)"
    S->>L: "acked=true 且 sendDone=true -> stDurable"
    L->>W: "推进连续 Confirmed 前缀"
```

### 这一路到底发生了什么（关键节点与容易看懵的地方）

1. **客户端进门只进内存（[writer.go](../../client/writer.go)）**
   - `Append` 把输入拷贝到按 `64/512/2048/4096` 分档借出的 `*[]Point`，放进每个 `Writer` 最多 4 格的 `slots` 队列。返回 `nil` 只代表进了 SDK 内存，进程挂了就丢。
2. **按表合批 + 原地定序（[lane.go](../../client/lane.go)）**
   - 同一个 `Client` 下写 `plant.temperature` 的所有 `Writer` 共享一条 `tableLane` goroutine。它攒到 4096 行、字节预算 `laneByteBudget`（`1 MiB - 16 KiB`）或 `FlushInterval`（默认 10 ms）就封成物理批 `laneBatch`，编码成 `QVB1`，追加到**唯一的有序队列** `l.pending`（初始状态 `stUnwritten=2`）。
   - 如果之前某批遇到 `429` 退避重试，它**留在 `l.pending` 原位置**，不许移到队尾；后面的批次和 `Flush`/`Close` 屏障都会被 `dispatchPending()` 和 `retryGen`/`seenRetryGen` 挡住，保证同一测线同时间的覆盖顺序不乱。
3. **发流与双重完成确认（[stream.go](../../client/stream.go)）**
   - 第一次有数据才建 `POST /api/v2/stream`（`Content-Type: application/vnd.qv.stream`），等响应头最多 `8s`。每批分配单调 `attemptID` 和流内连续 `seq`。
   - 注意一个防乱序细节：`client/stream.go` 收到 `StreamAck(seq=k)` 后，必须等**服务端 ACK 已到且本地 `sendLoop` 已把正文完整写进管道**（`acked && sendDone`）才置 `stDurable=1`。
   - 如果服务端不支持流（返回 `404/405/415/426` 或 `200` 但 `Content-Type` 不对），永久置 `c.streamOff = true`，降级到 `POST /api/v2/batches`（带 `X-QV-Pipeline: 1` 收 HTTP `102 Processing`）。切流前 `canStartEpoch` 会等旧传输在途批全部结清，防止 QVS1 和 POST 混发乱序。
4. **服务端单 reader 严格保序（[internal/server/stream.go](../../internal/server/stream.go)）**
   - `serveStream` 先占一个 `streamSlots`（16），然后起一个 `streamRead` goroutine。注意：外层 `http.go:182` 跳过了 `Handler` 里的通用鉴权和 `dataSlots`，改成每帧自己查。
   - `streamRead` 严格按 `seq=1,2,...` 同步执行：读完整帧 → `waitBatchQuota`（默认等 `120ms`，每 `10ms` 重试）→ 占 `dataSlots`（8）→ **`finalWriteCheck`（[data.go:445-471](../../internal/server/data.go#L445-L471)）**（所有阻塞等待结束后、进引擎之前再核对一次 `ctx`、账号、权限、表身份、停服和磁盘健康）→ `appendView` 进引擎 → **立刻归还 `dataSlots`**，但保留 `quotaTicket` 直到持久化完成或流终止。
   - 如果第 `S` 帧首次被拒（超时、撤权、磁盘满等），`streamRead` 立刻退出不再读下一帧。主循环先把所有 `< S` 的已接收批次同步持久化并发出 `StreamAck(S-1)`，再发 `StreamError(S)`（附 JSON 问题体）并关流释放名额。客户端拿到满足全部严格边界检查（`request_id`、`outcome="rejected"`、`f.seq == s.acks+1`、区间无空洞等）的错误帧后，才能安全把 `>= S` 的批次按原序重排重试。
5. **引擎先写 WAL 再发布内存表（[table_ingest.go](../../tsdb/engine/table_ingest.go) · [table_wal.go](../../tsdb/engine/table_wal.go)）**
   - 调用方过 `waitWALBudget()`（不持任何表锁，避免堵死刷盘释放日志）→ 过定长表 `WriteBufferBytes`（变长表禁用它，改借 `MemtableBytes`）→ 解析 `sid` → 把整批塞进 `ingestBlock`（`active` → `queue[<=1]`）。
   - `ingestLoop` 取块后，先写 `memtable` 私有区 `wrows`/`wtexts`，同时在帧缓冲开头预留 29 字节、末尾挂新标签声明区，调 `wal.Shared.AppendFramed` 原地填头和 CRC32C 拿到库级 `LSN`。
   - **只有共享 WAL 追加成功**，才调 `memtable.Publish()` 一次性把新前缀切给读者，然后调 `in.publication.advance(published, blk.publishedLSN)`（[table_publication.go](../../tsdb/engine/table_publication.go)，旧注释或旧资料里说的 `notifyIngest` 已经没了）。如果 WAL 追加失败，第 3 步不执行，这批对读者就像没写过。
6. **表级 `syncGroup` 合并确认（[commit.go](../../internal/server/commit.go)）**
   - 并发来的 POST 写和 QVS1 帧都在 `s.commits` 上按 `tableSync`（每张表一个）排队。`active` 只挂 `head`（正在 `Sync`）和 `head.next`（新到请求合并进下一轮，绝不搭正在跑的 `head` 顺风车）。
   - `Sync()` 完成后在 `g.mu` 内切换 `active` 并关闭 `r.done`，解锁后再回调 `hooks` 给主循环发 `StreamAck(k)`；同一轮完成的多个批次会被合成一帧累计 ACK 发出。
   - **小坑**：`POST /api/v2/batches` 的 `transport.go:47-51` 在 `finalWriteCheck` 后漏判了一次 `ctx.Err() != nil`（`data.go:94` 和 `stream.go:438` 都判了）；而且一旦发过 HTTP `102`，客户端不再信任 `outcome=rejected`，后续出错一律报 `ErrUnknown`。

---

## 主线 2：封表 → 刷 `.qvp` → 六步提交 → 合并 → 回收 WAL 与稀疏文件

数据进了内存表和共享 WAL，不会永远待在内存里。下面这张图把内存变成归档、再把老文件删掉的全过程串起来：

```mermaid
flowchart LR
    A["活动 memtable (active)"] -->|"8 种 sealReason 触发 sealLocked"| B["挂入 snapshot.sealed 并入 flush.queue (最多 2 张)"]
    B --> C["Step 1: Series.persist() 同步新 tag"]
    C --> D["Step 2: writeMemtableParts 编 QVP2 (v11)"]
    D --> E["Step 3: w.seal() 追加 QVA1+QVP2 到 .qvp"]
    E --> F["Step 4: journal.syncThrough(m.maxSeq)"]
    F --> G["Step 5: MANIFEST 追加原子提交点 + swap(snapshot) + commitGen++"]
    G --> H["Step 6: journal.checkpoint(tableID, m.maxSeq)"]
    H --> I["触发 scheduleMerge(kept pids)"]
    I -->|"同分区 8 选区 / 超 32 硬限"| J["DirectWriter 直写新 .qvp 合并区"]
    J --> K["旧 part unlinked 且 refs==0 -> archive.Retire"]
    K -->|"无待合并且垃圾 >= 50%"| L["reclaimArchive 搬迁稀疏 .qvp"]
    H -->|"最老 WAL 段内所有表均覆盖"| M["syncHeadSegment -> 写双槽 HEAD -> 删老 .wal"]
```

### 六个最容易混的环节

1. **8 种封表原因（[table_flush.go](../../tsdb/engine/table_flush.go)）**
   - 实际源码里有 8 个 `sealReason`：`sealSize`（达 `MemtableBytes`）、`sealAge`（达 `FlushInterval`，默认 `120s`）、`sealExplicit`（`Flush()`）、`sealClose`（关表）、`sealMemory`（定长写预算压力）、`sealWAL`（共享 WAL 达 75% 软水位，默认 `192 MiB`）、`sealReplay`（回放途中封表）、`sealStore`（实例总内存表软目标压力）。
   - `sealLocked` 的铁律：**必须先把旧表挂进 `snapshot.sealed` 并换上新 `active`，再拿 `flush.mu` 入队**，不然并发查询在切换瞬间会丢数据。
   - `flushThrough` / `waitFlushThrough` 用进程内单表递增的 `flush.issued` / `flush.completed` 等待，和共享 WAL 的 `LSN` 是两码事。
2. **六步原子提交与 `CommitHook` 崩溃边界（[table_commit.go](../../tsdb/engine/table_commit.go)）**
   - 1. `StepSealed` → `tbl.series.persist()`（先把新 tag 刷到 `SERIES`，否则重启后 `.qvp` 里的 `sid` 找不到名）。
   - 2. `writeMemtableParts`：按 `PartitionInterval`（默认 `1h`）切分，同 `sid` 去重排序。每组写入 QVP2 v11（连续短 `sid` 走 12B 头短行组，其余走普通行组 + `columncodec` `QVC\x01` 或复合列 `QCX1`），`w.finish()` 后触发 `StepPartsWritten`。
   - 3. `w.seal()`：从临时 `Image`（超过 `4 MiB` 溢盘 `.qv-extent-*.tmp`）追加进目标 `p<分区>-<12位序号>.qvp`（满 `64 MiB` 换代），前面包 `32B` `QVA1` 封套，触发 `StepPartsRenamed`（历史名字，现在已经是追加归档）。
   - 4. 若 `retireWAL==true`（正常刷盘；两阶段有界回放传 `false`），调 `journal.syncThrough(m.maxSeq)`。必须保证被归档的数据对应的 WAL 已经落盘，再提交清单。
   - 5. `publishFlush` 在 `mergeMu` 下重读 `expireBefore`（防止并发 `Expire` 把刚过期的数据重新挂回来），分配同一 `partSeq`，往 `MANIFEST` 追加提交记录（**真正的原子提交点**），触发 `StepManifestCommitted`；接着 `swap(snapshot)` 移出 `sealed`、挂入新 `parts`、递增 `commitGen`、调 `m.Detach()`，触发 `StepSnapshotSwapped`。
   - 6. `retireWAL==true` 时调 `journal.checkpoint(tbl.id, m.maxSeq)`，触发 `StepWALTruncated`，最后 `scheduleMerge(pids)`。
   - 崩溃在步骤 1–4 之前重启：`MANIFEST` 里没有新区，`.qvp` 末尾未提交部分被 `Reconcile` 截掉，数据靠共享 WAL 完整回放。崩溃在步骤 5 `MANIFEST` 提交之后：新表从 `.qvp` 读，WAL 回放会跳过 `<= checkpoint` 的记录。
3. **写预算何时释放（别抱额度等合并）**
   - `commit(m)` 前先 `m.Retain()`；`commit` 返回后**立刻**调 `releaseWriteMemtable(m)`（等 `m.Detach()` 和所有旧快照释放归零才把额度退给写预算），然后再去 `waitMergeBackpressure(pids)`，避免占着写预算等合并把自己卡死。
4. **异步分层合并（[table_merge.go](../../tsdb/engine/table_merge.go) · [part_merge_rows.go](../../tsdb/engine/part_merge_rows.go)）**
   - 合并只在 `maxParts = 32` 上限下运行，按 `seq desc, id desc` 看窗口，扇出 `mergeTierFanout = 8`。满足 `w[7] <= 4 * w[3]` 就合并；超过 32 硬限退化为总行数最小的连续 8 区。
   - 合并走 `DirectWriter`（`256 KiB` 缓冲，懒建新 `.qvp`），普通组放大到 `MergeGroupRows = 4096`。严格无重叠（`prev.maxTs < next.minTs`）且定长、不跨过期线时，至少 `256` 行的 run 可以直接搬运压缩块，省掉值重编码。
   - 合并只在最后复核与写 `MANIFEST` 时短持 `mergeMu`，不挡正常刷盘；如果提交失败，不删旧档也不删新档，留给重启对账。
5. **稀疏 `.qvp` 回收（[table_archive.go](../../tsdb/engine/table_archive.go) · [lifetime.go](../../tsdb/qvp/archive/lifetime.go)）**
   - 旧 `part` 被合并或过期后只是 `unlinked`，等所有快照释放（`refs==0`）才调 `archive.Retire(ref)` 增加对应文件的 `f.dead`。
   - `Reconcile` 只截尾部不压中部空洞；只有某个分区没有待合并窗口，且旧文件满足 `dead >= live && dead < end`（垃圾占一半以上但未全死）时，`reclaimArchive` 才会分配新 `part.id`、调 `qvp.RelocateHeader`（清 `flagFlush`、重算 80B 头 CRC）把存活区搬进新文件。搬迁失败只记 `ArchiveCopyErrors++`，不毒化表。
6. **WAL 怎么删老段（[shared_wal.go](../../tsdb/wal/shared_wal.go) · [shared_wal_recovery.go](../../tsdb/wal/shared_wal_recovery.go)）**
   - 最老段里可能交错着表 A 和表 B。表 A 刷完只推进 A 的水位；只要 B 还有一条记录在该段未刷盘，整段都不能删。
   - 一旦最老段里所有写过它的表都已覆盖，先 `syncHeadSegment(first)` → `persistHead(first)`（写双槽 16B `HEAD` 文件的非当前槽）→ `log.retire(first-1)` 删除老 `.wal`。只有这样，如果删文件前断电，重启仍按 `HEAD` 跳过老段。

---

## 主线 3：一次查询怎么跨网络、拿无锁快照、从新到旧归并去重

四条查询入口共用同一个底层规矩：先过权限与并发槽位，再到引擎里**只等一次发布目标、拿一次不可变快照、从新到旧读、读完放引用**。

```mermaid
sequenceDiagram
    participant C as "Go SDK / 客户端"
    participant H as "server.http.go / query*.go"
    participant T as "engine.Table"
    participant P as "publicationProgress"
    participant V as "snapshot (无锁读视图)"
    participant D as "partReader / frameCache"

    C->>H: "POST latest(QVL1) / query(QWQ1|JSON) / sql / scan"
    H->>H: "鉴权 + latestSlots(4) 或 querySlots(4) 或 scans(2)"
    H->>T: "filesMu.RLock() + errClosed()"
    T->>P: "waitPublication() 读一次 accepted 计数"
    P-->>T: "p.done >= target (不追后续新批次)"
    T->>T: "series.resolve(tag) (找不到报 ErrTagNotFound)"
    T->>V: "view.mu 下 acquire() (refs++)"
    alt "QueryLatest"
        T->>V: "先查 active/sealed，再查 committedCache (按 commitGen)"
        T->>D: "仅当 maxPartTs > after 才从新 part 倒查"
    else "无过滤范围查询"
        T->>D: "readSnapshot + mergeSamples (同时间保留高优先级)"
    else "带过滤 / 聚合 / 窗口 / Scan"
        T->>D: "scanStream 按非空分区流式归并 (每 1024 弹堆查 ctx)"
    end
    T->>V: "release(snap) (refs==0 才 Retire part / 退预算)"
    T-->>H: "结果行 / 桶 / 块"
    H-->>C: "QVR1 / QWR1 / JSON (带 HMAC 游标) / 12B 头流块"
```

### 四种查询路径的差异与坑点

| 入口 | 协议 / 并发槽 | 走哪条服务端/引擎函数 | 关键行为与最容易踩的坑 |
| --- | --- | --- | --- |
| 批量末值 `POST /api/v2/latest` | JSON 或 `QVL1`/`QVR1`；`latestSlots=4` | `binaryLatest` → `QueryLatest*` | 内存优先短路；`committedCache` 只在刷盘提交（`table_commit.go:138`）和过期推进（`table_expire.go:41`）时递增 `commitGen` 失效，**合并/搬迁/封表不失效**。变长表只缓存时间上界不缓存文本正文。 |
| 强类型多测线 `POST /api/v2/query` | `QWQ1`/`QWR1`（上限 `4 MiB`、每线 `16384` 行）；`querySlots=4` | `queryBinary` → `Query*` / `QueryWindow` | 左闭右开 `[Start, End)` 转成引擎闭区间 `End - 1`；`QWR1` **不回显 `tag`**；缺 tag 原地回填 `QueryStatusMissing(1)` 继续查后续线。 |
| JSON 查询与 SQL `/api/v2/query`、`/sql` | JSON（超时 `5s`，默认页 `1000` / 硬顶 `4096`，`StringKind` 限 `16`）；`querySlots=4` | `s.query` / `parseSQL` → `scanStream` | `POST /api/v2/sql` 在 `http.go:138` 统一按 `classQuery` 限流，哪怕实际是 `INSERT`；`INSERT` 内部会转 JSON 复用 `s.data(..., permit=nil)`；游标用 `HMAC-SHA256` 绑定权限代次与表身份，`300s` 过期；SQL 的 `OR` 必须加括号，窗口查询必须正好 2 个投影字段。 |
| 大范围导出 `POST /api/v2/scan` | `QVB1` 流块（`12B` 小端头 `[len][offset]`）；`scans=2` | `s.scan` → `VisitRange` → `scanStream` | 每块 `2048` 行或文本满 `128 KiB`，队列缓冲 `1` 块（最多 3 块在飞），正常尾帧 `len=0`，中断绝不发尾帧。SDK 的 `Client.Scan` **跨帧复用底层切片**，回调别直接留引用。 |

再记两个查询底层细节：
- `query.go` 的 `readSnapshot`（无过滤）和 `query_scan.go` 的 `scanStream`（过滤/聚合/窗口/导出）都会按“新 → 旧”归并去重；**但 `scanStream` 的内存表来源仍会先一次性取出 `[start, end]`**，磁盘游标才是每次解 1 个行组。
- `snapshot.release()` 刻意放在 `view.mu.Unlock()` 之后，防止把 `archive.Retire` 和释放写预算（拿 `ingest.mu`）拖进 `view.mu`。

---

## 主线 4：进程启动与崩溃恢复（哪些坏了能自愈，哪些直接拒开）

```mermaid
flowchart TD
    S["qv-server main.go 启动"] --> L["先监听管理端 8444 (boundedListener 16)"]
    L --> SEC["server.Open(): 读 server.json / security.bin (验 HMAC)"]
    SEC --> RECON["reconcileDDL(): 对账挂起的建表/加字段意图"]
    RECON -->|"p.Setup 未初始化"| WAIT["阻塞在 svc.Ready()，等 /admin/v2/bootstrap"]
    WAIT --> DPORT["起数据端 8443 (boundedListener 128)"]
    RECON -->|"已完成初始化"| DPORT
    DPORT --> STORE["tsdb.OpenStore(): 锁 CATALOG (QVDB0002)"]
    STORE -->|"按需或开机打开库"| DB["openDatabase(): 锁 TABLES (QVTB0002)"]
    DB --> COLD["冷表仅调 catalogTableWatermark (读 MANIFEST + 验 SERIES 头)"]
    DB --> WAL["wal.OpenSharedLimited(): 读双槽 HEAD，扫连续 .wal 段"]
    WAL --> TORN{"发现损坏?"}
    TORN -->|"最后一段末尾残缺 / 段头 <20B"| FIX["截断尾记录或重写 20B 头"]
    TORN -->|"中间段撕裂 / type!=3 / 长度反码不匹配 / CRC 错"| FAIL["直接拒开报错"]
    FIX --> REPLAY["Replay(): 仅唤醒有 > checkpoint 记录的脏表"]
    REPLAY --> QVP["table_recovery: 扫 .qvp，Reconcile 截未提交尾"]
    QVP --> QERR{"已提交 part 损坏?"}
    QERR -->|"errCorrupt / EOF / UnexpectedEOF"| BAD["复制 *.bad 同步 + MANIFEST 记 removes"]
    QERR -->|"缺文件 / 未知版本 / OS 错"| FAIL
    BAD --> MEM{"启用定长 WriteBufferBytes?"}
    MEM -->|"是"| TWO["两阶段回放: 先验后回放，中途刷盘 retireWAL=false"]
    MEM -->|"否"| ONE["单轮回放，结束 finishStartup() 起后台协程"]
    TWO --> END["finishStartup() + register()，放 d.mu 后 checkPressure()"]
    ONE --> END
```

### 恢复时最关键的 4 条边界

1. **冷表不拖慢启动（[database.go:43](../../tsdb/engine/database.go#L43)）**：`openDatabase` 对没有未刷盘 WAL 记录的冷表，只读 `MANIFEST` 并校验 `SERIES` 文件头和长度（`>= m.seriesBytes`），**不起 goroutine 也不扫 `.qvp`**。直到有 WAL 脏记录或首次业务访问时才 `openTable` + `finishStartup`。
2. **`namedRegistry` 和 `MANIFEST` 校验力度不同**：`CATALOG`/`TABLES`（[registry.go](../../tsdb/engine/registry.go)）有 `12B` 独立帧头和 `headCRC`，损坏的长度字节不会被误当成半截尾记录；`MANIFEST`（[manifest.go](../../tsdb/engine/manifest.go)）**没有**文件头也没有独立 `headCRC`，重开超过 `1024` 条记录时会重写压成 `1` 条。
3. **自动回收 vs 正常关库（`series.persist()`）**：如果你调过 `PrepareTag` 但还没往该 tag 写入数据，`resourceManager` 触发的自动空闲回收关表时会额外调 `tbl.series.persist()` 保留它；正常的 `Database.Close()` 只调 `series.sync()`（只刷 `dirty`，不含未写过的 `pending`）。
4. **管理端先起、故障不自愈**：首次 `-init` 后 `p.Setup != ""`，只有 `8444` 开着，`8443` 要等 `bootstrap` 完成才启动。运行期若发生致命写错，`s.recordWriteError` 标记 `s.recovery` 后**不会**随磁盘腾出空间自动清除，`/readyz` 会持续返回 `503 NOT_READY`，必须人工核查重启。

---

## 跨模块容易看懵的 8 个事实清单

把 11 篇精读里挖出来最反直觉的真实代码行为集中放这，读具体模块前扫一眼能省一半时间：

| 现象 / 坑点 | 真实代码位置 | 到底怎么回事 |
| --- | --- | --- |
| 注释写的锁序和代码不完全一样 | [table.go:60-68](../../tsdb/engine/table.go#L60-L68) vs [table_flush.go:254-264](../../tsdb/engine/table_flush.go#L254-L264) | 注释把 `ingest.mu` 排在 `flush.mu` 前面，但 `flushLoop` 持 `flush.mu` 时会调 `fail`/`notifyWriteBuffer` 拿 `ingest.mu`（实际边是 `flush.mu -> ingest.mu`；不死锁是因为 `ingest.mu` 内从不反拿 `flush.mu`）。 |
| `notifyIngest` 找不到了 | [table_publication.go](../../tsdb/engine/table_publication.go) | 已拆为 `publicationProgress`（嵌在 `ingest.publication`）：成功推进调 `advance`，置错才锁 `ingest.mu` 调 `notifyPublicationLocked`。 |
| `SeriesRef` 单表空闲回收后还能用 | [api_database.go:210](../../tsdb/engine/api_database.go#L210) | 仅关/重开 `Database` 会失效；单表被空闲回收后 `direct` 清空但 `owner` 相同，`resolveRefTable` 会按 `name` 重开重绑。 |
| `WriteBufferBytes` 只管定长表 | [table.go:160-162](../../tsdb/engine/table.go#L160-L162) | 变长表（`String`/`Unknown`/`Structure`）打开时强行置 `0`，改借 `MemtableBytes` 当接入块软上限；它和管磁盘的 `WALBudgetBytes` 完全独立。 |
| `handles.go` 里其实没有整数引用计数 | [handles.go](../../tsdb/qvp/archive/handles.go) | 是 `[32]` 读槽 + `[8]` 写槽的固定 fd 池，每槽一把 `sync.RWMutex` 防读时关 fd；真正延后物理回收靠 `engine` 的 `part.refs`。 |
| `POST /api/v2/batches` 少一次 `ctx` 复检 | [transport.go:47-51](../../internal/server/transport.go#L47-L51) | `finalWriteCheck` 遇 `ctx.Err() != nil` 返回 `(0, "")`，`data.go:94` 与 `stream.go:438` 都显式补判了，`transport.go` 没判。 |
| `openStream` 遇 401 递归重开 | [client/stream.go:299](../../client/stream.go#L299) | 刷新令牌成功后直接 `return c.openStream()`，没有递归次数上限。 |
| `QVC\x01` 窗口读不能跳过前面的瓦片 | [dense_decode.go](../../tsdb/columncodec/dense_decode.go) | 没有瓦片偏移表，就算交集为空也必须从 Tile #0 消费并校验前面的瓦片。 |

---

## 合上代码自测

1. 服务端 `streamRead` 遇到第 `S=5` 批配额超时拒绝，第 `1..3` 批已确认、第 `4` 批还在 `syncGroup` 里。第 `4` 批和第 `6` 批分别会被怎么处理？
   - **答**：第 `4` 批先等持久化完成并发出 `StreamAck(4)`；第 `5` 批发 `StreamError(5)`（`rejected`）；第 `6` 批压根没被 `streamRead` 读取，因此未进入引擎。客户端验证 `f.seq == 4+1` 后，第 `5`、`6` 批按原序在新建流上重试。
2. 为什么 `sealLocked` 不能先放进 `flush.queue`，再把旧表挂进 `snapshot.sealed`？
   - **答**：并发查询如果刚好在这两步之间拿到快照，既看不到已经换下来的旧表（还没进 `sealed`），又因为 `active` 已经换成空表而读丢这批数据。
3. 如果 `part` 在磁盘上只有 `50%` 的空间已经被合并退役了，它什么时候会被搬迁？
   - **答**：当该分区没有待合并窗口，且旧 `.qvp` 文件满足 `dead >= live && dead < end`（且不是全死文件）时，`reclaimArchive` 才会分配新 `part.id`、用 `RelocateHeader` 搬迁存活区到新文件。
4. `POST /api/v2/sql` 里执行一条 `INSERT` 语句，走的是写名额还是查询名额？
   - **答**：外层 `http.go:138` 统一按 `classQuery` 走 `querySlots(4)` 和 `queries` 配额；进到 `query.go:126-146` 才切 `o.trace.user(classWrite)` 并调 `s.data(..., permit=nil)` 写引擎，全程不放 `querySlots`。
