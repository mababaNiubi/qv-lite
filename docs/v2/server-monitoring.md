# qv-server 资源限制与运行监控

先用管理账号登录。以下命令沿用 [本机部署](local-server.md) 的 QV_PROFILE 和管理会话。数据会话、服务密钥都不能读这些指标或取消请求。

```powershell
$ctl = "./bin/qvctl.exe"
& $ctl -admin login owner
& $ctl -admin watch 2 5
$m = & $ctl -admin metrics | ConvertFrom-Json
$m.jobs
$m.quota_usage
& $ctl -admin stats plant temperature
& $ctl -admin disk
```

`watch 2 5` 每 2 秒打印一行 JSON，共 5 行。第一行需要两个样本。省略次数则持续观察，默认间隔 2 秒。它会重新读取会话文件，长时间观察可在另一终端提前续登。登录失效时停止，不保存管理员口令。重启、时钟样本异常或计数回退时输出 reset，不跨进程计算速率。

## HTTP 接口

管理端默认地址为 `https://127.0.0.1:8444/admin/v2`。使用管理会话的 Bearer 凭据和实例证书。POST 使用 application/json。监控不会定期扫描全部数据目录或为采集统计打开冷表。

|方法与路径|请求体|用途|
|---|---|---|
|GET /metrics|无|累计计数、瞬时资源、正在执行的范围查询和扫描、当前已启用配额的占用|
|POST /stats|`{"db":"plant","table":"temperature"}`|读取指定表的引擎 Stats，可能打开冷库和冷表|
|GET /disk|无|遍历 data 目录按文件长度统计，包含尚未清理的旧代，每次最多一项任务，5 秒协作超时|
|POST /cancel|`{"id":"从 jobs 取得的 request_id"}`|请求取消该次查询。只有正在登记的查询可取消，结束后返回 404|

`disk` 将 .tmp 文件、wal 子目录、.qvp 数据区和其他文件分别计数。返回值不含实例根目录的安全文件，也不代表文件系统实际分配量。遍历期间合并或回收可能改变文件集合，失败请稍后重查，不能用作备份校验。

### 如何排查

1. 写入变慢时看 `write_queued`、`write_processing`、`write_inflight`、`sync_pending` 和 `sync_pending_points`。前三项统计直接 POST 写入（流连接另占独立最多 16 条流名额），`sync_pending` 和 `sync_pending_points` 覆盖 POST 路径正在等待持久化确认的写入；流内正在等待持久化确认的批次和点数看 `stream_inflight_batches` 与 `stream_inflight_points`（当前活跃流连接数为 `stream_active`）。`stream_slot_wait_ns` 累计流批次等待处理槽的时间，`sync_wait_ns` 同时累计 POST 同步等待和流式确认回调的等待时间，`sync_confirmed_points` 为确认器按成功轮次累计的确认点数（流式路径每推进一批已确认点时仍同步计入 `confirmed_points`）。`write_busy_inflight`、`write_busy_queue_full`、`write_busy_queue_timeout` 分别累计 429 BUSY 的在途满、等待队列满和排队超时次数，便于区分过载原因（429 QUOTA 不计入这三项）。`confirmed_points` 是服务端已完成同步的点数，响应丢失时可大于客户端收到的点数。`unknown_batches` 统计明确返回 WRITE_UNKNOWN 的批次。不要用计数决定是否重试。writes_blocked 表示全实例空间保护，recovery_required 单独列出写入或同步时发生文件 I/O 错误、需要恢复的库名。处理步骤见[服务运维](server-operations.md)。
2. 用两次 metrics 的差值计算 `sync_requests / sync_rounds` 和 `sync_round_ns / sync_rounds`。前者是每轮请求数，后者是每轮等待发布及日志屏障的平均纳秒数。表级轮次会重叠，已同步进度可复用，无法推算物理刷盘次数。`sync_errors` 计失败轮数。
3. 使用 `stats DB TABLE` 核对 Write 中的 UnpublishedRows、UncommittedRows、PendingPartitions、MergeRunning、MergeReencodedRows 和 WALRetainedBytes。WAL 属于整个库，不能按表相加。Memtables 区分活动、封表和旧快照保留量。Commits、Merges 和 MergeBytes 反映后台工作。ResidencyID 变化后重新建立基线。
4. `requests` 按 write、latest、query、scan 和 control 分组。active 是当前数量，completed 包含失败。errors、rejected（413、429、507）、incomplete 分开统计。延迟覆盖服务端处理过程，包括失败和排队。buckets 为以微秒计的 2 的幂次上界，末桶包含溢出。metrics 的 P50、P95、P99 是进程累计的近似上界，watch 的 P99 使用相邻直方图差值，均不同于客户端端到端耗时。
5. `resources` 汇总当前常驻对象，heap_bytes 是 Go 堆对象，go_memory_bytes 是运行时取得的内存扣除已归还部分，并非 RSS。另看连接数、connection_rejections、scan_stalls、scan_aborted、login_failures、auth_denied、login_throttled、certificate_expires。发生限流、慢消费者、同步错误或关库失败等情况时，后台按累计计数变化输出 JSON 告警摘要，摘要最多每 30 秒一次。
6. 需要手动停止长查询时，核对 jobs 中的库表、账号和开始时间，再执行 `qvctl -admin cancel REQUEST_ID`。返回成功表示已发出取消信号，不保证立即停止。请求可能恰好已结束。取消不撤回已经发送的块，缺少终止记录的扫描必须按不完整处理。无法取消写入、管理操作或独立末值请求。

## 配额与回收

把以下示例的 limits 合入实例 [server.json](server-operations.md) 并重启。示例用于多用户混合负载，不是默认值。各层限制对该层的每个对象分别生效。

```json
{
  "limits": {
    "per_user":     {"writes": 8, "latest": 2, "queries": 2, "scans": 1},
    "per_database": {"writes": 12, "queries": 3},
    "per_table":    {"writes": 8},
    "database_idle_seconds": 600,
    "table_idle_seconds": 300,
    "max_range_seconds": 86400,
    "aggregate_points": 500000,
    "scan_rows": 2000000,
    "scan_bytes": 67108864
  }
}
```

- 默认不额外限制单一用户、库或表。正数是并发上限，0 仍受原有实例级限制。按账号身份合并多个会话和密钥，按库名及库表组合分别计费，HTTP、CLI、SDK 共用。在 QVS1 持续写入流中，每个在途未确认批各占 1 个写配额名额（确认或拒绝结算后归还）。流内单批最长等配额 120 ms，超时发出流级终止拒绝并立即释放该流名额，由客户端 lane 按原顺序退避重排确定未写入的批次，其他表的 lane 不被阻塞；同步失败会在确认回调中直接登记对应库 `recovery_required`（即使客户端已断开）。`stream_inflight_batches` 和 `stream_inflight_points` 为全实例所有持续流共享的实时在途计数（每条流按增量加减，流结束自动清零）。账号先于读取正文计费，库表在解析和权限检查后计费。SQL INSERT 先占 SQL 查询名额，再检查写入限额。拒绝时返回 429，已进入写入的请求不会被配额撤销。配额限制并发，不保证每个用户独占 CPU 或磁盘带宽。
- 默认库空闲 600 秒后可关闭，0 关闭自动回收。每 2 秒检查空闲队首，每轮在约 100 毫秒内启动关库，已开始的关闭可能花更长时间。回执、元数据调用和查询未释放期间不回收，磁盘保护期间暂停。关库期间新请求可能收到 429，之后按需重开。table_idle_seconds 默认 0，正值沿用引擎的空闲表机制。
- max_range_seconds 限制每次范围、聚合、窗口与流式扫描的时间跨度，默认不附加限制。aggregate_points 限制聚合匹配点数，0 沿用 100 万。scan_rows 和 scan_bytes 限制每次 Scan 可见行数及编码块正文总字节，0 不附加限制。超限在首块前返回 413，部分发送后终止流且不发送成功终止记录。scan_rows 运行计数包含进入生产缓冲的行，scan_bytes 运行计数仅统计成功刷新到响应的块正文。
- 分页、限额和取消按请求生效。过滤前实际访问行、磁盘读取及解码工作量仍无法由服务层精确计量。已有引擎等待和系统 I/O 可能延迟响应取消，执行结束前继续占用名额。
