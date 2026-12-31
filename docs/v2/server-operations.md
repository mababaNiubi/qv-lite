# 本机服务运维

示例使用 PowerShell。请在仅服务账号和可信管理员能访问的父目录下创建实例、备份和凭据文件，尤其在 Windows 上检查继承的 ACL。备份是未加密的完整目录，包含私钥、权限、历史数据和 WAL，跨机器传输与保管需要独立保护。

并发配额、冷库回收、慢查询取消和命令行观测见[资源限制与运行监控](server-monitoring.md)。

## 初始化和日常检查

```powershell
$server = "./bin/qv-server.exe"
$ctl = "./bin/qvctl.exe"
$dir = Join-Path $HOME "qv-local"
$env:QV_PROFILE = Join-Path $dir "client.json"
& $server -init -dir $dir -port 8443 -admin-port 8444
& $server -dir $dir
```

仅首次运行使用 -init。端口写入 client.json，服务端和 CLI、SDK 共用同一个配置。两个端口必须不同，始终监听 127.0.0.1。初始化在同级临时目录完成后才发布，不替换现有目录。异常中断时先检查目标目录是否已经生成。没有目标可直接重试，有目标按正常启动核对，不能用空目录覆盖。残留的 .qv-stage-* 也可能包含敏感文件，确认没有正在进行的任务后再清理。

另开终端设置相同的 $ctl 和 QV_PROFILE，按[首次登录](local-server.md)完成管理员初始化。

```powershell
& $ctl health
& $ctl ready
& $ctl cert-info
& $ctl -admin status
& $ctl -admin audit
```

health 确认管理监听可响应。ready 还要求数据监听已启动、证书在有效期内、权限状态正常、未进入停机或磁盘保护。它不探测每张冷表的完整性。cert-info 读取本地配置，即使服务未启动也能查看到期时间、端口和证书指纹。管理端 GET /livez 和 /readyz 位于 API 前缀之外，不返回业务数据。

### server.json

可选文件，放在实例目录中。修改后重启。未指定的配置项使用默认值。

```json
{
  "shutdown_seconds": 30,
  "reserve_mib": 256,
  "max_resident_tables": 0,
  "store_memtable_mib": 0,
  "store_frame_cache_mib": 0
}
```

后三项直接传给现有引擎实例预算选项，0 沿用原默认配置。前两项资源预算是软目标，缓存限制的是解压帧载荷，不能作为进程 RSS 上限。

每两秒采样数据目录所在卷的可用空间。低于 reserve_mib 或无法取得空间时拒绝新数据写入和表结构变更，仍可读和管理。释放空间后自动解除保护。0 关闭此项。它是提前拒绝机制，无法保证采样间隙、后台合并及已接收写入不会耗尽空间。若磁盘已出现实际 I/O 故障，先恢复空间，重启并按已确认数据核对。不要手工删除 WAL、清单或数据段。

收到 507 LOW_DISK 表示请求被提前拒绝。写入或等待同步期间出现文件 I/O 错误时，该批次返回 503 WRITE_UNKNOWN，必须先核对数据。服务将对应库列入 status 和 metrics 的 recovery_required，ready 返回 503。之后对该库的新写入和表结构变更返回 503 RECOVERY_REQUIRED，结果为 rejected。已在途的请求仍按各自回执判断。

释放空间只能解除低空间保护。故障库可能仍无法读取，需在空间恢复后重启并核对已确认数据。故障记录仅保留在当前进程，重启后的 ready 不代表所有冷库都已回放校验。其他库继续受全局低空间保护，健康且空间充足时仍可读写。

Ctrl+C 或 SIGTERM 会停止新准入，同时排空两个端口。shutdown_seconds 为 1–3600 秒。超时关闭连接，额外一秒后若关闭引擎仍卡住，进程以非零状态退出。未拿到回执的写入需核对实际数据。重启沿用 WAL 恢复。

### 管理操作恢复

建库、建表和增加字段先写入待核对操作，再调用引擎，最后提交审计。若收到 COMMIT_UNKNOWN，停止重试，重启实例后查看 audit 与 describe。recovered 表示引擎已应用，not applied 表示未应用。修订号与预期不一致时拒绝启动。没有自动重新执行 DDL。管理变更记录持久保留最近 512 条，recent_access 仅在内存保留最近 512 条登录或拒绝记录。

## 停服换证

服务端在证书剩余有效期不足 30 天时记录告警。过期仍可用离线命令。

```powershell
& $server -dir $dir -rotate-cert
& $ctl cert-info
& $server -dir $dir
```

换证生成新的私钥，最后切换 client.json。核对指纹后通过可信渠道分发新的 client.json，CLI 重新登录，SDK 重建连接。不要分发 server*.key 或 security.key。离线换证不是热更新。若发布后清理旧私钥出错，先核对已生效的指纹，避免重复换证。

## 离线备份和恢复

先停服。目标必须是尚不存在的新目录，且不能位于源目录内。

```powershell
$backup = Join-Path $HOME "qv-backup-01"
$copy = Join-Path $HOME "qv-restored"
& $server -dir $dir -backup $backup
& $server -dir $backup -verify
& $server -dir $copy -restore $backup
```

备份通过引擎独占锁排除运行中的实例。校验清单覆盖目录结构和文件 SHA-256，可检测意外损坏，不能证明备份来源可信。只从可信备份恢复。恢复在临时目录核对清单、打开引擎和安全状态，再发布到新位置。保留原实例和备份。不要直接启动备份内的 instance 目录。

恢复保留授权记录供复核，清除密码、激活码和所有机器密钥，停用非管理员账号并生成新 TLS 身份。对备份中已启用的管理员执行以下步骤。按实际管理员名替换 owner。

```powershell
$code = Join-Path $HOME "owner-new.code"
$env:QV_PROFILE = Join-Path $copy "client.json"
& $server -dir $copy -recover-admin owner -out $code
& $server -dir $copy
```

另开终端设置同一份新配置，运行 `qvctl -admin activate owner <激活文件>` 和 `qvctl -admin login owner`。若备份尚未完成首次开户，用 `-renew-setup -out <新文件>` 后按首次登录流程开户。复核备份后的撤权记录，检查关键表数据和末值，再逐个启用账号、重新设置个人密码或发放服务密钥。使用 -session 自定义会话文件时，给恢复实例指定新路径，CLI 不会覆盖绑定到旧证书的会话。不要同时开放原实例与恢复实例。切换前保留原实例，若已向新实例写入，回切前必须对账。
