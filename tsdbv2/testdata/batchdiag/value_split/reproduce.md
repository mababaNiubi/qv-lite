# 复跑实验

将这个目录复制到可写的实验目录，例如仓库内已忽略的 bin/audit/v2spike/value-split-layout。所有试验使用新进程和新建数据库。依赖为 Windows/amd64、Go 1.26.5、Python 3.11 以上。读取 NOAA 原始资料需要 Python netCDF4，本机也支持在 QV_FIELD_DATA_DIR/python-netcdf 中加载它。Go 引擎使用基线 go.mod 中已有的依赖。

复制时带上目录内的 `go.mod`，让主仓库的 `go build ./...` 跳过实验驱动。`build.py` 会把驱动复制到已装入研究接口的基线副本中编译。从实验目录运行以下 PowerShell 命令。Git 仓库需含基线 be68ee3fa53bd1c9910942f147d6c3bc22d70f1f。

```powershell
$repo = 'C:\Users\Administrator\GolandProjects\qv-lite'
python build.py --repo $repo
python run.py --freeze
python panels.py freeze
python extra.py freeze
python fields.py
python run.py --smoke
python resume.py
python panels.py run
python verify.py --repo $repo
python extra.py
python soak_repeat.py
python summarize.py
python report.py
python followup_report.py
```

build.py 通过 git archive 导出基线，在副本内装入分流读写、版本标识、合并候选和计量钩子，构建 splitdiag.exe。真实数据的窗口、固定参考模型、各策略、批量和重复次数都已冻结。脚本核对输入散列和每个试次的身份，支持恢复未完成的试次。准备新一组输入或变更策略应单独建实验目录。

fields.py 先查 QV_FIELD_DATA_DIR 指定的公共原始资料目录，再按文件名和来源获取缺少的数据。inputs.json 和 panel-inputs.json 给出原始资料以及逐位回放格式的 SHA-256。单列二进制文件每条 16 字节，按原顺序保存纳秒时间戳与 Float64 位。多列实验保留原始 tag、时间及各传感器的缺测。建筑多传感器与单列湿度有重叠，五来源合库直接复用五条已声明的真实序列。

实验驱动分别测试普通写入、四写者、强制合并、持有旧快照、并发读写和持续回放。运行期间请串行执行上述命令。verify.py 单独使用无改动基线检验普通数据区的字节身份和新版本拒绝。实验读端接受版本 6，运行原有“未来版本必须拒绝”负例时，测试夹具以版本 7 作为未来版本。

## 如何查看记录

仓库中的 evidence.zip 保存本次实测。运行 `python package_evidence.py --verify evidence.zip` 可校验每个成员的 SHA-256，再解压查看表格和逐轮 JSON。复跑时使用独立目录，重新构建的二进制和本机测量会取得各自的运行清单。

| 文件 | 内容 |
| --- | --- |
| cells.csv | 每个策略、批量、场景的配对吞吐、进程 CPU 周期、写出字节、关闭后的逻辑与分配字节、查询耗时。 |
| stages.csv、files.csv | 提交及合并各阶段观察到的峰值、临时文件、WAL 以及关闭时逐文件的长度和分配字节。 |
| windows.csv | 持续写入各区间的待处理点数、在途封存表、提交进度、相对计划的时间差及文件占用快照。 |
| tails.csv | 查询 P50/P99、所有轮次中的最慢请求、超过 5 ms 次数和样本数。 |
| layout.csv | 从已关闭再重开的库中解析出的行组、run、时间向量、分流水平及合并比较次数。 |
| raw.jsonl、panel-raw.jsonl | 每轮输出。普通时间与空间对照、三种多传感器整库、持有旧快照及持续负载均可逐项重算。 |
| extra-raw.jsonl、ablation.csv、peak-ranges.csv | 保持时间布局与分类不动的例外值编码对照、同一空间清点协议的重复测量，含每个试次的整库与分配字节。 |
| attempts.json、soak-watch.jsonl | 未完成的限时试次及其后独立于数据库的长回放进程观测。 |
| soak-repeat.jsonl、soak-details.csv | 使用原二进制再跑的第三轮持续写入及三轮逐次吞吐、占盘、到达/服务延迟对照。 |
| correctness.txt、validation.txt、host.json | 回归与进程退出恢复、格式边界、验证结果及机器与文件系统参数。 |

真实资料来自 UCI、ETDataset、NAB 及 NOAA。来源链接在输入清单中。证据包只保存回放方法、来源摘要和测量结果。
