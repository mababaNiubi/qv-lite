# Flush 同步归因 2026-12-27
02a62dd Windows。预期每次非空单分区提交的归档、WAL、MANIFEST同步是主项；若实测占比低就不优先优化同步。计实际文件Sync，不以API调用替代。hourly-strict 168×1474沿用上轮，F逐时Flush，S逐时Sync且24批Flush，B 24批Flush作为改变耐久边界的成本参照。改一天分区对比复用同文件与合并。加速回放，非真实等一小时。S/B仅工作负载反事实，不能替代显式Flush。若WAL与归档单项都可观，再评估保持提交顺序的并行机会。不改生产。
单项同步实测达毫秒级。用独立overlay仅调整WAL和归档的起始顺序，两个都成功才允许原发布路径。首轮Fh与上轮墙时差异大，采用ABBA对调顺序，仅当次数、内容不变且两对明显改善才保留。全量验证32MiB读缓存；另默认缓存16条分散整线测时。同步错误/过期/共享WAL/崩溃走已有回归。
## 结果与限制

表见table.txt。h=1h分区，d=24h，F每次Flush，S每次Sync且每24次Flush，B只每24次Flush，x并行。4线程单表默认SyncOff。feed包括168个采样时刻的输入及最后一轮请求，不含建表、最终空Flush/Sync、Close与检查。flushMS/syncMS是调用中位/P95/累计毫秒，其余计数/累计毫秒；前八项是Windows实际文件Sync调用（非硬盘内部操作），后续为嵌套阶段，不能相加。mergeRows/passRows是输入/直搬行数。extraSync是最后空Flush加Sync多出的文件同步。清单与数据区统计从建表完成到最后一轮，不包括关库。重开全量时间和值位一致，验证用32MiB缓存；另对ABBA四库重开默认4MiB缓存抽16条全线。总长和分配含全部非WAL文件，WAL末另列，未采运行期临时和旧代峰值。Fd关闭时仍28份，不作最终压实大小比较。历史加速重放，不能把24批合并等同于线上可延迟一天，默认表龄120秒。另见上轮stage_cost更大批次。

单小时归档Fh1每次均值，QVP同步2.99ms、WAL同步2.93ms、清单4.06ms，三项合1675.81ms，占2504.6ms约67%。SERIES只同步1次，8次回收另有8次新头段与8次HEAD同步。168次Flush合计521次文件同步。空Flush加Sync未新增，若最后回收产生新段可多一次。Sh实际WAL仍168次，MANIFEST从168到7次，QVP仍168次，分配未变，单次Flush P95上升。Fd同日文件可追加，仍有168次数据同步与20次合并，235840点进入合并，无长列搬运。Sd仅7份，0合并，代价包括更晚正式提交、更多未刷数据和重放工作，改变分区还影响过期粒度与查询。

engine/table_commit.go、manifest.go、table_flush.go 和 wal/shared_wal*.go：无脏目录跳过，SyncThrough已有durableLSN和dirty短路；恢复检查watermark必须小于nextSeq。提交须在SERIES、归档和对应WAL可恢复后同步MANIFEST，随后换视图，所有相关表水位覆盖后才回收前缀。已覆盖活动段达到min(256KiB,段上限)可轮转；先同步新头段再持久化HEAD再删除。Windows disk.SyncDir按当前实现空操作，其他系统不可外推。不能直接删屏障。并行原型SERIES完成后启动同步共享WAL，同时写QVP，二者均完成且成功才允许提交，不动查询/格式。早抓WAL尾可能改变跨表顺带同步覆盖和争用。

Fh1/Fhx1/Fhx2/Fh2总秒2.505/1.964/2.129/2.244，原型两对降21.6%/5.1%，P95第二对22.62→27.32ms，初轮Fh 4.098s波动大，不宣称稳定加速。默认16线P50分别39.12/36.44/30.88/49.97ms，非并发或非劣证明。现有10项回归见recovery.log，另gate.log验证水位、等待期间可见、注入失败后不推进、只Sync后无Close退出再开。非断电、非故障全覆盖。建议下一步仅研究自动封表时机和多表共用WAL同步机会，保留显式Flush语义；需评估长期重放量、查询扇出和P99。

仓库根 python -X utf8 -B 调用本目录 run.py Fh Sh Bh Fd Sd，再run.py Fh1 Fhx1 Fhx2 Fh2（含原回归），gate.py 和report.py。依赖上轮原始输入和bench。仅overlay，未改生产。
