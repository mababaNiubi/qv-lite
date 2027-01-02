# 存储引擎文档

|任务|入口|
|---|---|
|零基础理清架构并逐文件读懂全部 154 个业务源码|[代码精读指南（零 AI 味版）](code-guide/README.md) · [端到端四条主流程](code-guide/01-end-to-end-flows.md)|
|建库、写入、查询、重开|[使用手册](v2/usage.md) · [可运行示例](v2/example/main.go)|
|规划独立部署与远程访问|[V2 服务端与 Go 客户端设计（评审稿，尚未实现）](v2/server-client.md)|
|了解写入、发布、刷盘和恢复|[架构](v2/architecture.md) · [源码地图](reference/engine.md)|
|理解查询、快照和合并|[查询](v2/queries.md)|
|了解分区和编码|[磁盘布局](v2/encoding.md) · [列编码](reference/columncodec.md) · [逐字节样例](reference/FORMAT.md)|
|配置、备份和排障|[运维](v2/operations.md) · [资源及积压](v2/resources.md)|
|复核技术选型|[决策](v2/decisions.md) · [研究结论和验收](research/README.md)|

[返回项目](../README.md)
