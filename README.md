# qv-lite

嵌入式 Go 时序存储库，支持多库多表、共享 WAL、乱序写入、范围查询、末值、聚合和按时间过期。

仓库只维护 V2。Go 包名为 `tsdb`，存储引擎位于模块的 `tsdb/` 子目录。

~~~go
import "github.com/mababaNiubi/qv-lite/tsdb"
~~~

从模块根路径迁移时，请改用上述导入路径和 `tsdb` 包名。当前只读写 QVP2 正文版本 10。旧实验数据请先用原程序导出，再导入新建实例。旧服务端、客户端及 C 插件已移除，历史服务协议和旧库文件不能直接使用。

升级时移除原选项中的接入块大小和分区合并触发数，使用引擎内置策略。精度为 0 的浮点列自动比较无损候选。详见[配置边界](docs/v2/operations.md)。

- [使用及开发手册](docs/README.md)
- [可运行示例](docs/v2/example/main.go)
- [公开 API](tsdb/v2.go)
- [研究结论与验收记录](docs/research/README.md)

~~~sh
go run ./docs/v2/example
go test ./...
go vet ./...
~~~
