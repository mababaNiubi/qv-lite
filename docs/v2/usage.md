# 使用嵌入式时序库

[文档目录](../README.md) · [完整程序](example/main.go) · [公开类型](../../tsdb/v2.go)

导入 github.com/mababaNiubi/qv-lite，Go 包名 tsdbv2。运行 go run ./docs/v2/example，可看到两个库写入同名测线，乱序读回并在重开后取得各自末值。示例用 Int 保存大于 2⁵³ 的整数。

## 生命周期

1. 用 tsdbv2.OpenStore 打开实例，保留 Store，检查 Close 返回的错误。单库也可以用 tsdbv2.Open。
2. 初次调用 store.CreateDatabase 建库，再用 db.CreateIntTable 等方法建表。重开用 store.Database 取得已存在的库。应用通过 Database 传表名，不持有内部 Table。
3. 每条测线由表内 tag 标识，时间戳为 Unix 纳秒。批量写用 db.WriteIntBatch 等方法，固定测线可复用 PrepareTag 或 PrepareTags 返回的 SeriesRef。关闭库后重新准备句柄。
4. db.QueryInt 返回闭区间内按时间排列的点。db.QueryLatestInt 另返回是否命中。检查错误后再处理空结果。重写同一时间点时按最新可见值读取。
5. 写入返回成功表示接收。需要持久化确认时调用 db.Sync 并检查错误。db.Flush 按表推进检查点，后台合并可继续运行。不要用查询可见性推断掉电安全。

## 选择表类型

|值|适用接口|
|---|---|
|浮点读数|CreateFloatTable，精度 0 用于无损读数，WriteFloatBatch、QueryFloat|
|整数计数器|CreateIntTable、WriteIntBatch、QueryInt|
|状态与字符串|CreateBoolTable、CreateStringTable 及对应类型的读写方法|
|混合值和多字段|参见[类型回归示例](../../internal/engine/api_typed_test.go)及[库级 API](../../internal/engine/api_database.go)|

不同库拥有各自的 WAL，同库多表共享 WAL。生产部署前应核对[写入预算与资源回收](resources.md)、[分区与备份](operations.md)和[可靠性测试的范围](../research/README.md)。
