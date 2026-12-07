# 值列编码验证与复测

从仓库根目录运行。验证当前 QVC 可先跑格式样例和存储重开，再用固定实采窗口复测最终字节。命令行工具里的 `two-*` 模式属于早期实验原型。[当前接入指南](../../docs/encoding/README.md) · [实验原型的方式与历史结果](../../docs/encoding/archive/baseline/BENCHMARK_PROTOTYPE.md)

## 无需下载的检查

```powershell
go test ./internal/columncodec -run '^TestQVCFormatExamples$' -count=1 -v
go test ./internal/columncodec ./internal/valuecompress -count=1
go test ./cmd/tscompressbench -run '^TestDecimalTicksThroughRecord$' -count=1
go test ./tsdb -run '^(TestScalarFloatColumnCodec(Reopen|CompatibleTicks|ReadsMeanSegment|RejectsCountMismatch|DirectRoundingBoundary)|TestZstdLiteralCompatibility)$' -count=1
go test ./tsdbv2 -run '^TestQVC' -count=1
```

第一条从文档读出 9 组十六进制，与实际编码器的输出比较，再用这些字节解回原值。独立记录测试核对长度、CRC、行数和损坏输入。`tsdb` 用例覆盖标记 12 与 XDMI 的混合段和重开。`tsdbv2` 用例从实际部件取回 QVC，检查合并、范围查询、末值查询以及编码失败后的 WAL 恢复。[格式用例](../../internal/columncodec/format_test.go) · [独立记录](../../internal/valuecompress/packet_test.go) · [标量段回归](../../tsdb/segment_compression_columncodec_test.go) · [部件回归](../../tsdbv2/columncodec_test.go)

## 固定的 39 个实采窗口

已有导出目录时，把 `QV_VALUE_PACKET_INPUT` 指向里面含有 `manifest.json` 和 `*.check.bin` 的目录，直接运行第二段。首次准备使用 Python 标准库，`--packet-holdout` 加入固定的住宅表和 ETT 留出时段。已有源文件缓存时可省去 `--fetch`，或用 `--root` 指向该缓存。[导出脚本](feature_review/temporal.py)

```powershell
$env:QV_VALUE_PACKET_INPUT = Join-Path $env:TEMP 'qv-value-packets'
python -B cmd/tscompressbench/feature_review/temporal.py --fetch --packet-holdout --export $env:QV_VALUE_PACKET_INPUT --out "$env:TEMP/value_packet_profiles.json"
```

```powershell
go test ./cmd/tscompressbench -run '^TestPackagedValuePackets$' -count=1 -v
```

核对输出末尾的 `39 windows, 962205 rows, 273 records per setting: 927433 / 917697 bytes`。两数按普通 Zstd、额外尝试 Huffman 的顺序排列，均含每窗口的实验文件头。整批 QVC 的 SHA-256 为 `bb2bffdfad7171f1e93f1c5911aea233e8e871d712a66059ea9ed7994a52d58d`。每条记录先与参考实现逐字节比对，解包后再比较 QVC 字节和原值。未设置输入目录时 Go 会跳过这项测试，可以在 `-v` 的输出中看到 `SKIP`。[重放代码](value_encoder_replay_test.go) · [逐窗口行数、字节和基准摘要](feature_review/encoder_replay_results.json)

测 CPU 时使用同一批输入，单独运行计时基准，固定线程和参数。报告的一阶段及两阶段编解码耗时均为内存测量，记录组装、CRC 和文件 I/O 另计。复现含时间列的 `.tsb`、对照落盘后的字节数，可按归档报告运行文件重开探针。[测量口径与落盘对照](../../docs/encoding/archive/storage/TWO_STAGE_VALUE_PACKETS.md#速度与复跑)

```powershell
go test ./cmd/tscompressbench -run '^$' -bench '^BenchmarkValueEncoderReplay$' -cpu 1 -benchtime 300ms -benchmem -count 5 -v
```

## 重放其他场景

- **有原始公开字段文件。** `QV_FIELD_DATA_DIR` 指向现场数据原文件目录。按实验选择相应的文件、起始行、精度和测试函数。[字段清单与跨时段复测](../../docs/encoding/archive/columns/ENCODING_METHOD_AND_EVIDENCE.md#值列策略收口) · [来源与准备命令](../../docs/encoding/archive/columns/ENCODING_METHOD_AND_EVIDENCE.md#复现与数据来源)
- **用固定合成样本重现边界。** 仓库中有 61 份单列 CSV 和各自的 SHA-256，覆盖缺测、浮点特殊值、状态、趋势、电力波形和计数器复位。`-csv` 接受无表头单列文件，`-type` 取 `ts/int/float/bool/string`，`\N` 表示缺测。[固定样本包](testdata/workloads-seed42.zip) · [场景矩阵](../../docs/encoding/archive/baseline/SCENARIO_MATRIX.md) · [解包和复跑命令](../../docs/encoding/archive/baseline/PRODUCTION_TEST_PLAN.md#验收步骤)
- **对照前期原型。** 例如 `go run ./cmd/tscompressbench -case '^float_decimal$' -precision 2 -modes 'current-zstd,two-zstd'`。`current-{none,zstd,lz4}` 走原标量编码，`two-{none,zstd,lz4}` 走试验一阶段。其余 Zstd 原型模式为 `two-zstd-scan`、`two-zstd-fast`、`two-zstd-best`、`two-zstd-byte-ids`、`two-zstd-entropy-gate`、`two-zstd-time-scale` 和 `two-zstd-decimal-tiles`。[参数定义](main.go) · [原型的对照与测量边界](../../docs/encoding/archive/baseline/BENCHMARK_PROTOTYPE.md)
