# 值载荷的二阶段压缩

`internal/valuecompress` 接受已经编码好的 `[]byte` 和调用方提供的行数。`Encoder.AppendRecord` 对同一份输入压一次 Zstd，整帧比原文短时保存帧，等长或更长时保存原文。`DecodeRecord` 返回校验过的原始字节和记录声明的行数。这个包可以单独使用。

## 和 QVC 一起用

```text
列值 ── columncodec.Encode ──► QVC 字节 ── valuecompress.Encoder.AppendRecord ──► 一条记录
列值 ◄─ columncodec.DecodeRows ── 字节和行数 ◄── valuecompress.DecodeRecord ──── 一条记录
```

```go
func recordRoundTrip(c columncodec.Column, opt columncodec.Options) (columncodec.Column, error) {
    raw, err := columncodec.Encode(c, opt)
    if err != nil {
        return columncodec.Column{}, err
    }
    var enc valuecompress.Encoder
    record, err := enc.AppendRecord(nil, raw, c.Rows())
    if err != nil {
        return columncodec.Column{}, err
    }
    raw, rows, err := valuecompress.DecodeRecord(record)
    if err != nil {
        return columncodec.Column{}, err
    }
    return columncodec.DecodeRows(raw, rows)
}
```

重复写入时，一阶段可复用 `columncodec.Encoder` 和 QVC 缓冲，二阶段可复用单独的记录缓冲。`AppendRecord` 的目标缓冲和输入载荷使用不同底层数组。读直存记录时返回的切片引用记录正文，压缩记录解码后返回独立切片。如果要回收直存记录缓冲，又要留着载荷，先复制载荷。`DecodeRecord` 接收恰好一条完整记录。[QVC 编码文档](../columncodec/FORMAT.md) · [第二阶段读写实现](packet.go)

## 一条记录的格式

```text
   变长整数     变长整数       变长整数          4 B 小端       1 B
┌──────────┬────────────┬────────────────┬───────────────┬──────┬───────────────┐
│ 声明行数 │ 原文字节数 │ 方式与正文总长 │ 原文的 CRC32  │ 方式 │ 原文或 Zstd 帧│
└──────────┴────────────┴────────────────┴───────────────┴──────┴───────────────┘
                                                         00 直存，01 标准 Zstd
```

这是实验文件 QVP v1 中的单条独立值记录。前三个字段用 Go `binary.Uvarint` 格式。原文为 1 B～64 MiB，行数为 0～65,536。CRC32 使用 IEEE 多项式，校验对象为解压后的原文字节。读端检查方式、原文长度、实际记录长度、解压上限和 CRC。若上层存的是 QVC，`columncodec.DecodeRows` 还会核对记录行数与 QVC 头是否一致。`QVP 01` 文件标识、窗口总行数等属于实验外层文件头。[记录边界与错误处理](packet.go) · [实验文件头](../../cmd/tscompressbench/value_packet_study_test.go)

例如 0 行布尔列仍有 9 B 的 QVC 块头，正文很短，结果选择直存。下列每一行接在上一行之后，实际记录合计 17 B。单测使用这一条固定字节记录校验读写。

```text
00 09 0a                     行数 0，原文 9 B，方式和正文合计 10 B
19 21 98 d5                  CRC32 = 0xd5982119
00                           直存
51 56 43 01 03 00 00 80 04   完整原文
```

已有文件封装时，`AppendZstdFrame(dst, src, compressLiterals)` 可以直接给上层提供标准帧。现场回放工具用这个入口对照两种设置。V2 的分区写入器自行压缩包含时间和值的完整数据帧，帧头、校验和索引由分区格式管理。[固定字节及损坏检查](packet_test.go) · [回放工具](../../cmd/tscompressbench/zstd_cooperative_probe_test.go) · [V2 帧压缩](../../tsdbv2/part_compression.go)

## 怎么选 Zstd 设置

零值使用普通 Zstd。设置 `CompressLiterals: true` 后，即使可复制的重复字节串较少，编码器也会尝试用 Huffman 对单字节按出现频率编码。例如差值分布集中，常见字节可以用较少的位表示。两种设置都输出标准帧，共用解码器。每次写入只运行选定的一种设置。[Zstd 写入参数](zstd.go)

可用同一批 QVC 对照最终记录大小和编码 CPU。若实际应用由段文件统一组帧，还要在相同段边界下比较落盘文件。39 个公开验证窗口中，多试 Huffman 使 6 个独立值流变小，另外 33 个持平。[接入选择与实测字节](../../docs/encoding/README.md#哪些收益已有证据) · [固定输入与复测命令](../../cmd/tscompressbench/README.md#固定的-39-个实采窗口)
