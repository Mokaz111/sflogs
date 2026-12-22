# Native V1 二进制格式（M0）

本规范补充[架构 §5](architecture.md)，是读写器的字节约定。M0 实现块封装、列和时间载荷；目录、索引文件的组装与发布由后续里程碑消费这些约定。**不直接序列化 Rust 结构体或枚举**。

## 基本类型与边界

- 多字节数均为小端、无隐式填充。`uN/iN` 为 N 位无符号/补码整数；`f64` 为 IEEE 754 位模式。时间为 Unix 纳秒 `i64`，UTC 日分区；Stream ID 为分区内 `u64`；Column ID 为 Part 内 `u32`。
- `V` 为无符号 `u64` 最短 ULEB128，低 7 位组先出，最高位 1 表示继续，最多 10 字节。`S` 为 `V(字节数)` + UTF-8；不做 Unicode 归一化。`Z(x)` 为 ZigZag：`(x << 1) XOR (x >> 63)`，右移算术扩展，保留 64 位。
- `B(n)` 为 `ceil(n/8)` 字节；第 i 个元素为字节 `i/8` 的第 `i%8` 位，最低位为位 0。`P(n)` 为 `u8` 位宽 w（0..64，写入时取最大值的最小位宽），随后 `ceil(n*w/8)` 字节，各值从低位到高位连续排列。全 0 只需宽度字节。最后未使用的高位必须为 0。
- 每个日志 Block 1..65,536 行，只含一个 Stream，时间非递减，允许重复时间。Small/Big 目标原始大小 2/4 MiB。单帧存储和解压后分别不超过 8 MiB；超过须在写入前拆块。读取前检查长度、行数、偏移加法及文件范围；拒绝溢出、截断、非法标签、无效 UTF-8、尾随数据及错误校验和。

## 通用帧

`.bin` 文件（含分片）均为独立帧串接。索引 `Range` 为从文件开头计的 `(offset:u64, size:u32)`，长度含帧头；`(0,0)` 表示不存在。解码 API 接收**一个精确范围**。

|偏移|类型|值|
|---:|---|---|
|0|4 字节|ASCII `SFLG`|
|4|u16|版本 1|
|6|u16|flags = 0|
|8|u32|原始载荷字节数|
|12|u32|存储载荷字节数 L|
|16|u8|0 = 原样；1 = Zstandard（RFC 8878）|
|17|3 字节|保留，全 0|
|20|u32|CRC32C（Castagnoli），覆盖 `[0,20)` 接 `[24,24+L)`，不含 CRC 自身|
|24|L 字节|存储载荷|

先验证头和 CRC，再按原始长度限额解压，结果长度须完全相等。写入仅用 zstd 1..3 级，无外部字典；小于 128 字节或压缩无收益时用 0。压缩器输出不要求唯一。版本/帧 flags/保留位未知须拒绝；可选扩展使用下述记录内带长度的 TLV，不改变固定头。

## 时间载荷

`rows:u32, base:i64, first_delta:u64, mode:u8`。`base` 是首行时间，单行时 `first_delta=0`，否则为前两行的差。

- `0`：等差 RLE，后续 `rows-1` 个增量均为 `first_delta`，无其他字节。
- `1`：至少 3 行。追加 `P(rows-2)`，依次存 `Z(delta[i] - delta[i-1])`，二阶差与逆运算按模 2⁶⁴ 进行。恢复出的无符号增量与前一时间相加须在 `i64` 范围内。

## 字段载荷

`tag:u8, flags:u8, rows:u32`。flags 位 0/1 分别表示依次附加了 `presence:B(rows)`、`nulls:B(rows)`；省略默认全部存在、全部非空。禁止同一行缺失且为 Null。其余 flag 必须为 0。下表 n 为存在且非 Null 的行数，**只写这 n 个值**，按原行序排列。查询批中按原行号展开位图，空字符串是长度为 0 的有效值。

|tag|编码|接在位图之后的内容|
|---:|---|---|
|0|Missing|无，flags=0；仅用于内存交换，落盘时省略整列头|
|1|Constant|flags=0，内联一个 `类型:u8` + 单值。类型 2 无值、3 `i64`、4 `f64`、5 `u8` 0/1、6 `S`。不写值帧和 Bloom|
|2|Null|n=0，无值；允许部分行缺失|
|3|Int64|`min:i64, P(n)`，打包 `value-min` 的无符号差|
|4|Float64|n 个 `f64`，保留正负零与 NaN 位模式|
|5|Bool|`B(n)`|
|6|Raw|n 个 `S`|
|7|Dictionary|`V(U)`、U 个 `S`、`P(n)` 的零基字典编号，编号必须 `< U`|
|8|Prefix|公共前缀 `S` + n 个后缀 `S`，前缀在 UTF-8 字符边界结束|
|9|IPv4|n 个 `u32`，`a.b.c.d` 数值为 `a×2²⁴+b×2¹⁶+c×256+d`，还原为文本|
|10|DecimalText|同 3，解码成规范十进制字符串，仅当逐个转回文本完全一致才可选用|

写入先判全缺失/常量，再剥离缺失及 Null，按类型选择。冲突类型回退为文本列；有特殊拼写要求的值（如 `001`、`1.00`）须以原文 `Utf8` 传入，已类型化的数值采用 Rust `Display` 表示。文本优先识别规范整数、IPv4。字典要求 `1 ≤ U ≤ min(1024, floor(n/4))` 且词条总字节数 ≤ 原值的 40%，超限立即放弃构建；按频率降序、同频按 UTF-8 字节升序。非字典文本可剥离至少 4 字节的公共前缀，否则用 Raw。列编码与通用帧分两步调用，方便常量内联、按值块单独寻址。

固定样例 `[true, Missing, Null, false]`，含 CRC 的完整帧（十六进制）：

```text
53 46 4c 47 01 00 00 00 09 00 00 00 09 00 00 00
00 00 00 00 a5 9d 09 2e 05 03 04 00 00 00 0d 04 01
```

## Part 文件间寻址约定

以下为后续 Native Part 读写器的格式契约，非 M0 的存储实现。文件按[架构 §3.3、§5.2](architecture.md)命名。每个列表帧以 `u32` 条数开头，后接对应条目。跨帧按文件顺序串接。禁止用压缩文件偏移定位未压缩帧内的记录。

- `column_names.bin` 列表为 `(id:u32, name:S)`，按 ID 升序，0 保留给 `_msg`，`_time` 和 `_stream` 不占普通列 ID。`column_idxs.bin` 列表为 `(id:u32, shard:u8)`，普通列分片 0..127，`_msg` 走独立文件。
- `metaindex.bin` 列表条目：`min_stream:u64, max_stream:u64, min_ts:i64, max_ts:i64, index:Range`。范围两端均含。`index.bin` 每帧目标约 64 KiB，列表条目：`stream:u64, rows:u32, min_ts:i64, max_ts:i64, timestamps:Range, headers:Range, header_index:Range`。按 `(stream,min_ts)` 升序。
- `timestamps.bin` 每 Block 一帧时间载荷。`columns_header_index.bin` 每 Block 一帧按 ID 升序的 `(id:u32, offset:u32)` 列表，offset 相对对应 `columns_header.bin` **解压后**的列表帧起点，指向条目长度字段。
- `columns_header.bin` 每 Block 一帧列表。条目为 `后续字节数:u32, id:u32, tag:u8, physical_type:u8, null_count:u32, values:Range, bloom:Range, values_crc:u32, bloom_crc:u32`，随后到条目末尾为零个或多个 `(type:u8, length:u32, bytes)`。TLV 1/2 为 min/max（用常量单值格式），3 为完整 Constant 字段载荷；未知 TLV 跳过。物理类型沿用常量类型号，IPv4 为 9；CRC 复制对应帧头的 CRC，不存在为 0。
- 值范围指向 `message_values.bin` 或 `values.bin.N` 的单个字段载荷帧；Bloom 范围指向同通道的 `message_bloom.bin` 或 `bloom.bin.N`。M1 可用空范围；具体 Bloom 算法与 `indexdb`、WAL 的实现不属于 M0。`metadata.json` 等 JSON 文件不使用二进制帧。
