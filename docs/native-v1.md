# Native V1 二进制格式（M1）

本规范补充[架构 §5](architecture.md)。M0 冻结帧、列和时间载荷；M1 冻结数据 Part、清单、统计域与跨文件规则。**不直接序列化 Rust 内存布局**。

## 基本类型与边界

- 多字节数均为小端、无隐式填充。`uN/iN` 为 N 位无符号/补码整数；`f64` 为 IEEE 754 位模式。时间为 Unix 纳秒 `i64`，UTC 日分区；Stream ID 为分区内 `u64`；Column ID 为 Part 内 `u32`。
- `V` 为无符号 `u64` 最短 ULEB128，低 7 位组先出，最高位 1 表示继续，最多 10 字节。`S` 为 `V(字节数)` + UTF-8；不做 Unicode 归一化。`Z(x)` 为 ZigZag：`(x << 1) XOR (x >> 63)`，右移算术扩展，保留 64 位。
- `B(n)` 为 `ceil(n/8)` 字节；第 i 个元素为字节 `i/8` 的第 `i%8` 位，最低位为位 0。`P(n)` 为 `u8` 位宽 w（0..64，写入时取最大值的最小位宽），随后 `ceil(n*w/8)` 字节，各值从低位到高位连续排列。全 0 只需宽度字节。最后未使用的高位必须为 0。
- 每个日志 Block 1..65,536 行，行按 `(stream, time)` 升序，同一 Stream 内时间非递减，允许重复时间。V1 的 Block 只含一个 Stream；V2 允许把多个小 Stream 合并进一个 Block（见“V2 小 Stream 合并块”）。Small/Big 目标原始大小 2/4 MiB。单帧存储和解压后分别不超过 8 MiB；超过须在写入前拆块。读取前检查长度、行数、偏移加法及文件范围；拒绝溢出、截断、非法标签、无效 UTF-8、尾随数据及错误校验和。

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

`rows:u32, base:i64, first_delta:u64, mode:u8`。`base` 是首行时间，单行时 `first_delta=0`，否则为前两行的差；模式 2 例外，`first_delta` 恒为 0。

- `0`：等差 RLE，后续 `rows-1` 个增量均为 `first_delta`，无其他字节。
- `1`：至少 3 行。追加 `P(rows-2)`，依次存 `Z(delta[i] - delta[i-1])`，二阶差与逆运算按模 2⁶⁴ 进行。恢复出的无符号增量与前一时间相加须在 `i64` 范围内。
- `2`：V2 多 Stream 块使用，至少 2 行。追加 `rows-1` 个 `V`，依次为 `Z(time[i] - time[i-1])`，即每行相对上一行的有符号差，按模 2⁶⁴ 还原。块内行按 `(stream, time)` 排序，跨 Stream 时时间可以回落，因此不能沿用模式 0/1。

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

文件按[架构 §3.3、§5.2](architecture.md)命名。每个列表帧以 `u32` 条数开头，后接对应条目。跨帧按文件顺序串接。禁止用压缩文件偏移定位未压缩帧内的记录。

- `column_names.bin` 列表为 `(id:u32, name:S)`，按 ID 升序，0 保留给 `_msg`，`_time` 和 `_stream` 不占普通列 ID。`column_idxs.bin` 列表为 `(id:u32, shard:u8)`，普通列分片 0..127，`_msg` 走独立文件。
- `metaindex.bin` 列表条目：`min_stream:u64, max_stream:u64, min_ts:i64, max_ts:i64, index:Range`。范围两端均含，分别取页内首块与末块。`index.bin` 每帧目标约 64 KiB，列表条目：`stream:u64, rows:u32, min_ts:i64, max_ts:i64, timestamps:Range, headers:Range, header_index:Range`，共 64 字节（V1）。按 `(stream,min_ts)` 升序，且前一块的末行不晚于后一块的首行。`min_ts/max_ts` 是块内全部行的时间范围。
- V2 条目在 V1 条目后追加 `last_stream:u64, streams:Range`，共 84 字节。`stream` 是首行所在的 Stream，`last_stream` 是末行所在的 Stream，块内所有 Stream 都落在 `stream..=last_stream` 内。`streams` 指向 `timestamps.bin` 中本块的游程帧；单 Stream 块（`stream == last_stream`）必须为 `(0,0)`。游程帧载荷为 `runs:u32`（至少 2）、首个游程长度 `V(len)`，其后每个游程为 `V(Δstream) V(len)`。首个游程的 Stream 即条目的 `stream`，其后每个 Δ 至少为 1，各 `len` 之和等于 `rows`，最后一个游程的 Stream 等于 `last_stream`。
- `timestamps.bin` 每 Block 一帧时间载荷；V2 多 Stream 块再追加一帧游程载荷（见上条）。`columns_header_index.bin` 每 Block 一帧按 ID 升序的 `(id:u32, offset:u32)` 列表，offset 相对对应 `columns_header.bin` **解压后**的列表帧起点，指向条目长度字段。
- `columns_header.bin` 每 Block 一帧列表。条目为 `后续字节数:u32, id:u32, tag:u8, physical_type:u8, null_count:u32, values:Range, bloom:Range, values_crc:u32, bloom_crc:u32`，随后到条目末尾为零个或多个 `(type:u8, length:u32, bytes)`。TLV 1/2 为 min/max（用常量单值格式），3 为完整 Constant 字段载荷；未知 TLV 跳过。物理类型沿用常量类型号，IPv4 为 9；CRC 复制对应帧头的 CRC，不存在为 0。
- 值范围指向 `message_values.bin` 或 `values.bin.N` 的单个字段载荷帧；Bloom 范围指向同通道的 `message_bloom.bin` 或 `bloom.bin.N`。没有 Bloom 时范围与 CRC 均为 0。M2 的 Bloom 载荷以 `SFBL` 开头，含版本、哈希个数、Unicode 版本、对应值帧 CRC、分块位图和 CRC32C，外面仍套 Native 帧。常量列、低基数字典列、纯数值列，以及超过该列压缩体积 30% 的过滤器都不写 Bloom。Bloom 阴性只用于跳过 Block，查询仍读取 `_msg` 精验。`metadata.json` 等 JSON 文件不使用二进制帧。

## V2 小 Stream 合并块

每个块都要付出时间帧、列头帧、索引条目和 Bloom 帧的固定开销，行数很少时这部分会超过数据本身。V1 在 Stream 变化处无条件切块，大量小 Stream 的 Part 因此是负压缩。

- **写入**：新 Part 的 `format_version` 为 2。构建块时，若已累计的原始字节数（口径与块目标相同）不足 64 KiB，则到达 Stream 边界时不切块，继续并入下一 Stream；达到 64 KiB 后在下一个 Stream 边界结束。2 MiB、65,536 行和列数上限照旧生效，所以大 Stream 仍然独占块，只有小 Stream 被合并。行顺序仍是 `(stream, time)`。
- **读取**：按 `stream..=last_stream` 区间判断页和块是否可能包含所选 Stream ID，无需读取游程帧；`scan_block` 解出游程后返回逐行 Stream ID，查询用每行所属 Stream 的标签求值和渲染。
- **取舍**：合并块的时间范围是其全部 Stream 的并集，按时间裁剪不如单 Stream 块精确；查询一个小 Stream 需要读取它所在的整个合并块（约 64 KiB 原始数据，加上并入的最后一个 Stream）。

## 清单和发布

顶层 `format_version` 内容为 `2`。分区位于 `tenants/<AccountID>/<ProjectID>/partitions/YYYYMMDD`（UTC）。分区清单的 `format_version` 仍为 `1`；Native Part 自 V2 起写入 `2`，读取同时接受 1 和 2，已有 V1 Part 无需迁移。以下 JSON 项均必填，不接受未知版本和未知结构字段。整数必须精确解码，不能经浮点数中转。下列示例是[独立样本](../crates/sf-storage/tests/reference.json)中的两份清单，依次为 `indexdb/parts.json` 和 `datadb/parts.json`：

```json
{"format_version":1,"streams":{"1":{}},"crc32c":3900014788}
```
```json
{"format_version":1,"parts":["0000000000000001"],"crc32c":359557497}
```

- M1 的 `indexdb/parts.json` 使用 `streams`：当日从 1 开始的连续 `u64` 十进制键到标签对象的双射。启动仍读取这种清单。M2 发布后改为与数据清单相同的 `parts` 数组，每个索引 Part 目录含 `metadata.json`、`items.bin` 和 `index.bin`。`streams` 为当日标签双射。按标签名排序；`_stream` 输出 `{k="值",...}`，值用 JSON 引号及转义。ID 不能跨日比较。允许已分配但暂未被引用的 ID，重启后不重新分配给其他标签。
- `parts` 为唯一可见的 Part ID 数组，不得重复；已发布目录名为 16 位小写十六进制。清单的 `crc32c:u32` 覆盖紧凑 `streams` 对象或紧凑 `parts` 数组。
- `datadb/<id>/metadata.json` 的字段及 CRC 计算顺序为：`format_version:u16=2（V1 Part 为 1）, id:非空字符串, rows:u64, blocks:u64, raw_bytes:u64, compressed_bytes:u64, min_ts:i64, max_ts:i64, max_wal_lsn:u64, streams:对象, num_shards:u8, files:对象, metadata_crc32c:u32`。`streams` 只包含此 Part 引用的 ID，允许不连续，必须与分区对应项相同。`max_wal_lsn` 是该 Part 覆盖的最大 WAL LSN。`raw_bytes` 为接入时规范化行长度之和；`compressed_bytes` 只计 `files` 中的二进制文件，含帧头，**不是**主存储分母。
- `files` 恰好列出前述 9 个固定文件和从 0 到 `num_shards-1` 的值、Bloom 文件对（1..128 对）。每项按 `size:u64, crc32c:u32` 排列，CRC 覆盖整个文件的磁盘字节，空文件为 0。`metadata_crc32c` 覆盖自身置零后的整个紧凑元数据。
- 紧凑序列化为无空白、无尾换行的 UTF-8 JSON。结构按上述次序，Stream ID 按数值升序，其余映射按原始 UTF-8 键升序。整数十进制无前导零；字符串仅转义双引号、反斜线及 U+0000..001F（有短转义用 `\b\f\n\r\t`，其余 `\u00xx` 小写）。磁盘 JSON 可排版，校验时还原紧凑形式。
- 新分区先建立空数据清单。**先**将标签清单写临时文件、同步、原子改名并同步父目录；**再**将每个 Part 的文件及临时目录同步，改名进 `datadb` 并同步目录，最后以同样方式替换数据清单，切换内存快照。启动只加载清单，校验成功才清除未引用的 Part。清单损坏、已有 Part 却无数据清单、Part ID 或日期不符、引用缺失或标签不符时拒绝启动。

## 统计和一致性

已知 TLV 各至多出现一次。min/max 必须成对出现或同时省略，忽略 Missing/Null，载荷为一个类型字节和单值，**不含**字段头。M1 不使用统计裁剪查询。比较域如下：

|字段 tag|物理类型|统计编码和比较|
|---|---|---|
|1|内联单值类型 2..6|只有 TLV 3，值范围和 CRC 均为零|
|2|2|不写统计|
|3、4、5|与 tag 相同|3 + i64 有符号升序；4 + f64 按 IEEE 754 totalOrder（含负零、NaN）；5 + u8，false < true|
|6、7、8、10|6|不写统计。DecimalText 是文本，不得使用整数边界过滤|
|9|9|**6 + S** 规范 IPv4 文本，按还原后的无符号 IPv4 数值比较，不按字符串比较|

打开时核对元数据、文件集合与长度、列字典和稀疏索引；整文件 CRC 可通过 `NativePart::verify` 校验。其他帧按需校验，未访问的投影或页不承诺已验证。发现以下不一致必须报错，不得当成空结果：

1. 列 ID 从 0 连续递增，名字唯一；每个非零列恰有一个合法分片。稀疏页按顺序无缝覆盖 `index.bin`，其 Stream 和时间界限与实际页一致，全页行数、块数合计与 Part 相等，块按 `(stream, time)` 非递减。V2 中块的 `stream..=last_stream` 必须包含其全部游程，游程帧解出的首末 Stream、行数须与索引条目一致，时间只能在 Stream 变化处回落；V1 Part 的块数不少于 Stream 数，V2 不作此要求。
2. 所有非空 Range 都须在对应文件内并恰为一帧。块内时间行数及首末时间与索引相符。两份列头列表数量相同，第一项 `_msg`，首偏移 4，ID 和偏移严格递增，条目 ID、边界与对应索引一致。
3. 列头声明的 tag、物理类型、行数（取自块索引）、显式 Null 数与实际载荷相符，复制的 CRC 与对应值帧一致。`_msg` 必为完整非空值文本列，允许空串。未知 TLV 按其长度跳过，越界拒绝。

## 独立校验

运行 `python3 crates/sf-storage/tests/reference.py`，只用标准库独立构造非压缩样本并核对冻结的 JSON。`hex` 为各文件完整十六进制，`rows` 为期望值；两个索引页分别含两行、一行，`_msg` 内联 `ok` 且带未知 TLV 73。第一块的 `v` 在分片 1 保存整数 2、10，第二块没有该列头。`cargo test -p sf-storage --test reference` 将它还原成目录，并构造重新计算过 CRC 的错误引用。另有[压缩 Part 样本](../crates/sf-format/tests/golden/v1)覆盖重复时间、混合类型、IPv4 和稀疏列；比较解码结果，不要求重压缩字节相同。
