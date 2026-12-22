# sflogs

面向日志的 Rust 列式存储引擎。当前实现[架构路线图](docs/architecture.md)的 M1 单机写入和查询。六场景主存储压缩门槛尚未通过，见[分场景实测](docs/m1.md)。无 WAL、后台合并或 Web UI。

- `crates/sf-types`：日志、列批、字典与缺失/空值语义。
- `crates/sf-codec`：纯 Rust、无文件 IO 的[Native V1 块与列编码](docs/native-v1.md)。`encode_column` 和 `encode_timestamps` 生成逻辑载荷，`encode_frame` 负责 zstd 与 CRC32C。
- `crates/sf-ingest`、`crates/sf-query`：JSON Lines 归一化、基础 LogsQL 解析、列批精确过滤与 NDJSON 输出。
- `crates/sf-format`、`crates/sf-storage`：内存/磁盘 Native Part、分片列式缓冲、按天标签字典、原子发布和重启恢复。
- `crates/sf-server`：`sflogs` HTTP 服务。默认只监听本机，未提供鉴权。
- `benches`：六类可重现的 NDJSON 数据、Criterion 微基准、[VictoriaLogs 同机基线与复现步骤](docs/baseline.md)。

使用 rustup 的 stable 工具链（Rust ≥ 1.89）。在仓库根目录执行：

```sh
cargo build --workspace --release --locked
cargo test --workspace --all-targets --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo bench --locked --bench columns
```

数据生成器按行写入标准输出，参数依次为场景、行数、随机种子（默认 42）：

```sh
mkdir -p bench-results
for case in k8s nginx errors traces bursts entropy; do
  target/release/sf-bench "$case" 65536 42 > "bench-results/$case.jsonl"
done
```

## 本机试用

```sh
target/release/sflogs --listen 127.0.0.1:9428 --data-dir ./sflogs-data --stream-fields app,host
```

另开终端：

```sh
curl -fsS --data-binary @- http://127.0.0.1:9428/insert/jsonline <<'EOF'
{"app":"cart","host":"a","_msg":"payment error","amount":1.00}
{"app":"cart","host":"a","_msg":"errorless","amount":""}
EOF
curl -fsSG --data-urlencode 'query=_time:15m {app="cart"} error | limit 20' http://127.0.0.1:9428/select/logsql/query
curl -fsS -X POST http://127.0.0.1:9428/internal/force_flush
```

只应返回第一条。写入成功（204）即可查询，仍可能因异常退出丢失未刷盘数据。约每秒冻结一次、默认每 5 秒落盘；可设 `--shards N` 和 `--flush-interval 秒数`。手动刷新成功后可用原目录重启复查。

- POST `/insert/jsonline`：每批 ≤32 MiB，每行 ≤1 MiB。`_stream_fields` 查询参数优先于同名请求头和命令行默认值。整批先解析，坏行返回 400 和行号。`_time` 支持 RFC3339、整数毫秒/微秒/纳秒，缺省取接收时间；`_msg` 缺省为空串。对象按点展开至 5 层，拒绝含字面点的路径分量和重复键。非规范整数（含 `-0`）、小数、指数及超出 i64 的数字作为原文字符串保存。
- GET/POST `/select/logsql/query`：URL 或表单参数 `query`（默认 `*`）、`start`、`end`、`limit`。支持 `_time:15m`、`_time:[起点,终点]`（闭区间）、`{app="cart",host="a"}` 等值筛选、区分大小写的完整字母数字词或双引号子串，空格表示 AND。`| limit N` 在所有分区共享一个上限，不保证全局时间排序。
- 返回 NDJSON，`_time` 是有符号纳秒整数（请勿用双精度数解析），`_stream` 是排序后的标签串。Missing 省略键，`null`、`""` 分别保留。HTTP 队列满返回 429。
