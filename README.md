# sflogs

面向日志的 Rust 列式存储引擎。当前完成到[架构路线图](docs/architecture.md)的 **M0：基准与格式冻结**，尚无 HTTP 服务或 Web UI。

- `crates/sf-types`：日志、列批、字典与缺失/空值语义。
- `crates/sf-codec`：纯 Rust、无文件 IO 的[Native V1 块与列编码](docs/native-v1.md)。`encode_column` 和 `encode_timestamps` 生成逻辑载荷，`encode_frame` 负责 zstd 与 CRC32C。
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

下一步 M1 将接入 JSON Lines、分片 Memtable、Native Part 读写与原子发布，并验证基础时间、Stream 和关键词查询。
