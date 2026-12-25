# sflogs

面向日志的 Rust 列式存储引擎。当前实现[架构路线图](docs/architecture.md)的 M4，并加上单机 `(AccountID, ProjectID)` 租户隔离。Facets、Live Tail、Stats 图、节点状态、Prometheus 指标与可选 Parquet 导出仍可用。六场景主存储压缩门槛尚未通过，见[分场景实测](docs/m4.md)。

- `crates/sf-types`：日志、列批、字典与缺失/空值语义。
- `crates/sf-codec`：纯 Rust、无文件 IO 的[Native V1 块与列编码](docs/native-v1.md)。`encode_column` 和 `encode_timestamps` 生成逻辑载荷，`encode_frame` 负责 zstd 与 CRC32C。
- `crates/sf-ingest`、`crates/sf-query`：JSON Lines / Loki / OTLP 归一化、LogsQL 过滤与 15 个管道、列批精确过滤与 NDJSON 输出。
- `crates/sf-ui`：内嵌查询页，默认编进 `sflogs`；`--no-default-features` 可关掉。
- `crates/sf-export`：受控 Parquet 导出。默认 `sflogs` 不链接它；`--features parquet-export` 打开 CLI 与 HTTP 导出。
- `crates/sf-wal`、`crates/sf-index`：四级 WAL 与崩溃重放、按天 Stream 倒排、自适应 Token Bloom。
- `crates/sf-format`、`crates/sf-storage`：内存/磁盘 Native Part、分片列式缓冲、原子发布、合并、按天保留和重启恢复。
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
target/release/sflogs --listen 127.0.0.1:9428 --data-dir ./sflogs-data --stream-fields app,host --wal group_commit --retention-days 7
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

浏览器打开 `http://127.0.0.1:9428/select`。

只应返回第一条。默认 `group_commit` 下，写入成功（204）表示该批已进入 WAL。约每秒冻结一次、默认每 5 秒落盘；可设 `--shards N`、`--flush-interval 秒数`、`--wal none|async|group_commit|sync` 和 `--retention-days N`（`0` 表示不按天删除）。`POST /internal/compact` 触发合并。

## 容器

镜像监听 `0.0.0.0:9428`，数据目录是 `/data`，以 uid `10001` 运行：

```sh
docker build -t sflogs:0.1.0 .
docker run --rm -p 9428:9428 -v sflogs-data:/data sflogs:0.1.0
```

需要 Stream 字段时，在镜像名后面追加参数，例如 `--stream-fields app,host`。

## Helm

Chart 在 `charts/sflogs`，默认带上 Vector 采集。Vector 以 DaemonSet 读取节点上的容器日志，用 Elasticsearch bulk 和 `zstd` 写到集群内的 sflogs Service。sflogs 是单机存储，`replicaCount` 保持为 `1`。

```sh
docker build -t sflogs:0.1.0 .
helm lint charts/sflogs
helm package charts/sflogs --destination dist
helm install sflogs dist/sflogs-0.1.0.tgz --namespace logs --create-namespace
```

安装后查询页是 `http://<release>-sflogs:9428/select`。把 `vector.enabled` 设为 `false` 可以只部署存储。sflogs 的监听、数据目录、Stream 字段、WAL 和保留天数通过 StatefulSet 启动参数传入。Vector 的完整流水线在 `values.yaml` 的 `vector.customConfig`，Chart 把它写成 ConfigMap `vector-sflogs-config` 再挂到 `/etc/vector`。sink 没写 `endpoints` 时，会自动填成集群内的 `http://<fullname>:9428/insert/elasticsearch`。改采集配置就改 `vector.customConfig`；若要使用已有 ConfigMap，把它写进 `vector.existingConfigMaps`，并把 `vector.customConfigName` 改成另一个名字，避免 Chart 再生成默认 ConfigMap。

- POST `/insert/jsonline`：每批 ≤32 MiB，每行 ≤1 MiB。`_stream_fields` 查询参数优先于同名请求头、`SL-Stream-Fields`、`VL-Stream-Fields` 和命令行默认值。整批先解析，坏行返回 400 和行号。`_time` 支持 RFC3339、整数毫秒/微秒/纳秒，缺省取接收时间；`_msg` 缺省为空串。对象按点展开至 5 层，键名中的字面点保留在展开后的字段名里，展开后撞名或 JSON 重复键仍拒绝。非规范整数（含 `-0`）、小数、指数及超出 i64 的数字作为原文字符串保存。写入请求可带 `Content-Encoding: zstd` 或 `gzip`，解压后仍不超过 32 MiB。`_msg_field`、`_time_field`、`ignore_fields` 可用查询参数，或 `SL-Msg-Field`、`SL-Time-Field`、`SL-Ignore-Fields` 请求头指定；并兼容 `VL-Msg-Field`、`VL-Time-Field`、`VL-Ignore-Fields`。查询参数优先，其次同名头，再次 `SL-*`，最后 `VL-*`。映射字段按逗号列表取第一个非空值。`_time_field` 的 `"0"` 或 `0` 使用接收时间。
- POST `/insert/loki/api/v1/push` 与 `/loki/api/v1/push`：Loki JSON push。Stream 标签写入对应字段并作为 Stream。
- POST `/insert/opentelemetry/v1/logs` 与 `/v1/logs`：OTLP HTTP/JSON。
- POST `/insert/elasticsearch/_bulk`：Elasticsearch / OpenSearch bulk 写入子集，只接受 `index` 和 `create`。成功返回 `{"errors":false,...}`。`GET /insert/elasticsearch/_cluster/health` 返回 green，供采集端健康检查。

Vector 可用 HTTP JSON 或 Elasticsearch sink 写入，压缩用 `zstd`：

```yaml
sinks:
  sflogs:
    type: http
    inputs: [app]
    uri: http://127.0.0.1:9428/insert/jsonline?_stream_fields=host,container_name&_msg_field=message&_time_field=timestamp
    compression: zstd
    encoding:
      codec: json
    framing:
      method: newline_delimited
    healthcheck:
      enabled: false
```

```yaml
sinks:
  sflogs:
    type: elasticsearch
    inputs: [app]
    endpoints: ["http://127.0.0.1:9428/insert/elasticsearch/"]
    mode: bulk
    api_version: v8
    compression: zstd
    query:
      _msg_field: message
      _time_field: timestamp
      _stream_fields: host,container_name
```
- GET/POST `/select/logsql/query`：URL 或表单参数 `query`（默认 `*`）、`start`、`end`、`limit`。支持时间、Stream 等值/正则、词项/短语/前缀、字段过滤，以及 `fields`、`delete`、`rename`、`copy`、`filter`、`sort`、`limit`、`offset`、`unpack_json`、`extract`、`format`、`stats`、`uniq`、`first`/`last`、`math`。无阻塞管道时仍流式返回。
- GET/POST `/select/logsql/hits`：按 `step`（默认 `1m`）返回命中计数。带 `field` 时按该字段分组，返回 `fields`、`timestamps`、`values`、`total`。
- GET/POST `/select/tenant_ids`：列出指定时间范围内已有日志的租户，响应为 `[{"account_id":0,"project_id":0}]`。必须不带 `AccountID`，或该头为空；带了非空 `AccountID` 返回 400。
- GET/POST `/select/logsql/field_names`、`field_values`、`streams`、`stats_query`、`stats_query_range`、`tail`、`export`
- GET `/api/v1/status`、`/metrics`
- GET `/select`：Query / Overview 查询页，含页头租户与时间范围、带坐标的命中直方图、字段侧栏、Group / Table / JSON / Live。`/select/`、`/ui`、`/select/ui` 仍返回同一页面。
- 写入和查询读取请求头 `AccountID`、`ProjectID`（大小写不敏感）。缺省为 `0`，两个都缺省时租户是 `0:0`。非法值返回 400，不会改写成 `0`。租户 ID 不写入日志字段。进程内没有登录或 RBAC；没有代理时，界面可以改这两个值。数据目录为 `tenants/<AccountID>/<ProjectID>/partitions/YYYYMMDD`。旧的 `partitions/` 在启动时迁到 `0:0`，顶层 `format_version` 升为 `2`。
- 返回 NDJSON，`_time` 是有符号纳秒整数（请勿用双精度数解析），`_stream` 是排序后的标签串。Missing 省略键，`null`、`""` 分别保留。HTTP 队列满返回 429。
