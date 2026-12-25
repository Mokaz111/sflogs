# `sflogs` 系统架构设计文档

> **文档状态**：V1.2（需求、内置 Web UI 与 V1→V2→V3 演进路线已冻结）  
> **实现语言**：Rust（纯 Rust、零 C 核心依赖、静态单二进制）  
> **项目定位**：面向日志场景的轻量级高性能列式存储引擎——**V1 单机本地极致压缩 → V2 分布式存算一体集群 → V3 存算分离与 S3/Parquet 开放数据湖**  
> **命名说明**：统一采用 `sflogs`（替代早期草案中的 `siflogs`）

---

## 1. 设计目标与范围边界

### 1.1 一句话定位

`sflogs` 是一款参考 VictoriaLogs 列式存储思想、采用 Rust 编写的单二进制日志存储引擎，按三个清晰阶段平滑演进：
- **V1（单机本地版）**：极简可靠、无外部依赖（无 SQLite、无对象存储链路）、通过全字段动态拆列与级联列编码追求 **10:1 基线 / 20:1 目标压缩比**，配合自研轻量向量化 LogsQL 执行器与可配置 WAL，实现极低内存占用、无 GC 停顿与高性能交互式检索。
- **V2（分布式存算一体集群版）**：**100% 复用 V1 本地 Native Part 存储引擎**，通过单二进制多角色（`Ingest/Router`、`Storage`、`Select`）实现横向分片扩缩容、多副本高可用与分布式查询下推/流式归并，先以最小工程复杂度解决单机吞吐、容量和单点故障问题。
- **V3（存算分离与开放数据湖版）**：在 V2 分布式集群基础上进一步解耦计算与存储，引入“热层 Native Part + 冷层标准 Parquet on S3 + 可选 Sidecar 索引 + 共享事务元数据 + 无状态多计算组”，实现长期存储降本、计算弹性独立扩缩容以及 Doris / Spark / DuckDB / Trino 等外部生态无缝读取。

### 1.2 核心设计决策（已冻结）

| 决策维度 | 最终选型 | 理由与工程收益 |
|---|---|---|
| **演进节奏** | **V1 单机本地 → V2 分布式存算一体 → V3 存算分离（S3+Parquet）** | 每一阶段只解决一类核心问题：V1 打牢单机内核，V2 复用单机内核快速实现横向扩展与 HA，V3 再引入对象存储与开放湖格式 |
| **持久化与 WAL** | 4 级可配置 WAL（`none` / `async` / `group_commit` / `sync`），默认 `group_commit` | 兼顾崩溃安全与极致吞吐；`none` 模式可与 VictoriaLogs 在同一起跑线做公平压测 |
| **查询引擎** | 自研轻量列式向量化执行器（专攻 LogsQL 高频子集） | 彻底避开 DataFusion 带来的 30~60MB 二进制膨胀与重型内存模型，贴合流式日志管道语义 |
| **元数据与索引** | **去 SQLite**，采用 `parts.json` 原子发布 + 按天隔离 `indexdb`（Stream 倒排索引） | 零 C 依赖、避免高基数 Stream 写锁瓶颈、天然支持 **O(1) 按 UTC 日期目录直接物理删除** |
| **Parquet 定位** | V1/V2 作为可选 Cargo Feature 提供按需导出；V3 作为存算分离冷层唯一事实格式 | 前两阶段保持单一 Native 存储内核的极致压缩与低维护成本，V3 平滑接入开放生态 |

### 1.3 In-Scope 与 Out-of-Scope（V1 边界）

- **V1 必做（In-Scope）**：
  - 接入协议：JSON Lines（NDJSON）、Loki Push API、OTLP HTTP/JSON、Elasticsearch bulk 写入子集；
  - 存储引擎：按 UTC 天分区、不可变 Native Part、全字段动态拆列、级联列编码 + zstd(1~3)、自适应 Token Bloom、按天 `indexdb`；
  - 可靠性：4 级可配置 WAL、原子 `parts.json` 发布、崩溃恢复与孤儿清理、内存/磁盘背压；
  - 合并与清理：三级合并（In-memory → Small → Big）、IO 限速、按天 O(1) 过期删除；
  - 查询：LogsQL 核心过滤 + 15 个高频管道算子 + 流式向量化执行；
  - 内置 Web UI：单二进制内嵌轻量查询界面（`/select`，对标 VictoriaLogs `vmui`），支持 LogsQL 交互检索、日志趋势直方图、字段/Stream 浏览、Live Tail、Stats 可视化与节点状态概览；
  - 导出与运维：按需导出 Parquet CLI/HTTP 接口、Prometheus 指标、热配置只读查询。
- **V1 明确不做（Out-of-Scope）**：
  - 分布式分片路由、跨节点 RPC 归并与多副本复制（属于 **V2**）；
  - S3 运行时上传/下载、Remote File List、NVMe Range Cache、共享事务元数据、冷热分层与无状态多计算组（属于 **V3**）；
  - 完整 SQL 支持、DataFusion 集成、Apache Iceberg、行级更新/删除（UPDATE/DELETE）；
  - 多租户硬隔离与 RBAC、Tantivy 全文倒排索引（留待 V2/V3 视需求评估）。

### 1.4 量化目标与验收口径

#### 压缩率指标（严格区分三层口径，禁止混淆）

$$\text{主存储压缩比} = \frac{\text{原始标准化日志 Payload 字节数}}{\text{Data Part 列数据} + \text{Part 元数据} + \text{Bloom 索引} + \text{indexdb 索引}}$$

| 指标层 | 包含范围 | V1 目标（标准结构化日志基准集） |
|---|---|---|
| **列数据压缩比** | 仅列编码 + zstd 后的值文件与时间戳文件 | 参考指标，单独公布 |
| **主存储压缩比（核心验收）** | 数据 Part + 所有索引（`indexdb` / `bloom` / `index` / `metadata`） | **基线 ≥ 10:1（≤10%），期望 ≥ 20:1（≤5%）** |
| **运行磁盘占用** | 主存储 + WAL + Compaction 临时双写空间 | 单独报告峰值放大倍数（目标 ≤ 1.35× 主存储） |

> 注：已预压缩内容、随机二进制/UUID 占主导的高熵日志天然无法达到 10:1，验收需在固定多形态基准集上分场景报告（见第 10 节）。

#### 资源与性能参考目标（单机 8C / 16GB / NVMe 基准参考）

| 维度 | 目标值 | 说明 |
|---|---|---|
| 空载常驻内存（RSS） | **≤ 15 MiB**（期望 ≤ 10 MiB） | 纯 Rust 静态编译，无重型运行时 |
| 核心单二进制体积 | **≤ 15 MiB**（含内嵌压缩 Web UI ≤ 1 MiB；剥离 `parquet-export` 时争取 ≤ 10 MiB） | Release + LTO + strip；UI 支持 Feature 开关可做无头裁剪 |
| 写入吞吐（WAL=`none`） | 对齐或优于同机 VictoriaLogs | JSON Lines 批量写入场景 |
| 写入吞吐（WAL=`group_commit`） | ≥ `none` 模式的 70% | 10~50ms 批量组提交窗口 |
| 热查询延迟（带时间+Stream+字段） | P95 ≤ 100ms，P99 ≤ 300ms | 命中 Page Cache，典型 15m~1h 窗口 |
| 崩溃恢复时间 | ≤ 5s（1GB 未刷盘 WAL） | `kill -9` 注入下零损坏、零重复发布 |

---

## 2. 总体架构与核心抽象

### 2.1 V1 单机总体架构

```text
          JSON Lines / Loki / OTLP / ES bulk     Browser (/select) / LogsQL API / CLI Export
                           │                                       │
                           ▼                                       ▼
┌───────────────────────────────────────────────────────────────────────────────────────┐
│                                 sflogs 单进程（Rust）                                  │
│                                                                                       │
│  ┌──────────────────────────────┐            ┌──────────────────────────────────────┐ │
│  │        Ingest Pipeline       │            │  Embedded Web UI (/select) + Query Engine│ │
│  │  • 协议解析与字段归一化        │            │  • 内嵌 SPA 静态资源（类 vmui，零依赖）│ │
│  │  • Stream 提取与基数防护      │            │  • LogsQL Parser → AST → LogicalPlan │ │
│  │  • 可配置 WAL 写入与刷盘      │            │  • 7 层自顶向下裁剪（Pruner）         │ │
│  │  • 按 CPU 分片的 Memtable     │            │  • ColumnBatch 流式算子（无逐行分配） │ │
│  └──────────────┬───────────────┘            └──────────────────▲───────────────────┘ │
│                 │ ~1s Flush / 满阈值                             │ 读统一快照           │
│                 ▼                                               │                     │
│  ┌──────────────────────────────────────────────────────────────────────────────────┐ │
│  │                      Partition Manager（按 UTC 日期隔离）                          │ │
│  │  • In-memory Parts（实时可查）  • Snapshot 引用计数（Arc）  • 背压与全局内存预算    │ │
│  └──────┬──────────────────────────────┬────────────────────────────────┬───────────┘ │
│         │ 后台落盘（默认 ≤5s）          │ 后台合并（独立有界线程池）       │ 后台保留清理 │
│         ▼                              ▼                                ▼             │
│  ┌────────────────┐          ┌───────────────────┐           ┌──────────────────────┐ │
│  │ Flush Worker   │          │ Compaction Worker │           │ Retention & GC       │ │
│  │ Mem → Small    │          │ Small → Big Part  │           │ • 按天 O(1) rm -rf   │ │
│  │ (用 PageCache) │          │ (规避缓存污染)     │           │ • 孤儿目录启动清理    │ │
│  └──────┬─────────┘          └─────────┬─────────┘           └──────────┬───────────┘ │
└─────────┼──────────────────────────────┼────────────────────────────────┼─────────────┘
          ▼                              ▼                                ▼
┌───────────────────────────────────────────────────────────────────────────────────────┐
│                                    本地文件系统                                         │
│  wal/000001.wal ...   │  partitions/20261218/                                         │
│  tmp/                 │    ├── indexdb/  (parts.json + 不可变 Stream 倒排索引 Parts)   │
│                       │    └── datadb/   (parts.json + 不可变列式数据 Native Parts)     │
└───────────────────────────────────────────────────────────────────────────────────────┘
                                         │
                                         ▼ (按需触发，独立 Cargo Feature)
                                  Parquet Exporter
```

### 2.2 统一内存计算格式：`ColumnBatch`

为保证单机极简且平滑支持 V2 分布式流式归并、V3 对象存储 Parquet 扫描，查询引擎内部禁止直接面向底层文件格式编程，所有数据源（Memtable、Native Part、V2 远端 Storage RPC 流、V3 Parquet Reader）统一产出 `ColumnBatch`：

```rust
/// 查询执行层统一列批结构（典型批大小 4,096 ~ 8,192 行）
pub struct ColumnBatch {
    pub num_rows: usize,
    pub timestamps: Vec<i64>,           // 纳秒级 UTC 时间戳
    pub stream_ids: Vec<u64>,           // 批内行对应的 StreamId
    pub columns: Vec<NamedColumn>,      // 仅包含查询投影所需的列
    pub selection: Option<SelectionVec>,// 惰性过滤位图/行号列表，避免中途物理拷贝
}

pub enum ColumnData {
    Constant(ScalarValue),              // 零拷贝常量展开，极省内存
    Dictionary { dict: StringArena, codes: Vec<u32>, nulls: Option<Bitmap> },
    Utf8 { data: Vec<u8>, offsets: Vec<u32>, nulls: Option<Bitmap> },
    Int64 { values: Vec<i64>, nulls: Option<Bitmap> },
    Float64 { values: Vec<f64>, nulls: Option<Bitmap> },
    Bool { values: Bitmap, nulls: Option<Bitmap> },
    Missing,                            // 该 Block/Part 不含此列，零字节占用
}
```

**设计收益**：
1. 常量列与字典列在过滤和聚合阶段**无需提前物化为海量 `String`**（例如 `level == "error"` 可直接查字典表后对比 `u32` 编码）；
2. 借助 `selection` 惰性过滤，多条件 `AND` 过滤无需反复分配新向量；
3. **V2 分布式演进时**，`ColumnBatch` 与 `PartialAggState` 直接作为节点间流式 RPC 的序列化载荷，实现零重写下推与归并；
4. **V3 存算分离演进时**，只需把 Parquet/Arrow `RecordBatch` 零拷贝映射为 `ColumnBatch`，LogsQL 执行器代码 **0 修改**。

---

## 3. 数据模型、分区与无 SQLite 元数据管理

### 3.1 日志记录规范化与字段语义

任意协议写入的日志均规范化为：
- **`_time`**：`i64` 纳秒级 UTC Unix 时间戳（支持毫秒/微秒/纳秒/RFC3339 解析，缺失时填充服务端接收时间）；
- **`_stream`**：由配置或请求头 `_stream_fields` 指定的低基数字段集合排序规范化生成（如 `{app="checkout",env="prod",host="n1"}`），映射为分区内唯一的 `StreamId(u64)`；
- **`_msg`**：日志正文字符串（独立存储通道，便于高频全文 Token 检索）；
- **动态普通字段**：除上述字段外的所有具名字段，**全字段动态拆列**。嵌套 JSON 默认采用 `.` 扁平化展开（最大深度可配，默认 5 层，超深部分保留为 JSON 字符串防止恶意构造打爆列数）。

#### 第一版即冻结的 4 种值语义

为避免格式升级破坏兼容，严格区分以下语义（通过 Presence Bitmap + 类型标签表达）：
1. **字段不存在（Missing）**：该日志行未包含该字段（Block 内完全无此列时不建列头，部分缺失时用 Presence Bitmap 置 0）；
2. **显式空值（Null）**：JSON 中显式 `"k": null`（查询 `k:""` 与缺失行为与 LogsQL 对齐，导出 Parquet 时映射为 `NULL`）；
3. **空字符串（Empty String）**：JSON 中 `"k": ""`（长度 0，与 Missing 区分）；
4. **同字段多类型冲突（Type Polymorphism）**：若同一 Block 内某字段同时出现数字 `200` 和字符串 `"ok"`，Block 级自动回退为 `Utf8` 统一编码，并保留原始文本表示，绝不丢弃数据或报 Schema 冲突错。

### 3.2 Stream 基数防护机制

Stream 划分过细（误将 `trace_id`/`user_id` 放入 `_stream_fields`）是此类引擎最大的线上隐患。`sflogs` 内置主动防护：
- **单分区 Stream 上限告警与熔断**：配置 `max_streams_per_partition`（默认 500,000）与单标签值上限；
- **超限降级策略（可配）**：达到阈值时可选择 `reject`（拒绝并提示排查 `_stream_fields`）或 `fallback_overflow_stream`（降级归入 `__overflow__` 特殊 Stream，原始标签保留为普通字段，保证日志不丢且不拖垮 `indexdb`）。

### 3.3 本地目录布局（无 SQLite）

```text
<data_dir>/
├── LOCK                              # flock 单实例独占文件锁，防双进程写同一目录
├── format_version                    # 顶层存储格式主版本号（防不兼容版本误启动）
├── wal/                              # 可配置 WAL 分段目录（WAL=none 时为空）
│   ├── 000000000001.wal
│   ├── 000000000002.wal
│   └── checkpoint.json               # 已安全落盘至 Part 的最大 WAL LSN（原子替换）
├── tmp/                              # Flush 与 Compaction 临时目录（启动时整目录清空）
│   └── part_01JXYZ.../
└── partitions/
    └── 20261218/                     # 按 UTC 自然日 YYYYMMDD 划分
        ├── indexdb/                  # 当天 Stream 倒排索引（mergeset 风格不可变 Part）
        │   ├── parts.json            # 当天生效的索引 Part 列表（原子 rename）
        │   ├── 01JXYZ01/             # 不可变索引 Part
        │   │   ├── metadata.json
        │   │   ├── items.bin         # 排序后的 (label_k, label_v, stream_id) / (stream_id -> labels)
        │   │   ├── index.bin
        │   │   └── metaindex.bin
        │   └── ...
        └── datadb/                   # 当天日志列存数据
            ├── parts.json            # 当天生效的数据 Part 列表（原子 rename）
            ├── 01JXYZ0A/             # 不可变数据 Native Part
            │   ├── metadata.json
            │   ├── metaindex.bin
            │   ├── index.bin
            │   ├── timestamps.bin
            │   ├── column_names.bin
            │   ├── column_idxs.bin
            │   ├── columns_header.bin
            │   ├── columns_header_index.bin
            │   ├── message_values.bin
            │   ├── message_bloom.bin
            │   ├── values.bin.0      # 动态分片，按需创建（1 ~ 128 个）
            │   ├── bloom.bin.0
            │   └── ...
            └── ...
```

### 3.4 无 SQLite 的原子发布协议

由于彻底移除了 SQLite，Part 的发布、合并替换与 Checkpoint 更新完全基于 POSIX / Windows 原子文件语义实现：

```text
1. 在 tmp/<part_id>/ 下完整写入该 Part 的所有数据、索引及 metadata.json
2. 对目录内每个新文件调用 file.sync_all()，再对 tmp/<part_id>/ 目录 fsync
3. 原子 rename：tmp/<part_id>/  ──►  partitions/<day>/datadb/<part_id>/
4. 生成新版 parts.json.tmp（增加新 Part ID，若是 Compaction 同时移除被合并的旧 Part ID）
5. 对 parts.json.tmp 调用 sync_all()
6. 原子 rename：parts.json.tmp  ──►  parts.json
7. 对 datadb/ 目录调用 fsync（确保目录项持久化）
8. 内存原子切换 Partition 的 Arc<PartList> 快照；旧 Part 待活跃查询 Arc 计数归零后后台异步物理删除
```

**为什么这比 SQLite 更适合单机日志引擎？**
- 写入热路径零事务锁、零 WAL 日志放大、零 B-Tree 碎片；
- 过期删除某一天数据时，只需从内存卸载该分区，等待进行中查询释放 `Arc`，然后 `std::fs::remove_dir_all("partitions/20261210")`，纯 **O(1)** 瞬时释放空间；
- 进程在任意步骤 `kill -9` 崩溃后，重启只需读取 `parts.json` 列表，**任何不在 `parts.json` 中的子目录均为未提交孤儿或待删旧 Part，直接安全清理**。

---

## 4. 写入链路、可配置 WAL 与崩溃恢复

### 4.1 写入热路径

```text
HTTP Batch (JSON Lines / Loki / OTLP / ES bulk)
   │
   ▼  [并发解析，零全局锁]
字段归一化 + StreamId 解析（优先命中内存分区 StreamCache，未命中写入 indexdb Memtable）
   │
   ▼  [按全局内存水位检查背压；超限返回 HTTP 429]
按配置策略追加 WAL（LSN 递增）
   │
   ▼  [按 CPU 核数分片：shard_id = worker_id % num_shards]
写入分片 Memtable（列式临时缓冲，避免按行堆分配）
   │
   ├── 达到约 1s 或分片容量上限（默认 16 MiB）
   ▼
冻结转换为 In-memory Part（后台排序：_stream_id → _time，立即可查！）
   │
   ├── 默认 ≤5s（-inmemory_flush_interval）或内存 Part 达到上限
   ▼
落盘为 Small Part → 原子更新 parts.json → 推进 WAL checkpoint.json
```

### 4.2 四级可配置 WAL 策略

| 模式 | 刷盘语义 | 崩溃丢失窗口 | 写放大 | 适用场景 |
|---|---|---|---|---|
| `none` | 不写 WAL，直接进分片 Memtable | 至多 ~5s（内存 Part 尚未落盘部分） | **1.0×** | 极致吞吐、采集端自带队列重试、对标 VictoriaLogs 基准 |
| `async` | 写入 OS Page Cache 后立即返回，后台每秒 `fdatasync` | 进程崩不丢，整机断电至多丢 ~1s | ~1.2×（轻量压缩） | 高吞吐且希望免疫进程崩溃的常规生产 |
| `group_commit` *(默认)* | 合并 10~50ms 或每 2 MiB 内所有并发写入执行一次 `fdatasync` 后统一返回 | **0（已确认写入不丢）** | ~1.2× | **默认推荐**：平衡吞吐、IOPS 与零丢失承诺 |
| `sync` | 每次请求独立 `fdatasync` 后返回 | **0** | 较高 IOPS | 审计日志、极低并发强持久场景 |

#### WAL 分段文件格式

每个 WAL 分段上限默认 128 MiB，由连续 Record 组成：

```text
+------------+------------+------------+---------+-------------+------------+
| Magic (2B) | Flags (1B) | Codec (1B) | LSN(8B) | Len (4B)    | CRC32C(4B) |
+------------+------------+------------+---------+-------------+------------+
| Payload (Len bytes: 批量标准化列块，支持 LZ4 / 无压缩)                      |
+---------------------------------------------------------------------------+
```

- **WAL 截断规则**：每个 Part 的 `metadata.json` 记录其涵盖的 `max_wal_lsn`。当分区内所有 `LSN ≤ X` 的 Memtable 与 In-memory Part 均已落盘并提交至 `parts.json` 后，原子更新 `wal/checkpoint.json`，即可删除最大 LSN `< X` 的旧 WAL 分段文件。

### 4.3 崩溃恢复流程

进程启动时按严格顺序执行：
1. 获取 `<data_dir>/LOCK` 独占锁，校验 `format_version`；
2. 清空 `<data_dir>/tmp/` 目录；
3. 遍历所有 `partitions/YYYYMMDD/{indexdb,datadb}`：
   - 加载 `parts.json`，校验每个生效 Part 的 `metadata.json` 与关键文件存在性；
   - 清理所有不在 `parts.json` 中的未发布孤儿 Part 或未删完的旧 Part；
   - 收集全局已持久化安全水位 `safe_lsn`（取 `checkpoint.json` 与各 Part `max_wal_lsn` 推导值的安全基线）；
4. 若启用了 WAL，顺序扫描所有 `wal/*.wal`：
   - 跳过 `LSN ≤ safe_lsn` 的记录；
   - 校验每条 Record 的 Magic 与 CRC32C；若文件尾部出现截断/损坏（断电导致半写），记录警告并在截断点截断恢复，绝不阻塞启动；
   - 将有效 Record 重放至 Memtable 并触发一次 Flush，推进 Checkpoint；
5. 恢复完成，开始对外提供读写服务。

### 4.4 背压与内存治理

Rust 无 GC 不等于不会 OOM，因此所有内存大户受全局 `MemoryBudget` 管控：
- **写入队列**：HTTP 接入层与后台 Flush/Compaction 之间全部使用**有界 Channel**；
- **写入总内存配额**（默认总物理内存的 25% 或显式 `-max_ingest_memory`）：包含 Memtable + In-memory Parts。超过 80% 触发提前主动落盘；超过 100% 时阻塞写入直至超时（默认 5s），超时返回 `429 Too Many Requests` 触发上游采集端反压；
- **单条/单批防护**：限制单行日志最大字节数（默认 1 MiB）与单行最大字段数（默认 1,000，超出字段折叠进 `_overflow_fields` 避免恶意宽 JSON 打爆内存）。

---

## 5. Native Part 磁盘存储格式规范（核心）

这是 `sflogs` 达成 **10:1 基线 / 20:1 目标压缩比**与毫秒级裁剪的基石。所有二进制结构均显式定义：**小端字节序（Little-Endian）**、禁止直接序列化 Rust 内存结构体。

### 5.1 Part 生命周期与 Page Cache 策略

| 阶段 | 存在位置 | 大小范围 | Page Cache 策略 | 说明 |
|---|---|---|---|---|
| **In-memory Part** | 进程堆内存 | 几 KB ~ 16 MiB | N/A | 约 1s 生成一次，写入立即可查 |
| **Small Part** | 本地磁盘 | < 64 MiB | **保留在 OS Page Cache** | 热数据直接命中内核缓存，查询极快 |
| **Big Part** | 本地磁盘 | ≥ 64 MiB（上限约 4~8 GiB） | **写后调用 `posix_fadvise(DONTNEED)`** | 后台大合并时不把热查询 Page Cache 挤出去 |

### 5.2 Part 内部文件布局与职责

每个不可变数据 Part 目录（`datadb/<part_id>/`）包含以下文件：

| 文件名 | 职责与核心内容 |
|---|---|
| `metadata.json` | 人类可读的 Part 总览：格式版本、Part ID、行数、Block 数、原始字节数、压缩后字节数、`min_ts`/`max_ts`、`max_wal_lsn`、CRC 汇总。**时间不重叠直接跳过整个 Part** |
| `metaindex.bin` | 二级稀疏索引：记录 `index.bin` 每个压缩块（约 64 KiB）覆盖的 `(min_stream_id, max_stream_id, min_ts, max_ts, offset, size)` |
| `index.bin` | 保存所有 Block Header：`(stream_id, rows_count, min_ts, max_ts, ts_offset, ts_size, col_hdr_offset, col_hdr_size, col_hdr_idx_offset, col_hdr_idx_size)`，按 `(stream_id, min_ts)` 有序排列；V2 另含末行 Stream ID 和逐行 Stream 游程帧的范围 |
| `timestamps.bin` | 存放每个 Block 独立编码压缩后的 `_time` 列数据；V2 合并块的 Stream 游程帧也在这里 |
| `column_names.bin` | 本 Part 内全部字段名到短整型 `ColumnId(u32)` 的字典映射（zstd 压缩） |
| `column_idxs.bin` | 记录每个 `ColumnId` 映射到的物理分片编号 `shard_idx ∈ [0, num_shards)` |
| `columns_header_index.bin` | 每个 Block 内 `(ColumnId → ColumnHeader 偏移)` 的紧凑索引，支持 O(log N) 直接跳读目标列，无需反序列化无关列头 |
| `columns_header.bin` | 记录每个 Block 内各列的元数据：编码类型、物理类型、Null 计数、`min/max` 统计值、值数据 `(offset, size)`、Bloom 数据 `(offset, size)` 及 CRC32C |
| `message_values.bin` | 独立通道保存 `_msg` 列值（通常体积最大、查询最频繁） |
| `message_bloom.bin` | 独立通道保存 `_msg` 的 Token Bloom Filter |
| `values.bin.0 ~ N` | 普通字段列值分片文件（按 Part 内列数动态创建 `1 ~ 128` 个分片，小 Part 仅建 1~4 个分片减少 inode 与 fd 占用） |
| `bloom.bin.0 ~ N` | 对应分片的普通字段自适应 Bloom 数据 |

#### 通用二进制块封装格式（所有 `.bin` 数据块统一）

```text
+---------------+---------------+---------------+---------------+-------------+
| Magic (4B)    | Version (2B)  | Flags (2B)    | UncompLen(4B) | CompLen(4B) |
+---------------+---------------+---------------+---------------+-------------+
| CodecId (1B)  | Reserved (3B) | CRC32C (4B)   | Payload (CompLen bytes) ... |
+---------------+---------------+---------------+-----------------------------+
```
- **完整性保障**：所有值块、Bloom 块、索引块均带 CRC32C（硬件加速），读取时按配置校验，杜绝静默数据损坏；
- **向前兼容**：通过 `Version` + `Flags` 实现特性演进，未知可选扩展字段带显式长度前缀以便安全跳过。

### 5.3 Block 组织规则

- Block 内所有行按 `(StreamId, _time)` 升序。大 Stream 独占 Block；不足 64 KiB 的连续小 Stream 可合并进同一个 Block（Native Part V2），每行仍记录自己的 `StreamId`；
- Block 内部所有行严格按 **`_time` 升序排列**；
- 目标未压缩大小：**约 2 MiB**（Small Part 写入阶段）至 **4 MiB**（Big Part 合并阶段），且单 Block 行数上限 `max_rows_per_block = 65,536`（保证 `u16` 行内偏移与高缓存局部性）；
- 同一 Stream 超过上限时切分为多个连续 Block，保证任意查询只需解码极少量数据。

### 5.4 冲刺 20:1 的级联列编码策略

**核心原则**：先消除列内结构冗余，再施加轻量化 zstd(1~3)，禁止一刀切。编码器在构造每个 Block 的每一列时，基于本列统计特征自动择优：

| 列/数据形态 | 触发条件 | 编码方案 | 典型压缩效果 |
|---|---|---|---|
| **常量列（Constant）** | Block 内所有行值完全相同（如 `env="prod"`, `host="n1"`） | 仅存 1 次值 + `Encoding::Constant`，不建 Bloom，不写 `values.bin`（直接内联于 `columns_header`） | **500× ~ 2000×** |
| **稀疏列（Sparse）** | 缺失率 > 50% | Roaring/Bitset Presence Bitmap + 仅对存在的非空值走后续编码 | 消除空值占位浪费 |
| **时间戳（`_time`）** | 固定规律等间隔（或高频重复秒/毫秒） | `Base + RLE(Delta)` | **< 0.5 B/row** |
| **时间戳（`_time`）** | 普通递增/突发/微抖动日志时间 | `Base + Delta-of-Delta + ZigZag + BitPack` + 可选 zstd | **~1.0 ~ 2.5 B/row** |
| **低基数字符串** | 唯一值数量 `U ≤ 1024` 且 `U / N ≤ 0.25` | Block 内局部字典（按频次排序）+ BitPack/RLE ID 序列 + zstd(1~3) | **30× ~ 100×** |
| **整数 / 状态码 / 延迟** | 全列可无损解析为 `i64`（同时记录原始格式如无前导零） | Frame-of-Reference（`min + bitpacked delta`）+ 记录 `min/max` | **10× ~ 40×** |
| **布尔值** | 全列为 `true`/`false` | 1-bit Bitmap 或 RLE | **60×+** |
| **IPv4 / UUID / 定长模式** | 识别为标准 IPv4（`u32`）或公共前缀字符串（如 URL / Trace 前缀） | IPv4 转 4B 数值存储 + min/max；公共前缀剥离 + zstd | **10× ~ 30×** |
| **高基数字符串 / `_msg`** | 不满足字典条件（防止字典负压缩） | Length-prefixed Raw Bytes + **zstd level 1~3** | **8× ~ 15×** |
| **极小数据块** | 编码后 `< 128 B` | 跳过 zstd（避免帧头反膨胀） | 减少 CPU 与头开销 |

> **字典退出保护**：构建字典过程中若发现唯一值数量突破阈值（如超过 1,024 或总字典字节超过原值 40%），立即中止字典构建并零重试退化为 `Raw + zstd`，彻底规避高基数字段（如 `trace_id`、`request_id`）带来的 CPU 浪费与空间膨胀。

### 5.5 自适应 Token Bloom Filter

相比 VictoriaLogs 对所有文本列固定按 16 bit/token 生成 Bloom，`sflogs` 改为 **Block + Column 级自适应策略**，同时兼顾过滤效率与压缩比（避免 Bloom 反超数据本身）：

1. **完全跳过 Bloom 的列**（0 字节开销）：
   - `Constant` 常量列（直接比较 Header 中的唯一值）；
   - 低基数字典列（唯一值 ≤ 128 时，查询直接扫描几十字节的字典表即可精确判断，比 Bloom 更准且零额外空间）；
   - 纯数值、布尔、时间戳、IPv4 列（依赖 `min/max` 范围裁剪）。
2. **动态分配位宽的文本列（含 `_msg` 与高基数字符串）**：
   - 分词器按非字母数字分隔符（与 LogsQL Token 语义一致）提取该 Block+Column 的唯一 Token 集合，数量为 $n$；
   - 按目标误判率 $p$（`_msg` 默认 $p = 0.01$，约 9.6 bits/token；普通高基数文本列默认 $p = 0.03$，约 7.3 bits/token）计算最小位宽：
     $$m = \left\lceil -\frac{n \ln p}{(\ln 2)^2} \right\rceil, \quad k = \text{round}\left(\frac{m}{n} \ln 2\right)$$
   - **空间熔断**：若估算 Bloom 大小超过该列压缩后数据大小的 30%（例如每行都是海量随机 Token 的短列），自动提高 $p$ 或降级跳过 Bloom，避免 Bloom 吞噬压缩收益；
   - 使用 Split-Block Bloom Filter（SIMD / 单 Cache Line 友好的分块哈希），查询一次仅需 **1 次缓存行访问**。

### 5.6 按天 `indexdb`（无 SQLite 的 Stream 倒排索引）

`partitions/YYYYMMDD/indexdb/` 专门管理当天的 Stream 目录，结构极简但性能极强：
- **核心映射**：
  1. 正向映射：`StreamId(u64) → Canonical Stream Labels`（用于查询结果还原 `_stream` 与按标签投影）；
  2. 反向查重：`Hash(Canonical Labels) → StreamId(u64)`（用于写入路径快速获取或分配 `StreamId`）；
  3. 倒排索引：`(LabelName, LabelValue) → Sorted List<StreamId>`（用于 Stream 过滤条件如 `{app="checkout", env=~"prod.*"}` 快速定位候选 `StreamId` 集合）。
- **读写实现**：
  - 写入时先查当日分区内存 `DashMap`（无全局写锁），未命中则分配单调 `StreamId` 并写入当日 `indexdb` Memtable；
  - `indexdb` Memtable 随定时或阈值刷盘为不可变排序索引文件（`items.bin` + 稀疏 `index.bin`），通过 `indexdb/parts.json` 原子发布并参与后台轻量化合并；
  - 当天过期时，随 `partitions/YYYYMMDD/` 一键删除，零残留。

---

## 6. 后台合并（Compaction）与保留策略（Retention）

### 6.1 三级合并与 Size-Tiered 选型

```text
In-memory Parts (1s 生成)
       │  批量合并落盘（≤5s）
       ▼
Small Parts (< 64 MiB，常驻 Page Cache)
       │  Size-Tiered 合并（同级别凑满 4~8 个，且满足总大小/时间跨度约束）
       ▼
Big Parts (64 MiB ~ 4 GiB，写后释放 Page Cache)
```

**合并收益**：
- 消除大量小 Part 带来的查询扇出与 fd 消耗；
- 同一 Stream 的日志聚合到更大、更连续的 Block（接近 4 MiB），**进一步提升字典复用率与 zstd 窗口压缩率**（通常合并后压缩比还会再提升 15%~30%）。

### 6.2 无锁快照读与延迟回收

- 每个查询在规划阶段一次性克隆当前可见分区的 `Arc<PartList>` 快照，**整个查询生命周期内 Part 集合完全不可变**；
- Compaction 完成后原子替换 `parts.json` 与内存中的 `Arc<PartList>`；
- 旧 Part 封装在 `PartGuard` 中，利用 Rust `Drop` 机制：当最后一个持有旧快照的查询结束、`Arc` 强引用计数归零时，自动将旧 Part 目录投递给后台 GC 线程异步删除。**全程零读写互斥锁阻塞。**

### 6.3 IO / CPU 限速与保留清理

- **合并资源隔离**：Compaction 运行在独立的低优先级有界线程池（默认并发度 `min(4, cpu_cores / 2)`），并对磁盘顺序写施加 Token Bucket 带宽限速（默认如 100 MiB/s，可动态调优），防止合并 IO 打满磁盘导致在线查询抖动；
- **Retention（保留期）**：默认按天配置（如 `retention_days = 7`），每分钟检查 `partitions/` 下 UTC 日期目录，过期即从内存摘除并物理删除；
- **磁盘容量高水位保护**：额外支持 `max_disk_usage_bytes`（或剩余磁盘阈值），达到水位时优先提前清理最旧分区，触达紧急红线（如剩余 < 2%）则拒绝新写入防止磁盘写满导致系统不可恢复。

---

## 7. 自研轻量列式向量化查询引擎（LogsQL 子集）

### 7.1 查询执行流水线与 7 层裁剪链

```text
LogsQL Query: _time:15m {app="checkout"} level:error "payment declined" | fields _time, host, _msg | limit 100
   │
   ├─[L1] Partition 裁剪：仅打开与 [start_ts, end_ts] 重叠的 UTC 日期目录
   ├─[L2] Part 裁剪：读 metadata.json，跳过时间区间无交集的 Part
   ├─[L3] Stream 裁剪：查当日 indexdb 倒排索引，将 {app="checkout"} 转为紧凑 StreamId 集合
   ├─[L4] Metaindex 裁剪：跳过 StreamId 区间与时间区间均无交集的 index.bin 块
   ├─[L5] Block Header 裁剪：读取 index.bin，过滤出同时满足 StreamId 与时间重叠的 Block
   ├─[L6] 列级预裁剪：按 columns_header_index 仅定位过滤涉及列：
   │        • 检查 Constant / Dictionary / min-max（如 status >= 500、level == "error"）
   │        • 检查自适应 Token Bloom（"payment"、"declined" 任一不在即整 Block 跳过）
   └─[L7] 精确列投影读取：仅按 offset/size 读取查询最终需要的列（_time, host, _msg），
            解码为 ColumnBatch 执行向量化精确重过滤与管道算子，满足 limit 即提前短路终止
```

### 7.2 MVP 支持的 LogsQL 能力清单

#### 过滤表达式（Filter）
- 时间过滤：`_time:5m`、`_time:[2026-12-18T00:00:00Z, 2026-12-18T01:00:00Z]`；
- Stream 过滤：`{app="checkout", env=~"prod.*"}`；
- 全文词项与短语：`error`、`"payment declined"`、前缀 `err*`；
- 字段过滤：等值 `host:=n1`、包含 `path:api`、数值比较 `status:>=500`、正则 `msg:~"timeout|refused"`、存在性 `trace_id:*`；
- 逻辑组合：`AND`（默认空格）、`OR`、`NOT` / `-`、括号优先级。

#### 管道算子（MVP 15 个核心 Pipes）

| 类别 | 算子 | 说明 |
|---|---|---|
| **投影与整形** | `fields`、`delete`、`rename`、`copy` | 控制读取和输出列，直接驱动底层列裁剪 |
| **过滤与排序** | `filter`、`sort`、`limit`、`offset` | 支持带 `limit` 的 Top-K 堆排序与时间倒序短路优化 |
| **提取与解析** | `unpack_json`、`extract`、`format` | 运行时提取半结构化日志字段并拼装输出 |
| **聚合统计** | `stats`、`uniq` | 支持 `by (field1, ...)` 分组，聚合函数：`count`、`sum`、`avg`、`min`、`max`、`count_uniq`、`quantile` |
| **流控与调试** | `first` / `last`、`math` | 常用运维排查与简单衍生指标计算 |

### 7.3 并发与查询资源治理

- **并行执行**：按 Part/Block 粒度将任务分发至独立的查询工作线程池，各工作线程独立持有复用的解压缓冲区（带上限的 `BufferPool`），减少频繁分配；
- **流式输出**：原始日志检索支持 NDJSON 流式分块响应，避免在内存物化百万行结果；
- **内存与超时硬约束**：每个查询绑定 `QueryContext`（含 `CancellationToken`、超时时间默认 30s、单查询最大聚合基数/内存预算默认 256 MiB），客户端断开连接立即中止底层扫描并释放资源。

### 7.4 内置 Web UI 与 HTTP 查询接口（对标 VictoriaLogs `vmui`）

单机模式同样追求“启动一个二进制、打开浏览器即可排障”，无需额外部署 Grafana 或独立前端服务；并且该 Web UI 在 **V1（单机）→ V2（`sflogs-select`）→ V3（`Querier`）** 全阶段零改动复用。

#### 打包与体积约束
- **单二进制静态内嵌**：前端构建产物（Vite + TypeScript + 轻量框架 Preact/React）经预压缩（gzip/brotli）后通过 `crates/sf-ui`（`rust-embed` / `include_dir`）直接编译进 `sflogs` 二进制，由同一 HTTP 端口在 `/select` 提供服务；`/ui` 与 `/select/ui` 仍返回同一页面；
- **可选 Feature 裁剪**：Cargo 默认开启 `ui` Feature，边缘或纯 API 场景可通过 `--no-default-features` 关闭内嵌 UI；
- **体积纪律**：内嵌前端静态资产总压缩体积控制在 **≤ 1 MiB**（目标 ≤ 500 KiB），避免拖累单二进制体积目标。

#### 核心交互能力（MVP）
1. **LogsQL 交互查询栏**：语法高亮、字段名/Stream 标签/管道算子自动补全、本地查询历史、URL 参数化分享；
2. **时间选择器与日志趋势直方图（Hits）**：常用快捷窗口（5m / 15m / 1h / 6h / 24h / 7d）与自定义 UTC/本地时间区间，上方柱状图支持鼠标框选缩放（Brush Zoom）；
3. **多视图日志浏览**：
   - **Group-by-Stream 视图**（默认，对齐 `vmui` 习惯，同 Stream 日志聚合展示）；
   - **Table 表格视图**（支持自由勾选列、列宽调整）；
   - **Raw JSON 视图**（单行展开检查全部动态字段）；
   - 点击任意字段值支持一键 `+` 包含过滤、`-` 排除过滤、或加入表格列；
4. **字段与 Stream 侧边栏（Facets）**：展示当前时间窗口下的字段列表、Top 值分布及 Stream 基数概览，无需死记字段名即可逐层下钻；
5. **Stats 聚合视图与 Live Tail**：自动识别 `| stats ...` 查询并切换表格/折线图渲染；支持 Live Tail 实时日志流跟踪（SSE/流式分块）；支持一键导出当前查询结果（JSONL / CSV，开启 `parquet-export` 时支持下载 Parquet）；
6. **查询诊断与节点状态页**：在结果栏展示单次查询耗时、命中/裁剪 Part 与 Block 数量、实际读取字节数（直观验证 7 层裁剪效果）；提供轻量只读节点状态页展示分区、各层 Part 数量、实时主存储压缩比与磁盘占用。

#### HTTP 查询与 UI 接口清单（兼容 VictoriaLogs 路径习惯）

| 接口路径 | 方法 | 用途 |
|---|---|---|
| `/select` | `GET` | 内嵌 Web UI 静态资源（自动协商 `br` / `gzip` 与长缓存头）。`/ui`、`/select/ui` 仍返回同一页面 |
| `/select/logsql/query` | `GET/POST` | 执行 LogsQL 查询，流式返回 NDJSON 结果（响应头附带裁剪统计） |
| `/select/logsql/hits` | `GET/POST` | 返回按时间桶分段的日志命中计数，驱动直方图。带 `field` 时按该字段分组 |
| `/select/tenant_ids` | `GET/POST` | 列出指定时间范围内已有日志的租户。必须不带 `AccountID`，或该头为空 |
| `/select/logsql/stats_query` | `GET/POST` | 执行瞬时 `stats` 聚合查询，返回表格/聚合指标 |
| `/select/logsql/stats_query_range` | `GET/POST` | 执行时间步进范围聚合查询，驱动折线/柱状图 |
| `/select/logsql/field_names` | `GET/POST` | 查询当前过滤范围内的全部字段名及基数估计（自动补全 & 侧边栏） |
| `/select/logsql/field_values` | `GET/POST` | 查询指定字段的 Top-K 值分布（侧边栏 Facets） |
| `/select/logsql/streams` | `GET/POST` | 列出匹配的 Stream 标签集及行数（排查高基数 Stream） |
| `/select/logsql/tail` | `GET/POST` | 实时日志流跟踪（Live Tail，支持连接断开即取消） |
| `/api/v1/status` | `GET` | 节点只读概览（分区数、Part 分层统计、主存储压缩比、WAL 状态） |

---

## 8. Parquet 按需导出与 V2 / V3 演进架构预留

### 8.1 V1 按需导出 Parquet（独立 Feature）

- 通过 Cargo Feature `--features parquet-export` 可选编译，**保证核心单机二进制不受 Arrow/Parquet 依赖体积拖累**；
- 提供 CLI（`sflogs export --from ... --to ... --query ... --out dump.parquet`）及异步 HTTP 导出接口；
- **受控 Schema 映射（防外部系统 Schema 爆炸）**：
  - 固定核心列：`_time`（Parquet `TIMESTAMP(MICROS, UTC)` 保跨引擎最大兼容性）、`_time_ns`（`INT64` 保留纳秒原值）、`_stream`（`STRING`）、`_msg`（`STRING`）；
  - 可配置提升列（如 `host`、`app`、`env`、`level`、`status`、`trace_id`）→ 独立物理列；
  - 其余动态长尾字段 → 统一收入 `_extra_json`（`STRING`），避免导出给 Doris / Spark / DuckDB 时出现数千稀疏列；
  - Parquet 写入采用 `_stream + _time` 排序、时间戳列 `DELTA_BINARY_PACKED`（关闭字典）、其余列按需字典 + `zstd(3)`。

### 8.2 V1 提前预留的 5 个核心 Trait 边界（面向 V2 与 V3）

为保证 **V1 单机 → V2 分布式集群 → V3 存算分离** 全程平滑演进、不推翻重写核心引擎，V1 编码阶段强制隔离以下接口：

```rust
/// 1. 查询执行节点抽象（V1: 本地直接执行；V2: RemoteStorageClient RPC 下推 + 流式归并）
pub trait QueryNodeExecutor: Send + Sync {
    fn execute_plan(
        &self,
        plan: &SubQueryPlan,          // 支持下推 Filter、Projection、PartialStats、TopK
        ctx: &QueryContext,
    ) -> Result<BatchStream>;         // 流式产出 ColumnBatch 或 PartialAggState
}

/// 2. 分区与 Part 目录抽象（V1/V2: 本地 parts.json；V3: 共享事务元数据 / Manifest）
pub trait Catalog: Send + Sync {
    fn snapshot(&self, range: TimeRange) -> Result<Arc<CatalogSnapshot>>;
    fn commit_part(&self, partition: DayKey, added: Vec<PartMeta>, removed: Vec<PartId>) -> Result<()>;
}

/// 3. 不可变 Part 扫描抽象（V1/V2: NativePartReader；V3: ParquetS3PartReader + SidecarIndex）
pub trait PartScanner: Send + Sync {
    fn prune_blocks(&self, predicate: &PushdownPredicate) -> Result<Vec<BlockLocator>>;
    fn scan_block(&self, loc: &BlockLocator, projection: &[ColumnName]) -> Result<ColumnBatch>;
}

/// 4. 字节区间读取抽象（V1/V2: pread 本地文件；V3: S3 Range GET 合并 + NVMe 缓存）
pub trait RangeReader: Send + Sync {
    fn read_exact_at(&self, offset: u64, len: usize) -> Result<Bytes>;
    fn read_vectored_ranges(&self, ranges: &[(u64, usize)]) -> Result<Vec<Bytes>>;
}

/// 5. Stream 目录抽象（V1/V2: 按天本地 indexdb；V3: 分片远程索引 / 缓存）
pub trait StreamCatalog: Send + Sync {
    fn resolve_streams(&self, matchers: &[StreamMatcher]) -> Result<RoaringTreemap>;
    fn get_stream_labels(&self, id: StreamId) -> Result<Option<StreamLabels>>;
}
```

> **关键设计约定（为 V2 下推铺路）**：V1 的所有聚合算子（`count`、`sum`、`avg`、`min`、`max`、`count_uniq`、`quantile`）从第一天起即按 **两阶段聚合（`Update → PartialState → Merge → Finalize`）** 实现，例如 `avg` 拆为 `(sum, count)`、`count_uniq` 使用可合并基数草图/精确集合，确保 V2 分布式查询无需改造算子即可直接在 Storage 节点完成局部聚合。

---

### 8.3 V2：分布式存算一体集群演进蓝图

**阶段目标**：在不引入 S3 和双存储格式的前提下，**100% 复用 V1 Native Part 存储内核**，解决单机吞吐上限、存储容量横向扩展与节点级高可用（HA）。

```text
                       写入流量                                  LogsQL 查询
                          │                                          │
                          ▼                                          ▼
              ┌───────────────────────┐                  ┌───────────────────────┐
              │  sflogs-ingest (无状态)│                  │  sflogs-select (无状态)│
              │  • 协议解析与归一化     │                  │  • 内置 Web UI (/select)  │
              │  • 按 Stream 一致性路由 │                  │  • 解析并拆分执行计划  │
              │  • 副本扇出(RF=1/2/3)  │                  │  • 并行下推至 Storage │
              │  • 节点故障本地缓冲队列 │                  │  • 流式归并/去重与取消 │
              └──────────┬────────────┘                  └──────────┬────────────┘
                         │ 内部压缩列批流 RPC                        │ 下推 SubQueryPlan
          ┌──────────────┼──────────────┐            ┌──────────────┼──────────────┐
          ▼              ▼              ▼            ▼              ▼              ▼
   ┌─────────────┐┌─────────────┐┌─────────────┐
   │ Storage-1   ││ Storage-2   ││ Storage-N   │   ◀── 同一二进制以 --role=storage 启动
   │ (V1 完整内核)││ (V1 完整内核)││ (V1 完整内核)│       每个节点管理本地盘 Native Parts
   │ Native Part ││ Native Part ││ Native Part │       各自独立 WAL / Compaction / Retention
   └─────────────┘└─────────────┘└─────────────┘
```

#### V2 核心机制设计
- **单二进制多角色部署**：仍为单一 `sflogs` 二进制，通过 `--role=all|ingest|storage|select` 切换，降低运维复杂度；
- **分片与数据局部性**：默认按 `Hash(_stream)` 路由到固定主分片，保证**同一 Stream 的日志仍高度聚集在同一 Storage 节点**，不破坏 V1 字典与 Block 级压缩优势（大流量热点 Stream 支持自动轮询打散）；
- **高可用与副本（Replication）**：
  - `Ingest` 支持配置复制因子 `RF = 1 / 2 / 3`，采用 Quorum 或至少 1 副本确认 + 异步落盘缓冲重传（避免单节点短时抖动阻塞全局写入）；
  - `Select` 查询时优先读取每个 Shard 的健康主副本，主副本不可用时自动切换至从副本，对多副本结果按 `(shard, record_id)` 或副本选择策略避免重复计数；
- **查询下推与流式归并**：`Filter`、`Projection`、`Partial Stats`、`Local Top-K` 全部下推至 Storage 节点本地执行，`Select` 节点只接收极少量中间结果（`PartialAggState` 或裁剪后的 `ColumnBatch`），极大降低跨节点网络带宽；
- **集群发现**：初期支持极简静态节点列表 + 主动健康探活（类似 VictoriaLogs Cluster），进阶支持可选轻量协调后端（Etcd / K8s Endpoints）动态扩缩容。

---

### 8.4 V3：存算分离与开放 Parquet 数据湖演进蓝图

**阶段目标**：在 V2 分布式集群之上进一步解耦计算与存储，实现**冷数据对象存储大幅降本、多计算组弹性扩缩容/隔离、以及跨引擎开放数据湖共享**。

```text
热写入路径（有状态 Ingester，复用 V1/V2 Native Part）：
  Ingest → WAL → Memtable → 本地热 Native Part（毫秒级低延迟热查）
                                    │ 后台 Seal / Compact Worker
                                    ▼
                        按 _stream + _time 排序转码
                        标准 Parquet (Delta + Dict + Zstd) + 可选 Sidecar Token Bloom (.bf)
                                    │ 上传不可变大对象至 S3 / MinIO / OSS
                                    ▼
                        共享事务元数据服务（PG / Etcd）提交 FileMeta 代次
                        + 发布外部系统一致快照 Manifest（未来可选演进 Iceberg）

冷热联合查询路径（无状态弹性 Querier 计算组）：
  LogsQL → Querier 合并查询 [热 Ingester（RPC 下推）] + [冷 S3 Parquet]
                └─ 冷查询：FileMeta 裁剪 → Footer / Sidecar 缓存 → Range GET 合并（16KiB gap / 16MiB span）
                     → 本地 NVMe 分层缓存 → 零拷贝映射为统一 ColumnBatch → 复用同一套 LogsQL 执行器

外部开放生态（零锁定直接读取）：
  Doris / Spark / DuckDB / Trino ──► 通过 S3 Manifest 直接扫描标准 Parquet，无需安装 sflogs
```

#### V3 核心新增能力（完全建立在 V1/V2 预留 Trait 之上）
- **冷热分层存储**：热层继续享受 Native Part 的极速写入与 15:1~20:1 压缩；超过热窗口的数据封存为标准 Parquet 上云，本地盘从“持久化主存”退化为“热缓冲 + NVMe 缓存”；
- **元数据与一致性**：实现 V1 预留的 `Catalog` Trait（对接 PostgreSQL/分布式事务 KV），提供快照隔离、原子 Compaction 替换与延迟 GC，同时生成不可变外部 Manifest 解决外部系统直接 LIST S3 读到 Compaction 重复文件的问题；
- **弹性计算组**：`Querier` 彻底无状态，支持按租户/业务线拆分独立计算组（如大屏告警组与离线排障组物理隔离），高峰期秒级扩容。

---

## 9. Rust 工程结构、并发模型与可观测性

### 9.1 Cargo Workspace 模块拆分

```text
sflogs/
├── Cargo.toml                  # Workspace 定义，统一依赖版本与 LTO Release Profile
├── crates/
│   ├── sf-types/               # 基础类型：Timestamp、StreamId、LogRecord、ColumnBatch、Error
│   ├── sf-codec/               # 纯算法无 IO：Varint、ZigZag、Delta-of-Delta、BitPack、Dict、zstd、CRC32C
│   ├── sf-index/               # 自适应 Split-Block Bloom、按天 indexdb mergeset 倒排索引
│   ├── sf-format/              # Native Part 磁盘格式读写、Block Builder、级联编码选择器、Golden Tests
│   ├── sf-wal/                 # 4 级可配置 WAL、Group Commit、分段截断与崩溃恢复
│   ├── sf-storage/             # Partition Manager、parts.json 原子发布、Compaction、Retention、内存/IO 治理
│   ├── sf-ingest/              # JSON Lines / Loki / OTLP / ES bulk 解析归一化、Stream 提取与基数防护
│   ├── sf-query/               # LogsQL Lexer/Parser、AST、Pruner、向量化执行器与 15 个管道算子
│   ├── sf-ui/                  # [Default Feature: ui] 内嵌预压缩 Web UI 静态资源路由（类 vmui）
│   ├── sf-export/              # [Optional Feature] 标准 Parquet 导出器与受控 Schema 映射
│   └── sf-server/              # 二进制入口、HTTP API、CLI、配置加载、Prometheus Metrics、优雅退出
├── ui/                         # 轻量前端源码（Vite + TypeScript，构建产物内嵌至 sf-ui）
├── benches/                    # Criterion 微基准 + 端到端压测与压缩率对比套件
└── docs/
    └── architecture.md         # 本文档
```

### 9.2 线程与异步运行时隔离

**严格禁止在 Tokio Async Worker 线程中执行重 CPU 或阻塞磁盘 IO**：
- **Tokio Runtime**：仅承担 HTTP 连接、请求解析、流式响应发送与优雅关机；
- **Ingest / Flush Pool**：有界线程组，负责日志归一化、WAL 组提交与 Memtable 排序落盘；
- **Compaction Pool**：低优先级有界线程组 + IO 带宽限流，避免后台合并抢占 CPU/磁盘；
- **Query Compute Pool**：独立 CPU 工作池（默认核数），通过 `rayon` 或专用任务队列执行解压、Bloom 过滤与向量化计算，并在每个 Block 边界检查 `CancellationToken`。

### 9.3 关键可观测性指标（`/metrics` Prometheus 格式）

| 类别 | 核心指标 | 用途 |
|---|---|---|
| **写入与背压** | `sf_ingest_rows_total`, `sf_ingest_bytes_total`, `sf_ingest_rejected_total{reason}`, `sf_wal_fsync_duration_seconds` | 监控吞吐、WAL 组提交延迟与 429 限流 |
| **存储与压缩** | `sf_storage_parts{tier="mem\|small\|big"}`, `sf_storage_raw_bytes`, `sf_storage_disk_bytes{component="values\|ts\|bloom\|indexdb\|wal"}` | 实时观测各分项压缩比与小 Part 积压 |
| **合并与清理** | `sf_compaction_duration_seconds`, `sf_compaction_bytes_written_total`, `sf_retention_deleted_partitions_total` | 监控写放大与合并积压 |
| **查询与裁剪** | `sf_query_duration_seconds`, `sf_query_pruned_blocks_total{stage="time\|stream\|minmax\|bloom"}`, `sf_query_bytes_read_total`, `sf_query_bloom_false_positive_ratio` | 验证各层裁剪率与自适应 Bloom 收益 |
| **资源** | `sf_memory_budget_used_bytes{pool="ingest\|query\|cache"}`, `sf_indexdb_streams_total` | 及时发现内存水位与 Stream 基数异常 |

---

## 10. 测试验证体系与开发里程碑

### 10.1 正确性与鲁棒性测试矩阵

1. **Golden Files 兼容测试**：固定输入数据集生成的 Native Part 二进制文件纳入仓库测试，确保任何重构与版本迭代后依然能位级一致解码；
2. **故障与崩溃注入**：自动化 `SIGKILL` 测试循环（写入 + Flush + Compaction 并发进行中随机杀进程），验证重启后已确认 WAL 数据 **0 丢失、0 重复、0 孤儿残留**；
3. **异常时间与脏数据测试**：乱序时间戳、时钟回拨、重复纳秒时间、跨午夜边界、超宽 JSON、字段类型突变、非 UTF-8 字节、空消息；
4. **损坏与截断注入**：对 `.bin` 数据块、WAL 尾部、`parts.json` 随机翻转字节或截断，验证 CRC32C 精确报错而非 panic 或返回错误数据。

### 10.2 多形态日志压缩与性能基准集

所有压缩与性能对比均需在同一硬件环境、与同基线版本 VictoriaLogs 对比，并**按以下 6 类数据集独立公布结果**：
1. Kubernetes 容器结构化 JSON 日志（低中基数标签 + 中等字段宽度）；
2. Nginx / Ingress 访问日志（高重复 URL 模板 + 状态码 + 延迟数值）；
3. 应用错误日志与多行 Java/Go/Rust Stacktrace；
4. 高基数分布式追踪日志（大量随机 `trace_id` / `span_id` / `user_id`）；
5. 突发流量 + 随机毫秒/微秒抖动时间戳数据集（验证时间列真实编码收益）；
6. 高熵/已压缩 Payload 混合日志（验证字典退出与 Bloom 熔断保护，不发生负压缩）。

每组基准均记录：`原始字节`、`主存储字节（分项拆解）`、`主存储压缩比`、`写入吞吐 (MB/s & rows/s)`、`写放大`、`热/冷查询 P50/P95/P99`、`查询读取字节`、`峰值 RSS`。

### 10.3 分阶段里程碑路线图

| 里程碑 | 核心交付 | 退出验收标准（Exit Criteria） |
|---|---|---|
| **M0：基准与格式冻结** | Workspace 骨架、`sf-types`、`sf-codec`、基准数据生成器、VictoriaLogs 同机基线报告 | 6 类基准集就绪；所有列编码单元测试与 micro-benchmark 达标；二进制格式规范定稿 |
| **M1：单机最小闭环** | JSON Lines 写入、分片 Memtable、Native Part 读写、`parts.json` 发布、基础时间/Stream/关键词查询 | 端到端写入并查回精确一致；Golden Files 通过；主存储压缩比初步达到 **≥ 10:1** |
| **M2：可靠性与索引完备** | 4 级 WAL + Group Commit + 崩溃恢复、按天 `indexdb`、自适应 Bloom、三级 Compaction + Retention | 随机 `kill -9` 压测连续 100 轮零数据异常；按天删除 O(1)；合并后压缩比显著提升 |
| **M3：LogsQL、基础 Web UI 与 20:1 冲刺** | 自研向量化执行器补齐 15 个核心管道算子、Loki/OTLP 接入、内置 Web UI MVP（`/select` 查询栏/直方图/Group-by-Stream/Table 视图）、编码精细调优与内存/IO 背压治理 | 标准结构化基准集压缩比冲击 **15:1 ~ 20:1**；含 UI 核心单二进制 ≤ 15 MiB；空载 RSS ≤ 15 MiB；P95 查询延迟达标 |
| **M4（V1 收官）：UI 增强、Parquet 导出与生产打磨** | Web UI 补齐字段/Stream Facets、Live Tail、Stats 图表与节点状态页；`sf-export`（Parquet 受控导出）；Prometheus Metrics；72h 混压稳定性验证 | 导出 Parquet 通过 DuckDB 与 Spark/Doris 双引擎校验；浏览器开箱查询与 Live Tail 稳定无泄漏 |
| **M5（V2）：分布式存算一体集群** | 单二进制多角色（`ingest` / `storage` / `select`）、Stream 一致性分片、多副本复制与故障缓冲、两阶段查询下推与流式归并 | 3+ 节点集群线性扩展写入与查询；单 Storage 节点宕机下写入不中断、查询不降级（RF≥2） |
| **M6（V3）：存算分离（S3 + Parquet）** | 实现远端 `Catalog` / `ParquetS3PartReader` / `RangeReader` + Sidecar Index + 事务元数据与外部 Manifest + 无状态弹性计算组 | 热数据本地低延迟写入，冷数据 S3 Parquet 可独立扩容查询计算组，并被 Doris/Spark/DuckDB 直接一致读取 |
