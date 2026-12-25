//! HTTP workers handle transport only; bounded ingest and scan pools handle
//! parsing, storage and serialization. One timer owns periodic flushing.
#![forbid(unsafe_code)]

mod execute;
mod http;
mod http_m4;
mod live;
mod metrics;
mod pool;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    routing::{get, post},
};
use pool::Pool;
use sf_storage::{Storage, WalMode};
use std::{
    collections::VecDeque,
    env,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Debug)]
pub struct QueryStats {
    pub id: String,
    pub rows: u64,
    pub elapsed_ms: u64,
}

#[derive(Clone)]
struct App {
    storage: Arc<Storage>,
    stream_fields: Vec<String>,
    ingest: Pool,
    query: Pool,
    next_query: Arc<std::sync::atomic::AtomicU64>,
    stats: Arc<Mutex<VecDeque<QueryStats>>>,
    live: live::SharedLive,
    metrics: Arc<metrics::Metrics>,
}

impl App {
    fn next_query_id(&self) -> String {
        self.next_query
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .to_string()
    }

    fn remember(&self, stats: QueryStats) {
        let mut guard = self.stats.lock().unwrap();
        guard.push_back(stats);
        while guard.len() > 128 {
            guard.pop_front();
        }
    }

    fn lookup(&self, id: &str) -> Option<QueryStats> {
        self.stats
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|stats| stats.id == id)
            .cloned()
    }
}

fn router(app: App) -> Router {
    let router = Router::new()
        .route("/health", get(|| async { "ok\n" }))
        .route("/insert/jsonline", post(http::insert))
        .route("/insert/loki/api/v1/push", post(http::insert_loki))
        .route("/loki/api/v1/push", post(http::insert_loki))
        .route("/insert/opentelemetry/v1/logs", post(http::insert_otlp))
        .route("/v1/logs", post(http::insert_otlp))
        .route(
            "/insert/elasticsearch/_bulk",
            post(http::insert_elasticsearch),
        )
        .route(
            "/insert/elasticsearch/_cluster/health",
            get(http::elasticsearch_health),
        )
        .route("/select/logsql/query", get(http::query).post(http::query))
        .route("/select/logsql/hits", get(http::hits).post(http::hits))
        .route(
            "/select/tenant_ids",
            get(http::tenant_ids).post(http::tenant_ids),
        )
        .route("/select/logsql/query_stats", get(http::query_stats))
        .route(
            "/select/logsql/field_names",
            get(http_m4::field_names).post(http_m4::field_names),
        )
        .route(
            "/select/logsql/field_values",
            get(http_m4::field_values).post(http_m4::field_values),
        )
        .route(
            "/select/logsql/streams",
            get(http_m4::streams).post(http_m4::streams),
        )
        .route(
            "/select/logsql/stats_query",
            get(http_m4::stats_query).post(http_m4::stats_query),
        )
        .route(
            "/select/logsql/stats_query_range",
            get(http_m4::stats_query_range).post(http_m4::stats_query_range),
        )
        .route(
            "/select/logsql/tail",
            get(http_m4::tail).post(http_m4::tail),
        )
        .route(
            "/select/logsql/export",
            get(http_m4::export).post(http_m4::export),
        )
        .route("/api/v1/status", get(http_m4::status))
        .route("/metrics", get(http_m4::metrics))
        .route("/internal/force_flush", post(http::flush))
        .route("/internal/compact", post(http::compact))
        .layer(DefaultBodyLimit::max(32 << 20))
        .with_state(app);
    #[cfg(feature = "ui")]
    let router = router.merge(sf_ui::router());
    router
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM listener");
        tokio::select! {
            _ = term.recv() => (),
            _ = tokio::signal::ctrl_c() => (),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.expect("Ctrl-C listener");
}

fn export_cli(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args;
    let mut dir = "sflogs-data".to_owned();
    let mut query = "*".to_owned();
    let mut from = None::<String>;
    let mut to = None::<String>;
    let mut out = "dump.parquet".to_owned();
    let mut format = "parquet".to_owned();
    let mut account = 0u32;
    let mut project = 0u32;
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            println!(
                "sflogs export [--data-dir PATH] [--from TIME] [--to TIME] [--query LOGSQL] [--out PATH] [--format parquet|jsonl|csv] [--account-id N] [--project-id N]"
            );
            return Ok(());
        }
        let value = args
            .next()
            .with_context(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--data-dir" => dir = value,
            "--from" => from = Some(value),
            "--to" => to = Some(value),
            "--query" => query = value,
            "--out" => out = value,
            "--format" => format = value,
            "--account-id" => account = value.parse()?,
            "--project-id" => project = value.parse()?,
            _ => bail!("unknown flag {flag}"),
        }
    }
    let storage = Storage::open(&dir, 1)?;
    let mut plan = sf_query::Query::parse(&query, http::now())?;
    if let Some(start) = from {
        plan.range.start = plan.range.start.max(sf_ingest::parse_timestamp(&start)?);
    }
    if let Some(end) = to {
        plan.range.end = plan.range.end.min(sf_ingest::parse_timestamp(&end)?);
    }
    plan.pipes.clear();
    plan.limit = None;
    let ctx = execute::QueryContext {
        tenant: sf_types::TenantId { account, project },
        deadline: std::time::Instant::now() + Duration::from_secs(30),
        cancelled: &|| false,
    };
    let rows = execute::collect_rows(execute::QueryNodeExecutor::execute_plan(
        &storage, &plan, &ctx,
    )?)?;
    match format.as_str() {
        "jsonl" => {
            let mut bytes = Vec::new();
            for row in &rows {
                bytes.extend(sf_query::render_fields(row.time, &row.labels, &row.fields)?);
            }
            std::fs::write(&out, bytes)?;
        }
        "csv" => {
            let mut text = String::from("_time,_stream,_msg\n");
            for row in &rows {
                let msg = match row.fields.get("_msg") {
                    Some(sf_types::ScalarValue::Utf8(value)) => value.replace('"', "\"\""),
                    _ => String::new(),
                };
                text.push_str(&format!(
                    "{},\"{}\",\"{}\"\n",
                    row.time,
                    sf_types::canonical_stream(&row.labels).replace('"', "\"\""),
                    msg
                ));
            }
            std::fs::write(&out, text)?;
        }
        "parquet" => {
            #[cfg(feature = "parquet-export")]
            {
                sf_export::write_parquet(std::path::Path::new(&out), rows)?;
            }
            #[cfg(not(feature = "parquet-export"))]
            {
                let _ = rows;
                bail!("rebuild with --features parquet-export");
            }
        }
        other => bail!("unsupported export format {other}"),
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    if args.next().as_deref() == Some("export") {
        return export_cli(args);
    }
    let mut args = env::args().skip(1);
    let mut dir = "sflogs-data".to_owned();
    let mut listen = "127.0.0.1:9428".to_owned();
    let mut stream_fields = Vec::new();
    let workers = std::thread::available_parallelism()?.get();
    let mut shards = workers;
    let mut interval = 5u64;
    let mut wal = WalMode::default();
    let mut retention_days = 7u64;
    let mut max_ingest_memory = None::<u64>;
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            println!(
                "sflogs [--listen HOST:PORT] [--data-dir PATH] [--stream-fields app,host] [--shards N] [--flush-interval SECONDS] [--wal none|async|group_commit|sync] [--retention-days N] [--max-ingest-memory BYTES]\nsflogs export [--data-dir PATH] [--from TIME] [--to TIME] [--query LOGSQL] [--out PATH] [--format parquet|jsonl|csv] [--account-id N] [--project-id N]"
            );
            return Ok(());
        }
        let value = args
            .next()
            .with_context(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--data-dir" => dir = value,
            "--listen" => listen = value,
            "--stream-fields" => stream_fields = http::fields(&value),
            "--shards" => shards = value.parse()?,
            "--flush-interval" => interval = value.parse()?,
            "--wal" => wal = value.parse()?,
            "--retention-days" => retention_days = value.parse()?,
            "--max-ingest-memory" => max_ingest_memory = Some(value.parse()?),
            _ => bail!("unknown flag {flag}"),
        }
    }
    ensure!(
        (1..=4096).contains(&shards) && (1..=3600).contains(&interval),
        "invalid shard count or flush interval"
    );
    let storage = Arc::new(Storage::open_with_wal(dir, shards, wal)?);
    storage.set_retention_days(retention_days);
    if let Some(bytes) = max_ingest_memory {
        storage.set_ingest_budget(bytes);
    }
    let (ingest, writers) = Pool::new("ingest", workers)?;
    let (query, readers) = Pool::new("query", workers)?;
    let app = App {
        storage: storage.clone(),
        stream_fields,
        ingest,
        query,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(Mutex::new(VecDeque::new())),
        live: Arc::new(Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    };
    let runtime = tokio::runtime::Runtime::new()?;
    let listener = runtime.block_on(tokio::net::TcpListener::bind(listen))?;
    eprintln!("sflogs listening on {}", listener.local_addr()?);
    let (stop, receiver) = std::sync::mpsc::channel::<()>();
    let background = storage.clone();
    let flusher = std::thread::Builder::new()
        .name("flush".into())
        .spawn(move || {
            let mut tick = 0;
            while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                receiver.recv_timeout(Duration::from_secs(1))
            {
                tick += 1;
                let result = if tick % 60 == 0 {
                    background.maintain()
                } else if tick % interval == 0 {
                    background.flush()
                } else {
                    background.freeze()
                };
                if let Err(error) = result {
                    eprintln!("background flush: {error:#}");
                }
            }
        })?;
    let result = runtime.block_on(async {
        axum::serve(listener, router(app))
            .with_graceful_shutdown(shutdown())
            .await
    });
    drop(stop);
    flusher.join().expect("flush worker");
    // Drain accepted jobs, including writes whose client disconnected.
    readers.join();
    writers.join();
    storage.flush()?;
    Ok(result?)
}
