//! HTTP workers handle transport only; bounded ingest and scan pools handle
//! parsing, storage and serialization. One timer owns periodic flushing.
#![forbid(unsafe_code)]

mod execute;
mod http;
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
use std::{env, sync::Arc, time::Duration};

#[derive(Clone)]
struct App {
    storage: Arc<Storage>,
    stream_fields: Vec<String>,
    ingest: Pool,
    query: Pool,
}

fn router(app: App) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok\n" }))
        .route("/insert/jsonline", post(http::insert))
        .route("/select/logsql/query", get(http::query).post(http::query))
        .route("/internal/force_flush", post(http::flush))
        .route("/internal/compact", post(http::compact))
        .layer(DefaultBodyLimit::max(32 << 20))
        .with_state(app)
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

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let mut dir = "sflogs-data".to_owned();
    let mut listen = "127.0.0.1:9428".to_owned();
    let mut stream_fields = Vec::new();
    let workers = std::thread::available_parallelism()?.get();
    let mut shards = workers;
    let mut interval = 5u64;
    let mut wal = WalMode::default();
    let mut retention_days = 7u64;
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            println!(
                "sflogs [--listen HOST:PORT] [--data-dir PATH] [--stream-fields app,host] [--shards N] [--flush-interval SECONDS] [--wal none|async|group_commit|sync] [--retention-days N]"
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
            _ => bail!("unknown flag {flag}"),
        }
    }
    ensure!(
        (1..=4096).contains(&shards) && (1..=3600).contains(&interval),
        "invalid shard count or flush interval"
    );
    let storage = Arc::new(Storage::open_with_wal(dir, shards, wal)?);
    storage.set_retention_days(retention_days);
    let (ingest, writers) = Pool::new("ingest", workers)?;
    let (query, readers) = Pool::new("query", workers)?;
    let app = App {
        storage: storage.clone(),
        stream_fields,
        ingest,
        query,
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
