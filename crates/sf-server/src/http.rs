use crate::{
    App,
    execute::{QueryContext, QueryNodeExecutor},
};
use anyhow::Result;
use axum::{
    body::{Body, Bytes},
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use sf_ingest::{parse_json_lines, parse_timestamp};
use sf_query::{Query as Plan, render_row};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

type Failure = (StatusCode, String);
type Output = Result<Bytes, std::io::Error>;

fn busy(_: ()) -> Failure {
    (StatusCode::TOO_MANY_REQUESTS, "worker queue full".into())
}
fn bad(e: impl std::fmt::Display) -> Failure {
    (StatusCode::BAD_REQUEST, format!("{e:#}"))
}
fn internal(e: anyhow::Error) -> Failure {
    eprintln!("storage error: {e:#}");
    (StatusCode::INTERNAL_SERVER_ERROR, "storage error".into())
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

pub fn fields(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

#[derive(Deserialize)]
pub struct InsertParams {
    #[serde(rename = "_stream_fields")]
    stream_fields: Option<String>,
}

pub async fn insert(
    State(app): State<App>,
    Query(params): Query<InsertParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let received = now();
    let stream_fields = params
        .stream_fields
        .as_deref()
        .or(headers
            .get("_stream_fields")
            .map(|v| v.to_str())
            .transpose()
            .map_err(bad)?)
        .map(fields)
        .unwrap_or(app.stream_fields);
    app.ingest
        .run(move || {
            let rows = parse_json_lines(&body, &stream_fields, received).map_err(bad)?;
            if app.storage.insert(rows).map_err(internal)? {
                app.storage.freeze().map_err(internal)?;
            }
            Ok(StatusCode::NO_CONTENT)
        })
        .await
        .map_err(busy)?
}

pub async fn flush(State(app): State<App>) -> Result<StatusCode, Failure> {
    app.ingest
        .run(move || app.storage.flush())
        .await
        .map_err(busy)?
        .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn compact(State(app): State<App>) -> Result<StatusCode, Failure> {
    app.ingest
        .run(move || app.storage.compact())
        .await
        .map_err(busy)?
        .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
pub struct Params {
    query: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<usize>,
}

fn stream(app: &App, plan: Plan, tx: &mpsc::Sender<Output>) -> Result<()> {
    let ctx = QueryContext {
        deadline: Instant::now() + Duration::from_secs(30),
        cancelled: &|| tx.is_closed(),
    };
    let mut remaining = plan.limit.unwrap_or(usize::MAX);
    if remaining == 0 {
        return Ok(());
    }
    let mut buf = Vec::new();
    'scan: for item in app.storage.execute_plan(&plan, &ctx)? {
        let (batch, labels) = item?;
        let indices = batch.selection.as_deref();
        for index in 0..indices.map_or(batch.num_rows, <[u32]>::len) {
            let row = indices.map_or(index, |v| v[index] as usize);
            buf.extend(render_row(&batch, row, &labels)?);
            if buf.len() >= 65536
                && tx
                    .blocking_send(Ok(std::mem::take(&mut buf).into()))
                    .is_err()
            {
                return Ok(());
            }
            remaining -= 1;
            if remaining == 0 {
                break 'scan;
            }
        }
    }
    if !buf.is_empty() {
        let _ = tx.blocking_send(Ok(buf.into()));
    }
    Ok(())
}

pub async fn query(
    State(app): State<App>,
    Query(url): Query<Params>,
    body: Bytes,
) -> Result<Response, Failure> {
    let form: Params = serde_urlencoded::from_bytes(&body).map_err(bad)?;
    let mut plan =
        Plan::parse(form.query.or(url.query).as_deref().unwrap_or("*"), now()).map_err(bad)?;
    if let Some(start) = form.start.or(url.start) {
        plan.range.start = plan.range.start.max(parse_timestamp(&start).map_err(bad)?);
    }
    if let Some(end) = form.end.or(url.end) {
        plan.range.end = plan.range.end.min(parse_timestamp(&end).map_err(bad)?);
    }
    if let Some(limit) = form.limit.or(url.limit) {
        plan.limit = Some(plan.limit.unwrap_or(usize::MAX).min(limit));
    }
    if plan.range.start > plan.range.end {
        return Err(bad("empty time range"));
    }
    let (tx, mut rx) = mpsc::channel(4);
    let pool = app.query.clone();
    pool.submit(move || {
        if let Err(error) = stream(&app, plan, &tx) {
            let _ = tx.blocking_send(Err(std::io::Error::other(error)));
        }
    })
    .map_err(busy)?;
    // Report pre-stream errors with an HTTP error; late errors abort the
    // response rather than appending a fake log record to a partial result.
    let body = match rx.recv().await {
        Some(Err(e)) => return Err(internal(e.into())),
        None => Body::empty(),
        Some(Ok(first)) => {
            use tokio_stream::StreamExt;
            Body::from_stream(tokio_stream::once(Ok(first)).chain(ReceiverStream::new(rx)))
        }
    };
    Ok(([("content-type", "application/x-ndjson")], body).into_response())
}
