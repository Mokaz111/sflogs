use crate::execute::{QueryContext, QueryNodeExecutor, materialize};
use crate::live::{field_counts, matches, render_event, snapshot_rows};
use crate::{App, http};
use anyhow::Result;
use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use sf_ingest::parse_timestamp;
use sf_query::{Pipe, Query as Plan, apply_pipes, render_fields};
use sf_types::TenantId;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

type Failure = (StatusCode, String);

fn parse_plan(url: &http::Params, body: &Bytes) -> Result<(Plan, http::Params), Failure> {
    let form: http::Params = serde_urlencoded::from_bytes(body).map_err(http::bad)?;
    let mut plan = Plan::parse(
        form.query
            .clone()
            .or(url.query.clone())
            .as_deref()
            .unwrap_or("*"),
        http::now(),
    )
    .map_err(http::bad)?;
    if let Some(start) = form.start.clone().or(url.start.clone()) {
        plan.range.start = plan
            .range
            .start
            .max(parse_timestamp(&start).map_err(http::bad)?);
    }
    if let Some(end) = form.end.clone().or(url.end.clone()) {
        plan.range.end = plan
            .range
            .end
            .min(parse_timestamp(&end).map_err(http::bad)?);
    }
    Ok((plan, form))
}

async fn load_rows(
    app: App,
    tenant: TenantId,
    mut plan: Plan,
) -> Result<Vec<sf_query::Row>, Failure> {
    plan.pipes.clear();
    plan.limit = None;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let pool = app.query.clone();
    pool.submit(move || {
        let _ = tx.send(snapshot_rows(&app, tenant, &plan));
    })
    .map_err(http::busy)?;
    rx.await
        .map_err(|_| http::busy(()))?
        .map_err(http::internal)
}

pub async fn field_names(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, _) = parse_plan(&url, &body)?;
    let rows = load_rows(app, tenant, plan).await?;
    let (names, _) = field_counts(&rows);
    let values: Vec<_> = names
        .into_iter()
        .map(|(name, hits)| serde_json::json!({"name": name, "hits": hits}))
        .collect();
    Ok(axum::Json(serde_json::json!({ "values": values })).into_response())
}

pub async fn field_values(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, form) = parse_plan(&url, &body)?;
    let field = form
        .field
        .clone()
        .or(url.field.clone())
        .ok_or_else(|| http::bad("missing field"))?;
    let limit = form.limit.or(url.limit).unwrap_or(20);
    let rows = load_rows(app, tenant, plan).await?;
    let (_, values) = field_counts(&rows);
    let mut items: Vec<_> = values
        .get(&field)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .collect();
    items.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    items.truncate(limit);
    let values: Vec<_> = items
        .into_iter()
        .map(|(value, hits)| serde_json::json!({"value": value, "hits": hits}))
        .collect();
    Ok(axum::Json(serde_json::json!({ "values": values })).into_response())
}

pub async fn streams(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, _) = parse_plan(&url, &body)?;
    let rows = load_rows(app, tenant, plan).await?;
    let mut counts = BTreeMap::<String, u64>::new();
    for row in rows {
        *counts
            .entry(sf_types::canonical_stream(&row.labels))
            .or_default() += 1;
    }
    let values: Vec<_> = counts
        .into_iter()
        .map(|(stream, hits)| serde_json::json!({"stream": stream, "hits": hits}))
        .collect();
    Ok(axum::Json(serde_json::json!({ "values": values })).into_response())
}

pub async fn stats_query(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, _) = parse_plan(&url, &body)?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.query
        .submit(move || {
            let ctx = QueryContext {
                tenant,
                deadline: Instant::now() + Duration::from_secs(30),
                cancelled: &|| false,
            };
            let result = app
                .storage
                .execute_plan(&plan, &ctx)
                .and_then(|stream| materialize(stream, &plan));
            let _ = tx.send(result);
        })
        .map_err(http::busy)?;
    let rows = rx
        .await
        .map_err(|_| http::busy(()))?
        .map_err(http::internal)?;
    let mut out = Vec::new();
    for row in rows {
        out.extend(render_fields(row.time, &row.labels, &row.fields).map_err(http::internal)?);
    }
    Ok(([("content-type", "application/x-ndjson")], out).into_response())
}

pub async fn stats_query_range(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, form) = parse_plan(&url, &body)?;
    let step =
        http::parse_step(form.step.or(url.step).as_deref().unwrap_or("1m")).map_err(http::bad)?;
    let pipes = plan.pipes.clone();
    let rows = load_rows(app.clone(), tenant, plan).await?;
    let has_stats = pipes.iter().any(|pipe| matches!(pipe, Pipe::Stats { .. }));
    if !has_stats {
        let mut buckets = BTreeMap::<i64, u64>::new();
        for row in rows {
            *buckets.entry(row.time.div_euclid(step) * step).or_default() += 1;
        }
        let values: Vec<_> = buckets
            .into_iter()
            .map(|(start, count)| serde_json::json!({"start": start.to_string(), "count": count}))
            .collect();
        return Ok(axum::Json(serde_json::json!({ "values": values })).into_response());
    }
    let mut grouped = BTreeMap::<i64, Vec<sf_query::Row>>::new();
    for row in rows {
        grouped
            .entry(row.time.div_euclid(step) * step)
            .or_default()
            .push(row);
    }
    let mut out = Vec::new();
    for (start, bucket) in grouped {
        let stats = apply_pipes(bucket, &pipes).map_err(http::internal)?;
        for mut row in stats {
            row.time = start;
            row.fields.insert(
                "_time".into(),
                sf_types::ScalarValue::Utf8(start.to_string()),
            );
            out.extend(render_fields(row.time, &row.labels, &row.fields).map_err(http::internal)?);
        }
    }
    Ok(([("content-type", "application/x-ndjson")], out).into_response())
}

pub async fn tail(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, _) = parse_plan(&url, &body)?;
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let live = app.live.clone();
    std::thread::Builder::new()
        .name("tail".into())
        .spawn(move || {
            // Short snapshot of the bounded ring, then follow by sequence.
            // A pure time cursor cannot distinguish same-nanosecond rows.
            let start = live.lock().unwrap().latest(tenant).saturating_sub(128);
            let mut seq = start;
            while !tx.is_closed() {
                let events = live.lock().unwrap().after(tenant, seq);
                for event in events {
                    seq = event.seq;
                    if !matches(&plan, &event.row) {
                        continue;
                    }
                    match render_event(&event) {
                        Ok(line) => {
                            if tx.blocking_send(Ok(line.into())).is_err() {
                                return;
                            }
                        }
                        Err(error) => {
                            let _ = tx.blocking_send(Err(std::io::Error::other(error)));
                            return;
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        })
        .map_err(|error| http::internal(error.into()))?;
    Ok((
        [("content-type", "application/x-ndjson")],
        Body::from_stream(ReceiverStream::new(rx)),
    )
        .into_response())
}

pub async fn status(State(app): State<App>) -> impl IntoResponse {
    let overview = app.storage.overview();
    axum::Json(serde_json::json!({
        "partitions": overview.partitions,
        "memory_parts": overview.memory_parts,
        "disk_parts": overview.disk_parts,
        "small_parts": overview.small_parts,
        "big_parts": overview.big_parts,
        "raw_bytes": overview.raw_bytes,
        "disk_bytes": overview.disk_bytes,
        "compression_ratio": if overview.disk_bytes == 0 { 0.0 } else { overview.raw_bytes as f64 / overview.disk_bytes as f64 },
        "streams": overview.streams,
        "wal_lsn": overview.wal_lsn,
        "ingest_memory": overview.ingest_memory,
        "ingest_budget": overview.ingest_budget,
        "tenants": overview.tenants,
    }))
}

pub async fn metrics(State(app): State<App>) -> impl IntoResponse {
    (
        [("content-type", "text/plain; version=0.0.4")],
        app.metrics.render(&app.storage.overview()),
    )
}

pub async fn export(
    State(app): State<App>,
    Query(url): Query<http::Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = http::parse_tenant(&headers)?;
    let (plan, form) = parse_plan(&url, &body)?;
    let format = form
        .format
        .clone()
        .or(url.format.clone())
        .unwrap_or_else(|| "jsonl".into());
    let rows = load_rows(app, tenant, plan).await?;
    match format.as_str() {
        "jsonl" => {
            let mut out = Vec::new();
            for row in rows {
                out.extend(
                    render_fields(row.time, &row.labels, &row.fields).map_err(http::internal)?,
                );
            }
            Ok(([("content-type", "application/x-ndjson")], out).into_response())
        }
        "csv" => {
            let mut out = String::from("_time,_stream,_msg\n");
            for row in rows {
                let msg = match row.fields.get("_msg") {
                    Some(sf_types::ScalarValue::Utf8(text)) => text.replace('"', "\"\""),
                    _ => String::new(),
                };
                out.push_str(&format!(
                    "{},\"{}\",\"{}\"\n",
                    row.time,
                    sf_types::canonical_stream(&row.labels).replace('"', "\"\""),
                    msg
                ));
            }
            Ok(([("content-type", "text/csv")], out).into_response())
        }
        "parquet" => {
            #[cfg(feature = "parquet-export")]
            {
                let dir = tempfile_path()?;
                sf_export::write_parquet(&dir, rows).map_err(http::internal)?;
                let bytes = std::fs::read(&dir).map_err(|error| http::internal(error.into()))?;
                let _ = std::fs::remove_file(&dir);
                Ok(([("content-type", "application/vnd.apache.parquet")], bytes).into_response())
            }
            #[cfg(not(feature = "parquet-export"))]
            {
                let _ = rows;
                Err(http::bad("rebuild with --features parquet-export"))
            }
        }
        other => Err(http::bad(format!("unsupported export format {other}"))),
    }
}

#[cfg(feature = "parquet-export")]
fn tempfile_path() -> Result<std::path::PathBuf, Failure> {
    let path = std::env::temp_dir().join(format!(
        "sflogs-export-{}.parquet",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    Ok(path)
}
