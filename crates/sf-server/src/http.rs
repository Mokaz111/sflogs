use crate::{
    App, QueryStats,
    execute::{QueryContext, QueryNodeExecutor, count_hits, count_hits_by_field, materialize},
};
use anyhow::Result;
use axum::{
    body::{Body, Bytes},
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use sf_ingest::{
    FieldMap, parse_elasticsearch_bulk, parse_json_lines_with_map, parse_loki, parse_otlp,
    parse_timestamp,
};
use sf_query::{Query as Plan, render_fields, render_row};
use sf_types::TenantId;
use std::io::Read;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

type Failure = (StatusCode, String);
type Output = Result<Bytes, std::io::Error>;

pub fn busy(_: ()) -> Failure {
    (StatusCode::TOO_MANY_REQUESTS, "worker queue full".into())
}
pub fn bad(e: impl std::fmt::Display) -> Failure {
    (StatusCode::BAD_REQUEST, format!("{e:#}"))
}
pub fn internal(e: anyhow::Error) -> Failure {
    let text = format!("{e:#}");
    if text.contains("ingest memory budget") || text.contains("disk high water mark") {
        return (StatusCode::TOO_MANY_REQUESTS, text);
    }
    eprintln!("storage error: {e:#}");
    (StatusCode::INTERNAL_SERVER_ERROR, "storage error".into())
}
pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

fn parse_id(headers: &HeaderMap, name: &str) -> Result<u32, Failure> {
    let Some(value) = headers.get(name) else {
        return Ok(0);
    };
    let text = value.to_str().map_err(bad)?;
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad(format!("invalid {name}")));
    }
    text.parse::<u32>()
        .map_err(|_| bad(format!("invalid {name}")))
}

pub fn parse_tenant(headers: &HeaderMap) -> Result<TenantId, Failure> {
    Ok(TenantId {
        account: parse_id(headers, "AccountID")?,
        project: parse_id(headers, "ProjectID")?,
    })
}

pub fn fields(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

const MAX_INSERT_BYTES: usize = 32 << 20;

#[derive(Deserialize, Default)]
pub struct InsertParams {
    #[serde(rename = "_stream_fields")]
    stream_fields: Option<String>,
    #[serde(rename = "_msg_field")]
    msg_field: Option<String>,
    #[serde(rename = "_time_field")]
    time_field: Option<String>,
    ignore_fields: Option<String>,
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, Failure> {
    headers
        .get(name)
        .map(|value| value.to_str().map_err(bad))
        .transpose()
}

fn insert_stream_fields(
    app: &App,
    params: &InsertParams,
    headers: &HeaderMap,
) -> Result<Vec<String>, Failure> {
    Ok(params
        .stream_fields
        .as_deref()
        .or(header_text(headers, "_stream_fields")?)
        .or(header_text(headers, "SL-Stream-Fields")?)
        .or(header_text(headers, "VL-Stream-Fields")?)
        .map(fields)
        .unwrap_or_else(|| app.stream_fields.clone()))
}

fn insert_map(params: &InsertParams, headers: &HeaderMap) -> Result<FieldMap, Failure> {
    let pick = |query: &Option<String>,
                header: &str,
                sl: &str,
                vl: &str|
     -> Result<Vec<String>, Failure> {
        Ok(query
            .as_deref()
            .or(header_text(headers, header)?)
            .or(header_text(headers, sl)?)
            .or(header_text(headers, vl)?)
            .map(fields)
            .unwrap_or_default())
    };
    Ok(FieldMap {
        msg_fields: pick(
            &params.msg_field,
            "_msg_field",
            "SL-Msg-Field",
            "VL-Msg-Field",
        )?,
        time_fields: pick(
            &params.time_field,
            "_time_field",
            "SL-Time-Field",
            "VL-Time-Field",
        )?,
        ignore_fields: pick(
            &params.ignore_fields,
            "ignore_fields",
            "SL-Ignore-Fields",
            "VL-Ignore-Fields",
        )?,
    })
}

fn decode_insert_body(headers: &HeaderMap, body: Bytes) -> Result<Bytes, Failure> {
    let encoding = header_text(headers, "content-encoding")?
        .unwrap_or("identity")
        .trim()
        .to_ascii_lowercase();
    let decoded = match encoding.as_str() {
        "" | "identity" => return Ok(body),
        "zstd" => {
            let mut dst = vec![0; MAX_INSERT_BYTES + 1];
            let n = zstd_native::decompress_to_slice(&body, &mut dst).map_err(bad)?;
            dst.truncate(n);
            dst
        }
        "gzip" => {
            let mut decoder =
                flate2::read::GzDecoder::new(body.as_ref()).take((MAX_INSERT_BYTES + 1) as u64);
            let mut dst = Vec::new();
            decoder.read_to_end(&mut dst).map_err(bad)?;
            dst
        }
        other => return Err(bad(format!("unsupported content-encoding {other}"))),
    };
    if decoded.len() > MAX_INSERT_BYTES {
        return Err(bad("decoded insert body exceeds 32 MiB"));
    }
    Ok(Bytes::from(decoded))
}

pub async fn insert(
    State(app): State<App>,
    Query(params): Query<InsertParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let tenant = parse_tenant(&headers)?;
    let received = now();
    let body = decode_insert_body(&headers, body)?;
    let stream_fields = insert_stream_fields(&app, &params, &headers)?;
    let map = insert_map(&params, &headers)?;
    ingest_rows(app, tenant, move || {
        parse_json_lines_with_map(&body, &stream_fields, received, &map)
    })
    .await
}

pub async fn insert_loki(
    State(app): State<App>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let tenant = parse_tenant(&headers)?;
    let received = now();
    let body = decode_insert_body(&headers, body)?;
    ingest_rows(app, tenant, move || parse_loki(&body, received)).await
}

pub async fn insert_otlp(
    State(app): State<App>,
    Query(params): Query<InsertParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let tenant = parse_tenant(&headers)?;
    let received = now();
    let body = decode_insert_body(&headers, body)?;
    let stream_fields = insert_stream_fields(&app, &params, &headers)?;
    ingest_rows(app, tenant, move || {
        parse_otlp(&body, &stream_fields, received)
    })
    .await
}

pub async fn elasticsearch_health() -> impl IntoResponse {
    (
        StatusCode::OK,
        [("content-type", "application/json")],
        r#"{"status":"green"}"#,
    )
}

pub async fn insert_elasticsearch(
    State(app): State<App>,
    Query(params): Query<InsertParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = parse_tenant(&headers)?;
    let received = now();
    let body = decode_insert_body(&headers, body)?;
    let stream_fields = insert_stream_fields(&app, &params, &headers)?;
    let map = insert_map(&params, &headers)?;
    let actions = app
        .ingest
        .run(move || {
            let (rows, actions) =
                parse_elasticsearch_bulk(&body, &stream_fields, received, &map).map_err(bad)?;
            let count = rows.len() as u64;
            let bytes: u64 = rows.iter().map(|row| row.raw_bytes).sum();
            let live_rows = rows.clone();
            if app.storage.insert_tenant(tenant, rows).map_err(|error| {
                app.metrics
                    .ingest_rejected
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                internal(error)
            })? {
                app.storage.freeze().map_err(internal)?;
            }
            app.live.lock().unwrap().push_records(tenant, &live_rows);
            app.metrics
                .ingest_rows
                .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            app.metrics
                .ingest_bytes
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
            Ok(actions)
        })
        .await
        .map_err(busy)??;
    let items = actions
        .iter()
        .map(|action| format!(r#"{{"{action}":{{"status":201}}}}"#))
        .collect::<Vec<_>>()
        .join(",");
    Ok((
        StatusCode::OK,
        [("content-type", "application/json")],
        format!(r#"{{"took":0,"errors":false,"items":[{items}]}}"#),
    )
        .into_response())
}

async fn ingest_rows(
    app: App,
    tenant: TenantId,
    parse: impl FnOnce() -> anyhow::Result<Vec<sf_types::InputRecord>> + Send + 'static,
) -> Result<StatusCode, Failure> {
    app.ingest
        .run(move || {
            let rows = parse().map_err(bad)?;
            let count = rows.len() as u64;
            let bytes: u64 = rows.iter().map(|row| row.raw_bytes).sum();
            let live_rows = rows.clone();
            if app.storage.insert_tenant(tenant, rows).map_err(|error| {
                app.metrics
                    .ingest_rejected
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                internal(error)
            })? {
                app.storage.freeze().map_err(internal)?;
            }
            app.live.lock().unwrap().push_records(tenant, &live_rows);
            app.metrics
                .ingest_rows
                .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            app.metrics
                .ingest_bytes
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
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
    pub query: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub limit: Option<usize>,
    pub step: Option<String>,
    pub id: Option<String>,
    pub field: Option<String>,
    pub format: Option<String>,
}

fn stream(
    app: &App,
    tenant: TenantId,
    plan: Plan,
    tx: &mpsc::Sender<Output>,
    stats: &mut QueryStats,
) -> Result<()> {
    let started = Instant::now();
    let ctx = QueryContext {
        tenant,
        deadline: Instant::now() + Duration::from_secs(30),
        cancelled: &|| tx.is_closed(),
    };
    let mut remaining = plan.limit.unwrap_or(usize::MAX);
    if remaining == 0 {
        stats.elapsed_ms = started.elapsed().as_millis() as u64;
        return Ok(());
    }
    let mut buf = Vec::new();
    let streaming = plan
        .pipes
        .iter()
        .all(|pipe| matches!(pipe, sf_query::Pipe::Limit(_)));
    if !streaming {
        let mut rows = materialize(app.storage.execute_plan(&plan, &ctx)?, &plan)?;
        if let Some(limit) = plan.limit {
            rows.truncate(limit);
        }
        stats.rows = rows.len() as u64;
        for row in rows {
            buf.extend(render_fields(row.time, &row.labels, &row.fields)?);
            if buf.len() >= 65536
                && tx
                    .blocking_send(Ok(std::mem::take(&mut buf).into()))
                    .is_err()
            {
                return Ok(());
            }
        }
    } else {
        'scan: for item in app.storage.execute_plan(&plan, &ctx)? {
            let (batch, labels) = item?;
            let indices = batch.selection.as_deref();
            for index in 0..indices.map_or(batch.num_rows, <[u32]>::len) {
                let row = indices.map_or(index, |v| v[index] as usize);
                buf.extend(render_row(&batch, row, &labels[&batch.stream_ids[row]])?);
                if buf.len() >= 65536
                    && tx
                        .blocking_send(Ok(std::mem::take(&mut buf).into()))
                        .is_err()
                {
                    return Ok(());
                }
                remaining -= 1;
                stats.rows += 1;
                if remaining == 0 {
                    break 'scan;
                }
            }
        }
    }
    if !buf.is_empty() {
        let _ = tx.blocking_send(Ok(buf.into()));
    }
    stats.elapsed_ms = started.elapsed().as_millis() as u64;
    Ok(())
}

pub async fn query(
    State(app): State<App>,
    Query(url): Query<Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = parse_tenant(&headers)?;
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
    let query_id = app.next_query_id();
    let (tx, mut rx) = mpsc::channel(4);
    let pool = app.query.clone();
    let stats_app = app.clone();
    let stats_id = query_id.clone();
    pool.submit(move || {
        let mut stats = QueryStats {
            id: stats_id.clone(),
            rows: 0,
            elapsed_ms: 0,
        };
        if let Err(error) = stream(&app, tenant, plan, &tx, &mut stats) {
            let _ = tx.blocking_send(Err(std::io::Error::other(error)));
        }
        stats_app.remember(stats.clone());
        stats_app
            .metrics
            .query_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        stats_app.metrics.query_nanos.fetch_add(
            stats.elapsed_ms.saturating_mul(1_000_000),
            std::sync::atomic::Ordering::Relaxed,
        );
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
    Ok((
        [
            ("content-type", "application/x-ndjson"),
            ("x-query-id", query_id.as_str()),
        ],
        body,
    )
        .into_response())
}

pub async fn hits(
    State(app): State<App>,
    Query(url): Query<Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let tenant = parse_tenant(&headers)?;
    let form: Params = serde_urlencoded::from_bytes(&body).map_err(bad)?;
    let mut plan =
        Plan::parse(form.query.or(url.query).as_deref().unwrap_or("*"), now()).map_err(bad)?;
    plan.pipes.clear();
    plan.limit = None;
    if let Some(start) = form.start.or(url.start) {
        plan.range.start = plan.range.start.max(parse_timestamp(&start).map_err(bad)?);
    }
    if let Some(end) = form.end.or(url.end) {
        plan.range.end = plan.range.end.min(parse_timestamp(&end).map_err(bad)?);
    }
    let step = parse_step(form.step.or(url.step).as_deref().unwrap_or("1m")).map_err(bad)?;
    let field = form.field.clone().or(url.field.clone()).unwrap_or_default();
    let pool = app.query.clone();
    if field.is_empty() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        pool.submit(move || {
            let ctx = QueryContext {
                tenant,
                deadline: Instant::now() + Duration::from_secs(30),
                cancelled: &|| false,
            };
            let result = app
                .storage
                .execute_plan(&plan, &ctx)
                .and_then(|stream| count_hits(stream, step));
            let _ = tx.send(result);
        })
        .map_err(busy)?;
        let buckets = rx.await.map_err(|_| busy(()))?.map_err(internal)?;
        let hits: Vec<_> = buckets
            .into_iter()
            .map(|(start, count)| serde_json::json!({"start": start.to_string(), "count": count}))
            .collect();
        return Ok(axum::Json(serde_json::json!({ "hits": hits })).into_response());
    }
    let group_field = field.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    pool.submit(move || {
        let ctx = QueryContext {
            tenant,
            deadline: Instant::now() + Duration::from_secs(30),
            cancelled: &|| false,
        };
        let result = app
            .storage
            .execute_plan(&plan, &ctx)
            .and_then(|stream| count_hits_by_field(stream, step, &group_field));
        let _ = tx.send(result);
    })
    .map_err(busy)?;
    let groups = rx.await.map_err(|_| busy(()))?.map_err(internal)?;
    let hits: Vec<_> = groups
        .into_iter()
        .map(|(value, buckets)| {
            let total: u64 = buckets.iter().map(|(_, count)| *count).sum();
            let timestamps: Vec<_> = buckets.iter().map(|(start, _)| start.to_string()).collect();
            let values: Vec<_> = buckets.iter().map(|(_, count)| *count).collect();
            serde_json::json!({
                "fields": { field.clone(): value },
                "timestamps": timestamps,
                "values": values,
                "total": total,
            })
        })
        .collect();
    Ok(axum::Json(serde_json::json!({ "hits": hits })).into_response())
}

pub async fn tenant_ids(
    State(app): State<App>,
    Query(url): Query<Params>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    if headers
        .get("AccountID")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| !value.is_empty())
    {
        return Err(bad("AccountID must be empty"));
    }
    let form: Params = if body.is_empty() {
        Params::default()
    } else {
        serde_urlencoded::from_bytes(&body).map_err(bad)?
    };
    let mut range = sf_types::TimeRange::ALL;
    if let Some(start) = form.start.or(url.start) {
        range.start = parse_timestamp(&start).map_err(bad)?;
    }
    if let Some(end) = form.end.or(url.end) {
        range.end = parse_timestamp(&end).map_err(bad)?;
    }
    if range.start > range.end {
        return Err(bad("empty time range"));
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.query
        .submit(move || {
            let _ = tx.send(app.storage.tenant_ids(range));
        })
        .map_err(busy)?;
    let tenants = rx.await.map_err(|_| busy(()))?.map_err(internal)?;
    let body: Vec<_> = tenants
        .into_iter()
        .map(|tenant| {
            serde_json::json!({
                "account_id": tenant.account,
                "project_id": tenant.project,
            })
        })
        .collect();
    Ok(axum::Json(body).into_response())
}

pub async fn query_stats(
    State(app): State<App>,
    Query(url): Query<Params>,
) -> Result<Response, Failure> {
    let id = url.id.context_bad()?;
    let stats = app.lookup(&id).ok_or_else(|| bad("unknown query id"))?;
    Ok(axum::Json(serde_json::json!({
        "id": stats.id,
        "rows": stats.rows,
        "elapsed_ms": stats.elapsed_ms,
    }))
    .into_response())
}

trait ContextBad<T> {
    fn context_bad(self) -> Result<T, Failure>;
}

impl ContextBad<String> for Option<String> {
    fn context_bad(self) -> Result<String, Failure> {
        self.filter(|value| !value.is_empty())
            .ok_or_else(|| bad("missing query id"))
    }
}

pub fn parse_step(input: &str) -> anyhow::Result<i64> {
    if let Ok(ns) = input.parse::<i64>() {
        anyhow::ensure!(ns > 0, "hits step must be positive");
        return Ok(ns);
    }
    let digits = input.bytes().take_while(u8::is_ascii_digit).count();
    let (count, unit) = input.split_at(digits);
    let count: i64 = count.parse()?;
    anyhow::ensure!(count > 0, "hits step must be positive");
    let scale = match unit {
        "s" => 1_000_000_000,
        "m" => 60_000_000_000,
        "h" => 3_600_000_000_000,
        _ => anyhow::bail!("unsupported hits step"),
    };
    Ok(count * scale)
}
