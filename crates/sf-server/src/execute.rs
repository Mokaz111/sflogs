use anyhow::{Context, Result, ensure};
use sf_format::{BlockLocator, NativePart, PartScanner, PushdownPredicate};
use sf_query::{Query, apply_pipes, batch_rows};
use sf_storage::{Catalog, Storage, StreamCatalog};
use sf_types::{ColumnBatch, StreamId, StreamLabels, TenantId};
use std::collections::BTreeMap;
use std::time::Instant;

pub struct QueryContext<'a> {
    pub tenant: TenantId,
    pub deadline: Instant,
    pub cancelled: &'a dyn Fn() -> bool,
}

/// Labels of every stream in a batch, keyed by `ColumnBatch::stream_ids`.
/// A block may pack several small streams, so rows of one batch can differ.
pub type BatchLabels = BTreeMap<StreamId, StreamLabels>;

pub type BatchStream<'a> = Box<dyn Iterator<Item = Result<(ColumnBatch, BatchLabels)>> + 'a>;

pub trait QueryNodeExecutor: Send + Sync {
    fn execute_plan<'a>(
        &self,
        plan: &'a Query,
        ctx: &'a QueryContext<'a>,
    ) -> Result<BatchStream<'a>>;
}

/// Read one candidate block, or `None` when no row can match. A block that
/// holds a single stream is dropped before reading values if the stream filter
/// rejects it. A block packing several streams is read once and filtered row
/// by row, with the labels of each row's own stream.
fn scan(
    ctx: &QueryContext<'_>,
    streams: &dyn StreamCatalog,
    part: &NativePart,
    plan: &Query,
    loc: &BlockLocator,
    projection: &[String],
) -> Result<Option<(ColumnBatch, BatchLabels)>> {
    ensure!(
        !(ctx.cancelled)() && Instant::now() < ctx.deadline,
        "query cancelled or timed out"
    );
    let single = loc.stream_id == loc.last_stream;
    let mut labels = BatchLabels::new();
    if single {
        let stream = streams
            .get_stream_labels(loc.stream_id)?
            .context("unknown stream")?;
        if !plan.matches_stream(&stream) {
            return Ok(None);
        }
        labels.insert(loc.stream_id, stream);
    }
    // Read filter and pipe inputs, then recheck rows. Bloom and
    // dictionaries are only negative or candidate hints.
    let mut batch = part.scan_block(loc, projection)?;
    if !batch.columns.iter().any(|column| column.name == "_msg") {
        let message = part.scan_block(loc, &["_msg".into()])?;
        batch.columns.extend(message.columns);
    }
    if single {
        plan.filter_with_labels(&mut batch, &labels[&loc.stream_id])?;
    } else {
        let mut seen = None;
        for &id in &batch.stream_ids {
            if seen != Some(id) {
                seen = Some(id);
                labels.insert(
                    id,
                    streams.get_stream_labels(id)?.context("unknown stream")?,
                );
            }
        }
        plan.filter_with(&mut batch, |batch, row| {
            labels.get(&batch.stream_ids[row]).context("unknown stream")
        })?;
    }
    Ok(Some((batch, labels)))
}

impl QueryNodeExecutor for Storage {
    fn execute_plan<'a>(
        &self,
        plan: &'a Query,
        ctx: &'a QueryContext<'a>,
    ) -> Result<BatchStream<'a>> {
        let snapshot = self.snapshot_tenant(ctx.tenant, plan.range)?;
        let matchers: Vec<_> = plan
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let projection = plan.scan_columns();
        let hints = plan.prune_hints();
        let mut work = Vec::new();
        for day in snapshot.iter() {
            let streams = if matchers.is_empty() && plan.stream_regex.is_empty() {
                None
            } else {
                let mut ids = if matchers.is_empty() {
                    day.streams.resolve_streams(&[])?
                } else {
                    day.streams.resolve_streams(&matchers)?
                };
                for (name, pattern) in &plan.stream_regex {
                    ids &= day.streams.resolve_regex(name, pattern)?;
                }
                if ids.is_empty() {
                    continue;
                }
                Some(ids)
            };
            let predicate = PushdownPredicate {
                range: plan.range,
                streams,
            };
            for part in &day.parts {
                ensure!(
                    !(ctx.cancelled)() && Instant::now() < ctx.deadline,
                    "query cancelled or timed out"
                );
                for block in part.prune_blocks(&predicate)? {
                    if !hints.is_empty() && !part.block_may_match(&block, &hints)? {
                        continue;
                    }
                    work.push((day.streams.clone(), part.clone(), block, projection.clone()));
                }
            }
        }
        Ok(Box::new(work.into_iter().filter_map(
            move |(streams, part, loc, projection)| {
                scan(
                    ctx,
                    streams.as_ref(),
                    part.as_ref(),
                    plan,
                    &loc,
                    &projection,
                )
                .transpose()
            },
        )))
    }
}

pub fn collect_rows(stream: BatchStream<'_>) -> Result<Vec<sf_query::Row>> {
    let mut rows = Vec::new();
    for item in stream {
        let (batch, labels) = item?;
        rows.extend(batch_rows(&batch, |batch, row| {
            &labels[&batch.stream_ids[row]]
        }));
        ensure!(rows.len() <= 1_000_000, "query memory budget exceeded");
    }
    Ok(rows)
}

pub fn materialize(stream: BatchStream<'_>, plan: &Query) -> Result<Vec<sf_query::Row>> {
    apply_pipes(collect_rows(stream)?, &plan.pipes)
}

pub fn count_hits(stream: BatchStream<'_>, step_ns: i64) -> Result<Vec<(i64, u64)>> {
    ensure!(step_ns > 0, "hits step must be positive");
    let mut buckets = std::collections::BTreeMap::<i64, u64>::new();
    for item in stream {
        let (batch, _) = item?;
        let indices: Vec<usize> = match &batch.selection {
            Some(selection) => selection.iter().map(|row| *row as usize).collect(),
            None => (0..batch.num_rows).collect(),
        };
        for row in indices {
            let start = batch.timestamps[row].div_euclid(step_ns) * step_ns;
            *buckets.entry(start).or_default() += 1;
        }
    }
    Ok(buckets.into_iter().collect())
}

fn scalar_text(value: sf_types::ScalarValue) -> String {
    match value {
        sf_types::ScalarValue::Missing => String::new(),
        sf_types::ScalarValue::Null => "null".into(),
        sf_types::ScalarValue::Utf8(text) => text,
        sf_types::ScalarValue::Int64(number) => number.to_string(),
        sf_types::ScalarValue::Float64(number) => number.to_string(),
        sf_types::ScalarValue::Bool(flag) => flag.to_string(),
    }
}

fn row_field(batch: &ColumnBatch, labels: &BatchLabels, row: usize, field: &str) -> String {
    if field == "_time" {
        return batch.timestamps[row].to_string();
    }
    if field == "_stream" {
        return labels
            .get(&batch.stream_ids[row])
            .map(sf_types::canonical_stream)
            .unwrap_or_default();
    }
    if let Some(value) = labels
        .get(&batch.stream_ids[row])
        .and_then(|labels| labels.get(field))
    {
        return value.clone();
    }
    batch
        .columns
        .iter()
        .find(|column| column.name == field)
        .map(|column| scalar_text(column.value(row)))
        .unwrap_or_default()
}

type FieldHits = Vec<(String, Vec<(i64, u64)>)>;

pub fn count_hits_by_field(
    stream: BatchStream<'_>,
    step_ns: i64,
    field: &str,
) -> Result<FieldHits> {
    ensure!(step_ns > 0, "hits step must be positive");
    ensure!(!field.is_empty(), "hits field must not be empty");
    let mut groups =
        std::collections::BTreeMap::<String, std::collections::BTreeMap<i64, u64>>::new();
    for item in stream {
        let (batch, labels) = item?;
        let indices: Vec<usize> = match &batch.selection {
            Some(selection) => selection.iter().map(|row| *row as usize).collect(),
            None => (0..batch.num_rows).collect(),
        };
        for row in indices {
            let start = batch.timestamps[row].div_euclid(step_ns) * step_ns;
            let key = row_field(&batch, &labels, row, field);
            *groups.entry(key).or_default().entry(start).or_default() += 1;
        }
    }
    Ok(groups
        .into_iter()
        .map(|(value, buckets)| (value, buckets.into_iter().collect()))
        .collect())
}
