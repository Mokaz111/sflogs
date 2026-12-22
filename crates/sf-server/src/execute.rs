use anyhow::{Context, Result, ensure};
use sf_format::{PartScanner, PushdownPredicate};
use sf_query::{Query, apply_pipes, batch_rows};
use sf_storage::{Catalog, Storage, StreamCatalog};
use sf_types::{ColumnBatch, StreamLabels, TenantId};
use std::time::Instant;

pub struct QueryContext<'a> {
    pub tenant: TenantId,
    pub deadline: Instant,
    pub cancelled: &'a dyn Fn() -> bool,
}

pub type BatchStream<'a> = Box<dyn Iterator<Item = Result<(ColumnBatch, StreamLabels)>> + 'a>;

pub trait QueryNodeExecutor: Send + Sync {
    fn execute_plan<'a>(
        &self,
        plan: &'a Query,
        ctx: &'a QueryContext<'a>,
    ) -> Result<BatchStream<'a>>;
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
                let tokens = plan.bloom_tokens();
                for block in part.prune_blocks(&predicate)? {
                    if !tokens.is_empty() && !part.may_contain_tokens(&block, &tokens)? {
                        continue;
                    }
                    work.push((day.streams.clone(), part.clone(), block, projection.clone()));
                }
            }
        }
        Ok(Box::new(work.into_iter().map(
            move |(streams, part, loc, projection)| {
                ensure!(
                    !(ctx.cancelled)() && Instant::now() < ctx.deadline,
                    "query cancelled or timed out"
                );
                let labels = streams
                    .get_stream_labels(loc.stream_id)?
                    .context("unknown stream")?;
                if !plan.matches_stream(&labels) {
                    let mut empty = part.scan_block(&loc, &["_msg".into()])?;
                    empty.selection = Some(Vec::new());
                    return Ok((empty, labels));
                }
                // Read filter and pipe inputs, then recheck rows. Bloom and
                // dictionaries are only negative or candidate hints.
                let mut batch = part.scan_block(&loc, &projection)?;
                if !batch.columns.iter().any(|column| column.name == "_msg") {
                    let message = part.scan_block(&loc, &["_msg".into()])?;
                    batch.columns.extend(message.columns);
                }
                plan.filter_with_labels(&mut batch, &labels)?;
                Ok((batch, labels))
            },
        )))
    }
}

pub fn collect_rows(stream: BatchStream<'_>) -> Result<Vec<sf_query::Row>> {
    let mut rows = Vec::new();
    for item in stream {
        let (batch, labels) = item?;
        rows.extend(batch_rows(&batch, &labels));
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
