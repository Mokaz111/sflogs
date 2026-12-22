use anyhow::{Context, Result, ensure};
use sf_format::{PartScanner, PushdownPredicate};
use sf_query::Query;
use sf_storage::{Catalog, Storage, StreamCatalog};
use sf_types::{ColumnBatch, StreamLabels};
use std::time::Instant;

pub struct QueryContext<'a> {
    pub deadline: Instant,
    pub cancelled: &'a dyn Fn() -> bool,
}

// A batch belongs to a single (day, stream_id). Resolve the labels inside the
// day snapshot so numeric IDs can never leak across partition boundaries.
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
        let snapshot = self.snapshot(plan.range)?;
        let matchers: Vec<_> = plan
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut work = Vec::new();
        for day in snapshot.iter() {
            let streams = if matchers.is_empty() {
                None
            } else {
                let ids = day.streams.resolve_streams(&matchers)?;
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
                    work.push((day.streams.clone(), part.clone(), block));
                }
            }
        }
        Ok(Box::new(work.into_iter().map(
            move |(streams, part, loc)| {
                ensure!(
                    !(ctx.cancelled)() && Instant::now() < ctx.deadline,
                    "query cancelled or timed out"
                );
                let labels = streams
                    .get_stream_labels(loc.stream_id)?
                    .context("unknown stream")?;
                // The M1 API returns full records. Always read _msg and recheck
                // individual rows, even when a dictionary matched the keyword.
                let mut batch = part.scan_block(&loc, &[])?;
                plan.filter(&mut batch)?;
                Ok((batch, labels))
            },
        )))
    }
}
