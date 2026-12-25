use crate::execute::{QueryContext, QueryNodeExecutor, collect_rows};
use anyhow::Result;
use sf_query::{Query, Row, render_fields};
use sf_types::{InputRecord, ScalarValue, TenantId};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const RING: usize = 8_192;

#[derive(Clone)]
pub struct LiveEvent {
    pub seq: u64,
    pub row: Row,
}

#[derive(Default)]
pub struct LiveLog {
    next: u64,
    events: VecDeque<LiveEvent>,
}

impl LiveLog {
    pub fn push_records(&mut self, rows: &[InputRecord]) {
        for input in rows {
            self.next += 1;
            let mut fields = input.record.fields.clone();
            fields.insert(
                "_msg".into(),
                ScalarValue::Utf8(input.record.message.clone()),
            );
            self.events.push_back(LiveEvent {
                seq: self.next,
                row: Row {
                    time: input.record.timestamp,
                    labels: input.labels.clone(),
                    fields,
                },
            });
            while self.events.len() > RING {
                self.events.pop_front();
            }
        }
    }

    pub fn after(&self, seq: u64) -> Vec<LiveEvent> {
        self.events
            .iter()
            .filter(|event| event.seq > seq)
            .cloned()
            .collect()
    }

    pub fn latest(&self) -> u64 {
        self.next
    }
}

pub fn matches(plan: &Query, row: &Row) -> bool {
    if row.time < plan.range.start || row.time > plan.range.end {
        return false;
    }
    if !plan.matches_stream(&row.labels) {
        return false;
    }
    let mut batch = sf_types::ColumnBatch {
        num_rows: 1,
        timestamps: vec![row.time],
        stream_ids: vec![0],
        columns: row
            .fields
            .iter()
            .map(|(name, value)| sf_types::NamedColumn {
                name: name.clone(),
                presence: None,
                data: sf_types::ColumnData::Constant(value.clone()),
            })
            .collect(),
        selection: None,
    };
    plan.filter_with_labels(&mut batch, &row.labels).is_ok()
        && batch.selection.as_ref().is_none_or(|rows| !rows.is_empty())
}

pub fn render_event(event: &LiveEvent) -> Result<Vec<u8>> {
    let mut line = render_fields(event.row.time, &event.row.labels, &event.row.fields)?;
    // Prefix a sequence so same-nanosecond rows stay distinguishable.
    let mut out = format!("{{\"seq\":{},", event.seq).into_bytes();
    if line.starts_with(b"{") {
        out.extend_from_slice(&line[1..]);
    } else {
        out.append(&mut line);
    }
    Ok(out)
}

pub fn snapshot_rows(app: &crate::App, tenant: TenantId, plan: &Query) -> Result<Vec<Row>> {
    let ctx = QueryContext {
        tenant,
        deadline: Instant::now() + Duration::from_secs(30),
        cancelled: &|| false,
    };
    collect_rows(app.storage.execute_plan(plan, &ctx)?)
}

#[derive(Default)]
pub struct LiveHub {
    logs: BTreeMap<TenantId, LiveLog>,
}

impl LiveHub {
    pub fn push_records(&mut self, tenant: TenantId, rows: &[InputRecord]) {
        self.logs.entry(tenant).or_default().push_records(rows);
    }

    pub fn latest(&self, tenant: TenantId) -> u64 {
        self.logs.get(&tenant).map(LiveLog::latest).unwrap_or(0)
    }

    pub fn after(&self, tenant: TenantId, seq: u64) -> Vec<LiveEvent> {
        self.logs
            .get(&tenant)
            .map(|log| log.after(seq))
            .unwrap_or_default()
    }
}

pub type SharedLive = std::sync::Arc<Mutex<LiveHub>>;

pub fn field_counts(
    rows: &[Row],
) -> (
    BTreeMap<String, u64>,
    BTreeMap<String, BTreeMap<String, u64>>,
) {
    let mut names = BTreeMap::new();
    let mut values = BTreeMap::<String, BTreeMap<String, u64>>::new();
    for row in rows {
        *names.entry("_time".into()).or_default() += 1;
        *names.entry("_stream".into()).or_default() += 1;
        for (name, value) in &row.fields {
            if matches!(value, ScalarValue::Missing) {
                continue;
            }
            *names.entry(name.clone()).or_default() += 1;
            let text = match value {
                ScalarValue::Null => "null".into(),
                ScalarValue::Utf8(text) => text.clone(),
                ScalarValue::Int64(n) => n.to_string(),
                ScalarValue::Float64(n) => n.to_string(),
                ScalarValue::Bool(b) => b.to_string(),
                ScalarValue::Missing => continue,
            };
            *values
                .entry(name.clone())
                .or_default()
                .entry(text)
                .or_default() += 1;
        }
        for (name, value) in &row.labels {
            if row.fields.contains_key(name) {
                continue;
            }
            *names.entry(name.clone()).or_default() += 1;
            *values
                .entry(name.clone())
                .or_default()
                .entry(value.clone())
                .or_default() += 1;
        }
    }
    (names, values)
}
