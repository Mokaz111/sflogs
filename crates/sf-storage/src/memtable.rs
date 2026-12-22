use sf_types::{InputRecord, LogRecord, ScalarValue, StreamLabels, TenantId};
use std::collections::BTreeMap;

/// Keep only occupied cells. New field names never cause a backfill of
/// `Missing` through all prior rows in this shard.
#[derive(Default)]
pub(super) struct Memtable {
    timestamps: Vec<i64>,
    messages: Vec<String>,
    labels: Vec<StreamLabels>,
    sizes: Vec<u64>,
    lsns: Vec<u64>,
    tenants: Vec<TenantId>,
    columns: BTreeMap<String, Vec<(usize, ScalarValue)>>,
    pub bytes: u64,
}

impl Memtable {
    pub fn push(&mut self, input: InputRecord, lsn: u64, tenant: TenantId) {
        let row = self.timestamps.len();
        self.lsns.push(lsn);
        self.tenants.push(tenant);
        self.timestamps.push(input.record.timestamp);
        self.messages.push(input.record.message);
        self.labels.push(input.labels);
        self.sizes.push(input.raw_bytes);
        self.bytes += input.raw_bytes;
        for (key, value) in input.record.fields {
            self.columns.entry(key).or_default().push((row, value));
        }
    }

    pub fn into_rows(self) -> impl Iterator<Item = (TenantId, InputRecord, u64)> {
        let mut rows: Vec<_> = self
            .timestamps
            .into_iter()
            .zip(self.messages)
            .zip(self.labels)
            .zip(self.sizes)
            .map(|(((timestamp, message), labels), raw_bytes)| InputRecord {
                record: LogRecord {
                    timestamp,
                    message,
                    stream_id: 0,
                    fields: BTreeMap::new(),
                },
                labels,
                raw_bytes,
            })
            .collect();
        for (key, cells) in self.columns {
            for (row, value) in cells {
                rows[row].record.fields.insert(key.clone(), value);
            }
        }
        self.tenants
            .into_iter()
            .zip(rows)
            .zip(self.lsns)
            .map(|((tenant, row), lsn)| (tenant, row, lsn))
    }
}
