use super::{Catalog, Day, PartKey, Storage, day_key};
use crate::catalog::partition_dir;
use anyhow::{Context, Result, ensure};
use sf_format::{NativePart, PartScanner, PushdownPredicate};
use sf_types::{ColumnBatch, InputRecord, LogRecord, ScalarValue};
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use time::OffsetDateTime;

const SMALL_LIMIT: u64 = 64 << 20;

#[derive(Default)]
pub(super) struct Maintenance {
    pub retention_days: AtomicU64,
}

impl Maintenance {
    pub fn disk_full(&self, root: &std::path::Path) -> bool {
        disk_full(root)
    }
}

impl Storage {
    pub fn set_retention_days(&self, days: u64) {
        self.maintenance
            .retention_days
            .store(days, Ordering::Release);
    }

    pub fn compact(&self) -> Result<()> {
        self.flush()?;
        let _guard = self.flush_guard.lock().unwrap();
        let keys: Vec<_> = self.days.read().unwrap().keys().cloned().collect();
        for key in keys {
            self.compact_day(&key, true)?;
            self.gc_parts(&key)?;
        }
        self.gc_retired()?;
        Ok(())
    }

    pub fn retain(&self) -> Result<()> {
        let days = self.maintenance.retention_days.load(Ordering::Acquire);
        if days == 0 {
            return Ok(());
        }
        let today = day_key(
            OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .try_into()
                .unwrap_or(i64::MAX),
        );
        let cutoff = subtract_days(&today, days.saturating_sub(1))?;
        let expired: Vec<_> = self
            .days
            .read()
            .unwrap()
            .keys()
            .filter(|key| key.1.as_str() < cutoff.as_str())
            .cloned()
            .collect();
        for key in expired {
            self.retire_day(&key)?;
        }
        self.gc_retired()?;
        Ok(())
    }

    pub fn maintain(&self) -> Result<()> {
        self.compact()?;
        self.retain()
    }

    fn compact_day(&self, key: &PartKey, force: bool) -> Result<()> {
        let parts = {
            let days = self.days.read().unwrap();
            let Some(day) = days.get(key) else {
                return Ok(());
            };
            day.disk.clone()
        };
        let small: Vec<_> = parts
            .iter()
            .filter(|part| part.meta.compressed_bytes < SMALL_LIMIT)
            .cloned()
            .collect();
        if small.len() < 2 || (!force && small.len() < 4) {
            return Ok(());
        }
        let mut rows = Vec::new();
        let mut raw = 0u64;
        let mut max_lsn = 0u64;
        for part in &small {
            raw = raw.saturating_add(part.meta.raw_bytes);
            max_lsn = max_lsn.max(part.meta.max_wal_lsn);
            rows.extend(part_rows(part)?);
        }
        ensure!(!rows.is_empty(), "empty compaction");
        rows.sort_by_key(|row| (row.record.stream_id, row.record.timestamp));
        assign_raw_bytes(&mut rows, raw);
        let next_id = {
            let mut days = self.days.write().unwrap();
            let day = days.get_mut(key).context("unknown day")?;
            day.next_id = day.next_id.checked_add(1).context("part id overflow")?;
            day.next_id
        };
        let part = NativePart::build_logged(format!("{next_id:016x}"), &rows, max_lsn)?;
        let dir = partition_dir(&self.root, key.0, &key.1);
        let data = dir.join("datadb");
        let tmp = self.root.join("tmp").join(format!(
            "{}-{}-{}-{}",
            key.0.account, key.0.project, key.1, part.meta.id
        ));
        if tmp.exists() {
            fs::remove_dir_all(&tmp)?;
        }
        fs::create_dir(&tmp)?;
        part.write_to(&tmp)?;
        crate::catalog::sync_dir(&tmp)?;
        // Keep compaction from saturating the disk: 100 MiB/s token pace.
        let pace = part.meta.compressed_bytes.saturating_mul(1_000_000_000) / (100 << 20);
        if pace > 0 {
            std::thread::sleep(std::time::Duration::from_nanos(pace.min(2_000_000_000)));
        }
        fs::rename(&tmp, data.join(&part.meta.id))?;
        crate::catalog::sync_dir(&data)?;
        let removed = small.iter().map(|part| part.meta.id.clone()).collect();
        self.commit_part(key.0, key.1.clone(), vec![part.meta.clone()], removed)?;
        Ok(())
    }

    fn retire_day(&self, key: &PartKey) -> Result<()> {
        let day = {
            let mut days = self.days.write().unwrap();
            days.remove(key).context("unknown day")?
        };
        let trash = self.root.join("trash");
        crate::catalog::make_dir(&trash)?;
        let target = trash.join(format!(
            "{}-{}-{}-{}",
            key.0.account, key.0.project, key.1, day.next_id
        ));
        day.dir.retire(&target)?;
        self.retired.lock().unwrap().push(Retired {
            dir: day.dir,
            parts: day.disk,
        });
        Ok(())
    }

    fn gc_retired(&self) -> Result<()> {
        let mut retired = self.retired.lock().unwrap();
        let mut keep = Vec::new();
        for item in retired.drain(..) {
            if item.parts.iter().all(|part| Arc::strong_count(part) == 1) {
                item.dir.with_path(|path| {
                    if path.exists() {
                        let _ = fs::remove_dir_all(path);
                    }
                });
            } else {
                keep.push(item);
            }
        }
        *retired = keep;
        Ok(())
    }
}

pub(super) struct Retired {
    dir: Arc<sf_format::PartitionDir>,
    parts: Vec<Arc<NativePart>>,
}

fn part_rows(part: &NativePart) -> Result<Vec<InputRecord>> {
    let mut rows = Vec::new();
    for loc in part.prune_blocks(&PushdownPredicate::default())? {
        let batch = part.scan_block(&loc, &[])?;
        for i in 0..batch.num_rows {
            // A block may pack several small streams; each row keeps its own.
            let stream_id = batch.stream_ids[i];
            let labels = part
                .meta
                .streams
                .get(&stream_id)
                .context("missing stream labels")?;
            rows.push(InputRecord {
                record: LogRecord {
                    timestamp: batch.timestamps[i],
                    stream_id,
                    message: message(&batch, i),
                    fields: fields(&batch, i),
                },
                labels: labels.clone(),
                raw_bytes: 0,
            });
        }
    }
    Ok(rows)
}

fn message(batch: &ColumnBatch, row: usize) -> String {
    batch
        .columns
        .iter()
        .find(|column| column.name == "_msg")
        .map(|column| match column.value(row) {
            ScalarValue::Utf8(text) => text,
            other => other_text(other),
        })
        .unwrap_or_default()
}

fn other_text(value: ScalarValue) -> String {
    match value {
        ScalarValue::Utf8(text) => text,
        ScalarValue::Int64(n) => n.to_string(),
        ScalarValue::Float64(n) => n.to_string(),
        ScalarValue::Bool(b) => b.to_string(),
        ScalarValue::Null | ScalarValue::Missing => String::new(),
    }
}

fn fields(batch: &ColumnBatch, row: usize) -> BTreeMap<String, ScalarValue> {
    let mut fields = BTreeMap::new();
    for column in &batch.columns {
        if column.name == "_msg" {
            continue;
        }
        let value = column.value(row);
        if !matches!(value, ScalarValue::Missing) {
            fields.insert(column.name.clone(), value);
        }
    }
    fields
}

fn assign_raw_bytes(rows: &mut [InputRecord], total: u64) {
    if rows.is_empty() {
        return;
    }
    let each = total / rows.len() as u64;
    let mut rest = total % rows.len() as u64;
    for row in rows.iter_mut() {
        row.raw_bytes = each + u64::from(rest > 0);
        rest = rest.saturating_sub(1);
    }
}

fn subtract_days(day: &str, days: u64) -> Result<String> {
    let year: i32 = day[0..4].parse()?;
    let month: u8 = day[4..6].parse()?;
    let date: u8 = day[6..8].parse()?;
    let stamp = time::Date::from_calendar_date(year, time::Month::try_from(month)?, date)?
        .midnight()
        .assume_utc()
        .unix_timestamp_nanos()
        - i128::from(days) * 86_400_000_000_000;
    Ok(day_key(stamp.try_into()?))
}

fn disk_full(root: &std::path::Path) -> bool {
    #[cfg(unix)]
    {
        if let Ok(stat) = rustix::fs::statvfs(root) {
            let total = stat.f_blocks.saturating_mul(stat.f_frsize);
            let avail = stat.f_bavail.saturating_mul(stat.f_frsize);
            return total > 0 && avail.saturating_mul(50) < total;
        }
    }
    let _ = root;
    false
}

#[allow(dead_code)]
fn _day_ty(_: &Day) {}
