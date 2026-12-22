//! Local UTC-day catalog. Writes touch one shard; snapshots pin immutable
//! parts and need no locks during scanning or network backpressure.
#![forbid(unsafe_code)]

mod catalog;
mod memtable;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use catalog::{Manifest, StreamManifest, atomic_json, load, make_dir, sync_dir};
use memtable::Memtable;
use roaring::RoaringTreemap;
use sf_format::{NativePart, PartMeta};
use sf_types::{InputRecord, StreamId, StreamLabels, TimeRange};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicUsize, Ordering},
};
use time::OffsetDateTime;

pub type DayKey = String;
pub type PartId = String;
pub type StreamMatcher = (String, String);
const TARGET_BYTES: u64 = 16 << 20;

pub fn day_key(ns: i64) -> DayKey {
    // The time crate's representable range contains every signed i64 nanosecond.
    let (y, m, d) = OffsetDateTime::from_unix_timestamp_nanos(ns.into())
        .unwrap()
        .to_calendar_date();
    format!("{y:04}{:02}{d:02}", m as u8)
}

pub trait StreamCatalog: Send + Sync {
    fn resolve_streams(&self, matchers: &[StreamMatcher]) -> Result<RoaringTreemap>;
    fn get_stream_labels(&self, id: StreamId) -> Result<Option<StreamLabels>>;
}

#[derive(Default, Clone)]
pub struct Streams {
    labels: BTreeMap<StreamId, StreamLabels>,
    ids: BTreeMap<StreamLabels, StreamId>,
}

impl Streams {
    fn assign(&mut self, labels: &StreamLabels) -> StreamId {
        if let Some(id) = self.ids.get(labels) {
            return *id;
        }
        let id = self.labels.len() as u64 + 1;
        self.ids.insert(labels.clone(), id);
        self.labels.insert(id, labels.clone());
        id
    }
}

impl StreamCatalog for Streams {
    fn resolve_streams(&self, matchers: &[StreamMatcher]) -> Result<RoaringTreemap> {
        Ok(self
            .labels
            .iter()
            .filter_map(|(id, labels)| {
                matchers
                    .iter()
                    .all(|(k, v)| labels.get(k) == Some(v))
                    .then_some(*id)
            })
            .collect())
    }

    fn get_stream_labels(&self, id: StreamId) -> Result<Option<StreamLabels>> {
        Ok(self.labels.get(&id).cloned())
    }
}

pub struct PartitionSnapshot {
    pub day: DayKey,
    pub streams: Arc<Streams>,
    pub parts: Vec<Arc<NativePart>>,
}
pub type CatalogSnapshot = Vec<PartitionSnapshot>;

pub trait Catalog: Send + Sync {
    fn snapshot(&self, range: TimeRange) -> Result<Arc<CatalogSnapshot>>;
    fn commit_part(
        &self,
        partition: DayKey,
        added: Vec<PartMeta>,
        removed: Vec<PartId>,
    ) -> Result<()>;
}

#[derive(Default)]
struct Day {
    streams: Arc<Streams>,
    disk: Vec<Arc<NativePart>>,
    memory: Vec<Arc<NativePart>>,
    next_id: u64,
}

pub struct Storage {
    root: PathBuf,
    _lock: File,
    shards: Vec<Mutex<Memtable>>,
    next_shard: AtomicUsize,
    // Only rotations serialize. Ingest can append to new buffers while the
    // frozen batch is encoding. Keep failed rotations here for a retry.
    frozen: Mutex<BTreeMap<DayKey, Vec<InputRecord>>>,
    days: RwLock<BTreeMap<DayKey, Day>>,
    flush_guard: Mutex<()>,
    publish_guard: Mutex<()>,
}

impl Storage {
    pub fn open(path: impl AsRef<Path>, shard_count: usize) -> Result<Self> {
        ensure!(shard_count > 0, "at least one shard is required");
        let root = path.as_ref().to_owned();
        let (lock, days) = load(&root)?;
        Ok(Self {
            root,
            _lock: lock,
            shards: (0..shard_count).map(|_| Mutex::default()).collect(),
            next_shard: AtomicUsize::new(0),
            frozen: Mutex::default(),
            days: RwLock::new(days),
            flush_guard: Mutex::default(),
            publish_guard: Mutex::default(),
        })
    }

    /// Returns true when the worker should start an early freeze.
    pub fn insert(&self, rows: Vec<InputRecord>) -> bool {
        let index = self.next_shard.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        let mut shard = self.shards[index].lock().unwrap();
        for row in rows {
            shard.push(row);
        }
        shard.bytes >= TARGET_BYTES
    }

    pub fn freeze(&self) -> Result<()> {
        let mut pending = self.frozen.lock().unwrap();
        for shard in &self.shards {
            let table = std::mem::take(&mut *shard.lock().unwrap());
            for row in table.into_rows() {
                pending
                    .entry(day_key(row.record.timestamp))
                    .or_default()
                    .push(row);
            }
        }
        while let Some((key, _)) = pending.first_key_value() {
            let key = key.clone();
            let rows = pending.get_mut(&key).unwrap();
            let mut next_id = {
                let mut days = self.days.write().unwrap();
                let day = days.entry(key.clone()).or_default();
                let streams = Arc::make_mut(&mut day.streams);
                for row in rows.iter_mut() {
                    row.record.stream_id = streams.assign(&row.labels);
                }
                day.next_id
            };
            rows.sort_by_key(|row| (row.record.stream_id, row.record.timestamp));
            // Prepare a whole day's rotation before making any of it visible.
            // On error `pending` still owns every row for the next retry.
            let mut rest = rows.as_slice();
            let mut parts = Vec::new();
            while !rest.is_empty() {
                let mut bytes = 0u64;
                let count = rest
                    .iter()
                    .take_while(|r| {
                        bytes = bytes.saturating_add(r.raw_bytes);
                        bytes <= TARGET_BYTES
                    })
                    .count()
                    .max(1);
                let (chunk, tail) = rest.split_at(count);
                next_id = next_id.checked_add(1).context("part id overflow")?;
                let part = NativePart::build(format!("{next_id:016x}"), chunk)
                    .with_context(|| format!("freeze {count} rows for {key}"))?;
                parts.push(Arc::new(part));
                rest = tail;
            }
            let mut days = self.days.write().unwrap();
            let day = days.get_mut(&key).unwrap();
            day.next_id = next_id;
            day.memory.extend(parts);
            pending.remove(&key);
        }
        Ok(())
    }

    pub fn flush(&self) -> Result<()> {
        self.flush_with(|| Ok(()))
    }

    fn flush_with(&self, after_labels: impl Fn() -> Result<()>) -> Result<()> {
        let _guard = self.flush_guard.lock().unwrap();
        self.freeze()?;
        let work: Vec<_> = self
            .days
            .read()
            .unwrap()
            .iter()
            .filter(|(_, day)| !day.memory.is_empty())
            .map(|(key, day)| (key.clone(), day.streams.clone(), day.memory.clone()))
            .collect();
        for (key, streams, parts) in work {
            let dir = self.root.join("partitions").join(&key);
            make_dir(&dir)?;
            let index = dir.join("indexdb");
            make_dir(&index)?;
            let data = dir.join("datadb");
            make_dir(&data)?;
            let manifest = data.join("parts.json");
            if !manifest.try_exists()? {
                ensure!(
                    self.days.read().unwrap()[&key].disk.is_empty(),
                    "lost live data manifest"
                );
                atomic_json(&manifest, &Manifest::new(Vec::new())?)?;
            }
            // A crash after this point may leave unused IDs, but can never
            // expose data whose IDs aren't already durable.
            atomic_json(
                &index.join("parts.json"),
                &StreamManifest::new(&streams.labels)?,
            )?;
            after_labels()?;
            let mut added = Vec::new();
            for part in parts {
                let tmp = self
                    .root
                    .join("tmp")
                    .join(format!("{key}-{}", part.meta.id));
                let target = data.join(&part.meta.id);
                // A prior publish could have reached either rename and then
                // failed fsync. Never unlink data a durable manifest may name.
                if target.try_exists()? {
                    added.push(part.meta.clone());
                    continue;
                }
                if tmp.exists() {
                    fs::remove_dir_all(&tmp)?;
                }
                fs::create_dir(&tmp)?;
                part.write_to(&tmp)?;
                sync_dir(&tmp)?;
                fs::rename(&tmp, &target)?;
                added.push(part.meta.clone());
            }
            sync_dir(&data)?;
            self.commit_part(key, added, Vec::new())?;
        }
        Ok(())
    }
}

impl Catalog for Storage {
    fn snapshot(&self, range: TimeRange) -> Result<Arc<CatalogSnapshot>> {
        self.freeze()?;
        ensure!(range.start <= range.end, "invalid time range");
        let days = self.days.read().unwrap();
        let mut result = Vec::new();
        for (key, day) in days.range(day_key(range.start)..=day_key(range.end)) {
            let parts = day
                .disk
                .iter()
                .chain(&day.memory)
                .filter(|p| range.overlaps(p.meta.min_ts, p.meta.max_ts))
                .cloned()
                .collect();
            result.push(PartitionSnapshot {
                day: key.clone(),
                streams: day.streams.clone(),
                parts,
            });
        }
        Ok(Arc::new(result))
    }

    fn commit_part(
        &self,
        partition: DayKey,
        added: Vec<PartMeta>,
        removed: Vec<PartId>,
    ) -> Result<()> {
        let _guard = self.publish_guard.lock().unwrap();
        ensure!(removed.is_empty(), "part replacement not supported in M1");
        let (mut disk, memory) = {
            let days = self.days.read().unwrap();
            let day = days.get(&partition).context("unknown day")?;
            (day.disk.clone(), day.memory.clone())
        };
        let data = self.root.join("partitions").join(&partition).join("datadb");
        for meta in &added {
            ensure!(
                memory.iter().any(|p| p.meta == *meta)
                    && !disk.iter().any(|p| p.meta.id == meta.id),
                "not a pending part"
            );
            let part = NativePart::open(&data.join(&meta.id))?;
            ensure!(part.meta == *meta, "unexpected part identity");
            disk.push(Arc::new(part));
        }
        let manifest = Manifest::new(disk.iter().map(|p| p.meta.id.clone()).collect())?;
        atomic_json(&data.join("parts.json"), &manifest)?;
        let mut days = self.days.write().unwrap();
        let day = days.get_mut(&partition).unwrap();
        day.memory
            .retain(|p| !added.iter().any(|meta| meta.id == p.meta.id));
        day.disk = disk;
        Ok(())
    }
}
