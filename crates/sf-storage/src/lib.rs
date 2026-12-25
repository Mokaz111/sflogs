//! Local UTC-day catalog. Writes touch one shard; snapshots pin immutable
//! parts and need no locks during scanning or network backpressure.
#![forbid(unsafe_code)]

mod catalog;
mod maintenance;
mod memtable;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use catalog::{Manifest, atomic_json, load, make_dir, partition_dir, sync_dir};
use maintenance::{Maintenance, Retired};
use memtable::Memtable;
use roaring::RoaringTreemap;
use sf_format::{NativePart, PartMeta, PartitionDir};
pub use sf_index::streams::Streams;
pub use sf_types::TenantId;
use sf_types::{InputRecord, StreamId, StreamLabels, TimeRange};
pub use sf_wal::Mode as WalMode;
use sf_wal::Wal;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use time::OffsetDateTime;

#[derive(Clone, Debug, Default)]
pub struct Overview {
    pub partitions: u64,
    pub memory_parts: u64,
    pub disk_parts: u64,
    pub small_parts: u64,
    pub big_parts: u64,
    pub raw_bytes: u64,
    pub disk_bytes: u64,
    pub streams: u64,
    pub wal_lsn: u64,
    pub ingest_memory: u64,
    pub ingest_budget: u64,
    pub tenants: u64,
}

pub type DayKey = String;
pub type PartKey = (TenantId, DayKey);
pub type PartId = String;
pub type StreamMatcher = (String, String);
const TARGET_BYTES: u64 = 16 << 20;

fn default_ingest_budget() -> u64 {
    #[cfg(unix)]
    {
        if let Ok(text) = fs::read_to_string("/proc/meminfo")
            && let Some(line) = text.lines().find(|line| line.starts_with("MemTotal:"))
            && let Some(kb) = line.split_whitespace().nth(1)
            && let Ok(kb) = kb.parse::<u64>()
        {
            return (kb.saturating_mul(1024) / 4).max(16 << 20);
        }
    }
    256 << 20
}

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

impl StreamCatalog for Streams {
    fn resolve_streams(&self, matchers: &[StreamMatcher]) -> Result<RoaringTreemap> {
        Ok(self.resolve(matchers))
    }

    fn get_stream_labels(&self, id: StreamId) -> Result<Option<StreamLabels>> {
        Ok(self.get(id).cloned())
    }
}

pub struct PartitionSnapshot {
    pub tenant: TenantId,
    pub day: DayKey,
    pub streams: Arc<Streams>,
    pub parts: Vec<Arc<NativePart>>,
}
pub type CatalogSnapshot = Vec<PartitionSnapshot>;

pub trait Catalog: Send + Sync {
    fn snapshot(&self, range: TimeRange) -> Result<Arc<CatalogSnapshot>> {
        self.snapshot_tenant(TenantId::DEFAULT, range)
    }
    fn snapshot_tenant(&self, tenant: TenantId, range: TimeRange) -> Result<Arc<CatalogSnapshot>>;
    fn commit_part(
        &self,
        tenant: TenantId,
        partition: DayKey,
        added: Vec<PartMeta>,
        removed: Vec<PartId>,
    ) -> Result<()>;
}

#[derive(Default)]
struct Day {
    dir: Arc<PartitionDir>,
    streams: Arc<Streams>,
    disk: Vec<Arc<NativePart>>,
    memory: Vec<Arc<NativePart>>,
    next_id: u64,
    durable_lsn: u64,
}

type Pending = BTreeMap<PartKey, Vec<(InputRecord, u64)>>;

pub struct Storage {
    root: PathBuf,
    wal: Option<Wal>,
    applied: AtomicU64,
    checkpoint: AtomicU64,
    // A rotation fences WAL append through memtable insertion, not disk IO.
    boundary: RwLock<()>,
    shards: Vec<Mutex<Memtable>>,
    next_shard: AtomicUsize,
    // Only rotations serialize. Ingest can append to new buffers while the
    // frozen batch is encoding. Keep failed rotations here for a retry.
    frozen: Mutex<Pending>,
    days: RwLock<BTreeMap<PartKey, Day>>,
    flush_guard: Mutex<()>,
    publish_guard: Mutex<()>,
    maintenance: Maintenance,
    ingest_budget: AtomicU64,
    retired: Mutex<Vec<Retired>>,
    retired_parts: Mutex<Vec<Arc<NativePart>>>,
    // Keep the exclusive lock until after the WAL writer is dropped.
    _lock: File,
}

impl Storage {
    pub fn open(path: impl AsRef<Path>, shard_count: usize) -> Result<Self> {
        Self::open_with_wal(path, shard_count, WalMode::default())
    }

    pub fn open_with_wal(
        path: impl AsRef<Path>,
        shard_count: usize,
        mode: WalMode,
    ) -> Result<Self> {
        ensure!(shard_count > 0, "at least one shard is required");
        let root = path.as_ref().to_owned();
        let (lock, days) = load(&root)?;
        let watermarks: BTreeMap<_, _> = days
            .iter()
            .map(|(k, d)| (k.clone(), d.durable_lsn))
            .collect();
        let floor = watermarks.values().copied().max().unwrap_or(0);
        let mut db = Self {
            root,
            _lock: lock,
            wal: None,
            boundary: RwLock::default(),
            applied: AtomicU64::new(0),
            checkpoint: AtomicU64::new(0),
            maintenance: Maintenance::default(),
            ingest_budget: AtomicU64::new(default_ingest_budget()),
            shards: (0..shard_count).map(|_| Mutex::default()).collect(),
            next_shard: AtomicUsize::new(0),
            frozen: Mutex::default(),
            days: RwLock::new(days),
            flush_guard: Mutex::default(),
            publish_guard: Mutex::default(),
            retired: Mutex::default(),
            retired_parts: Mutex::default(),
        };
        // A day manifest atomically covers all chunks of every accepted
        // request through its own high water mark. Different days can be at
        // different boundaries after a crash. Never skip by the global max.
        let mut replay_bytes = 0;
        let wal = Wal::open(
            &db.root.join("wal"),
            mode,
            floor,
            |lsn, tenant, mut rows| {
                rows.retain(|r| {
                    lsn > watermarks
                        .get(&(tenant, day_key(r.record.timestamp)))
                        .copied()
                        .unwrap_or(0)
                });
                replay_bytes += rows.iter().map(|r| r.raw_bytes).sum::<u64>();
                db.enqueue(tenant, rows, lsn);
                if replay_bytes >= TARGET_BYTES {
                    db.flush()?;
                    replay_bytes = 0;
                }
                Ok(())
            },
        )?;
        db.applied.store(wal.last_lsn(), Ordering::Release);
        db.wal = Some(wal);
        db.flush()?;
        Ok(db)
    }

    /// Returns true when the worker should start an early freeze.
    pub fn insert(&self, rows: Vec<InputRecord>) -> Result<bool> {
        self.insert_tenant(TenantId::DEFAULT, rows)
    }

    pub fn insert_tenant(&self, tenant: TenantId, rows: Vec<InputRecord>) -> Result<bool> {
        if rows.is_empty() {
            return Ok(false);
        }
        ensure!(
            !self.maintenance.disk_full(&self.root),
            "disk high water mark"
        );
        self.wait_for_ingest_budget()?;
        let shard_full = {
            let _guard = self.boundary.read().unwrap();
            let lsn = self
                .wal
                .as_ref()
                .context("recovery incomplete")?
                .append(tenant, &rows)?;
            self.enqueue(tenant, rows, lsn)
        };
        // Measure ingest memory only after releasing the append/rotate fence.
        // `rotate` takes `frozen` then `boundary`, so the reverse order deadlocks.
        Ok(shard_full || self.ingest_memory() * 5 >= self.ingest_budget() * 4)
    }

    fn enqueue(&self, tenant: TenantId, mut rows: Vec<InputRecord>, lsn: u64) -> bool {
        let index = self.next_shard.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        let mut shard = self.shards[index].lock().unwrap();
        for row in rows.drain(..) {
            shard.push(row, lsn, tenant);
        }
        self.applied.fetch_max(lsn, Ordering::Release);
        shard.bytes >= TARGET_BYTES
    }

    pub fn set_ingest_budget(&self, bytes: u64) {
        self.ingest_budget.store(bytes.max(1), Ordering::Release);
    }

    pub fn ingest_budget(&self) -> u64 {
        self.ingest_budget.load(Ordering::Acquire)
    }

    pub fn wal_lsn(&self) -> u64 {
        self.wal.as_ref().map(Wal::last_lsn).unwrap_or(0)
    }

    pub fn overview(&self) -> Overview {
        let ingest_memory = self.ingest_memory();
        let days = self.days.read().unwrap();
        let mut tenants = std::collections::BTreeSet::new();
        let mut overview = Overview {
            partitions: days.len() as u64,
            wal_lsn: self.wal_lsn(),
            ingest_memory,
            ingest_budget: self.ingest_budget(),
            ..Overview::default()
        };
        for ((tenant, _), day) in days.iter() {
            tenants.insert(*tenant);
            overview.memory_parts += day.memory.len() as u64;
            for part in day.memory.iter().chain(&day.disk) {
                overview.raw_bytes += part.meta.raw_bytes;
                overview.disk_bytes += part.meta.compressed_bytes;
                if part.meta.compressed_bytes < 64 << 20 {
                    overview.small_parts += 1;
                } else {
                    overview.big_parts += 1;
                }
            }
            overview.disk_parts += day.disk.len() as u64;
            overview.streams += day.streams.len() as u64;
        }
        overview.tenants = tenants.len() as u64;
        overview
    }

    pub fn ingest_memory(&self) -> u64 {
        let shards: u64 = self
            .shards
            .iter()
            .map(|shard| shard.lock().unwrap().bytes)
            .sum();
        let frozen: u64 = self
            .frozen
            .lock()
            .unwrap()
            .values()
            .flatten()
            .map(|(row, _)| row.raw_bytes)
            .sum();
        let memory: u64 = self
            .days
            .read()
            .unwrap()
            .values()
            .flat_map(|day| day.memory.iter())
            .map(|part| part.meta.raw_bytes)
            .sum();
        shards.saturating_add(frozen).saturating_add(memory)
    }

    fn wait_for_ingest_budget(&self) -> Result<()> {
        let budget = self.ingest_budget();
        if self.ingest_memory() < budget {
            return Ok(());
        }
        self.freeze()?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while self.ingest_memory() >= budget {
            ensure!(std::time::Instant::now() < deadline, "ingest memory budget");
            std::thread::sleep(std::time::Duration::from_millis(10));
            self.freeze()?;
        }
        Ok(())
    }

    pub fn freeze(&self) -> Result<()> {
        self.rotate().map(|_| ())
    }

    /// Tenants that have at least one part overlapping `range`.
    /// Unflushed rows are rotated first so a just-written tenant is visible.
    pub fn tenant_ids(&self, range: TimeRange) -> Result<Vec<TenantId>> {
        self.freeze()?;
        ensure!(range.start <= range.end, "invalid time range");
        let days = self.days.read().unwrap();
        let mut tenants = std::collections::BTreeSet::new();
        for ((tenant, _), day) in days.iter() {
            let hit = day
                .disk
                .iter()
                .chain(&day.memory)
                .any(|part| range.overlaps(part.meta.min_ts, part.meta.max_ts));
            if hit {
                tenants.insert(*tenant);
            }
        }
        Ok(tenants.into_iter().collect())
    }

    fn rotate(&self) -> Result<u64> {
        let mut pending = self.frozen.lock().unwrap();
        let (tables, cut) = {
            let _boundary = self.boundary.write().unwrap();
            let tables = self
                .shards
                .iter()
                .map(|s| std::mem::take(&mut *s.lock().unwrap()))
                .collect::<Vec<_>>();
            (tables, self.applied.load(Ordering::Acquire))
        };
        for table in tables {
            for (tenant, row, lsn) in table.into_rows() {
                pending
                    .entry((tenant, day_key(row.record.timestamp)))
                    .or_default()
                    .push((row, lsn));
            }
        }
        while let Some((key, _)) = pending.first_key_value() {
            let key = key.clone();
            let rows = pending.get_mut(&key).unwrap();
            let mut next_id = {
                let mut days = self.days.write().unwrap();
                let day = days.entry(key.clone()).or_insert_with(|| Day {
                    dir: Arc::new(PartitionDir::new(&partition_dir(&self.root, key.0, &key.1))),
                    ..Day::default()
                });
                let streams = Arc::make_mut(&mut day.streams);
                for (row, _) in rows.iter_mut() {
                    row.record.stream_id = streams.assign(&row.labels);
                }
                day.next_id
            };
            rows.sort_by_key(|(row, _)| (row.record.stream_id, row.record.timestamp));
            // Prepare a whole day's rotation before making any of it visible.
            // On error `pending` still owns every row for the next retry.
            let mut rest = rows.as_slice();
            let mut parts = Vec::new();
            while !rest.is_empty() {
                let mut bytes = 0u64;
                let count = rest
                    .iter()
                    .take_while(|(r, _)| {
                        bytes = bytes.saturating_add(r.raw_bytes);
                        bytes <= TARGET_BYTES
                    })
                    .count()
                    .max(1);
                let (chunk, tail) = rest.split_at(count);
                next_id = next_id.checked_add(1).context("part id overflow")?;
                let max_lsn = chunk.iter().map(|(_, lsn)| *lsn).max().unwrap();
                let inputs = chunk.iter().map(|(r, _)| r.clone()).collect::<Vec<_>>();
                let part = NativePart::build_logged(format!("{next_id:016x}"), &inputs, max_lsn)
                    .with_context(|| format!("freeze {count} rows for {}:{}", key.0, key.1))?;
                parts.push(Arc::new(part));
                rest = tail;
            }
            let mut days = self.days.write().unwrap();
            let day = days.get_mut(&key).unwrap();
            day.next_id = next_id;
            day.memory.extend(parts);
            pending.remove(&key);
        }
        Ok(cut)
    }

    pub fn flush(&self) -> Result<()> {
        self.flush_with(|| Ok(()), || Ok(()))
    }

    fn flush_with(
        &self,
        after_labels: impl Fn() -> Result<()>,
        after_data: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let _guard = self.flush_guard.lock().unwrap();
        let cut = self.rotate()?;
        let work: Vec<_> = self
            .days
            .read()
            .unwrap()
            .iter()
            .filter(|(_, day)| !day.memory.is_empty())
            .map(|(key, day)| (key.clone(), day.streams.clone(), day.memory.clone()))
            .collect();
        for (key, streams, parts) in work {
            make_dir(&self.root.join("tenants"))?;
            make_dir(&self.root.join("tenants").join(key.0.account.to_string()))?;
            make_dir(
                &self
                    .root
                    .join("tenants")
                    .join(key.0.account.to_string())
                    .join(key.0.project.to_string()),
            )?;
            make_dir(
                &self
                    .root
                    .join("tenants")
                    .join(key.0.account.to_string())
                    .join(key.0.project.to_string())
                    .join("partitions"),
            )?;
            let dir = partition_dir(&self.root, key.0, &key.1);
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
            sf_index::streams::publish(&index, &streams)?;
            {
                let mut days = self.days.write().unwrap();
                if let Some(day) = days.get_mut(&key) {
                    Arc::make_mut(&mut day.streams).mark_published();
                }
            }
            after_labels()?;
            let mut added = Vec::new();
            for part in parts {
                let tmp = self.root.join("tmp").join(format!(
                    "{}-{}-{}-{}",
                    key.0.account, key.0.project, key.1, part.meta.id
                ));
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
            self.commit_part(key.0, key.1.clone(), added, Vec::new())?;
            after_data()?;
        }
        if let Some(wal) = &self.wal
            && cut > self.checkpoint.load(Ordering::Acquire)
        {
            wal.checkpoint(cut)?;
            self.checkpoint.store(cut, Ordering::Release);
        }
        Ok(())
    }
}

impl Catalog for Storage {
    fn snapshot_tenant(&self, tenant: TenantId, range: TimeRange) -> Result<Arc<CatalogSnapshot>> {
        self.freeze()?;
        ensure!(range.start <= range.end, "invalid time range");
        let days = self.days.read().unwrap();
        let mut result = Vec::new();
        let start = (tenant, day_key(range.start));
        let end = (tenant, day_key(range.end));
        for ((_, key), day) in days.range(start..=end) {
            let parts = day
                .disk
                .iter()
                .chain(&day.memory)
                .filter(|p| range.overlaps(p.meta.min_ts, p.meta.max_ts))
                .cloned()
                .collect();
            result.push(PartitionSnapshot {
                tenant,
                day: key.clone(),
                streams: day.streams.clone(),
                parts,
            });
        }
        Ok(Arc::new(result))
    }

    fn commit_part(
        &self,
        tenant: TenantId,
        partition: DayKey,
        added: Vec<PartMeta>,
        removed: Vec<PartId>,
    ) -> Result<()> {
        let _guard = self.publish_guard.lock().unwrap();
        let key = (tenant, partition.clone());
        let (mut disk, memory, dir) = {
            let days = self.days.read().unwrap();
            let day = days.get(&key).context("unknown day")?;
            (day.disk.clone(), day.memory.clone(), day.dir.clone())
        };
        for meta in &added {
            ensure!(
                !disk.iter().any(|p| p.meta.id == meta.id),
                "part already published"
            );
            let part = if let Some(pending) = memory.iter().find(|p| p.meta == *meta) {
                pending.clone()
            } else {
                Arc::new(NativePart::open_in(dir.clone(), &meta.id)?)
            };
            ensure!(part.meta == *meta, "unexpected part identity");
            disk.push(part);
        }
        let removed_parts: Vec<_> = disk
            .iter()
            .filter(|part| removed.iter().any(|id| id == &part.meta.id))
            .cloned()
            .collect();
        ensure!(
            removed_parts.len() == removed.len(),
            "compaction removed an unknown part"
        );
        disk.retain(|part| !removed.iter().any(|id| id == &part.meta.id));
        let manifest = Manifest::new(disk.iter().map(|p| p.meta.id.clone()).collect())?;
        let data = partition_dir(&self.root, tenant, &partition).join("datadb");
        atomic_json(&data.join("parts.json"), &manifest)?;
        let mut days = self.days.write().unwrap();
        let day = days.get_mut(&key).unwrap();
        day.memory
            .retain(|p| !added.iter().any(|meta| meta.id == p.meta.id));
        day.durable_lsn = disk
            .iter()
            .map(|part| part.meta.max_wal_lsn)
            .max()
            .unwrap_or(day.durable_lsn);
        day.disk = disk;
        drop(days);
        self.retired_parts.lock().unwrap().extend(removed_parts);
        self.gc_parts(&key)?;
        Ok(())
    }
}

impl Storage {
    pub(crate) fn gc_parts(&self, key: &PartKey) -> Result<()> {
        let mut retired = self.retired_parts.lock().unwrap();
        let mut keep = Vec::new();
        for part in retired.drain(..) {
            if Arc::strong_count(&part) == 1 {
                let path = partition_dir(&self.root, key.0, &key.1)
                    .join("datadb")
                    .join(&part.meta.id);
                if path.exists() {
                    fs::remove_dir_all(path)?;
                }
            } else {
                keep.push(part);
            }
        }
        *retired = keep;
        Ok(())
    }
}
