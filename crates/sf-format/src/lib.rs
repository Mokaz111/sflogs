//! Immutable Native parts. Memory and disk use the same framed byte streams.
//! V2 lets small streams share a block; V1 parts stay readable.
#![forbid(unsafe_code)]

mod build;
mod column;
mod index;
mod io;

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use sf_types::{ColumnBatch, InputRecord, StreamLabels, TimeRange};

pub use index::BlockLocator;
use index::Page;
use io::Storage;
pub use io::{PartitionDir, RangeReader};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FileMeta {
    pub size: u64,
    pub crc32c: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PartMeta {
    pub format_version: u16,
    pub id: String,
    pub rows: u64,
    pub blocks: u64,
    pub raw_bytes: u64,
    /// Total bytes of all binary files, including frame headers.
    pub compressed_bytes: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub max_wal_lsn: u64,
    pub streams: BTreeMap<u64, StreamLabels>,
    pub num_shards: u8,
    pub files: BTreeMap<String, FileMeta>,
    /// CRC of the compact JSON serialization with this field set to zero.
    pub metadata_crc32c: u32,
}

impl PartMeta {
    fn seal(&mut self) -> Result<()> {
        self.metadata_crc32c = 0;
        self.metadata_crc32c = sf_codec::crc32c(&serde_json::to_vec(self)?);
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.format_version, 1 | 2),
            "unsupported Native Part version"
        );
        ensure!(
            !self.id.is_empty() && !self.streams.is_empty(),
            "empty part"
        );
        // V1 gives every block a single stream, so there are at least as many
        // blocks as streams. V2 may pack small streams together.
        ensure!(
            self.rows >= self.blocks
                && self.rows.div_ceil(sf_codec::MAX_ROWS as u64) <= self.blocks
                && (self.format_version == 2 || self.blocks >= self.streams.len() as u64),
            "invalid part counts"
        );
        ensure!(
            self.min_ts <= self.max_ts && day(self.min_ts) == day(self.max_ts),
            "invalid part time bounds"
        );
        ensure!((1..=128).contains(&self.num_shards), "invalid shard count");
        let names = io::file_names(self.num_shards);
        ensure!(self.files.len() == names.len(), "invalid part file count");
        let mut total = 0_u64;
        for name in names {
            let file = self
                .files
                .get(&name)
                .with_context(|| format!("missing {name}"))?;
            if file.size == 0 {
                ensure!(file.crc32c == 0, "nonzero checksum for empty {name}");
            }
            total = total.checked_add(file.size).context("part size overflow")?;
        }
        ensure!(total == self.compressed_bytes, "invalid compressed size");
        Ok(())
    }
}

fn day(ts: i64) -> i64 {
    ts.div_euclid(86_400_000_000_000)
}

#[derive(Debug, Clone)]
pub struct PushdownPredicate {
    pub range: TimeRange,
    pub streams: Option<RoaringTreemap>,
}

impl Default for PushdownPredicate {
    fn default() -> Self {
        Self {
            range: TimeRange::ALL,
            streams: None,
        }
    }
}

pub trait PartScanner: Send + Sync {
    /// Returns whole candidate blocks. The caller applies any remaining row filter.
    fn prune_blocks(&self, predicate: &PushdownPredicate) -> Result<Vec<BlockLocator>>;
    /// An empty projection reads all columns present in this block, including `_msg`.
    fn scan_block(&self, loc: &BlockLocator, projection: &[String]) -> Result<ColumnBatch>;
}

#[derive(Debug)]
pub struct NativePart {
    pub meta: PartMeta,
    storage: Storage,
    pages: Vec<Page>,
    names: Vec<String>,
    ids: HashMap<String, u32>,
    shards: Vec<u8>,
}

impl NativePart {
    /// Rows must be sorted by (stream_id, timestamp) and belong to one UTC day.
    pub fn build(id: String, rows: &[InputRecord]) -> Result<Self> {
        Self::build_logged(id, rows, 0)
    }

    pub fn build_logged(id: String, rows: &[InputRecord], max_lsn: u64) -> Result<Self> {
        let (meta, storage) = build::encode(id, rows, max_lsn)?;
        Self::load(meta, storage)
    }

    /// Write and fsync an already-created empty staging directory. Publication
    /// (rename and parent-directory fsync) belongs to the storage layer.
    pub fn write_to(&self, path: &Path) -> Result<()> {
        ensure!(
            fs::read_dir(path)?.next().is_none(),
            "part directory not empty"
        );
        let mut meta = self.meta.clone();
        meta.seal()?;
        meta.validate()?;
        for (name, info) in &meta.files {
            let mut out = File::create_new(path.join(name))?;
            self.storage.copy_checked(name, info, &mut out)?;
            out.sync_all()?;
        }
        let file = File::create_new(path.join("metadata.json"))?;
        let mut writer = BufWriter::new(&file);
        serde_json::to_writer_pretty(&mut writer, &meta)?;
        writer.flush()?;
        file.sync_all()?;
        #[cfg(unix)]
        File::open(path)?.sync_all()?;
        Ok(())
    }

    /// Check the manifest, file set, sizes, dictionaries and sparse index now.
    /// Other frames are range-read and CRC-checked only when visited.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_disk(Arc::new(PartitionDir::new(path)), PathBuf::new())
    }

    pub fn open_in(dir: Arc<PartitionDir>, id: &str) -> Result<Self> {
        ensure!(
            id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid part id"
        );
        Self::open_disk(dir, Path::new("datadb").join(id))
    }

    fn open_disk(dir: Arc<PartitionDir>, relative: PathBuf) -> Result<Self> {
        let data = dir.with_path(|path| fs::read(path.join(&relative).join("metadata.json")))?;
        let mut meta: PartMeta = serde_json::from_slice(&data)?;
        let expected = meta.metadata_crc32c;
        meta.seal()?;
        ensure!(meta.metadata_crc32c == expected, "metadata CRC32C mismatch");
        Self::load(meta, Storage::Disk(dir, relative))
    }

    fn load(meta: PartMeta, storage: Storage) -> Result<Self> {
        meta.validate()?;
        storage.validate_files(&meta)?;
        let (names, shards) = index::dictionary(&storage, &meta)?;
        let ids: HashMap<_, _> = names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), i as u32))
            .collect();
        ensure!(ids.len() == names.len(), "duplicate column name");
        let pages = index::pages(&storage, &meta)?;
        Ok(Self {
            meta,
            storage,
            pages,
            names,
            ids,
            shards,
        })
    }

    /// Optional full-file CRC scrub, without decoding or caching values.
    pub fn verify(&self) -> Result<()> {
        self.meta.validate()?;
        self.storage.validate_files(&self.meta)?;
        for (name, info) in &self.meta.files {
            self.storage
                .copy_checked(name, info, &mut std::io::sink())?;
        }
        Ok(())
    }
}

impl PartScanner for NativePart {
    fn prune_blocks(&self, predicate: &PushdownPredicate) -> Result<Vec<BlockLocator>> {
        self.candidates(predicate)
    }

    fn scan_block(&self, loc: &BlockLocator, projection: &[String]) -> Result<ColumnBatch> {
        self.read_block(loc, projection)
    }
}
