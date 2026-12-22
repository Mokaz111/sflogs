use super::{Day, Streams, day_key};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sf_format::NativePart;
use sf_types::StreamLabels;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    format_version: u16,
    parts: Vec<String>,
    crc32c: u32,
}

impl Manifest {
    pub fn new(parts: Vec<String>) -> Result<Self> {
        let crc32c = sf_codec::crc32c(&serde_json::to_vec(&parts)?);
        Ok(Self {
            format_version: 1,
            parts,
            crc32c,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StreamManifest {
    format_version: u16,
    streams: BTreeMap<u64, StreamLabels>,
    crc32c: u32,
}

impl StreamManifest {
    pub fn new(labels: &BTreeMap<u64, StreamLabels>) -> Result<Self> {
        let crc32c = sf_codec::crc32c(&serde_json::to_vec(labels)?);
        Ok(Self {
            format_version: 1,
            streams: labels.clone(),
            crc32c,
        })
    }
}

pub(super) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(super) fn make_dir(path: &Path) -> Result<()> {
    if !path.is_dir() {
        fs::create_dir(path)?;
        sync_dir(path.parent().context("missing parent")?)?;
    }
    Ok(())
}

pub(super) fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(value)?)?;
    file.sync_all()?;
    fs::rename(tmp, path)?;
    sync_dir(path.parent().context("missing parent")?)
}

fn is_id(name: &str) -> bool {
    name.len() == 16
        && name
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn load_day(dir: &Path, key: &str) -> Result<Day> {
    let mapping = dir.join("indexdb/parts.json");
    let mut streams = Streams::default();
    if mapping.try_exists()? {
        let m: StreamManifest = serde_json::from_reader(File::open(mapping)?)?;
        ensure!(
            m.format_version == 1 && m.crc32c == sf_codec::crc32c(&serde_json::to_vec(&m.streams)?),
            "invalid stream manifest"
        );
        for (id, labels) in m.streams {
            ensure!(
                id == streams.labels.len() as u64 + 1 && streams.assign(&labels) == id,
                "ambiguous stream id or labels"
            );
        }
    }
    let mut day = Day {
        streams: Arc::new(streams),
        ..Day::default()
    };
    let data = dir.join("datadb");
    let manifest = data.join("parts.json");
    let mut ids = BTreeSet::new();
    let has_manifest = manifest.try_exists()?;
    if has_manifest {
        let m: Manifest = serde_json::from_reader(File::open(manifest)?)?;
        ensure!(
            m.format_version == 1 && m.crc32c == sf_codec::crc32c(&serde_json::to_vec(&m.parts)?),
            "invalid data manifest"
        );
        for id in m.parts {
            ensure!(
                is_id(&id) && ids.insert(id.clone()),
                "invalid or duplicate part id"
            );
            let part =
                NativePart::open(&data.join(&id)).with_context(|| format!("open part {id}"))?;
            ensure!(
                part.meta.id == id
                    && day_key(part.meta.min_ts) == key
                    && day_key(part.meta.max_ts) == key,
                "wrong part or partition"
            );
            for (sid, labels) in &part.meta.streams {
                ensure!(
                    day.streams.labels.get(sid) == Some(labels),
                    "missing or inconsistent stream {sid}"
                );
            }
            day.next_id = day.next_id.max(u64::from_str_radix(&id, 16)?);
            day.disk.push(Arc::new(part));
        }
    }
    // Never run GC against an unreadable manifest or unrelated directories.
    if data.is_dir() {
        for entry in fs::read_dir(data)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_dir() && is_id(&name) && !ids.contains(&name) {
                ensure!(has_manifest, "missing data manifest: {key}");
                fs::remove_dir_all(entry.path())?;
            }
        }
    }
    Ok(day)
}

pub(super) fn load(root: &Path) -> Result<(File, BTreeMap<String, Day>)> {
    fs::create_dir_all(root)?;
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("LOCK"))?;
    lock.try_lock()
        .context("storage directory is already locked")?;
    let version = root.join("format_version");
    if !version.try_exists()? {
        ensure!(
            fs::read_dir(root)?.all(|e| e.is_ok_and(|e| e.file_name() == "LOCK")),
            "refusing unversioned non-empty data directory"
        );
        atomic_json(&version, &1)?;
    }
    ensure!(
        fs::read_to_string(version)?.trim() == "1",
        "unsupported format version"
    );
    let tmp = root.join("tmp");
    make_dir(&tmp)?;
    for entry in fs::read_dir(&tmp)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    let partitions = root.join("partitions");
    make_dir(&partitions)?;
    let mut days = BTreeMap::new();
    for entry in fs::read_dir(partitions)? {
        let entry = entry?;
        let key = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid day"))?;
        ensure!(
            entry.file_type()?.is_dir()
                && key.len() == 8
                && key.bytes().all(|b| b.is_ascii_digit()),
            "invalid partition"
        );
        let day = load_day(&entry.path(), &key).with_context(|| format!("load partition {key}"))?;
        days.insert(key, day);
    }
    Ok((lock, days))
}
