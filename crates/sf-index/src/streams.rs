//! Per-day stream dictionary and inverted index.
//!
//! M1 stored a single JSON mapping in `indexdb/parts.json`. M2 publishes
//! immutable index parts and still loads that mapping so existing directories
//! keep their Stream IDs.

use anyhow::{Context, Result, ensure};
use regex::Regex;
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use sf_codec::{decode_frame, encode_frame};
use sf_types::{StreamId, StreamLabels};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

#[derive(Clone, Debug, Default)]
pub struct Streams {
    labels: BTreeMap<StreamId, StreamLabels>,
    ids: BTreeMap<StreamLabels, StreamId>,
    inverted: BTreeMap<(String, String), RoaringTreemap>,
    published: u64,
    legacy: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyManifest {
    format_version: u16,
    streams: BTreeMap<u64, StreamLabels>,
    crc32c: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PartManifest {
    format_version: u16,
    parts: Vec<String>,
    crc32c: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexMeta {
    format_version: u16,
    id: String,
    streams: BTreeMap<u64, StreamLabels>,
    crc32c: u32,
}

impl Streams {
    pub fn assign(&mut self, labels: &StreamLabels) -> StreamId {
        if let Some(id) = self.ids.get(labels) {
            return *id;
        }
        let id = self.labels.len() as u64 + 1;
        self.ids.insert(labels.clone(), id);
        self.labels.insert(id, labels.clone());
        for (name, value) in labels {
            self.inverted
                .entry((name.clone(), value.clone()))
                .or_default()
                .insert(id);
        }
        id
    }

    pub fn get(&self, id: StreamId) -> Option<&StreamLabels> {
        self.labels.get(&id)
    }

    pub fn len(&self) -> usize {
        self.labels.len()
    }

    pub fn is_empty(&self) -> bool {
        self.labels.is_empty()
    }

    pub fn resolve(&self, matchers: &[(String, String)]) -> RoaringTreemap {
        if matchers.is_empty() {
            return self.labels.keys().copied().collect();
        }
        let mut sets = matchers.iter().map(|(name, value)| {
            self.inverted
                .get(&(name.clone(), value.clone()))
                .cloned()
                .unwrap_or_default()
        });
        let Some(mut acc) = sets.next() else {
            return RoaringTreemap::new();
        };
        for set in sets {
            acc &= set;
        }
        acc
    }

    pub fn resolve_regex(&self, name: &str, pattern: &str) -> Result<RoaringTreemap> {
        let regex = Regex::new(pattern)?;
        let mut ids = RoaringTreemap::new();
        for ((label, value), set) in &self.inverted {
            if label == name && regex.is_match(value) {
                ids |= set;
            }
        }
        Ok(ids)
    }

    pub fn mark_published(&mut self) {
        self.published = self.labels.len() as u64;
        self.legacy = false;
    }
}

pub fn load(dir: &Path) -> Result<Streams> {
    let mut streams = Streams::default();
    let manifest = dir.join("parts.json");
    if !manifest.try_exists()? {
        return Ok(streams);
    }
    let value: serde_json::Value = serde_json::from_reader(File::open(&manifest)?)?;
    if value.get("streams").is_some() {
        let legacy: LegacyManifest = serde_json::from_value(value)?;
        ensure!(
            legacy.format_version == 1
                && legacy.crc32c == sf_codec::crc32c(&serde_json::to_vec(&legacy.streams)?),
            "invalid stream manifest"
        );
        for (id, labels) in legacy.streams {
            ensure!(
                id == streams.labels.len() as u64 + 1 && streams.assign(&labels) == id,
                "ambiguous stream id or labels"
            );
        }
        streams.published = streams.labels.len() as u64;
        streams.legacy = true;
        return Ok(streams);
    }
    let parts: PartManifest = serde_json::from_value(value)?;
    ensure!(
        parts.format_version == 1
            && parts.crc32c == sf_codec::crc32c(&serde_json::to_vec(&parts.parts)?),
        "invalid index manifest"
    );
    let mut seen = BTreeSet::new();
    for id in &parts.parts {
        ensure!(
            is_id(id) && seen.insert(id.clone()),
            "invalid index part id"
        );
        load_part(&dir.join(id), id, &mut streams)?;
    }
    if dir.is_dir() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_dir() && is_id(&name) && !seen.contains(&name) {
                fs::remove_dir_all(entry.path())?;
            }
        }
    }
    streams.published = streams.labels.len() as u64;
    Ok(streams)
}

pub fn publish(dir: &Path, streams: &Streams) -> Result<()> {
    fs::create_dir_all(dir)?;
    if !streams.legacy
        && streams.published == streams.labels.len() as u64
        && dir.join("parts.json").try_exists()?
    {
        return Ok(());
    }
    let mut ids = if streams.legacy || !dir.join("parts.json").try_exists()? {
        Vec::new()
    } else {
        let current: PartManifest = serde_json::from_reader(File::open(dir.join("parts.json"))?)?;
        current.parts
    };
    let start = if streams.legacy {
        1
    } else {
        streams.published + 1
    };
    if start <= streams.labels.len() as u64 || streams.legacy || ids.is_empty() {
        let id = format!("{:016x}", ids.len() as u64 + 1);
        let staging = dir.join(format!("{id}.tmp"));
        if staging.exists() {
            fs::remove_dir_all(&staging)?;
        }
        fs::create_dir(&staging)?;
        write_part(&staging, &id, streams, start)?;
        File::open(&staging)?.sync_all()?;
        let target = dir.join(&id);
        if target.exists() {
            fs::remove_dir_all(&target)?;
        }
        fs::rename(&staging, &target)?;
        File::open(dir)?.sync_all()?;
        ids.push(id);
    }
    if streams.legacy {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_dir() && is_id(&name) && !ids.contains(&name) {
                fs::remove_dir_all(entry.path())?;
            }
        }
    }
    atomic_json(&dir.join("parts.json"), &part_manifest(ids)?)?;
    Ok(())
}

fn load_part(path: &Path, id: &str, streams: &mut Streams) -> Result<()> {
    let meta: IndexMeta = serde_json::from_reader(File::open(path.join("metadata.json"))?)?;
    let expected = meta.crc32c;
    let mut sealed = meta;
    sealed.crc32c = 0;
    ensure!(
        sealed.format_version == 1
            && sealed.id == id
            && sf_codec::crc32c(&serde_json::to_vec(&sealed)?) == expected,
        "invalid index metadata"
    );
    let items = fs::read(path.join("items.bin"))?;
    let decoded = decode_frame(&items).context("index items")?;
    ensure!(
        decoded == encode_items(&sealed.streams)?,
        "index items mismatch"
    );
    for (sid, labels) in sealed.streams {
        if let Some(existing) = streams.labels.get(&sid) {
            ensure!(existing == &labels, "conflicting stream {sid}");
            continue;
        }
        ensure!(
            sid == streams.labels.len() as u64 + 1 && streams.assign(&labels) == sid,
            "ambiguous stream id or labels"
        );
    }
    Ok(())
}

fn write_part(path: &Path, id: &str, streams: &Streams, start: u64) -> Result<()> {
    let slice: BTreeMap<_, _> = streams
        .labels
        .range(start..)
        .map(|(id, labels)| (*id, labels.clone()))
        .collect();
    ensure!(!slice.is_empty() || streams.is_empty(), "empty index part");
    let items = encode_frame(&encode_items(&slice)?, 1)?;
    fs::write(path.join("items.bin"), &items)?;
    File::open(path.join("items.bin"))?.sync_all()?;
    let index = encode_frame(&(slice.len() as u32).to_le_bytes(), 1)?;
    fs::write(path.join("index.bin"), &index)?;
    File::open(path.join("index.bin"))?.sync_all()?;
    let mut meta = IndexMeta {
        format_version: 1,
        id: id.into(),
        streams: slice,
        crc32c: 0,
    };
    meta.crc32c = sf_codec::crc32c(&serde_json::to_vec(&meta)?);
    let mut file = File::create(path.join("metadata.json"))?;
    file.write_all(&serde_json::to_vec(&meta)?)?;
    file.sync_all()?;
    Ok(())
}

fn encode_items(streams: &BTreeMap<u64, StreamLabels>) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(streams)?)
}

fn part_manifest(parts: Vec<String>) -> Result<PartManifest> {
    Ok(PartManifest {
        format_version: 1,
        crc32c: sf_codec::crc32c(&serde_json::to_vec(&parts)?),
        parts,
    })
}

fn is_id(name: &str) -> bool {
    name.len() == 16
        && name
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(value)?)?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    File::open(path.parent().context("missing parent")?)?.sync_all()?;
    Ok(())
}
