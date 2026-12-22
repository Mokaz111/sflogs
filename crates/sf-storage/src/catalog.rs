use super::{Day, PartKey, day_key};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sf_format::{NativePart, PartitionDir};
use sf_types::TenantId;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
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
    let streams = sf_index::streams::load(&dir.join("indexdb"))?;
    let mut day = Day {
        streams: Arc::new(streams),
        dir: Arc::new(PartitionDir::new(dir)),
        ..Day::default()
    };
    let data = dir.join("datadb");
    let manifest = data.join("parts.json");
    let tmp = data.join("parts.json.tmp");
    if tmp.try_exists()? {
        fs::remove_file(tmp)?;
    }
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
            let part = NativePart::open_in(day.dir.clone(), &id)
                .with_context(|| format!("open part {id}"))?;
            ensure!(
                part.meta.id == id
                    && day_key(part.meta.min_ts) == key
                    && day_key(part.meta.max_ts) == key,
                "wrong part or partition"
            );
            for (sid, labels) in &part.meta.streams {
                ensure!(
                    day.streams.get(*sid) == Some(labels),
                    "missing or inconsistent stream {sid}"
                );
            }
            day.next_id = day.next_id.max(u64::from_str_radix(&id, 16)?);
            day.durable_lsn = day.durable_lsn.max(part.meta.max_wal_lsn);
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

pub(super) fn partition_dir(root: &Path, tenant: TenantId, day: &str) -> PathBuf {
    root.join("tenants")
        .join(tenant.account.to_string())
        .join(tenant.project.to_string())
        .join("partitions")
        .join(day)
}

fn parse_id(name: &str) -> Result<u32> {
    let id: u32 = name.parse().context("invalid tenant id")?;
    ensure!(id.to_string() == name, "non-canonical tenant id");
    Ok(id)
}

fn migrate_legacy(root: &Path) -> Result<()> {
    let legacy = root.join("partitions");
    let tenants = root.join("tenants");
    let dest = partition_dir(root, TenantId::DEFAULT, "")
        .parent()
        .context("missing tenant parent")?
        .to_owned();
    if legacy.is_dir() && !tenants.exists() {
        make_dir(&tenants)?;
        make_dir(&tenants.join("0"))?;
        make_dir(&dest)?;
        fs::rename(&legacy, dest.join("partitions"))?;
        sync_dir(&dest)?;
        sync_dir(root)?;
        atomic_json(&root.join("format_version"), &2)?;
        return Ok(());
    }
    if legacy.is_dir() && tenants.is_dir() && !dest.join("partitions").exists() {
        make_dir(&dest)?;
        fs::rename(&legacy, dest.join("partitions"))?;
        sync_dir(&dest)?;
        sync_dir(root)?;
        atomic_json(&root.join("format_version"), &2)?;
        return Ok(());
    }
    ensure!(
        !legacy.exists(),
        "legacy partitions/ coexists with tenants/"
    );
    if !tenants.exists() {
        make_dir(&tenants)?;
    }
    atomic_json(&root.join("format_version"), &2)?;
    Ok(())
}

fn load_tenant_days(
    root: &Path,
    tenant: TenantId,
    days: &mut BTreeMap<PartKey, Day>,
) -> Result<()> {
    let partitions = partition_dir(root, tenant, "")
        .parent()
        .unwrap()
        .join("partitions");
    if !partitions.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(&partitions)? {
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
        let day = load_day(&entry.path(), &key)
            .with_context(|| format!("load partition {tenant}/{key}"))?;
        days.insert((tenant, key), day);
    }
    Ok(())
}

pub(super) fn load(root: &Path) -> Result<(File, BTreeMap<PartKey, Day>)> {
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
        atomic_json(&version, &2)?;
        make_dir(&root.join("tenants"))?;
    }
    let text = fs::read_to_string(&version)?;
    match text.trim() {
        "1" => migrate_legacy(root)?,
        "2" => {
            ensure!(
                !root.join("partitions").exists(),
                "legacy partitions/ remains after format_version 2"
            );
            make_dir(&root.join("tenants"))?;
        }
        _ => anyhow::bail!("unsupported format version"),
    }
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
    let mut days = BTreeMap::new();
    for account in fs::read_dir(root.join("tenants"))? {
        let account = account?;
        let account_name = account
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid account id"))?;
        ensure!(account.file_type()?.is_dir(), "invalid account directory");
        let account_id = parse_id(&account_name)?;
        for project in fs::read_dir(account.path())? {
            let project = project?;
            let project_name = project
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid project id"))?;
            ensure!(project.file_type()?.is_dir(), "invalid project directory");
            let tenant = TenantId {
                account: account_id,
                project: parse_id(&project_name)?,
            };
            load_tenant_days(root, tenant, &mut days)?;
        }
    }
    Ok((lock, days))
}
