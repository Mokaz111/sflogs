//! On-disk WAL records. A torn tail is recoverable; damage before the last
//! complete record is not.

use super::payload;
use anyhow::{Context, Result, bail, ensure};
use sf_types::{InputRecord, TenantId};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub(super) const MAX_PAYLOAD: usize = 32 << 20;
const MAGIC: [u8; 2] = *b"WL";
const HEADER: usize = 20;
pub(super) const SEGMENT_LIMIT: u64 = 128 << 20;

pub(super) fn segment_name(id: u64) -> String {
    format!("{id:016x}.wal")
}

pub(super) fn list_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    if !dir.try_exists()? {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == "checkpoint.json" || name == "checkpoint.json.tmp" {
            continue;
        }
        let Some(stem) = name.strip_suffix(".wal") else {
            bail!("unexpected WAL file {name}");
        };
        ensure!(
            stem.len() == 16
                && stem
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "invalid WAL segment name {name}"
        );
        ensure!(entry.file_type()?.is_file(), "WAL segment is not a file");
        out.push((u64::from_str_radix(stem, 16)?, entry.path()));
    }
    out.sort_by_key(|(id, _)| *id);
    Ok(out)
}

const FLAG_TENANT: u8 = 1;

fn encode_record(lsn: u64, tenant: TenantId, rows: &[InputRecord]) -> Result<Vec<u8>> {
    let (codec, body) = payload::encode(rows)?;
    let mut payload = Vec::with_capacity(8 + body.len());
    payload.extend(tenant.account.to_le_bytes());
    payload.extend(tenant.project.to_le_bytes());
    payload.extend(body);
    ensure!(payload.len() <= MAX_PAYLOAD, "WAL batch too large");
    let mut out = Vec::with_capacity(HEADER + payload.len());
    out.extend(MAGIC);
    out.push(FLAG_TENANT);
    out.push(codec);
    out.extend(lsn.to_le_bytes());
    out.extend((payload.len() as u32).to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&out), &payload);
    out.extend(crc.to_le_bytes());
    out.extend(payload);
    Ok(out)
}

fn decode_header(header: &[u8; HEADER]) -> Result<(u8, u8, u64, usize, u32)> {
    ensure!(header[..2] == MAGIC, "invalid WAL magic");
    ensure!(
        header[2] == 0 || header[2] == FLAG_TENANT,
        "unsupported WAL flags"
    );
    let flags = header[2];
    let codec = header[3];
    let lsn = u64::from_le_bytes(header[4..12].try_into()?);
    let len = u32::from_le_bytes(header[12..16].try_into()?) as usize;
    let crc = u32::from_le_bytes(header[16..20].try_into()?);
    ensure!(len <= MAX_PAYLOAD, "WAL payload too large");
    Ok((flags, codec, lsn, len, crc))
}

fn decode_payload(flags: u8, codec: u8, payload: &[u8]) -> Result<(TenantId, Vec<InputRecord>)> {
    if flags == 0 {
        return Ok((TenantId::DEFAULT, payload::decode(codec, payload)?));
    }
    ensure!(payload.len() >= 8, "short WAL tenant");
    let tenant = TenantId {
        account: u32::from_le_bytes(payload[..4].try_into()?),
        project: u32::from_le_bytes(payload[4..8].try_into()?),
    };
    Ok((tenant, payload::decode(codec, &payload[8..])?))
}

pub(super) struct Segment {
    pub id: u64,
    #[allow(dead_code)]
    pub path: PathBuf,
    pub file: File,
    pub size: u64,
    pub max_lsn: u64,
}

impl Segment {
    pub fn create(dir: &Path, id: u64) -> Result<Self> {
        let path = dir.join(segment_name(id));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .append(true)
            .open(&path)?;
        file.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(Self {
            id,
            path,
            file,
            size: 0,
            max_lsn: 0,
        })
    }

    pub fn append(&mut self, lsn: u64, tenant: TenantId, rows: &[InputRecord]) -> Result<()> {
        let record = encode_record(lsn, tenant, rows)?;
        self.file.write_all(&record)?;
        self.size += record.len() as u64;
        self.max_lsn = lsn;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }
}

pub(super) fn replay_segment(
    path: &Path,
    last: bool,
    mut prev_lsn: u64,
    checkpoint: u64,
    first_segment: bool,
    replay: &mut impl FnMut(u64, TenantId, Vec<InputRecord>) -> Result<()>,
) -> Result<u64> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut max_lsn = prev_lsn;
    let mut seen = false;
    while offset < len {
        if len - offset < HEADER as u64 {
            ensure!(last, "truncated WAL header in the middle of the log");
            truncate(path, offset)?;
            break;
        }
        let mut header = [0u8; HEADER];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut header)?;
        let decoded = decode_header(&header);
        let Ok((flags, codec, lsn, payload_len, expected)) = decoded else {
            ensure!(last, "corrupt WAL header in the middle of the log");
            truncate(path, offset)?;
            break;
        };
        let record_len = HEADER as u64 + payload_len as u64;
        if len - offset < record_len {
            ensure!(last, "truncated WAL payload in the middle of the log");
            truncate(path, offset)?;
            break;
        }
        let mut payload = vec![0u8; payload_len];
        file.read_exact(&mut payload)?;
        let crc = crc32c::crc32c_append(crc32c::crc32c(&header[..16]), &payload);
        if crc != expected {
            ensure!(last && offset + record_len == len, "WAL CRC32C mismatch");
            truncate(path, offset)?;
            break;
        }
        if !seen && first_segment && prev_lsn == 0 {
            ensure!(lsn >= 1, "WAL LSN must start at 1");
        } else {
            ensure!(lsn == prev_lsn + 1, "WAL LSN gap or reuse");
        }
        seen = true;
        prev_lsn = lsn;
        max_lsn = lsn;
        if lsn > checkpoint {
            let (tenant, rows) = decode_payload(flags, codec, &payload)
                .with_context(|| format!("decode WAL LSN {lsn}"))?;
            replay(lsn, tenant, rows)?;
        }
        offset += record_len;
    }
    Ok(max_lsn)
}

pub(super) fn scan_max_lsn(path: &Path) -> Result<u64> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut max = 0u64;
    while offset + HEADER as u64 <= len {
        let mut header = [0u8; HEADER];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut header)?;
        if header[..2] != MAGIC {
            break;
        }
        let lsn = u64::from_le_bytes(header[4..12].try_into()?);
        let payload = u32::from_le_bytes(header[12..16].try_into()?) as u64;
        if offset + HEADER as u64 + payload > len {
            break;
        }
        max = lsn;
        offset += HEADER as u64 + payload;
    }
    Ok(max)
}

fn truncate(path: &Path, offset: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(offset)?;
    file.sync_all()?;
    Ok(())
}
