//! Segmented write-ahead log for normalized input batches.
#![forbid(unsafe_code)]

mod payload;
mod segment;

use anyhow::{Context, Result, ensure};
use segment::{SEGMENT_LIMIT, Segment, list_segments, replay_segment, scan_max_lsn};
use serde::{Deserialize, Serialize};
use sf_types::{InputRecord, TenantId};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const GROUP_WAIT: Duration = Duration::from_millis(20);
const GROUP_BYTES: u64 = 2 << 20;
const ASYNC_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Mode {
    None,
    Async,
    #[default]
    GroupCommit,
    Sync,
}

impl FromStr for Mode {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "none" => Ok(Self::None),
            "async" => Ok(Self::Async),
            "group_commit" => Ok(Self::GroupCommit),
            "sync" => Ok(Self::Sync),
            _ => anyhow::bail!(
                "invalid WAL mode {value:?}; expected none, async, group_commit or sync"
            ),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    lsn: u64,
    crc32c: u32,
}

struct Inner {
    mode: Mode,
    dir: PathBuf,
    last_lsn: u64,
    synced_lsn: u64,
    unsynced_bytes: u64,
    segment: Option<Segment>,
    next_segment: u64,
    syncing: bool,
    stop: bool,
}

struct State {
    inner: Mutex<Inner>,
    ready: Condvar,
}

pub struct Wal {
    state: Arc<State>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Wal {
    /// `floor` only raises the next allocated LSN. Replay skips `LSN <= checkpoint`,
    /// never a global maximum derived from published parts.
    pub fn open(
        dir: &Path,
        mode: Mode,
        floor: u64,
        mut replay: impl FnMut(u64, TenantId, Vec<InputRecord>) -> Result<()>,
    ) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let checkpoint = read_checkpoint(dir)?;
        let segments = list_segments(dir)?;
        let mut last_lsn = 0u64;
        let mut next_segment = 1u64;
        let mut first = true;
        for (i, (id, path)) in segments.iter().enumerate() {
            next_segment = next_segment.max(id + 1);
            let last = i + 1 == segments.len();
            last_lsn = replay_segment(path, last, last_lsn, checkpoint, first, &mut replay)
                .with_context(|| format!("replay {}", path.display()))?;
            first = false;
        }
        last_lsn = last_lsn.max(floor).max(checkpoint);
        let mut inner = Inner {
            mode,
            dir: dir.to_owned(),
            last_lsn,
            synced_lsn: last_lsn,
            unsynced_bytes: 0,
            segment: None,
            next_segment,
            syncing: false,
            stop: false,
        };
        if mode != Mode::None
            && let Some((id, path)) = segments.last()
        {
            let file = fs::OpenOptions::new().read(true).append(true).open(path)?;
            inner.segment = Some(Segment {
                id: *id,
                path: path.clone(),
                size: file.metadata()?.len(),
                file,
                max_lsn: last_lsn,
            });
        }
        let wal = Self {
            state: Arc::new(State {
                inner: Mutex::new(inner),
                ready: Condvar::new(),
            }),
            worker: Mutex::new(None),
        };
        if mode == Mode::Async {
            let state = wal.state.clone();
            let handle = thread::Builder::new()
                .name("wal-async".into())
                .spawn(move || async_loop(state))?;
            *wal.worker.lock().unwrap() = Some(handle);
        }
        Ok(wal)
    }

    pub fn append(&self, tenant: TenantId, rows: &[InputRecord]) -> Result<u64> {
        if rows.is_empty() {
            return Ok(self.last_lsn());
        }
        let mut inner = self.state.inner.lock().unwrap();
        inner.last_lsn = inner.last_lsn.checked_add(1).context("WAL LSN overflow")?;
        let lsn = inner.last_lsn;
        if inner.mode == Mode::None {
            return Ok(lsn);
        }
        rotate_if_needed(&mut inner)?;
        let written = {
            let segment = inner.segment.as_mut().context("WAL segment missing")?;
            let before = segment.size;
            segment.append(lsn, tenant, rows)?;
            segment.size - before
        };
        inner.unsynced_bytes += written;
        self.state.ready.notify_all();
        match inner.mode {
            Mode::None => unreachable!(),
            Mode::Async => Ok(lsn),
            Mode::Sync => {
                sync_locked(&mut inner)?;
                Ok(lsn)
            }
            Mode::GroupCommit => {
                group_commit(&self.state, inner, lsn)?;
                Ok(lsn)
            }
        }
    }

    pub fn checkpoint(&self, lsn: u64) -> Result<()> {
        let mut inner = self.state.inner.lock().unwrap();
        ensure!(lsn <= inner.last_lsn, "checkpoint beyond last LSN");
        if inner.mode == Mode::None {
            return Ok(());
        }
        sync_locked(&mut inner)?;
        write_checkpoint(&inner.dir, lsn)?;
        let keep = inner.segment.as_ref().map(|segment| segment.id);
        for (id, path) in list_segments(&inner.dir)? {
            if Some(id) == keep {
                continue;
            }
            if scan_max_lsn(&path)? <= lsn {
                fs::remove_file(path)?;
            }
        }
        File::open(&inner.dir)?.sync_all()?;
        Ok(())
    }

    pub fn last_lsn(&self) -> u64 {
        self.state.inner.lock().unwrap().last_lsn
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        {
            let mut inner = self.state.inner.lock().unwrap();
            inner.stop = true;
            if inner.mode != Mode::None {
                let _ = sync_locked(&mut inner);
            }
            self.state.ready.notify_all();
        }
        if let Some(handle) = self.worker.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}

fn async_loop(state: Arc<State>) {
    loop {
        thread::sleep(ASYNC_INTERVAL);
        let mut inner = state.inner.lock().unwrap();
        if inner.stop {
            break;
        }
        if inner.mode == Mode::Async {
            let _ = sync_locked(&mut inner);
        }
    }
}

fn rotate_if_needed(inner: &mut Inner) -> Result<()> {
    let need_new = inner
        .segment
        .as_ref()
        .is_none_or(|segment| segment.size >= SEGMENT_LIMIT);
    if need_new {
        if let Some(segment) = inner.segment.take() {
            segment.sync()?;
        }
        inner.segment = Some(Segment::create(&inner.dir, inner.next_segment)?);
        inner.next_segment += 1;
    }
    Ok(())
}

fn sync_locked(inner: &mut Inner) -> Result<()> {
    if let Some(segment) = &inner.segment {
        segment.sync()?;
    }
    inner.synced_lsn = inner.last_lsn;
    inner.unsynced_bytes = 0;
    Ok(())
}

fn group_commit(
    state: &State,
    mut inner: std::sync::MutexGuard<'_, Inner>,
    lsn: u64,
) -> Result<()> {
    if inner.synced_lsn >= lsn {
        return Ok(());
    }
    if inner.syncing {
        while inner.synced_lsn < lsn && !inner.stop {
            inner = state.ready.wait(inner).unwrap();
        }
        ensure!(inner.synced_lsn >= lsn, "WAL group commit aborted");
        return Ok(());
    }
    inner.syncing = true;
    let deadline = Instant::now() + GROUP_WAIT;
    while inner.unsynced_bytes < GROUP_BYTES && Instant::now() < deadline && !inner.stop {
        let timeout = deadline.saturating_duration_since(Instant::now());
        inner = state.ready.wait_timeout(inner, timeout).unwrap().0;
    }
    let result = sync_locked(&mut inner);
    inner.syncing = false;
    state.ready.notify_all();
    result?;
    ensure!(inner.synced_lsn >= lsn, "WAL group commit did not persist");
    Ok(())
}

fn read_checkpoint(dir: &Path) -> Result<u64> {
    let path = dir.join("checkpoint.json");
    if !path.try_exists()? {
        return Ok(0);
    }
    let checkpoint: Checkpoint = serde_json::from_reader(File::open(path)?)?;
    ensure!(
        checkpoint.crc32c == crc32c::crc32c(&checkpoint.lsn.to_le_bytes()),
        "invalid WAL checkpoint"
    );
    Ok(checkpoint.lsn)
}

fn write_checkpoint(dir: &Path, lsn: u64) -> Result<()> {
    let tmp = dir.join("checkpoint.json.tmp");
    let checkpoint = Checkpoint {
        lsn,
        crc32c: crc32c::crc32c(&lsn.to_le_bytes()),
    };
    let mut file = File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(&checkpoint)?)?;
    file.sync_all()?;
    fs::rename(tmp, dir.join("checkpoint.json"))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sf_types::{LogRecord, StreamLabels};
    use tempfile::tempdir;

    fn row(message: &str) -> InputRecord {
        InputRecord {
            record: LogRecord {
                timestamp: 1,
                stream_id: 0,
                message: message.into(),
                fields: Default::default(),
            },
            labels: StreamLabels::new(),
            raw_bytes: message.len() as u64,
        }
    }

    #[test]
    fn group_commit_survives_reopen_and_torn_tail() -> Result<()> {
        let dir = tempdir()?;
        let wal_dir = dir.path().join("wal");
        {
            let wal = Wal::open(&wal_dir, Mode::GroupCommit, 0, |_, _, _| Ok(()))?;
            assert_eq!(wal.append(TenantId::DEFAULT, &[row("a")])?, 1);
            assert_eq!(wal.append(TenantId::DEFAULT, &[row("b")])?, 2);
            wal.checkpoint(1)?;
        }
        let segment = wal_dir.join("0000000000000001.wal");
        let mut bytes = fs::read(&segment)?;
        bytes.extend_from_slice(b"torn");
        fs::write(&segment, bytes)?;
        let mut seen = Vec::new();
        let wal = Wal::open(&wal_dir, Mode::GroupCommit, 0, |lsn, tenant, rows| {
            assert_eq!(tenant, TenantId::DEFAULT);
            seen.push((lsn, rows[0].record.message.clone()));
            Ok(())
        })?;
        assert_eq!(seen, vec![(2, "b".into())]);
        assert_eq!(wal.append(TenantId::DEFAULT, &[row("c")])?, 3);
        Ok(())
    }

    #[test]
    fn floor_does_not_skip_uncheckpointed_records() -> Result<()> {
        let dir = tempdir()?;
        let wal_dir = dir.path().join("wal");
        {
            let wal = Wal::open(&wal_dir, Mode::Sync, 0, |_, _, _| Ok(()))?;
            wal.append(TenantId::DEFAULT, &[row("keep")])?;
        }
        let mut seen = Vec::new();
        Wal::open(&wal_dir, Mode::Sync, 9, |lsn, _, _| {
            seen.push(lsn);
            Ok(())
        })?;
        assert_eq!(seen, vec![1]);
        Ok(())
    }

    #[test]
    fn tenant_survives_reopen() -> Result<()> {
        let dir = tempdir()?;
        let wal_dir = dir.path().join("wal");
        let tenant = TenantId {
            account: 1,
            project: 2,
        };
        {
            let wal = Wal::open(&wal_dir, Mode::Sync, 0, |_, _, _| Ok(()))?;
            wal.append(tenant, &[row("keep")])?;
        }
        let mut seen = Vec::new();
        Wal::open(&wal_dir, Mode::Sync, 0, |_, got, rows| {
            seen.push((got, rows[0].record.message.clone()));
            Ok(())
        })?;
        assert_eq!(seen, vec![(tenant, "keep".into())]);
        Ok(())
    }
}
