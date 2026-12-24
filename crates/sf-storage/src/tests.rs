use super::*;
use sf_types::LogRecord;
use tempfile::tempdir;

fn row(time: i64, app: &str) -> InputRecord {
    InputRecord {
        record: LogRecord {
            timestamp: time,
            stream_id: 0,
            message: "payment error".into(),
            fields: BTreeMap::new(),
        },
        labels: BTreeMap::from([("app".into(), app.into())]),
        raw_bytes: 60,
    }
}

#[test]
fn day_scoped_ids_survive_restart_and_new_writes() -> Result<()> {
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 4)?;
    ensure!(Storage::open(dir.path(), 1).is_err(), "lock not enforced");
    db.insert(vec![
        row(-1, "checkout"),
        row(0, "cart"),
        row(1, "checkout"),
    ])?;
    let before = db.snapshot(TimeRange::ALL)?;
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].day, "19691231");
    assert_eq!(before[1].day, "19700101");
    db.flush()?;
    assert_eq!(before[0].parts.len(), 1);
    drop(db);
    let db = Storage::open(dir.path(), 2)?;
    db.insert(vec![row(2, "checkout"), row(2, "catalog")])?;
    db.flush()?;
    let after = db.snapshot(TimeRange::ALL)?;
    for (day, id, app) in [
        (0, 1, "checkout"),
        (1, 1, "cart"),
        (1, 2, "checkout"),
        (1, 3, "catalog"),
    ] {
        assert_eq!(
            after[day].streams.get_stream_labels(id)?,
            Some(row(0, app).labels)
        );
    }
    assert_eq!(after[1].parts.len(), 2);
    assert_eq!(after[1].parts[1].meta.streams[&2]["app"], "checkout");
    assert_eq!(before[1].streams.get_stream_labels(3)?, None);
    Ok(())
}

#[test]
fn crash_after_stream_publish() -> Result<()> {
    const KEY: &str = "SF_TEST_STREAM_CRASH_DIR";
    if let Some(dir) = std::env::var_os(KEY) {
        let db = Storage::open(dir, 2)?;
        db.insert(vec![row(0, "new")])?;
        db.flush_with(|| std::process::exit(73), || Ok(()))?;
        panic!("failpoint did not fire");
    }
    let dir = tempdir()?;
    {
        let db = Storage::open(dir.path(), 2)?;
        db.insert(vec![row(0, "existing")])?;
        db.flush()?;
    }
    let child = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "tests::crash_after_stream_publish"])
        .env(KEY, dir.path())
        .status()?;
    assert_eq!(child.code(), Some(73));
    let db = Storage::open(dir.path(), 2)?;
    let snap = db.snapshot(TimeRange::ALL)?;
    // WAL replays the unpublished row after the label-only crash.
    assert_eq!(snap[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 2);
    assert_eq!(
        snap[0].streams.get_stream_labels(2)?,
        Some(row(0, "new").labels)
    );
    db.insert(vec![row(1, "other"), row(2, "new")])?;
    db.flush()?;
    let snap = db.snapshot(TimeRange::ALL)?;
    let last = snap[0].parts.last().unwrap();
    assert_eq!(last.meta.streams[&2]["app"], "new");
    assert_eq!(last.meta.streams[&3]["app"], "other");
    Ok(())
}

#[test]
fn invalid_manifest_or_missing_mapping_fails_closed() -> Result<()> {
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 1)?;
    db.insert(vec![row(1, "svc")])?;
    db.flush()?;
    drop(db);
    let day = dir.path().join("tenants/0/0/partitions/19700101");
    let parts = day.join("datadb/parts.json");
    let original = fs::read(&parts)?;
    let mut m: serde_json::Value = serde_json::from_slice(&original)?;
    m["parts"] = serde_json::json!([]);
    fs::write(&parts, serde_json::to_vec(&m)?)?;
    assert!(Storage::open(dir.path(), 1).is_err());
    fs::remove_file(&parts)?;
    assert!(Storage::open(dir.path(), 1).is_err());
    assert!(day.join("datadb/0000000000000001").is_dir());
    fs::write(&parts, original)?;
    let orphan = day.join("datadb/0000000000000002");
    fs::create_dir(&orphan)?;
    drop(Storage::open(dir.path(), 1)?);
    assert!(!orphan.exists());
    fs::remove_file(day.join("indexdb/parts.json"))?;
    assert!(Storage::open(dir.path(), 1).is_err());
    Ok(())
}

#[test]
fn concurrent_shards_do_not_duplicate_during_flush() -> Result<()> {
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 4)?;
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..100 {
                    db.insert(vec![row(42, "shared")]).unwrap();
                }
            });
        }
        scope.spawn(|| db.flush().unwrap());
    });
    db.flush()?;
    drop(db);
    let db = Storage::open(dir.path(), 1)?;
    let snap = db.snapshot(TimeRange::ALL)?;
    assert_eq!(snap[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 400);
    Ok(())
}

#[test]
fn wal_recovers_unflushed_rows_without_duplicates() -> Result<()> {
    let dir = tempdir()?;
    {
        let db = Storage::open(dir.path(), 2)?;
        db.insert(vec![row(1, "cart"), row(86_400_000_000_000, "cart")])?;
        db.flush()?;
        db.insert(vec![row(2, "cart")])?;
    }
    let db = Storage::open(dir.path(), 2)?;
    let snap = db.snapshot(TimeRange::ALL)?;
    let rows: u64 = snap
        .iter()
        .flat_map(|day| &day.parts)
        .map(|p| p.meta.rows)
        .sum();
    assert_eq!(rows, 3);
    Ok(())
}

#[test]
fn crash_after_one_day_publish_replays_the_other_day() -> Result<()> {
    const KEY: &str = "SF_TEST_DAY_CRASH_DIR";
    if let Some(dir) = std::env::var_os(KEY) {
        let db = Storage::open(dir, 2)?;
        db.insert(vec![row(1, "a"), row(86_400_000_000_000, "b")])?;
        db.flush_with(|| Ok(()), || std::process::exit(74))?;
        panic!("failpoint did not fire");
    }
    let dir = tempdir()?;
    let child = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "tests::crash_after_one_day_publish_replays_the_other_day",
        ])
        .env(KEY, dir.path())
        .status()?;
    assert_eq!(child.code(), Some(74));
    let db = Storage::open(dir.path(), 2)?;
    let snap = db.snapshot(TimeRange::ALL)?;
    let rows: u64 = snap
        .iter()
        .flat_map(|day| &day.parts)
        .map(|p| p.meta.rows)
        .sum();
    assert_eq!(rows, 2);
    assert_eq!(snap.len(), 2);
    Ok(())
}

#[test]
fn compaction_and_retention_keep_live_rows() -> Result<()> {
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 1)?;
    db.set_retention_days(1);
    for i in 0..4 {
        db.insert(vec![row(10 + i, "svc")])?;
        db.flush()?;
    }
    let before = db.snapshot(TimeRange::ALL)?;
    assert!(before[0].parts.len() >= 4);
    db.compact()?;
    let after = db.snapshot(TimeRange::ALL)?;
    assert_eq!(after[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 4);
    assert!(after[0].parts.len() < before[0].parts.len());
    db.insert(vec![row(1, "old")])?;
    db.flush()?;
    // 1970-01-01 is far older than one retention day.
    db.retain()?;
    let snap = db.snapshot(TimeRange::ALL)?;
    assert!(snap.iter().all(|day| day.day != "19700101"));
    assert!(!dir.path().join("tenants/0/0/partitions/19700101").exists());
    Ok(())
}

#[test]
fn tenants_isolate_identical_stream_labels() -> Result<()> {
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 2)?;
    let a = TenantId {
        account: 1,
        project: 0,
    };
    let b = TenantId {
        account: 2,
        project: 0,
    };
    db.insert_tenant(a, vec![row(1, "cart")])?;
    db.insert_tenant(b, vec![row(1, "cart")])?;
    db.flush()?;
    let left = db.snapshot_tenant(a, TimeRange::ALL)?;
    let right = db.snapshot_tenant(b, TimeRange::ALL)?;
    let none = db.snapshot(TimeRange::ALL)?;
    assert_eq!(left[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 1);
    assert_eq!(right[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 1);
    assert!(none.is_empty());
    assert_eq!(
        left[0].streams.get_stream_labels(1)?,
        Some(row(1, "cart").labels)
    );
    assert_eq!(
        right[0].streams.get_stream_labels(1)?,
        Some(row(1, "cart").labels)
    );
    drop(db);
    let db = Storage::open(dir.path(), 1)?;
    assert_eq!(
        db.snapshot_tenant(a, TimeRange::ALL)?[0]
            .parts
            .iter()
            .map(|p| p.meta.rows)
            .sum::<u64>(),
        1
    );
    assert_eq!(
        db.snapshot_tenant(b, TimeRange::ALL)?[0]
            .parts
            .iter()
            .map(|p| p.meta.rows)
            .sum::<u64>(),
        1
    );
    Ok(())
}

#[test]
fn migrate_legacy_partitions_to_default_tenant() -> Result<()> {
    let dir = tempdir()?;
    {
        let db = Storage::open(dir.path(), 1)?;
        db.insert(vec![row(1, "cart")])?;
        db.flush()?;
    }
    let legacy = dir.path().join("partitions");
    fs::rename(dir.path().join("tenants/0/0/partitions"), &legacy)?;
    fs::remove_dir_all(dir.path().join("tenants"))?;
    fs::write(dir.path().join("format_version"), b"1")?;
    let db = Storage::open(dir.path(), 1)?;
    let snap = db.snapshot(TimeRange::ALL)?;
    assert_eq!(snap[0].parts.iter().map(|p| p.meta.rows).sum::<u64>(), 1);
    assert!(dir.path().join("tenants/0/0/partitions/19700101").is_dir());
    assert!(!dir.path().join("partitions").exists());
    assert_eq!(
        fs::read_to_string(dir.path().join("format_version"))?.trim(),
        "2"
    );
    Ok(())
}

#[test]
fn compaction_keeps_streams_that_share_a_block() -> Result<()> {
    use sf_format::{PartScanner, PushdownPredicate};
    // Two tiny streams per part; compaction packs all of them into one block.
    let dir = tempdir()?;
    let db = Storage::open(dir.path(), 1)?;
    for i in 0..4 {
        db.insert(vec![
            row(10 + i, &format!("app-{i}")),
            row(10 + i, &format!("app-{i}b")),
        ])?;
        db.flush()?;
    }
    let rows = |db: &Storage| -> Result<Vec<(i64, String)>> {
        let mut rows = Vec::new();
        for day in db.snapshot(TimeRange::ALL)?.iter() {
            for part in &day.parts {
                for loc in part.prune_blocks(&PushdownPredicate::default())? {
                    let batch = part.scan_block(&loc, &[])?;
                    for i in 0..batch.num_rows {
                        let labels = day.streams.get_stream_labels(batch.stream_ids[i])?;
                        rows.push((batch.timestamps[i], labels.unwrap()["app"].clone()));
                    }
                }
            }
        }
        rows.sort();
        Ok(rows)
    };
    let before = rows(&db)?;
    assert_eq!(before.len(), 8);
    db.compact()?;
    let snapshot = db.snapshot(TimeRange::ALL)?;
    let part = &snapshot[0].parts[0];
    assert_eq!((snapshot[0].parts.len(), part.meta.blocks), (1, 1));
    assert_eq!(part.meta.streams.len(), 8);
    assert_eq!(rows(&db)?, before);
    Ok(())
}
