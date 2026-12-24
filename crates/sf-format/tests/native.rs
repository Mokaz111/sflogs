use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use anyhow::Result;
use bytes::Bytes;
use sf_format::{NativePart, PartScanner, PushdownPredicate, RangeReader};
use sf_types::{Cmp, ColumnBatch, ColumnPrune, InputRecord, LogRecord, ScalarValue::*, TimeRange};
use tempfile::tempdir;

fn row(stream_id: u64, timestamp: i64, message: &str) -> InputRecord {
    InputRecord {
        record: LogRecord {
            timestamp,
            stream_id,
            message: message.into(),
            fields: BTreeMap::new(),
        },
        labels: BTreeMap::from([("app".into(), format!("api-{stream_id}"))]),
        raw_bytes: 100,
    }
}

fn golden() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/v1")
}

fn sample() -> Vec<InputRecord> {
    let mut rows = vec![
        row(7, 11, "hello"),
        row(7, 11, ""),
        row(7, 15, "你好"),
        row(7, 20, "世界"),
        row(u64::MAX, 5, "last"),
    ];
    for (i, row) in rows[..4].iter_mut().enumerate() {
        row.record.fields = BTreeMap::from([
            (
                "ok".into(),
                [Bool(true), Missing, Null, Bool(false)][i].clone(),
            ),
            ("code".into(), Int64(200 + i as i64)),
            ("env".into(), Utf8("prod".into())),
            ("ip".into(), Utf8(format!("10.0.0.{i}"))),
            (
                "value".into(),
                [Null, Missing, Utf8("".into()), Int64(1)][i].clone(),
            ),
            ("optional".into(), if i == 0 { Null } else { Missing }),
            ("absent".into(), Missing),
        ]);
    }
    rows
}

fn scan(part: &dyn PartScanner) -> Result<Vec<ColumnBatch>> {
    part.prune_blocks(&PushdownPredicate::default())?
        .iter()
        .map(|loc| part.scan_block(loc, &[]))
        .collect()
}

#[test]
fn fixed_v1_part_decodes() -> Result<()> {
    let part = NativePart::open(&golden())?;
    part.verify()?;
    assert_eq!(part.meta.id, "v1");
    assert_eq!(
        (part.meta.rows, part.meta.raw_bytes, part.meta.blocks),
        (5, 500, 2)
    );
    assert_eq!(
        (part.meta.min_ts, part.meta.max_ts, part.meta.max_wal_lsn),
        (5, 20, 0)
    );
    assert_eq!(part.meta.streams[&7]["app"], "api-7");
    assert_eq!(part.meta.files.len(), 11);
    let batches = scan(&part)?;
    let b = &batches[0];
    assert_eq!(b.timestamps, [11, 11, 15, 20]);
    assert_eq!(b.stream_ids, [7; 4]);
    assert_eq!(b.num_rows, 4);
    assert!(b.selection.is_none());
    assert_eq!(b.columns.len(), 7);
    let column = |name| b.columns.iter().find(|c| c.name == name).unwrap();
    let values = |name| (0..4).map(|i| column(name).value(i)).collect::<Vec<_>>();
    assert_eq!(
        values("_msg"),
        ["hello", "", "你好", "世界"].map(|s| Utf8(s.into()))
    );
    assert_eq!(values("env"), vec![Utf8("prod".into()); 4]);
    assert_eq!(values("code"), [200, 201, 202, 203].map(Int64));
    assert_eq!(
        values("ip"),
        [0, 1, 2, 3].map(|i| Utf8(format!("10.0.0.{i}")))
    );
    assert_eq!(values("optional"), [Null, Missing, Missing, Missing]);
    assert_eq!(values("ok"), [Bool(true), Missing, Null, Bool(false)]);
    assert_eq!(column("ok").presence.as_ref().unwrap().bytes(), &[0x0d]);
    assert_eq!(
        values("value"),
        [Null, Missing, Utf8("".into()), Utf8("1".into())]
    );
    assert_eq!(batches[1].timestamps, [5]);
    assert_eq!(batches[1].stream_ids, [u64::MAX]);
    assert_eq!(batches[1].columns.len(), 1);
    assert_eq!(batches[1].columns[0].value(0), Utf8("last".into()));
    Ok(())
}

#[test]
fn memory_and_disk_match_golden_and_support_projection() -> Result<()> {
    let expected = scan(&NativePart::open(&golden())?)?;
    let memory = NativePart::build("memory".into(), &sample())?;
    let dir = tempdir()?;
    memory.write_to(dir.path())?;
    assert!(memory.write_to(dir.path()).is_err());
    let disk = NativePart::open(dir.path())?;
    assert_eq!(memory.meta, disk.meta);
    for part in [memory, disk] {
        assert_eq!(scan(&part)?, expected);
        let mut pred = PushdownPredicate {
            range: TimeRange { start: 20, end: 21 },
            streams: Some([7].into_iter().collect()),
        };
        let locs = part.prune_blocks(&pred)?;
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].stream_id, 7);
        let b = part.scan_block(&locs[0], &["ok".into(), "_msg".into(), "unknown".into()])?;
        assert_eq!(b.columns.len(), 3);
        assert_eq!(b.columns[0].value(1), Missing);
        assert_eq!(b.columns[1].value(2), Utf8("你好".into()));
        assert_eq!(b.columns[2].value(0), Missing);
        let times = part.scan_block(&locs[0], &["_time".into(), "_stream".into()])?;
        assert!(times.columns.is_empty());
        assert_eq!(times.timestamps, b.timestamps);
        pred.streams = Some([u64::MAX].into_iter().collect());
        assert!(part.prune_blocks(&pred)?.is_empty());
        pred.range = TimeRange::ALL;
        let locs = part.prune_blocks(&pred)?;
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].stream_id, u64::MAX);
        assert_eq!(
            part.scan_block(&locs[0], &["code".into()])?.columns[0].value(0),
            Missing
        );
        pred.streams = Some(Default::default());
        assert!(part.prune_blocks(&pred)?.is_empty());
    }
    Ok(())
}

#[test]
fn block_pruning_uses_column_bloom_and_numeric_statistics() -> Result<()> {
    let mut rows = Vec::new();
    for i in 0..200_u32 {
        let mut record = row(1, 1000 + i64::from(i), "message");
        record.record.fields = BTreeMap::from([
            (
                "host".into(),
                Utf8(format!("service-{:016x}", i.wrapping_mul(2_654_435_761))),
            ),
            ("code".into(), Int64(200 + i64::from(i))),
            ("fixed".into(), Int64(500)),
        ]);
        rows.push(record);
    }
    let part = NativePart::build("prune".into(), &rows)?;
    let locs = part.prune_blocks(&PushdownPredicate::default())?;
    assert_eq!(locs.len(), 1);
    let loc = &locs[0];
    let tokens = |column: &str, tokens: &[&str]| ColumnPrune::Tokens {
        column: column.into(),
        tokens: tokens.iter().map(|t| (*t).into()).collect(),
    };
    let numeric = |column: &str, cmp: Cmp, bound: f64| ColumnPrune::Numeric {
        column: column.into(),
        cmp,
        bound,
    };
    // A column absent from the block can never satisfy a positive field filter.
    assert!(!part.block_may_match(loc, &[tokens("missing", &["x"])])?);
    assert!(!part.block_may_match(loc, &[numeric("missing", Cmp::Gt, 0.0)])?);
    // Ordinary-column Bloom pruning.
    assert!(part.block_may_match(loc, &[tokens("host", &["service"])])?);
    assert!(!part.block_may_match(loc, &[tokens("host", &["notfound"])])?);
    // Stored min/max statistics, including Constant columns.
    assert!(!part.block_may_match(loc, &[numeric("code", Cmp::Gt, 400.0)])?);
    assert!(part.block_may_match(loc, &[numeric("code", Cmp::Gt, 350.0)])?);
    assert!(!part.block_may_match(loc, &[numeric("code", Cmp::Lt, 200.0)])?);
    assert!(part.block_may_match(loc, &[numeric("code", Cmp::Ne, 300.0)])?);
    assert!(!part.block_may_match(loc, &[numeric("fixed", Cmp::Gt, 500.0)])?);
    assert!(part.block_may_match(loc, &[numeric("fixed", Cmp::Ge, 500.0)])?);
    assert!(!part.block_may_match(loc, &[numeric("fixed", Cmp::Ne, 500.0)])?);
    assert!(part.block_may_match(loc, &[numeric("fixed", Cmp::Ne, 499.0)])?);
    Ok(())
}

fn flip(path: &Path) -> Result<()> {
    let mut bytes = fs::read(path)?;
    *bytes.last_mut().unwrap() ^= 0x80;
    fs::write(path, bytes)?;
    Ok(())
}

#[test]
fn projection_does_not_touch_unrequested_values() -> Result<()> {
    let dir = tempdir()?;
    NativePart::open(&golden())?.write_to(dir.path())?;
    flip(&dir.path().join("values.bin.0"))?;
    let part = NativePart::open(dir.path())?;
    assert!(part.verify().is_err());
    let loc = part.prune_blocks(&PushdownPredicate::default())?[0];
    let batch = part.scan_block(&loc, &["_msg".into(), "env".into()])?;
    assert_eq!(batch.columns[0].value(0), Utf8("hello".into()));
    assert!(part.scan_block(&loc, &[]).is_err());
    Ok(())
}

#[test]
fn rejects_corruption_and_truncation_in_every_channel() -> Result<()> {
    let source = NativePart::open(&golden())?;
    for (name, info) in &source.meta.files {
        let dir = tempdir()?;
        source.write_to(dir.path())?;
        let path = dir.path().join(name);
        if info.size == 0 {
            fs::remove_file(path)?;
        } else {
            flip(&path)?;
            assert!(
                NativePart::open(dir.path())
                    .and_then(|part| scan(&part))
                    .is_err(),
                "{name}"
            );
            File::options()
                .write(true)
                .open(path)?
                .set_len(info.size - 1)?;
        }
        assert!(NativePart::open(dir.path()).is_err(), "{name}");
    }
    let dir = tempdir()?;
    source.write_to(dir.path())?;
    let path = dir.path().join("metadata.json");
    let mut meta = source.meta;
    meta.streams.get_mut(&7).unwrap().clear();
    fs::write(&path, serde_json::to_vec(&meta)?)?;
    assert!(NativePart::open(dir.path()).is_err());
    fs::write(&path, b"{")?;
    assert!(NativePart::open(dir.path()).is_err());
    Ok(())
}

#[test]
fn bounded_ranges() -> Result<()> {
    let data = Bytes::from_static(b"hello");
    let path = golden().join("index.bin");
    let file = File::open(&path)?;
    for reader in [&data as &dyn RangeReader, &file] {
        let slices = reader.read_vectored_ranges(&[(2, 3), (0, 2)])?;
        assert_eq!(
            [&slices[1][..], &slices[0][..]].concat(),
            reader.read_exact_at(0, 5)?
        );
        assert!(reader.read_exact_at(u64::MAX, 2).is_err());
        assert!(reader.read_exact_at(0, usize::MAX).is_err());
    }
    assert!(data.read_exact_at(5, 1).is_err());
    assert!(file.read_exact_at(fs::metadata(path)?.len(), 1).is_err());
    Ok(())
}

#[test]
fn split_at_row_and_byte_limits() -> Result<()> {
    let mut one = row(7, 11, "");
    one.raw_bytes = 1;
    one.labels.clear();
    let rows = vec![one; sf_codec::MAX_ROWS + 1];
    let part = NativePart::build("many".into(), &rows)?;
    let blocks = part.prune_blocks(&PushdownPredicate::default())?;
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].rows, 65_536);
    assert_eq!(blocks[1].rows, 1);
    assert_eq!(
        part.scan_block(&blocks[0], &[])?.timestamps,
        vec![11; 65_536]
    );
    let mut rows = vec![row(7, 11, "x"); 3];
    for r in &mut rows {
        r.raw_bytes = 1 << 20;
    }
    let part = NativePart::build("bytes".into(), &rows)?;
    assert_eq!(
        scan(&part)?.iter().map(|b| b.num_rows).collect::<Vec<_>>(),
        [2, 1]
    );
    Ok(())
}

#[test]
fn wide_sparse_input_is_chunked_and_sharded() -> Result<()> {
    let rows: Vec<_> = (0..3000)
        .map(|i| {
            let mut r = row(0, i, "");
            r.record
                .fields
                .insert(format!("sparse-dynamic-key-{i}"), Int64(i));
            r
        })
        .collect();
    let part = NativePart::build("wide".into(), &rows)?;
    assert!(part.meta.num_shards > 1);
    assert!(part.meta.blocks > 1);
    let mut total = 0;
    for block in scan(&part)? {
        assert!(block.num_rows * block.columns.len() <= 2 << 20);
        for i in 0..block.num_rows {
            let col = &block.columns[i + 1];
            assert_eq!(col.name, format!("sparse-dynamic-key-{}", total + i));
            assert_eq!(col.value(i), Int64((total + i) as i64));
            if i > 0 {
                assert_eq!(col.value(i - 1), Missing);
            }
        }
        total += block.num_rows;
    }
    assert_eq!(total, rows.len());
    Ok(())
}

#[test]
fn oversized_mixed_payload_retries_without_leaving_frames() -> Result<()> {
    // Rust Display uses decimal notation here: ~300 bytes per float after
    // a single string forces this column to fall back to text.
    let mut one = row(1, 0, "");
    one.labels.clear();
    one.raw_bytes = 30;
    one.record.fields.insert("x".into(), Float64(1e-300));
    let mut rows = vec![one; 30_000];
    rows[0].record.fields.insert("x".into(), Utf8("ok".into()));
    let part = NativePart::build("expand".into(), &rows)?;
    let blocks = scan(&part)?;
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].columns[1].value(0), Utf8("ok".into()));
    assert_eq!(blocks[0].columns[1].value(1), Utf8(1e-300_f64.to_string()));
    assert_eq!(blocks[1].columns[1].value(0), Float64(1e-300));
    // Each regular timestamp frame consists of 24 header and 21 payload bytes.
    assert_eq!(part.meta.files["timestamps.bin"].size, 2 * 45);
    Ok(())
}

#[test]
fn metaindex_skips_unrelated_index_frames() -> Result<()> {
    let rows: Vec<_> = (0..1100).map(|i| row(i, i as i64, "msg")).collect();
    let part = NativePart::build("pages".into(), &rows)?;
    let dir = tempdir()?;
    part.write_to(dir.path())?;
    flip(&dir.path().join("index.bin"))?;
    let disk = NativePart::open(dir.path())?;
    for pred in [
        PushdownPredicate {
            range: TimeRange { start: 0, end: 0 },
            streams: None,
        },
        PushdownPredicate {
            range: TimeRange::ALL,
            streams: Some([0].into_iter().collect()),
        },
    ] {
        let blocks = disk.prune_blocks(&pred)?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].stream_id, 0);
    }
    assert!(disk.prune_blocks(&PushdownPredicate::default()).is_err());
    Ok(())
}

#[test]
fn invalid_inputs_fail_before_publishing() {
    for rows in [
        vec![],
        vec![row(1, 1, ""), row(1, 0, "")],
        vec![row(2, 1, ""), row(1, 1, "")],
        vec![row(1, -1, ""), row(1, 0, "")],
        vec![row(1, 0, ""), row(1, 86_400_000_000_000, "")],
    ] {
        assert!(NativePart::build("bad".into(), &rows).is_err());
    }
    let mut rows = sample();
    rows[0].labels.clear();
    assert!(NativePart::build("bad".into(), &rows).is_err());
    let huge = row(1, 0, &"x".repeat(sf_codec::MAX_BYTES));
    assert!(NativePart::build("bad".into(), &[huge]).is_err());
}
