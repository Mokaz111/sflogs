use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use anyhow::Result;
use bytes::Bytes;
use sf_format::{NativePart, PartMeta, PartScanner, PushdownPredicate, RangeReader};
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

/// Row content, independent of how rows were grouped into blocks.
fn records(
    batches: &[ColumnBatch],
) -> Vec<(i64, u64, String, BTreeMap<String, sf_types::ScalarValue>)> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows).map(|i| {
                let mut fields = BTreeMap::new();
                for column in &batch.columns {
                    match column.value(i) {
                        Missing => {}
                        value => {
                            fields.insert(column.name.clone(), value);
                        }
                    }
                }
                let message = batch
                    .columns
                    .iter()
                    .find(|c| c.name == "_msg")
                    .and_then(|c| match c.value(i) {
                        Utf8(text) => Some(text),
                        _ => None,
                    })
                    .unwrap_or_default();
                (batch.timestamps[i], batch.stream_ids[i], message, fields)
            })
        })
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
    let golden = NativePart::open(&golden())?;
    let expected = records(&scan(&golden)?);
    let memory = NativePart::build("memory".into(), &sample())?;
    let dir = tempdir()?;
    memory.write_to(dir.path())?;
    assert!(memory.write_to(dir.path()).is_err());
    let disk = NativePart::open(dir.path())?;
    assert_eq!(memory.meta, disk.meta);
    // Both streams are tiny, so V2 packs them into a single block: time is
    // no longer monotonic inside the block, and rows keep their own stream.
    assert_eq!(memory.meta.blocks, 1);
    for part in [&memory, &disk] {
        let locs = part.prune_blocks(&PushdownPredicate::default())?;
        assert_eq!(locs.len(), 1);
        assert_eq!((locs[0].stream_id, locs[0].last_stream), (7, u64::MAX));
        let batches = scan(part)?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].stream_ids, [7, 7, 7, 7, u64::MAX]);
        assert_eq!(batches[0].timestamps, [11, 11, 15, 20, 5]);
        assert_eq!(records(&batches), expected);
        let b = part.scan_block(&locs[0], &["ok".into(), "_msg".into(), "unknown".into()])?;
        assert_eq!(b.columns.len(), 3);
        assert_eq!(b.columns[0].value(1), Missing);
        assert_eq!(b.columns[1].value(2), Utf8("你好".into()));
        assert_eq!(b.columns[2].value(0), Missing);
        let times = part.scan_block(&locs[0], &["_time".into(), "_stream".into()])?;
        assert!(times.columns.is_empty());
        assert_eq!(times.timestamps, b.timestamps);
        assert_eq!(times.stream_ids, b.stream_ids);
        // The block spans 7..=u64::MAX, so only a selection inside that range
        // makes it a candidate.
        for (selected, hits) in [([7], 1), ([u64::MAX], 1), ([8], 1), ([1], 0)] {
            let pred = PushdownPredicate {
                range: TimeRange::ALL,
                streams: Some(selected.into_iter().collect()),
            };
            assert_eq!(part.prune_blocks(&pred)?.len(), hits, "{selected:?}");
        }
    }
    // Single-stream blocks, as V1 writes them, are pruned exactly.
    let mut pred = PushdownPredicate {
        range: TimeRange { start: 20, end: 21 },
        streams: Some([7].into_iter().collect()),
    };
    let locs = golden.prune_blocks(&pred)?;
    assert_eq!(locs.len(), 1);
    assert_eq!((locs[0].stream_id, locs[0].last_stream), (7, 7));
    pred.streams = Some([u64::MAX].into_iter().collect());
    assert!(golden.prune_blocks(&pred)?.is_empty());
    pred.range = TimeRange::ALL;
    let locs = golden.prune_blocks(&pred)?;
    assert_eq!(locs.len(), 1);
    assert_eq!(locs[0].stream_id, u64::MAX);
    assert_eq!(
        golden.scan_block(&locs[0], &["code".into()])?.columns[0].value(0),
        Missing
    );
    pred.streams = Some(Default::default());
    assert!(golden.prune_blocks(&pred)?.is_empty());
    Ok(())
}

#[test]
fn small_streams_share_blocks_and_keep_their_rows() -> Result<()> {
    // 200 one-line streams: as separate blocks each would spend more bytes on
    // frames and headers than on its rows.
    let rows: Vec<_> = (0..200_i64)
        .flat_map(|s| (0..3).map(move |i| row(s as u64, 1_000 * s + i, &format!("line {s}/{i}"))))
        .collect();
    let part = NativePart::build("merged".into(), &rows)?;
    assert_eq!(part.meta.format_version, 2);
    assert_eq!(part.meta.blocks, 1);
    assert_eq!(part.meta.streams.len(), 200);
    assert!(part.meta.compressed_bytes < part.meta.raw_bytes);
    let dir = tempdir()?;
    part.write_to(dir.path())?;
    let disk = NativePart::open(dir.path())?;
    disk.verify()?;
    for part in [&part, &disk] {
        let locs = part.prune_blocks(&PushdownPredicate::default())?;
        assert_eq!(locs.len(), 1);
        assert_eq!(
            (locs[0].stream_id, locs[0].last_stream, locs[0].rows),
            (0, 199, 600)
        );
        let batch = part.scan_block(&locs[0], &[])?;
        for (i, input) in rows.iter().enumerate() {
            assert_eq!(
                (batch.stream_ids[i], batch.timestamps[i]),
                (input.record.stream_id, input.record.timestamp)
            );
            assert_eq!(
                batch.columns[0].value(i),
                Utf8(input.record.message.clone())
            );
        }
        for (selected, hits) in [([199], 1), ([200], 0)] {
            let pred = PushdownPredicate {
                range: TimeRange::ALL,
                streams: Some(selected.into_iter().collect()),
            };
            assert_eq!(part.prune_blocks(&pred)?.len(), hits);
        }
    }
    Ok(())
}

/// Overwrite bytes of a stored frame and reseal its checksum and the manifest.
fn patch(dir: &Path, file: &str, offset: usize, bytes: &[u8]) -> Result<()> {
    let path = dir.join(file);
    let mut data = fs::read(&path)?;
    assert_eq!(data[16], 0, "frame is compressed");
    data[24 + offset..24 + offset + bytes.len()].copy_from_slice(bytes);
    let crc = sf_codec::crc32c(&[&data[..20], &data[24..]].concat());
    data[20..24].copy_from_slice(&crc.to_le_bytes());
    let file_crc = sf_codec::crc32c(&data);
    fs::write(&path, &data)?;
    let path = dir.join("metadata.json");
    let mut meta: PartMeta = serde_json::from_slice(&fs::read(&path)?)?;
    meta.files.get_mut(file).unwrap().crc32c = file_crc;
    meta.metadata_crc32c = 0;
    meta.metadata_crc32c = sf_codec::crc32c(&serde_json::to_vec(&meta)?);
    fs::write(path, serde_json::to_vec(&meta)?)?;
    Ok(())
}

#[test]
fn merged_block_rejects_index_that_disagrees_with_its_streams() -> Result<()> {
    let rows: Vec<_> = (0..5).map(|s| row(s, s as i64, "x")).collect();
    let dir = tempdir()?;
    NativePart::build("merged".into(), &rows)?.write_to(dir.path())?;
    // One block holding streams 0..=4, so its index entry is stored raw.
    // After the 4-byte count: stream, rows, min_ts, max_ts, three ranges,
    // then the last stream at 64 and the runs range at 72.
    let last_stream: &[u8] = &3_u64.to_le_bytes();
    let cases = [
        // Last stream not matching the page: rejected while pruning.
        (&[("index.bin", 68, last_stream)][..], true),
        // Page adjusted as well: the run frame is the remaining witness.
        (
            &[
                ("index.bin", 68, last_stream),
                ("metaindex.bin", 12, last_stream),
            ][..],
            false,
        ),
        // Several streams cannot claim a single-stream entry.
        (&[("index.bin", 76, &[0; 12][..])][..], true),
    ];
    for (patches, rejected_by_index) in cases {
        let copy = tempdir()?;
        for entry in fs::read_dir(dir.path())? {
            let entry = entry?;
            fs::copy(entry.path(), copy.path().join(entry.file_name()))?;
        }
        for &(file, offset, bytes) in patches {
            patch(copy.path(), file, offset, bytes)?;
        }
        let part = NativePart::open(copy.path())?;
        let locs = part.prune_blocks(&PushdownPredicate::default());
        if rejected_by_index {
            assert!(locs.is_err(), "{patches:?}");
            continue;
        }
        let loc = locs.unwrap()[0];
        assert!(part.scan_block(&loc, &[]).is_err());
        assert!(part.scan_block(&loc, &["_stream".into()]).is_err());
    }
    // Bit rot in the run frame itself is caught by its checksum.
    flip(&dir.path().join("timestamps.bin"))?;
    let part = NativePart::open(dir.path())?;
    let loc = part.prune_blocks(&PushdownPredicate::default())?[0];
    assert!(part.scan_block(&loc, &[]).is_err());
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
    // Each one-row stream stays above the merge threshold, so it keeps a
    // block of its own and the index spans two pages.
    let rows: Vec<_> = (0..1100)
        .map(|i| {
            let mut row = row(i, i as i64, "msg");
            row.raw_bytes = 1 << 16;
            row
        })
        .collect();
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

#[test]
fn merged_block_cut_inside_a_stream_is_followed_by_its_remainder() -> Result<()> {
    // Stream 0 is late and short; stream 1 starts earlier and is long enough
    // to overflow the block budget, so the merged block is cut inside it.
    let mut rows = vec![row(0, 5_000_000_000, "late"), row(0, 5_000_000_001, "late")];
    for i in 0..40 {
        let mut row = row(1, i, "early");
        row.raw_bytes = 60 << 10;
        rows.push(row);
    }
    let part = NativePart::build("cut".into(), &rows)?;
    let locs = part.prune_blocks(&PushdownPredicate::default())?;
    assert_eq!(locs.len(), 2);
    assert_eq!((locs[0].stream_id, locs[0].last_stream), (0, 1));
    assert_eq!((locs[1].stream_id, locs[1].last_stream), (1, 1));
    assert_eq!(locs[0].max_ts, 5_000_000_001);
    assert!(locs[0].max_ts > locs[1].min_ts);
    let mut seen = Vec::new();
    for loc in &locs {
        let batch = part.scan_block(loc, &[])?;
        for i in 0..batch.num_rows {
            seen.push((batch.stream_ids[i], batch.timestamps[i]));
        }
    }
    let expected: Vec<_> = rows
        .iter()
        .map(|row| (row.record.stream_id, row.record.timestamp))
        .collect();
    assert_eq!(seen, expected);
    // Only the first block is a candidate for the late stream.
    let pred = PushdownPredicate {
        range: TimeRange::ALL,
        streams: Some([0].into_iter().collect()),
    };
    let locs = part.prune_blocks(&pred)?;
    assert_eq!((locs.len(), locs[0].stream_id), (1, 0));
    Ok(())
}
