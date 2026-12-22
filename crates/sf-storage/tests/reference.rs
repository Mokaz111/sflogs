//! This frozen sample comes from a separate stdlib-only Python implementation.
use anyhow::Result;
use serde_json::Value;
use sf_codec::crc32c;
use sf_format::{NativePart, PartMeta, PartScanner, PushdownPredicate};
use sf_storage::{Catalog, Storage};
use sf_types::{ScalarValue, TimeRange};
use std::{fs, path::PathBuf};

fn materialize(root: &std::path::Path) -> Result<PathBuf> {
    let fixture: Value = serde_json::from_str(include_str!("reference.json"))?;
    let day = root.join("partitions/19700101");
    let part = day.join("datadb/0000000000000001");
    fs::create_dir_all(&part)?;
    fs::create_dir(day.join("indexdb"))?;
    fs::write(root.join("format_version"), b"1")?;
    for kind in ["index", "data"] {
        fs::write(
            day.join(format!("{kind}db/parts.json")),
            serde_json::to_vec(&fixture[kind])?,
        )?;
    }
    fs::write(
        part.join("metadata.json"),
        serde_json::to_vec(&fixture["metadata"])?,
    )?;
    for (name, hex) in fixture["hex"].as_object().unwrap() {
        let hex = hex.as_str().unwrap();
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<Result<Vec<_>, _>>()?;
        fs::write(part.join(name), bytes)?;
    }
    Ok(part)
}

#[test]
fn independent_partition_with_unknown_tlv_two_pages_and_two_shards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    materialize(dir.path())?;
    let db = Storage::open(dir.path(), 1)?;
    let days = db.snapshot(TimeRange::ALL)?;
    assert!(dir.path().join("tenants/0/0/partitions/19700101").is_dir());
    let part = &days[0].parts[0];
    part.verify()?;
    let blocks = part.prune_blocks(&PushdownPredicate::default())?;
    assert_eq!(blocks.len(), 2);
    let first = part.scan_block(&blocks[0], &[])?;
    let last = part.scan_block(&blocks[1], &[])?;
    assert_eq!(first.timestamps, [1, 2]);
    assert_eq!(last.timestamps, [3]);
    assert_eq!(last.columns.len(), 1);
    for batch in [&first, &last] {
        for i in 0..batch.num_rows {
            assert_eq!(batch.columns[0].value(i), ScalarValue::Utf8("ok".into()));
        }
    }
    assert_eq!(first.columns[1].name, "v");
    assert_eq!(first.columns[1].value(0), ScalarValue::Int64(2));
    assert_eq!(first.columns[1].value(1), ScalarValue::Int64(10));
    Ok(())
}

#[test]
fn inconsistent_reference_fails_even_with_valid_checksums() -> Result<()> {
    // Offsets in the first decoded list. The second timestamps frame is
    // valid by itself but cannot stand in for the first block.
    for (file, offset, byte) in [
        ("index.bin", 32, 45),                // point to the other time frame
        ("columns_header.bin", 63, 1),        // inline constant's row count
        ("columns_header.bin", 79, 4),        // repeated encoding tag
        ("columns_header.bin", 80, 4),        // physical type
        ("columns_header.bin", 81, 1),        // null count
        ("columns_header.bin", 85, 1),        // values range
        ("columns_header.bin", 131, 1),       // duplicate min TLV
        ("columns_header_index.bin", 16, 72), // offset inside a header
    ] {
        let dir = tempfile::tempdir()?;
        let path = materialize(dir.path())?;
        let mut bytes = fs::read(path.join(file))?;
        let end = 24 + u32::from_le_bytes(bytes[12..16].try_into()?) as usize;
        bytes[24 + offset] = byte;
        let crc = crc32c(&[&bytes[..20], &bytes[24..end]].concat());
        bytes[20..24].copy_from_slice(&crc.to_le_bytes());
        fs::write(path.join(file), &bytes)?;
        let meta = path.join("metadata.json");
        let mut m: PartMeta = serde_json::from_slice(&fs::read(&meta)?)?;
        m.files.get_mut(file).unwrap().crc32c = crc32c(&bytes);
        m.metadata_crc32c = 0;
        m.metadata_crc32c = crc32c(&serde_json::to_vec(&m)?);
        fs::write(meta, serde_json::to_vec(&m)?)?;
        let part = NativePart::open(&path)?;
        part.verify()?;
        let blocks = part.prune_blocks(&PushdownPredicate::default())?;
        assert!(part.scan_block(&blocks[0], &[]).is_err(), "{file}:{offset}");
    }
    Ok(())
}
