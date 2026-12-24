use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Context, Result, ensure};
use sf_codec::{
    MAX_BYTES, MAX_ROWS, encode_restarting_timestamps, encode_timestamps, write_varint,
};
use sf_types::{InputRecord, ScalarValue};

use crate::column::ColumnWriter;
use crate::index::{BlockLocator, PAGE_BLOCKS, Page, encode_runs};
use crate::io::{Files, INDEX, META_INDEX, NAMES, SHARDS, Span, Storage, TIME};
use crate::{PartMeta, day};

const TARGET: u64 = 2 << 20;
// A full projection scatters some types into dense vectors. Bound *that* cost
// too: a different key per row would otherwise make a tiny input quadratic.
const MAX_CELLS: usize = 2 << 20;
const MAX_MULTIROW_COLUMNS: usize = 32_768;
/// Every block pays for timestamp, header, index and Bloom frames regardless
/// of its row count. A block below this size therefore keeps absorbing the
/// streams that follow it instead of paying that again for a few rows.
const MERGE_BYTES: u64 = 64 << 10;

pub fn encode(id: String, rows: &[InputRecord], max_wal_lsn: u64) -> Result<(PartMeta, Storage)> {
    let first = rows.first().context("empty part")?;
    let mut meta = PartMeta {
        id,
        format_version: 2,
        rows: rows.len() as u64,
        blocks: 0,
        raw_bytes: 0,
        compressed_bytes: 0,
        min_ts: first.record.timestamp,
        max_ts: first.record.timestamp,
        max_wal_lsn,
        streams: BTreeMap::new(),
        num_shards: 1,
        files: BTreeMap::new(),
        metadata_crc32c: 0,
    };
    let mut ids = HashMap::from([("_msg", 0_u32)]);
    let mut names = vec!["_msg"];
    let mut previous = None;
    for row in rows {
        let record = &row.record;
        let key = (record.stream_id, record.timestamp);
        ensure!(previous.is_none_or(|p| p <= key), "unsorted part");
        previous = Some(key);
        ensure!(
            day(record.timestamp) == day(first.record.timestamp),
            "part crosses UTC day"
        );
        let labels = meta
            .streams
            .entry(record.stream_id)
            .or_insert_with(|| row.labels.clone());
        ensure!(labels == &row.labels, "inconsistent stream labels");
        meta.min_ts = meta.min_ts.min(record.timestamp);
        meta.max_ts = meta.max_ts.max(record.timestamp);
        meta.raw_bytes = meta
            .raw_bytes
            .checked_add(row.raw_bytes)
            .context("raw size overflow")?;
        for (name, value) in &record.fields {
            ensure!(
                !matches!(name.as_str(), "_time" | "_stream" | "_msg"),
                "reserved field: {name}"
            );
            if !matches!(value, ScalarValue::Missing) && !ids.contains_key(name.as_str()) {
                ids.insert(name, u32::try_from(names.len())?);
                names.push(name);
            }
        }
    }
    meta.num_shards = (names.len() - 1).div_ceil(64).clamp(1, 128) as u8;
    let mut files = Files::new(meta.num_shards);
    write_list(
        &mut files,
        NAMES,
        names.iter().enumerate(),
        |(id, name), dst| {
            ensure!(name.len() <= MAX_BYTES, "column name too long");
            dst.extend((id as u32).to_le_bytes());
            write_varint(name.len() as u64, dst);
            dst.extend(name.as_bytes());
            Ok(())
        },
    )?;
    write_list(&mut files, SHARDS, 1..names.len(), |id, dst| {
        dst.extend((id as u32).to_le_bytes());
        dst.push(shard(id as u32, meta.num_shards));
        Ok(())
    })?;

    let mut blocks = Vec::new();
    let mut rest = rows;
    while !rest.is_empty() {
        let mut len = block_len(rest);
        // A mixed column can expand far beyond the input size when converted
        // to Display text (e.g. very small floats). Never leave orphan frames.
        let loc = loop {
            if len == 1 {
                break write_block(&mut files, &rest[..1], &ids, meta.num_shards)?;
            }
            match files.try_block(|f| write_block(f, &rest[..len], &ids, meta.num_shards)) {
                Ok(loc) => break loc,
                Err(e) if e.downcast_ref() == Some(&sf_types::Error::Limit) => len /= 2,
                Err(e) => return Err(e),
            }
        };
        blocks.push(loc);
        rest = &rest[len..];
    }
    meta.blocks = blocks.len() as u64;
    let mut pages = Vec::new();
    for chunk in blocks.chunks(PAGE_BLOCKS) {
        let mut data = (chunk.len() as u32).to_le_bytes().to_vec();
        for loc in chunk {
            loc.put(&mut data);
        }
        pages.push(Page::covering(chunk, files.append(INDEX, &data)?.0));
    }
    write_list(&mut files, META_INDEX, pages, |page, dst| {
        page.put(dst);
        Ok(())
    })?;
    let storage = files.finish(&mut meta);
    meta.seal()?;
    Ok((meta, storage))
}

fn shard(id: u32, count: u8) -> u8 {
    (id.saturating_sub(1) % u32::from(count)) as u8
}

fn block_len(rows: &[InputRecord]) -> usize {
    let mut keys = HashSet::new();
    let mut total = 0_u64;
    let mut count = 0;
    for row in rows.iter().take(MAX_ROWS) {
        // Rows are sorted by stream, so this is the end of a stream. A block
        // that is still small keeps going; a larger one ends here, which keeps
        // large streams in blocks of their own.
        let last_of_stream = count > 0 && row.record.stream_id != rows[count - 1].record.stream_id;
        if last_of_stream && total >= MERGE_BYTES {
            break;
        }
        // InputRecord normally carries normalized line length. Also account for
        // actual data in case a caller constructs records with raw_bytes = 0.
        let mut payload = row.record.message.len() as u64 + 8;
        for (name, value) in &row.record.fields {
            let size = match value {
                ScalarValue::Missing => continue,
                ScalarValue::Utf8(s) => s.len(),
                ScalarValue::Null | ScalarValue::Bool(_) => 1,
                ScalarValue::Int64(_) | ScalarValue::Float64(_) => 8,
            };
            keys.insert(name);
            payload += (name.len() + size) as u64;
        }
        total = total.saturating_add(row.raw_bytes.max(payload));
        if count > 0
            && (total > TARGET
                || keys.len() > MAX_MULTIROW_COLUMNS
                || keys.len() + 1 > MAX_CELLS / (count + 1))
        {
            break;
        }
        count += 1;
    }
    count
}

fn write_block(
    files: &mut Files,
    block: &[InputRecord],
    ids: &HashMap<&str, u32>,
    shards: u8,
) -> Result<BlockLocator> {
    let times: Vec<_> = block.iter().map(|row| row.record.timestamp).collect();
    let mut runs: Vec<(u64, u32)> = Vec::new();
    for row in block {
        match runs.last_mut() {
            Some((stream, len)) if *stream == row.record.stream_id => *len += 1,
            _ => runs.push((row.record.stream_id, 1)),
        }
    }
    // Time restarts wherever the stream changes, so rows of one block are not
    // ordered by time as a whole.
    let payload = if runs.len() > 1 {
        encode_restarting_timestamps(&times)?
    } else {
        encode_timestamps(&times)?
    };
    let timestamps = files.append(TIME, &payload)?.0;
    let streams = if runs.len() > 1 {
        files.append(TIME, &encode_runs(&runs))?.0
    } else {
        Span::default()
    };
    let mut columns = ColumnWriter::new(files);
    let mut values = Vec::with_capacity(block.len());
    let mut sparse = BTreeMap::<u32, Vec<(usize, &ScalarValue)>>::new();
    for (i, row) in block.iter().enumerate() {
        values.push(ScalarValue::Utf8(row.record.message.clone()));
        for (name, value) in &row.record.fields {
            if !matches!(value, ScalarValue::Missing) {
                sparse
                    .entry(ids[name.as_str()])
                    .or_default()
                    .push((i, value));
            }
        }
    }
    columns.push(0, 0, &values)?;
    // Only one dense scratch column, regardless of schema width.
    for (id, entries) in sparse {
        values.fill(ScalarValue::Missing);
        for (i, value) in entries {
            values[i] = value.clone();
        }
        columns.push(id, shard(id, shards), &values)?;
    }
    let (headers, offsets) = columns.finish()?;
    Ok(BlockLocator {
        stream_id: block[0].record.stream_id,
        last_stream: block[block.len() - 1].record.stream_id,
        rows: block.len() as u32,
        min_ts: *times.iter().min().unwrap(),
        max_ts: *times.iter().max().unwrap(),
        timestamps,
        headers,
        offsets,
        streams,
    })
}

/// Split only between entries; the count belongs to each frame, not the file.
fn write_list<T>(
    files: &mut Files,
    name: &str,
    entries: impl IntoIterator<Item = T>,
    mut encode: impl FnMut(T, &mut Vec<u8>) -> Result<()>,
) -> Result<()> {
    let mut count = 0_u32;
    let mut data = vec![0; 4];
    let mut entry = Vec::new();
    for item in entries {
        entry.clear();
        encode(item, &mut entry)?;
        if count > 0 && data.len() + entry.len() > 64 * 1024 {
            data[..4].copy_from_slice(&count.to_le_bytes());
            files.append(name, &data)?;
            count = 0;
            data.truncate(4);
        }
        data.extend(&entry);
        count += 1;
    }
    data[..4].copy_from_slice(&count.to_le_bytes());
    files.append(name, &data)?;
    Ok(())
}
