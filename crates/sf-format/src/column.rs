use std::collections::HashMap;
use std::net::Ipv4Addr;

use anyhow::{Context, Result, bail, ensure};
use bytes::Buf;
use sf_codec::{Encoding, MAX_BYTES, decode_column, decode_timestamps, encode_column};
use sf_types::{Cmp, ColumnBatch, ColumnData, ColumnPrune, NamedColumn, ScalarValue as Value};

use crate::index::decode_runs;
use crate::io::{Files, HEADERS, OFFSETS, RangeReader, Span, TIME, bloom_file, string, value_file};
use crate::{BlockLocator, NativePart};

pub struct ColumnWriter<'a> {
    files: &'a mut Files,
    count: u32,
    headers: Vec<u8>,
    offsets: Vec<u8>,
}

impl<'a> ColumnWriter<'a> {
    pub fn new(files: &'a mut Files) -> Self {
        Self {
            files,
            count: 0,
            headers: vec![0; 4],
            offsets: vec![0; 4],
        }
    }

    pub fn push(&mut self, id: u32, shard: u8, values: &[Value]) -> Result<()> {
        let (encoding, payload) = encode_column(values)?;
        if encoding == Encoding::Missing {
            return Ok(());
        }
        let (span, crc) = if encoding == Encoding::Constant {
            (Span::default(), 0)
        } else {
            self.files.append(&value_file(id, shard), &payload)?
        };
        let (bloom, bloom_crc) = if encoding == Encoding::Constant {
            (Span::default(), 0)
        } else {
            let budget = (span.size as usize).saturating_mul(30) / 100;
            match sf_index::bloom::build(encoding, values, id == 0, crc, budget) {
                Some(filter) => self.files.append(&bloom_file(id, shard), &filter)?,
                None => (Span::default(), 0),
            }
        };
        let nulls = values.iter().filter(|v| matches!(v, Value::Null)).count() as u32;
        let dst = &mut self.headers;
        let start = dst.len();
        self.offsets.extend(id.to_le_bytes());
        self.offsets.extend((start as u32).to_le_bytes());
        dst.extend([0; 4]); // number of bytes following this field
        dst.extend(id.to_le_bytes());
        dst.push(encoding as u8);
        dst.push(physical(&payload)?);
        dst.extend(nulls.to_le_bytes());
        span.put(dst);
        bloom.put(dst);
        dst.extend(crc.to_le_bytes());
        dst.extend(bloom_crc.to_le_bytes());
        if encoding == Encoding::Constant {
            tlv(dst, 3, &payload);
        } else {
            stats(dst, encoding, values)?;
        }
        ensure!(dst.len() <= MAX_BYTES, sf_types::Error::Limit);
        let len = (dst.len() - start - 4) as u32;
        dst[start..start + 4].copy_from_slice(&len.to_le_bytes());
        self.count += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(Span, Span)> {
        self.headers[..4].copy_from_slice(&self.count.to_le_bytes());
        self.offsets[..4].copy_from_slice(&self.count.to_le_bytes());
        Ok((
            self.files.append(HEADERS, &self.headers)?.0,
            self.files.append(OFFSETS, &self.offsets)?.0,
        ))
    }
}

fn physical(payload: &[u8]) -> Result<u8> {
    Ok(match payload.first().context("missing column tag")? {
        1 => *payload.get(6).context("missing constant type")?,
        2..=5 | 9 => payload[0],
        6..=8 | 10 => 6,
        _ => bail!("invalid stored column tag"),
    })
}

fn tlv(dst: &mut Vec<u8>, tag: u8, value: &[u8]) {
    dst.push(tag);
    dst.extend((value.len() as u32).to_le_bytes());
    dst.extend(value);
}

// Min/max use the constant *scalar* wire format, not a complete field payload.
// Do not replicate unbounded message/text values in column headers.
fn stats(dst: &mut Vec<u8>, encoding: Encoding, values: &[Value]) -> Result<()> {
    if !matches!(
        encoding,
        Encoding::Int64 | Encoding::Float64 | Encoding::Bool | Encoding::Ipv4
    ) {
        return Ok(());
    }
    let mut dense = values
        .iter()
        .filter(|v| !matches!(v, Value::Missing | Value::Null));
    let Some(first) = dense.next() else {
        return Ok(());
    };
    let (mut min, mut max) = (first, first);
    let less = |a: &Value, b: &Value| match (a, b) {
        (Value::Int64(x), Value::Int64(y)) => x < y,
        (Value::Float64(x), Value::Float64(y)) => x.total_cmp(y).is_lt(),
        (Value::Bool(x), Value::Bool(y)) => x < y,
        (Value::Utf8(x), Value::Utf8(y)) => x.parse::<Ipv4Addr>().ok() < y.parse::<Ipv4Addr>().ok(),
        _ => false,
    };
    for value in dense {
        if less(value, min) {
            min = value;
        }
        if less(max, value) {
            max = value;
        }
    }
    for (tag, value) in [(1, min), (2, max)] {
        let (_, payload) = encode_column(std::slice::from_ref(value))?;
        tlv(dst, tag, &payload[6..]);
    }
    Ok(())
}

struct Header<'a> {
    tag: u8,
    physical: u8,
    nulls: u32,
    values: Span,
    bloom: Span,
    crc: u32,
    bloom_crc: u32,
    constant: Option<&'a [u8]>,
    min: Option<&'a [u8]>,
    max: Option<&'a [u8]>,
}

impl<'a> Header<'a> {
    fn parse(id: u32, mut src: &'a [u8]) -> Result<Self> {
        let size = src.try_get_u32_le()? as usize;
        ensure!(
            src.len() == size && src.try_get_u32_le()? == id,
            "invalid header offset"
        );
        let tag = src.try_get_u8()?;
        let physical = src.try_get_u8()?;
        let nulls = src.try_get_u32_le()?;
        let values = Span::get(&mut src)?;
        let bloom = Span::get(&mut src)?;
        let crc = src.try_get_u32_le()?;
        let bloom_crc = src.try_get_u32_le()?;
        ensure!(
            (bloom == Span::default()) == (bloom_crc == 0),
            "Bloom range and CRC disagree"
        );
        let mut constant = None;
        let mut min = None;
        let mut max = None;
        let mut seen = [false; 4];
        while !src.is_empty() {
            let kind = src.try_get_u8()?;
            let len = src.try_get_u32_le()? as usize;
            let data = src.split_off(..len).context("truncated column TLV")?;
            if (1..=3).contains(&kind) {
                ensure!(!seen[kind as usize], "duplicate column TLV");
                seen[kind as usize] = true;
            }
            match kind {
                1 | 2 => {
                    ensure!(
                        matches!(tag, 3..=5 | 9),
                        "statistics not defined for this encoding"
                    );
                    validate_stat(data, physical)?;
                    if kind == 1 {
                        min = Some(data);
                    } else {
                        max = Some(data);
                    }
                }
                3 => constant = Some(data),
                _ => {} // length-delimited optional extension
            }
        }
        ensure!(seen[1] == seen[2], "incomplete statistic pair");
        ensure!(
            (tag == Encoding::Constant as u8) == constant.is_some(),
            "invalid constant TLV"
        );
        if constant.is_some() {
            ensure!(
                values == Span::default() && crc == 0,
                "constant has value range"
            );
        }
        Ok(Self {
            tag,
            physical,
            nulls,
            values,
            bloom,
            crc,
            bloom_crc,
            constant,
            min,
            max,
        })
    }

    fn numeric_bounds(&self) -> Option<(f64, f64)> {
        if let Some(payload) = self.constant {
            if payload.len() != 15
                || payload[0] != Encoding::Constant as u8
                || payload[1] != 0
                || payload[6] != self.physical
            {
                return None;
            }
            let bytes: [u8; 8] = payload[7..].try_into().ok()?;
            let value = match self.physical {
                3 => i64::from_le_bytes(bytes) as f64,
                4 => f64::from_le_bytes(bytes),
                _ => return None,
            };
            return Some((value, value));
        }
        if !matches!(self.physical, 3 | 4) {
            return None;
        }
        let (min, max) = (
            scalar_stat(self.min?, self.physical)?,
            scalar_stat(self.max?, self.physical)?,
        );
        (min <= max).then_some((min, max))
    }

    fn decode(&self, name: String, rows: usize, data: &[u8]) -> Result<NamedColumn> {
        ensure!(
            physical(data)? == self.physical && data[0] == self.tag,
            "column type mismatch"
        );
        let (count, column) = decode_column(name, data)?;
        ensure!(count == rows, "column row count mismatch");
        let nulls = match &column.data {
            ColumnData::Constant(Value::Null) => {
                column.presence.as_ref().map_or(rows as u32, popcount)
            }
            ColumnData::Dictionary { nulls, .. }
            | ColumnData::Utf8 { nulls, .. }
            | ColumnData::Int64 { nulls, .. }
            | ColumnData::Float64 { nulls, .. }
            | ColumnData::Bool { nulls, .. } => nulls.as_ref().map_or(0, popcount),
            _ => 0,
        };
        ensure!(nulls == self.nulls, "column null count mismatch");
        if column.name == "_msg" {
            ensure!(
                column.presence.is_none() && nulls == 0 && matches!(self.physical, 6 | 9),
                "invalid message"
            );
        }
        Ok(column)
    }
}

fn scalar_stat(data: &[u8], physical: u8) -> Option<f64> {
    if data.len() != 9 || data[0] != physical {
        return None;
    }
    let bytes: [u8; 8] = data[1..].try_into().ok()?;
    match physical {
        3 => Some(i64::from_le_bytes(bytes) as f64),
        4 => Some(f64::from_le_bytes(bytes)),
        _ => None,
    }
}

/// Mirrors the row filter's `f64` comparisons; NaN bounds simply avoid pruning.
fn numeric_may_match(cmp: Cmp, bound: f64, min: f64, max: f64) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let (Some(min_cmp), Some(max_cmp)) = (min.partial_cmp(&bound), max.partial_cmp(&bound)) else {
        return true;
    };
    match cmp {
        Cmp::Gt => max_cmp == Greater,
        Cmp::Ge => max_cmp == Greater || max_cmp == Equal,
        Cmp::Lt => min_cmp == Less,
        Cmp::Le => min_cmp == Less || min_cmp == Equal,
        Cmp::Ne => !(min == max && min == bound),
    }
}

fn popcount(bitmap: &sf_types::Bitmap) -> u32 {
    bitmap.bytes().iter().map(|b| b.count_ones()).sum()
}

fn validate_stat(mut src: &[u8], physical: u8) -> Result<()> {
    let ty = src.try_get_u8()?;
    ensure!(
        ty == physical || (physical == 9 && ty == 6),
        "invalid statistic type"
    );
    match ty {
        3 | 4 => {
            src.try_get_u64_le()?;
        }
        5 => ensure!(src.try_get_u8()? <= 1, "invalid boolean statistic"),
        6 if physical == 9 => {
            string(&mut src)?.parse::<Ipv4Addr>()?;
        }
        _ => bail!("invalid statistic tag"),
    }
    ensure!(src.is_empty(), "trailing statistic bytes");
    Ok(())
}

fn key(entry: &[u8; 8]) -> u32 {
    u32::from_le_bytes(entry[..4].try_into().unwrap())
}

fn offset(entry: &[u8; 8]) -> usize {
    u32::from_le_bytes(entry[4..].try_into().unwrap()) as usize
}

impl NativePart {
    pub(crate) fn read_block(
        &self,
        loc: &BlockLocator,
        projection: &[String],
    ) -> Result<ColumnBatch> {
        let rows = loc.rows as usize;
        let reader = self.storage.reader(TIME)?;
        let times = loc.timestamps.read(&*reader, None)?;
        let timestamps = decode_timestamps(&times)?;
        ensure!(
            timestamps.len() == rows
                && timestamps.iter().min() == Some(&loc.min_ts)
                && timestamps.iter().max() == Some(&loc.max_ts),
            "timestamp index mismatch"
        );
        let stream_ids = if loc.streams == Span::default() {
            vec![loc.stream_id; rows]
        } else {
            let runs = loc.streams.read(&*reader, None)?;
            let ids = decode_runs(&runs, loc.stream_id, rows)?;
            ensure!(
                ids[rows - 1] == loc.last_stream
                    && ids.iter().all(|id| self.meta.streams.contains_key(id))
                    // Time may only restart where the stream changes.
                    && ids
                        .windows(2)
                        .zip(timestamps.windows(2))
                        .all(|(a, t)| a[0] != a[1] || t[0] <= t[1]),
                "stream runs disagree with block index"
            );
            ids
        };
        let mut batch = ColumnBatch {
            num_rows: rows,
            timestamps,
            stream_ids,
            columns: Vec::new(),
            selection: None,
        };
        if !projection.is_empty()
            && projection
                .iter()
                .all(|n| matches!(n.as_str(), "_time" | "_stream"))
        {
            return Ok(batch);
        }
        let index = loc.offsets.read(&*self.storage.reader(OFFSETS)?, None)?;
        let mut src = index.as_slice();
        let count = src.try_get_u32_le()? as usize;
        let (entries, trailing) = src.as_chunks::<8>();
        ensure!(
            entries.len() == count
                && trailing.is_empty()
                && count > 0
                && key(&entries[0]) == 0
                && offset(&entries[0]) == 4
                && entries
                    .windows(2)
                    .all(|p| key(&p[0]) < key(&p[1]) && offset(&p[0]) < offset(&p[1])),
            "invalid header index"
        );
        let headers = loc.headers.read(&*self.storage.reader(HEADERS)?, None)?;
        ensure!(
            headers.as_slice().try_get_u32_le()? as usize == count,
            "header count mismatch"
        );

        // Binary search the uncompressed offset table. Parse only selected
        // headers and open each requested values shard at most once per block.
        let mut readers = HashMap::<String, Box<dyn RangeReader>>::new();
        let mut read = |i: usize| -> Result<NamedColumn> {
            let id = key(&entries[i]);
            let name = self
                .names
                .get(id as usize)
                .context("unknown column id")?
                .clone();
            let start = offset(&entries[i]);
            let end = entries.get(i + 1).map_or(headers.len(), offset);
            let header =
                Header::parse(id, headers.get(start..end).context("header out of bounds")?)?;
            if let Some(payload) = header.constant {
                return header.decode(name, rows, payload);
            }
            let file = value_file(id, self.shards[id as usize]);
            if !readers.contains_key(&file) {
                readers.insert(file.clone(), self.storage.reader(&file)?);
            }
            let raw = header
                .values
                .read(&*readers[&file], Some(header.crc))
                .with_context(|| format!("reading {name} in {file}"))?;
            header.decode(name, rows, &raw)
        };
        if projection.is_empty() {
            for i in 0..count {
                batch.columns.push(read(i)?);
            }
        } else {
            for name in projection {
                if matches!(name.as_str(), "_time" | "_stream") {
                    continue;
                }
                let position = self
                    .ids
                    .get(name)
                    .and_then(|id| entries.binary_search_by_key(id, key).ok());
                batch.columns.push(match position {
                    Some(i) => read(i)?,
                    None => NamedColumn {
                        name: name.clone(),
                        presence: None,
                        data: ColumnData::Missing,
                    },
                });
            }
        }
        Ok(batch)
    }

    /// Apply conservative pruning hints to one block. `Ok(false)` means no row
    /// in the block can satisfy any hint's positive predicate.
    pub fn block_may_match(&self, loc: &BlockLocator, prunes: &[ColumnPrune]) -> Result<bool> {
        if prunes.is_empty() {
            return Ok(true);
        }
        let index = loc.offsets.read(&*self.storage.reader(OFFSETS)?, None)?;
        let mut src = index.as_slice();
        let count = src.try_get_u32_le()? as usize;
        let (entries, trailing) = src.as_chunks::<8>();
        ensure!(
            entries.len() == count
                && trailing.is_empty()
                && count > 0
                && key(&entries[0]) == 0
                && offset(&entries[0]) == 4
                && entries
                    .windows(2)
                    .all(|p| key(&p[0]) < key(&p[1]) && offset(&p[0]) < offset(&p[1])),
            "invalid header index"
        );
        let headers = loc.headers.read(&*self.storage.reader(HEADERS)?, None)?;
        ensure!(
            headers.as_slice().try_get_u32_le()? as usize == count,
            "header count mismatch"
        );
        let mut readers = HashMap::<String, Box<dyn RangeReader>>::new();
        for prune in prunes {
            let column = match prune {
                ColumnPrune::Tokens { column, .. } | ColumnPrune::Numeric { column, .. } => column,
            };
            let Some(&id) = self.ids.get(column) else {
                return Ok(false);
            };
            let Ok(i) = entries.binary_search_by_key(&id, key) else {
                return Ok(false);
            };
            let start = offset(&entries[i]);
            let end = entries.get(i + 1).map_or(headers.len(), offset);
            let header =
                Header::parse(id, headers.get(start..end).context("header out of bounds")?)?;
            match prune {
                ColumnPrune::Tokens { tokens, .. } => {
                    if tokens.is_empty() || header.bloom == Span::default() {
                        continue;
                    }
                    let file = bloom_file(id, self.shards[id as usize]);
                    if !readers.contains_key(&file) {
                        readers.insert(file.clone(), self.storage.reader(&file)?);
                    }
                    let raw = header
                        .bloom
                        .read(&*readers[&file], Some(header.bloom_crc))?;
                    let tokens: Vec<&str> = tokens.iter().map(String::as_str).collect();
                    if !sf_index::bloom::may_contain_tokens(&raw, header.crc, &tokens)? {
                        return Ok(false);
                    }
                }
                ColumnPrune::Numeric { cmp, bound, .. } => {
                    if let Some((min, max)) = header.numeric_bounds()
                        && !numeric_may_match(*cmp, *bound, min, max)
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Negative `_msg` Bloom results skip a block. Missing filters never reject rows.
    pub fn may_contain_tokens(&self, loc: &BlockLocator, tokens: &[&str]) -> Result<bool> {
        if tokens.is_empty() {
            return Ok(true);
        }
        let owned = tokens.iter().map(|token| (*token).to_owned()).collect();
        self.block_may_match(
            loc,
            &[ColumnPrune::Tokens {
                column: "_msg".into(),
                tokens: owned,
            }],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_header_skips_unknown_tlv_but_checks_lengths() -> Result<()> {
        // One V1 constant true, with an unknown optional extension preceding it.
        let mut entry = vec![0; 46];
        entry[8] = 1;
        entry[9] = 5;
        entry.extend([99, 2, 0, 0, 0, 7, 9]);
        entry.extend([3, 8, 0, 0, 0, 1, 0, 1, 0, 0, 0, 5, 1]);
        entry[..4].copy_from_slice(&62_u32.to_le_bytes());
        let header = Header::parse(0, &entry)?;
        let col = header.decode("ok".into(), 1, header.constant.unwrap())?;
        assert_eq!(col.value(0), Value::Bool(true));
        for len in 0..entry.len() {
            assert!(Header::parse(0, &entry[..len]).is_err());
        }
        entry[47..51].fill(0xff);
        assert!(Header::parse(0, &entry).is_err());
        Ok(())
    }
}
