//! Little-endian dense base columns and sparse per-name columns. Keep the
//! input values (including float bits and explicit Missing) lossless: native
//! part type coercion and stream assignment belong to the storage layer.

use super::segment::MAX_PAYLOAD;
use anyhow::{Context, Result, bail, ensure};
use lz4_flex::block;
use sf_types::{InputRecord, LogRecord, ScalarValue};
use std::collections::BTreeMap;

const RAW: u8 = 0;
const LZ4: u8 = 1;
const BASE_BYTES: usize = 8 + 8 + 8 + 4;

fn put_len(out: &mut Vec<u8>, n: usize) -> Result<()> {
    out.extend(u32::try_from(n)?.to_le_bytes());
    Ok(())
}

fn put_str(out: &mut Vec<u8>, s: &str) -> Result<()> {
    put_len(out, s.len())?;
    ensure!(
        s.len() <= MAX_PAYLOAD.saturating_sub(out.len()),
        "WAL batch too large"
    );
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn put_value(out: &mut Vec<u8>, value: &ScalarValue) -> Result<()> {
    match value {
        ScalarValue::Missing => out.push(0),
        ScalarValue::Null => out.push(1),
        ScalarValue::Utf8(s) => {
            out.push(2);
            put_str(out, s)?;
        }
        ScalarValue::Int64(i) => {
            out.push(3);
            out.extend(i.to_le_bytes());
        }
        ScalarValue::Float64(f) => {
            out.push(4);
            out.extend(f.to_le_bytes());
        }
        ScalarValue::Bool(b) => out.push(5 + u8::from(*b)),
    }
    Ok(())
}

fn put_columns<'a, T: 'a>(
    out: &mut Vec<u8>,
    maps: impl Iterator<Item = &'a BTreeMap<String, T>>,
    put: impl Fn(&mut Vec<u8>, &T) -> Result<()>,
) -> Result<()> {
    let mut columns = BTreeMap::<&str, Vec<(u32, &T)>>::new();
    for (i, map) in maps.enumerate() {
        for (key, value) in map {
            columns.entry(key).or_default().push((i as u32, value));
        }
    }
    put_len(out, columns.len())?;
    for (name, values) in columns {
        put_str(out, name)?;
        put_len(out, values.len())?;
        for (row, value) in values {
            out.extend(row.to_le_bytes());
            put(out, value)?;
            ensure!(out.len() <= MAX_PAYLOAD, "WAL batch too large");
        }
    }
    Ok(())
}

pub(super) fn encode(rows: &[InputRecord]) -> Result<(u8, Vec<u8>)> {
    ensure!(
        rows.len() <= MAX_PAYLOAD / BASE_BYTES,
        "WAL batch too large"
    );
    let mut out = Vec::with_capacity(rows.len() * BASE_BYTES + 12);
    put_len(&mut out, rows.len())?;
    for r in rows {
        out.extend(r.record.timestamp.to_le_bytes());
    }
    for r in rows {
        out.extend(r.record.stream_id.to_le_bytes());
    }
    for r in rows {
        out.extend(r.raw_bytes.to_le_bytes());
    }
    for r in rows {
        put_str(&mut out, &r.record.message)?;
    }
    put_columns(&mut out, rows.iter().map(|r| &r.labels), |out, s| {
        put_str(out, s)
    })?;
    put_columns(&mut out, rows.iter().map(|r| &r.record.fields), put_value)?;
    ensure!(out.len() <= MAX_PAYLOAD, "WAL batch too large");
    if out.len() >= 128 {
        let compressed = block::compress_prepend_size(&out);
        if compressed.len() < out.len() {
            return Ok((LZ4, compressed));
        }
    }
    Ok((RAW, out))
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self
            .0
            .split_off(..N)
            .context("short WAL payload")?
            .try_into()?)
    }

    fn len(&mut self) -> Result<usize> {
        Ok(u32::from_le_bytes(self.fixed()?) as usize)
    }

    fn string(&mut self) -> Result<String> {
        let n = self.len()?;
        Ok(std::str::from_utf8(self.0.split_off(..n).context("short WAL string")?)?.to_owned())
    }

    fn value(&mut self) -> Result<ScalarValue> {
        Ok(match self.fixed::<1>()?[0] {
            0 => ScalarValue::Missing,
            1 => ScalarValue::Null,
            2 => ScalarValue::Utf8(self.string()?),
            3 => ScalarValue::Int64(i64::from_le_bytes(self.fixed()?)),
            4 => ScalarValue::Float64(f64::from_le_bytes(self.fixed()?)),
            5 => ScalarValue::Bool(false),
            6 => ScalarValue::Bool(true),
            tag => bail!("unknown WAL scalar tag {tag}"),
        })
    }

    fn columns<T>(
        &mut self,
        rows: &mut [InputRecord],
        map: impl Fn(&mut InputRecord) -> &mut BTreeMap<String, T>,
        read: impl Fn(&mut Self) -> Result<T>,
    ) -> Result<()> {
        for _ in 0..self.len()? {
            let name = self.string()?;
            let count = self.len()?;
            ensure!((1..=rows.len()).contains(&count), "invalid WAL column size");
            let mut next = 0;
            for _ in 0..count {
                let i = self.len()?;
                ensure!(i >= next && i < rows.len(), "invalid WAL row index");
                next = i + 1;
                let old = map(&mut rows[i]).insert(name.clone(), read(self)?);
                ensure!(old.is_none(), "duplicate WAL value");
            }
        }
        Ok(())
    }
}

pub(super) fn decode(codec: u8, payload: &[u8]) -> Result<Vec<InputRecord>> {
    let decoded;
    let mut input = match codec {
        RAW => Reader(payload),
        LZ4 => {
            let mut compressed = Reader(payload);
            let size = compressed.len()?;
            ensure!(size <= MAX_PAYLOAD, "WAL expansion limit exceeded");
            decoded = block::decompress(compressed.0, size)?;
            ensure!(decoded.len() == size, "WAL expansion size mismatch");
            Reader(&decoded)
        }
        _ => bail!("unknown WAL codec {codec}"),
    };
    let n = input.len()?;
    ensure!(n <= input.0.len() / BASE_BYTES, "invalid WAL row count");
    let mut rows = Vec::with_capacity(n);
    for _ in 0..n {
        rows.push(InputRecord {
            record: LogRecord {
                timestamp: i64::from_le_bytes(input.fixed()?),
                stream_id: 0,
                message: String::new(),
                fields: BTreeMap::new(),
            },
            labels: BTreeMap::new(),
            raw_bytes: 0,
        });
    }
    for r in &mut rows {
        r.record.stream_id = u64::from_le_bytes(input.fixed()?);
    }
    for r in &mut rows {
        r.raw_bytes = u64::from_le_bytes(input.fixed()?);
    }
    for r in &mut rows {
        r.record.message = input.string()?;
    }
    input.columns(&mut rows, |r| &mut r.labels, Reader::string)?;
    input.columns(&mut rows, |r| &mut r.record.fields, Reader::value)?;
    ensure!(input.0.is_empty(), "trailing WAL payload bytes");
    Ok(rows)
}
