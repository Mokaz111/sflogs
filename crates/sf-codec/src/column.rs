//! V1 logical column payload, before the optional outer compression frame.
use crate::{MAX_BYTES, check_rows, fixed, pack, take, unpack};
use sf_types::{Bitmap, ColumnData, Error, NamedColumn, Result, ScalarValue as Value};
use std::mem::discriminant;

mod text;

const PRESENCE: u8 = 1;
const NULLS: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Encoding {
    Missing = 0,
    Constant = 1,
    Null = 2,
    Int64 = 3,
    Float64 = 4,
    Bool = 5,
    Raw = 6,
    Dictionary = 7,
    Prefix = 8,
    Ipv4 = 9,
    DecimalText = 10,
}

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float64(x), Value::Float64(y)) => x.to_bits() == y.to_bits(),
        _ => a == b,
    }
}

fn put_constant(value: &Value, dst: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Missing => unreachable!("all-missing columns have no value"),
        Value::Null => dst.push(2),
        Value::Int64(n) => {
            dst.push(3);
            dst.extend(n.to_le_bytes());
        }
        Value::Float64(n) => {
            dst.push(4);
            dst.extend(n.to_le_bytes());
        }
        Value::Bool(b) => dst.extend([5, u8::from(*b)]),
        Value::Utf8(s) => {
            dst.push(6);
            text::put(s, dst)?;
        }
    }
    Ok(())
}

fn constant(src: &mut &[u8]) -> Result<Value> {
    Ok(match fixed(src)? {
        [2] => Value::Null,
        [3] => Value::Int64(i64::from_le_bytes(fixed(src)?)),
        [4] => Value::Float64(f64::from_le_bytes(fixed(src)?)),
        [5] => match fixed(src)? {
            [b @ 0..=1] => Value::Bool(b != 0),
            _ => return Err(Error::Invalid("boolean")),
        },
        [6] => Value::Utf8(text::get(src)?.into()),
        _ => return Err(Error::Invalid("constant")),
    })
}

fn put_ints(numbers: &[i64], dst: &mut Vec<u8>) -> Result<()> {
    let min = *numbers
        .iter()
        .min()
        .ok_or(Error::Invalid("empty integers"))?;
    dst.extend(min.to_le_bytes());
    let deltas: Vec<_> = numbers.iter().map(|n| n.abs_diff(min)).collect();
    pack(&deltas, dst)
}

fn ints(src: &mut &[u8], count: usize) -> Result<Vec<i64>> {
    let min = i64::from_le_bytes(fixed(src)?);
    unpack(src, count)?
        .into_iter()
        .map(|d| {
            min.checked_add_unsigned(d)
                .ok_or(Error::Invalid("integer delta"))
        })
        .collect()
}

fn encode_dense(values: &[&Value], dst: &mut Vec<u8>) -> Result<Encoding> {
    let Some(&first) = values.first() else {
        return Ok(Encoding::Null);
    };
    if values
        .iter()
        .any(|v| discriminant(*v) != discriminant(first))
    {
        let strings: Vec<_> = values
            .iter()
            .map(|v| match v {
                Value::Int64(n) => n.to_string(),
                Value::Float64(n) => n.to_string(),
                Value::Bool(b) => b.to_string(),
                Value::Utf8(s) => s.clone(),
                _ => unreachable!(),
            })
            .collect();
        return text::encode(&strings.iter().map(String::as_str).collect::<Vec<_>>(), dst);
    }
    match first {
        Value::Int64(_) => {
            let ints: Vec<_> = values
                .iter()
                .map(|v| {
                    let Value::Int64(n) = v else { unreachable!() };
                    *n
                })
                .collect();
            put_ints(&ints, dst)?;
            Ok(Encoding::Int64)
        }
        Value::Float64(_) => {
            for v in values {
                let Value::Float64(n) = v else { unreachable!() };
                dst.extend(n.to_le_bytes());
            }
            Ok(Encoding::Float64)
        }
        Value::Bool(_) => {
            let bits: Bitmap = values
                .iter()
                .map(|v| matches!(v, Value::Bool(true)))
                .collect();
            dst.extend(bits.bytes());
            Ok(Encoding::Bool)
        }
        Value::Utf8(_) => {
            let strings: Vec<_> = values
                .iter()
                .map(|v| {
                    let Value::Utf8(s) = v else { unreachable!() };
                    s.as_str()
                })
                .collect();
            text::encode(&strings, dst)
        }
        _ => unreachable!("dense values exclude null and missing"),
    }
}

/// The caller omits Missing columns and inlines Constant payloads in the
/// column header. Other payloads go through `encode_frame` for storage.
pub fn encode_column(values: &[Value]) -> Result<(Encoding, Vec<u8>)> {
    check_rows(values.len())?;
    let mut dst = vec![0, 0];
    dst.extend((values.len() as u32).to_le_bytes());
    let first = &values[0];
    let encoding = if values.iter().all(|v| same(v, first)) {
        if matches!(first, Value::Missing) {
            Encoding::Missing
        } else {
            put_constant(first, &mut dst)?;
            Encoding::Constant
        }
    } else {
        let mut dense = Vec::with_capacity(values.len());
        let mut bytes = 0usize;
        for value in values {
            match value {
                Value::Missing => dst[1] |= PRESENCE,
                Value::Null => dst[1] |= NULLS,
                _ => {
                    if let Value::Utf8(s) = value {
                        bytes = bytes.saturating_add(s.len());
                        if bytes > MAX_BYTES {
                            return Err(Error::Limit);
                        }
                    }
                    dense.push(value);
                }
            }
        }
        if dst[1] & PRESENCE != 0 {
            let bits: Bitmap = values
                .iter()
                .map(|v| !matches!(v, Value::Missing))
                .collect();
            dst.extend(bits.bytes());
        }
        if dst[1] & NULLS != 0 {
            let bits: Bitmap = values.iter().map(|v| matches!(v, Value::Null)).collect();
            dst.extend(bits.bytes());
        }
        encode_dense(&dense, &mut dst)?
    };
    dst[0] = encoding as u8;
    if dst.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    Ok((encoding, dst))
}

fn bitmap(src: &mut &[u8], rows: usize) -> Result<Bitmap> {
    Bitmap::from_bytes(take(src, rows.div_ceil(8))?, rows)
}

/// `positions` maps dense, non-null entries back onto the original rows.
fn scatter<T: Default + Copy>(positions: &[usize], rows: usize, dense: Vec<T>) -> Vec<T> {
    if rows == dense.len() {
        return dense;
    }
    let mut result = vec![T::default(); rows];
    for (&i, v) in positions.iter().zip(dense) {
        result[i] = v;
    }
    result
}

pub fn decode_column(name: String, mut src: &[u8]) -> Result<(usize, NamedColumn)> {
    if src.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    let [tag, flags] = fixed(&mut src)?;
    let rows = u32::from_le_bytes(fixed(&mut src)?) as usize;
    check_rows(rows)?;
    if flags & !(PRESENCE | NULLS) != 0 || (tag <= 1 && flags != 0) {
        return Err(Error::Invalid("column flags"));
    }
    let presence = (flags & PRESENCE != 0)
        .then(|| bitmap(&mut src, rows))
        .transpose()?;
    let nulls = (flags & NULLS != 0)
        .then(|| bitmap(&mut src, rows))
        .transpose()?;
    let mut positions = Vec::new();
    if tag >= 2 {
        positions.reserve(rows);
        for i in 0..rows {
            let present = presence.as_ref().is_none_or(|m| m.get(i) == Some(true));
            let null = nulls.as_ref().is_some_and(|m| m.get(i) == Some(true));
            if !present && null {
                return Err(Error::Invalid("missing null"));
            }
            if present && !null {
                positions.push(i);
            }
        }
        if (tag == 2) != positions.is_empty() {
            return Err(Error::Invalid("value count"));
        }
    }
    let count = positions.len();
    let data = match tag {
        0 => ColumnData::Missing,
        1 => ColumnData::Constant(constant(&mut src)?),
        2 => ColumnData::Constant(Value::Null),
        3 => ColumnData::Int64 {
            values: scatter(&positions, rows, ints(&mut src, count)?),
            nulls,
        },
        4 => {
            let mut values = vec![0.; rows];
            for i in positions {
                values[i] = f64::from_le_bytes(fixed(&mut src)?);
            }
            ColumnData::Float64 { values, nulls }
        }
        5 => {
            let bits = bitmap(&mut src, count)?;
            let mut expanded = vec![false; rows];
            for (j, i) in positions.into_iter().enumerate() {
                expanded[i] = bits.get(j).unwrap();
            }
            ColumnData::Bool {
                values: expanded.into_iter().collect(),
                nulls,
            }
        }
        6..=10 => text::decode(tag, &mut src, rows, &positions, nulls)?,
        _ => return Err(Error::Invalid("encoding tag")),
    };
    if !src.is_empty() {
        return Err(Error::Invalid("trailing column data"));
    }
    Ok((
        rows,
        NamedColumn {
            name,
            presence,
            data,
        },
    ))
}
