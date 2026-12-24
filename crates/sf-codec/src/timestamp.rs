use crate::{check_rows, fixed, pack, read_varint, unpack, unzigzag, write_varint, zigzag};
use sf_types::{Error, Result, Timestamp};

/// A single constant-delta run, or first delta followed by packed second
/// differences. Unsigned deltas span the entire signed timestamp domain.
pub fn encode_timestamps(values: &[Timestamp]) -> Result<Vec<u8>> {
    check_rows(values.len())?;
    if !values.is_sorted() {
        return Err(Error::Invalid("timestamp order"));
    }
    let mut dst = Vec::new();
    dst.extend((values.len() as u32).to_le_bytes());
    dst.extend(values[0].to_le_bytes());
    let mut deltas = values.windows(2).map(|pair| pair[1].abs_diff(pair[0]));
    let first = deltas.next().unwrap_or_default();
    dst.extend(first.to_le_bytes());
    if deltas.clone().all(|delta| delta == first) {
        dst.push(0);
    } else {
        dst.push(1);
        let mut previous = first;
        let differences: Vec<_> = deltas
            .map(|delta| {
                let diff = delta.wrapping_sub(previous) as i64;
                previous = delta;
                zigzag(diff)
            })
            .collect();
        pack(&differences, &mut dst)?;
    }
    Ok(dst)
}

/// Rows sorted by (stream, time) restart time whenever the stream changes.
/// Mode 2 stores each row's signed distance to the previous row as a ZigZag
/// varint, so it needs no ordering beyond that.
pub fn encode_restarting_timestamps(values: &[Timestamp]) -> Result<Vec<u8>> {
    check_rows(values.len())?;
    let mut dst = Vec::new();
    dst.extend((values.len() as u32).to_le_bytes());
    dst.extend(values[0].to_le_bytes());
    dst.extend(0_u64.to_le_bytes()); // no shared first delta
    dst.push(2);
    for pair in values.windows(2) {
        write_varint(zigzag(pair[1].wrapping_sub(pair[0])), &mut dst);
    }
    Ok(dst)
}

pub fn decode_timestamps(mut src: &[u8]) -> Result<Vec<Timestamp>> {
    let rows = u32::from_le_bytes(fixed(&mut src)?) as usize;
    check_rows(rows)?;
    let mut time = i64::from_le_bytes(fixed(&mut src)?);
    let mut delta = u64::from_le_bytes(fixed(&mut src)?);
    let differences = match fixed(&mut src)? {
        [0] if rows > 1 || delta == 0 => Vec::new(),
        [1] if rows >= 3 => unpack(&mut src, rows - 2)?,
        [2] if rows >= 2 && delta == 0 => {
            let mut dst = Vec::with_capacity(rows);
            dst.push(time);
            for _ in 1..rows {
                let step = unzigzag(read_varint(&mut src)?) as i64;
                time = time.wrapping_add(step);
                dst.push(time);
            }
            if !src.is_empty() {
                return Err(Error::Invalid("trailing timestamps"));
            }
            return Ok(dst);
        }
        _ => return Err(Error::Invalid("timestamp encoding")),
    };
    if !src.is_empty() {
        return Err(Error::Invalid("trailing timestamps"));
    }
    let mut dst = Vec::with_capacity(rows);
    dst.push(time);
    for i in 1..rows {
        if i >= 2 && !differences.is_empty() {
            delta = delta.wrapping_add(unzigzag(differences[i - 2]) as u64);
        }
        time = time
            .checked_add_unsigned(delta)
            .ok_or(Error::Invalid("timestamp overflow"))?;
        dst.push(time);
    }
    Ok(dst)
}

#[test]
fn benchmark_payload_sizes() {
    let regular: Vec<_> = (0..8192).map(|i| i * 1000).collect();
    let jitter: Vec<_> = (0..8192).map(|i| i * 1000 + i % 37).collect();
    assert_eq!(encode_timestamps(&regular).unwrap().len(), 21);
    assert_eq!(encode_timestamps(&jitter).unwrap().len(), 7189);
}

#[test]
fn ordered_runs_and_jitter() {
    for values in [
        vec![0],
        vec![42; crate::MAX_ROWS],
        vec![-5, -2, 1, 4],
        vec![i64::MIN, i64::MIN, i64::MAX, i64::MAX],
        vec![-1, 0, 0, 3, 8, 8, 10],
    ] {
        let buf = encode_timestamps(&values).unwrap();
        assert_eq!(decode_timestamps(&buf).unwrap(), values);
        assert!(decode_timestamps(&buf[..buf.len() - 1]).is_err());
    }
    assert!(encode_timestamps(&[2, 1]).is_err());
    assert!(encode_timestamps(&[]).is_err());
    let mut buf = encode_timestamps(&[0, 1]).unwrap();
    buf[4..12].copy_from_slice(&i64::MAX.to_le_bytes());
    assert!(decode_timestamps(&buf).is_err());
}

#[test]
fn time_restarts_at_stream_boundaries() {
    for values in [
        vec![5, 5],
        vec![20, 20, 15, 11, 11, 5, i64::MAX, i64::MIN, 0],
        (0..1000).flat_map(|i| [i, 1000 - i]).collect(),
    ] {
        let buf = encode_restarting_timestamps(&values).unwrap();
        assert_eq!(decode_timestamps(&buf).unwrap(), values);
        // Every byte count of varints must add up to the frame; no trailing
        // bytes are tolerated.
        let mut short = buf.clone();
        short.pop();
        assert!(decode_timestamps(&short).is_err());
        let mut long = buf.clone();
        long.push(0);
        assert!(decode_timestamps(&long).is_err());
    }
    assert!(encode_restarting_timestamps(&[i64::MAX, i64::MIN]).is_ok());
    assert!(encode_restarting_timestamps(&[]).is_err());
}
