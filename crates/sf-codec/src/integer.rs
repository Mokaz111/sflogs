use crate::{MAX_ROWS, fixed, take};
use sf_types::{Error, Result};

pub fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

pub fn unzigzag(value: u64) -> i64 {
    (value >> 1) as i64 ^ -((value & 1) as i64)
}

pub fn write_varint(mut value: u64, dst: &mut Vec<u8>) {
    while value >= 128 {
        dst.push(value as u8 | 0x80);
        value >>= 7;
    }
    dst.push(value as u8);
}

pub fn read_varint(src: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let [byte] = fixed(src)?;
        if (shift == 63 && byte > 1) || (shift != 0 && byte == 0) {
            return Err(Error::Invalid("varint"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(Error::Invalid("varint"))
}

/// Minimal width prefix, followed by LSB-first packed unsigned integers.
pub fn pack(values: &[u64], dst: &mut Vec<u8>) -> Result<()> {
    if values.len() > MAX_ROWS {
        return Err(Error::Limit);
    }
    let width = 64
        - values
            .iter()
            .copied()
            .max()
            .unwrap_or_default()
            .leading_zeros();
    dst.push(width as u8);
    let mut bits = 0u128;
    let mut used = 0;
    for &value in values {
        bits |= u128::from(value) << used;
        used += width;
        while used >= 8 {
            dst.push(bits as u8);
            bits >>= 8;
            used -= 8;
        }
    }
    if used > 0 {
        dst.push(bits as u8);
    }
    Ok(())
}

pub fn unpack(src: &mut &[u8], count: usize) -> Result<Vec<u64>> {
    if count > MAX_ROWS {
        return Err(Error::Limit);
    }
    let [width] = fixed(src)?;
    if width > 64 {
        return Err(Error::Invalid("bit width"));
    }
    let bytes = take(src, (count * width as usize).div_ceil(8))?;
    let mask = (1u128 << width) - 1;
    let mut bits = 0u128;
    let mut used = 0;
    let mut cursor = 0;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        while used < width {
            bits |= u128::from(bytes[cursor]) << used;
            cursor += 1;
            used += 8;
        }
        values.push((bits & mask) as u64);
        bits >>= width;
        used -= width;
    }
    if bits != 0 {
        return Err(Error::Invalid("padding"));
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_and_signed_extremes() {
        for i in [i64::MIN, -64, -1, 0, 1, 63, 64, 128, i64::MAX] {
            let mut buf = Vec::new();
            write_varint(zigzag(i), &mut buf);
            let mut src = buf.as_slice();
            assert_eq!(unzigzag(read_varint(&mut src).unwrap()), i);
            assert!(src.is_empty());
        }
        for bad in [&[0x80][..], &[0x80, 0], &[0xff; 10]] {
            assert!(read_varint(&mut &bad[..]).is_err());
        }
    }

    #[test]
    fn all_widths_and_non_aligned_tails() {
        for width in 0..=64 {
            let max = ((1u128 << width) - 1) as u64;
            let input = [max, 0, max / 2, max / 3, max];
            let mut buf = Vec::new();
            pack(&input, &mut buf).unwrap();
            assert_eq!(buf[0], width);
            assert_eq!(unpack(&mut &buf[..], input.len()).unwrap(), input);
            assert!(unpack(&mut &buf[..buf.len() - 1], input.len()).is_err());
        }
        assert!(unpack(&mut &[65][..], 1).is_err());
        assert!(unpack(&mut &[1, 2][..], 1).is_err());
    }
}
