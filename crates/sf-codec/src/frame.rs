use crate::{MAX_BYTES, crc32c, fixed, take};
use sf_types::{Error, Result};

const MAGIC: &[u8; 4] = b"SFLG";
const VERSION: u16 = 1;
const HEADER: usize = 24;

/// Wrap one independently addressable binary block. Store raw bytes if zstd
/// would cost space. The CRC covers the header prefix and the stored bytes.
pub fn encode_frame(raw: &[u8], level: i32) -> Result<Vec<u8>> {
    if raw.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    if !(1..=3).contains(&level) {
        return Err(Error::Invalid("zstd level"));
    }
    let compressed = if raw.len() >= 128 {
        Some(zstd_native::compress(raw, level).map_err(|_| Error::Compression)?)
    } else {
        None
    };
    let compressed = compressed
        .as_deref()
        .filter(|bytes| bytes.len() < raw.len());
    let payload = compressed.unwrap_or(raw);
    let mut dst = Vec::with_capacity(HEADER + payload.len());
    dst.extend(MAGIC);
    dst.extend(VERSION.to_le_bytes());
    dst.extend(0_u16.to_le_bytes());
    dst.extend((raw.len() as u32).to_le_bytes());
    dst.extend((payload.len() as u32).to_le_bytes());
    dst.extend([u8::from(compressed.is_some()), 0, 0, 0]);
    let checksum = crc32c::crc32c_append(crc32c(&dst), payload);
    dst.extend(checksum.to_le_bytes());
    dst.extend(payload);
    Ok(dst)
}

/// The caller supplies the exact range from the block index.
pub fn decode_frame(frame: &[u8]) -> Result<Vec<u8>> {
    let mut src = frame;
    if take(&mut src, 4)? != MAGIC {
        return Err(Error::Invalid("magic"));
    }
    let version = u16::from_le_bytes(fixed(&mut src)?);
    if version != VERSION {
        return Err(Error::UnsupportedVersion(version));
    }
    let flags = u16::from_le_bytes(fixed(&mut src)?);
    let size = u32::from_le_bytes(fixed(&mut src)?) as usize;
    let stored = u32::from_le_bytes(fixed(&mut src)?) as usize;
    let [codec, a, b, c] = fixed(&mut src)?;
    let checksum = u32::from_le_bytes(fixed(&mut src)?);
    if size > MAX_BYTES || stored > MAX_BYTES {
        return Err(Error::Limit);
    }
    if src.len() < stored {
        return Err(Error::Truncated);
    }
    if src.len() != stored || flags != 0 || [a, b, c] != [0; 3] {
        return Err(Error::Invalid("frame header"));
    }
    if crc32c::crc32c_append(crc32c(&frame[..20]), src) != checksum {
        return Err(Error::Checksum);
    }
    match codec {
        0 if size == stored => Ok(src.to_vec()),
        1 => {
            let mut dst = vec![0; size];
            let n =
                zstd_native::decompress_to_slice(src, &mut dst).map_err(|_| Error::Compression)?;
            if n != size {
                return Err(Error::Invalid("zstd size"));
            }
            Ok(dst)
        }
        _ => Err(Error::Invalid("codec or length")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_expansion_and_bounded_allocation() {
        let bytes: Vec<_> = (0..=255).collect();
        let mut frame = encode_frame(&bytes, 1).unwrap();
        assert_eq!(frame[16], 0);
        assert_eq!(frame.len(), HEADER + bytes.len());
        frame[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode_frame(&frame), Err(Error::Limit));
        frame[4] = 2;
        assert_eq!(decode_frame(&frame), Err(Error::UnsupportedVersion(2)));
    }

    #[test]
    fn framing_and_integrity() {
        assert_eq!(crc32c(b"123456789"), 0xe3069283);
        for level in 1..=3 {
            for len in [0, 1, 127, 128, 8192] {
                let raw = vec![42; len];
                let frame = encode_frame(&raw, level).unwrap();
                assert_eq!(frame[16], u8::from(len >= 128));
                assert_eq!(decode_frame(&frame).unwrap(), raw);
                for n in 0..frame.len() {
                    assert!(decode_frame(&frame[..n]).is_err());
                    let mut corrupt = frame.clone();
                    corrupt[n] ^= 1;
                    assert!(decode_frame(&corrupt).is_err());
                }
            }
        }
        assert!(encode_frame(b"", 4).is_err());
    }
}
