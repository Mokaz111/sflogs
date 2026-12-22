//! Split-block filters over complete, case-sensitive Unicode tokens.
//! The payload has its own version and CRC, independent of the Native frame.

use std::borrow::Cow;
use std::collections::HashSet;
use std::f64::consts::LN_2;

use anyhow::{Result, ensure};
use bytes::Buf;
use sf_codec::{Encoding, MAX_BYTES, crc32c};
use sf_types::ScalarValue as Value;

const MAGIC: &[u8; 4] = b"SFBL";
const VERSION: u8 = 1;
const UNICODE: [u8; 3] = {
    let (major, minor, patch) = char::UNICODE_VERSION;
    [major, minor, patch]
};
const HEADER: usize = 20;
const CHECKSUM: usize = 4;
const BLOCK: usize = 32;
const SALTS: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

// FNV-1a followed by fmix64. Don't persist the output of Rust's DefaultHasher:
// its algorithm is not stable across compiler versions.
fn hash(token: &str) -> u64 {
    let mut h = 0xcbf29ce484222325_u64;
    for b in token.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x100000001b3);
    }
    h = (h ^ (h >> 33)).wrapping_mul(0xff51afd7ed558ccd);
    h = (h ^ (h >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

// Select one 256-bit block, then one bit in each of k distinct 32-bit
// lanes. Rotate the starting lane so all eight lanes share the load.
fn probes(h: u64, blocks: usize, k: u8) -> impl Iterator<Item = (usize, u8)> {
    let block = (((h >> 32) * blocks as u64) >> 32) as usize;
    let key = h as u32;
    (0..k).map(move |i| {
        let lane = (key as usize + i as usize) & 7;
        let bit = (key.wrapping_mul(SALTS[lane]) >> 27) as usize;
        (block * BLOCK + lane * 4 + bit / 8, 1 << (bit % 8))
    })
}

// Mixed columns fall back to Display text in sf-codec. Index those exact
// strings too, not just the rows that were originally UTF-8.
fn text(value: &Value) -> Option<Cow<'_, str>> {
    Some(match value {
        Value::Missing | Value::Null => return None,
        Value::Utf8(s) => Cow::Borrowed(s),
        Value::Int64(n) => Cow::Owned(n.to_string()),
        Value::Float64(n) => Cow::Owned(n.to_string()),
        Value::Bool(b) => Cow::Owned(b.to_string()),
    })
}

/// Build a payload within the caller's byte budget, excluding outer framing.
/// `None` means the entire column must be scanned, never a partial filter.
pub fn build(
    encoding: Encoding,
    values: &[Value],
    message: bool,
    values_crc: u32,
    max_bytes: usize,
) -> Option<Vec<u8>> {
    if !matches!(
        encoding,
        Encoding::Raw | Encoding::Prefix | Encoding::Dictionary
    ) {
        return None;
    }
    let max_blocks = max_bytes.min(MAX_BYTES).checked_sub(HEADER + CHECKSUM)? / BLOCK;
    if max_blocks == 0 {
        return None;
    }
    let strings = values.iter().filter_map(text);
    if encoding == Encoding::Dictionary && strings.clone().collect::<HashSet<_>>().len() <= 128 {
        return None;
    }
    let p: f64 = if message { 0.01 } else { 0.03 };
    let bits_per_token = -p.ln() / (LN_2 * LN_2);
    let k = (bits_per_token * LN_2).round() as u8;
    let max_tokens = ((max_blocks * BLOCK * 8) as f64 / bits_per_token) as usize;
    let mut hashes = HashSet::new();
    let mut numeric = true;
    for s in strings {
        // Also skip non-canonical numeric text (leading zeroes, floats, etc.).
        numeric &= s.parse::<f64>().is_ok() || s.chars().all(char::is_numeric);
        for token in s
            .split(|c: char| !c.is_alphanumeric())
            .filter(|t| !t.is_empty())
        {
            hashes.insert(hash(token));
            if hashes.len() > max_tokens {
                return None;
            }
        }
    }
    if numeric || hashes.is_empty() {
        return None;
    }
    let bits = (hashes.len() as f64 * bits_per_token).ceil() as usize;
    let blocks = bits.div_ceil(BLOCK * 8);
    let mut dst = Vec::with_capacity(HEADER + blocks * BLOCK + CHECKSUM);
    dst.extend(MAGIC);
    dst.extend([VERSION, k]);
    dst.extend(UNICODE);
    dst.extend([0; 3]);
    dst.extend(values_crc.to_le_bytes());
    dst.extend((blocks as u32).to_le_bytes());
    dst.resize(HEADER + blocks * BLOCK, 0);
    for h in hashes {
        for (byte, mask) in probes(h, blocks, k) {
            dst[HEADER + byte] |= mask;
        }
    }
    dst.extend(crc32c(&dst).to_le_bytes());
    Some(dst)
}

/// Check a conjunction of complete tokens. Only a negative result is decisive.
/// Invalid or misdirected payloads must never silently discard a block.
pub fn may_contain_tokens(payload: &[u8], values_crc: u32, tokens: &[&str]) -> Result<bool> {
    ensure!(
        (HEADER + BLOCK + CHECKSUM..=MAX_BYTES).contains(&payload.len()),
        "invalid Bloom size"
    );
    let (mut src, mut checksum) = payload.split_at(payload.len() - CHECKSUM);
    ensure!(
        crc32c(src) == checksum.get_u32_le(),
        "Bloom CRC32C mismatch"
    );
    ensure!(
        &src[..4] == MAGIC && src[4] == VERSION,
        "unknown Bloom format"
    );
    let k = src[5];
    ensure!(
        (1..=8).contains(&k) && src[9..12] == [0; 3],
        "invalid Bloom parameters"
    );
    let same_unicode = src[6..9] == UNICODE;
    src.advance(12);
    ensure!(
        src.get_u32_le() == values_crc,
        "Bloom values CRC32C mismatch"
    );
    let blocks = src.get_u32_le() as usize;
    ensure!(
        blocks.checked_mul(BLOCK) == Some(src.len()),
        "invalid Bloom block count"
    );
    // A change to Unicode properties can change token boundaries, even for
    // ASCII search terms adjacent to newly classified non-ASCII characters.
    if !same_unicode {
        return Ok(true);
    }
    Ok(tokens.iter().all(|token| {
        token.is_empty()
            || !token.chars().all(char::is_alphanumeric)
            || probes(hash(token), blocks, k).all(|(byte, mask)| src[byte] & mask != 0)
    }))
}
