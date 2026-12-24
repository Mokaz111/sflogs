//! Pure, bounded V1 block codecs. No filesystem or clock dependencies.
#![forbid(unsafe_code)]

mod column;
mod frame;
mod integer;
mod timestamp;

pub use column::{Encoding, decode_column, encode_column};
pub use crc32c::crc32c;
pub use frame::{decode_frame, encode_frame};
pub use integer::{pack, read_varint, unpack, unzigzag, write_varint, zigzag};
pub use timestamp::{decode_timestamps, encode_restarting_timestamps, encode_timestamps};

use sf_types::{Error, Result};

pub const MAX_ROWS: usize = 65_536;
pub const MAX_BYTES: usize = 8 << 20;

fn check_rows(rows: usize) -> Result<()> {
    if (1..=MAX_ROWS).contains(&rows) {
        Ok(())
    } else {
        Err(Error::Limit)
    }
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    src.split_off(..n).ok_or(Error::Truncated)
}

fn fixed<const N: usize>(src: &mut &[u8]) -> Result<[u8; N]> {
    Ok(take(src, N)?.try_into().unwrap())
}
