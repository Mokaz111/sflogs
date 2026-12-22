//! Shared logical values and columnar batches. These are not disk layouts.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt;

/// Signed Unix nanoseconds, UTC.
pub type Timestamp = i64;
/// Unique within one UTC day.
pub type StreamId = u64;
pub type StreamLabels = BTreeMap<String, String>;
pub type ColumnName = String;
pub type SelectionVec = Vec<u32>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Invalid(&'static str),
    Truncated,
    Checksum,
    UnsupportedVersion(u16),
    Compression,
    Limit,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(what) => write!(f, "invalid {what}"),
            Self::Truncated => f.write_str("truncated input"),
            Self::Checksum => f.write_str("CRC32C mismatch"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported format version {v}"),
            Self::Compression => f.write_str("zstd error"),
            Self::Limit => f.write_str("block limit exceeded"),
        }
    }
}

impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Missing,
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Bool(bool),
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogRecord {
    pub timestamp: Timestamp,
    pub stream_id: StreamId,
    pub message: String,
    pub fields: BTreeMap<ColumnName, ScalarValue>,
}

/// Low bit first. Padding bits are always zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bitmap {
    bytes: Vec<u8>,
    len: usize,
}

impl Bitmap {
    pub fn from_bytes(bytes: &[u8], len: usize) -> Result<Self> {
        if bytes.len() != len.div_ceil(8)
            || (!len.is_multiple_of(8) && bytes[bytes.len() - 1] >> (len % 8) != 0)
        {
            return Err(Error::Invalid("bitmap"));
        }
        Ok(Self {
            bytes: bytes.to_vec(),
            len,
        })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn get(&self, row: usize) -> Option<bool> {
        (row < self.len).then(|| self.bytes[row / 8] & (1 << (row % 8)) != 0)
    }
}

impl FromIterator<bool> for Bitmap {
    fn from_iter<I: IntoIterator<Item = bool>>(iter: I) -> Self {
        let mut result = Self {
            bytes: Vec::new(),
            len: 0,
        };
        for bit in iter {
            if result.len.is_multiple_of(8) {
                result.bytes.push(0);
            }
            result.bytes[result.len / 8] |= u8::from(bit) << (result.len % 8);
            result.len += 1;
        }
        result
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct StringArena {
    pub data: Vec<u8>,
    pub offsets: Vec<u32>,
}

impl StringArena {
    pub fn get(&self, index: usize) -> Option<&str> {
        let start = *self.offsets.get(index)? as usize;
        let end = *self.offsets.get(index + 1)? as usize;
        std::str::from_utf8(self.data.get(start..end)?).ok()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    Constant(ScalarValue),
    Dictionary {
        dict: StringArena,
        codes: Vec<u32>,
        nulls: Option<Bitmap>,
    },
    Utf8 {
        data: Vec<u8>,
        offsets: Vec<u32>,
        nulls: Option<Bitmap>,
    },
    Int64 {
        values: Vec<i64>,
        nulls: Option<Bitmap>,
    },
    Float64 {
        values: Vec<f64>,
        nulls: Option<Bitmap>,
    },
    Bool {
        values: Bitmap,
        nulls: Option<Bitmap>,
    },
    Missing,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NamedColumn {
    pub name: ColumnName,
    /// None means every row is present. A present null is not a missing field.
    pub presence: Option<Bitmap>,
    pub data: ColumnData,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBatch {
    pub num_rows: usize,
    pub timestamps: Vec<Timestamp>,
    pub stream_ids: Vec<StreamId>,
    pub columns: Vec<NamedColumn>,
    /// Row indices into the original vectors; None selects every row.
    pub selection: Option<SelectionVec>,
}

#[test]
fn bitmap_checks_length_and_padding() {
    let bits: Bitmap = (0..9).map(|i| i % 2 == 0).collect();
    assert_eq!(bits.bytes(), &[0x55, 1]);
    assert_eq!(bits.get(8), Some(true));
    assert_eq!(bits.get(9), None);
    assert!(Bitmap::from_bytes(&[1], 9).is_err());
    assert!(Bitmap::from_bytes(&[2], 1).is_err());
}
