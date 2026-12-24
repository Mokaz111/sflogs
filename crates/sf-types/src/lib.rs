//! Shared logical values and columnar batches. These are not disk layouts.
#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Signed Unix nanoseconds, UTC.
pub type Timestamp = i64;
/// Unique within one tenant and one UTC day.
pub type StreamId = u64;

/// VictoriaLogs-compatible tenant identity. Missing headers default to 0.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct TenantId {
    pub account: u32,
    pub project: u32,
}

impl TenantId {
    pub const DEFAULT: Self = Self {
        account: 0,
        project: 0,
    };
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.account, self.project)
    }
}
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScalarValue {
    Missing,
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Bool(bool),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogRecord {
    pub timestamp: Timestamp,
    pub stream_id: StreamId,
    pub message: String,
    pub fields: BTreeMap<ColumnName, ScalarValue>,
}

/// Ingestion resolves the labels; the day partition assigns stream_id before
/// sealing a block. Raw size counts one normalized NDJSON line with newline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InputRecord {
    pub record: LogRecord,
    pub labels: StreamLabels,
    pub raw_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start: Timestamp,
    pub end: Timestamp,
}

impl TimeRange {
    pub const ALL: Self = Self {
        start: i64::MIN,
        end: i64::MAX,
    };
    pub fn overlaps(self, min: Timestamp, max: Timestamp) -> bool {
        self.start <= max && self.end >= min
    }
}

/// Numeric comparison shared by LogsQL filters and column-level pruning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// A block-level pruning hint that can only discard blocks, never rows.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnPrune {
    /// Positive field equality: every token must exist in the column's Bloom.
    Tokens { column: String, tokens: Vec<String> },
    /// Numeric comparison that the column's stored min/max may rule out.
    Numeric {
        column: String,
        cmp: Cmp,
        bound: f64,
    },
}

pub fn canonical_stream(labels: &StreamLabels) -> String {
    let fields = labels
        .iter()
        .map(|(name, value)| format!("{name}={}", serde_json::Value::String(value.clone())))
        .collect::<Vec<_>>();
    format!("{{{}}}", fields.join(","))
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

impl NamedColumn {
    /// Materialize only when crossing a row-oriented boundary.
    pub fn value(&self, row: usize) -> ScalarValue {
        use ScalarValue::*;
        if self
            .presence
            .as_ref()
            .is_some_and(|p| p.get(row) != Some(true))
        {
            return Missing;
        }
        let null = |bits: &Option<Bitmap>| bits.as_ref().is_some_and(|b| b.get(row) == Some(true));
        match &self.data {
            ColumnData::Missing => Missing,
            ColumnData::Constant(v) => v.clone(),
            ColumnData::Int64 { values, nulls } if !null(nulls) => Int64(values[row]),
            ColumnData::Float64 { values, nulls } if !null(nulls) => Float64(values[row]),
            ColumnData::Bool { values, nulls } if !null(nulls) => Bool(values.get(row).unwrap()),
            ColumnData::Dictionary { dict, codes, nulls } if !null(nulls) => {
                Utf8(dict.get(codes[row] as usize).unwrap().to_owned())
            }
            ColumnData::Utf8 {
                data,
                offsets,
                nulls,
            } if !null(nulls) => {
                let range = offsets[row] as usize..offsets[row + 1] as usize;
                Utf8(std::str::from_utf8(&data[range]).unwrap().to_owned())
            }
            _ => Null,
        }
    }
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
