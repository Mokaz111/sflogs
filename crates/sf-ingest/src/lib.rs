//! NDJSON to logical log records. Stream IDs and block-level type promotion
//! belong to storage; ingestion preserves each row's scalar types.
#![forbid(unsafe_code)]

mod elastic;
mod json;
mod loki;
mod otlp;

pub use elastic::parse_elasticsearch_bulk;
pub use loki::parse_loki;
pub use otlp::parse_otlp;

use anyhow::{Context, Result, anyhow, ensure};
use serde::Serialize;
use sf_types::{InputRecord, LogRecord, ScalarValue, StreamLabels};
use std::collections::{BTreeMap, BTreeSet};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const MAX_LINE_BYTES: usize = 1 << 20;
const MAX_FIELDS: usize = 1_000;
const DEFAULT_DEPTH: usize = 5;
const OVERFLOW: &str = "_overflow_fields";
const RESERVED: &[&str] = &["_time", "_msg", "_stream", "_stream_id", OVERFLOW];
type Fields = BTreeMap<String, ScalarValue>;

/// Optional ingest field mapping used by Vector and other collectors.
/// Empty lists keep the native `_msg` and `_time` fields.
#[derive(Clone, Debug, Default)]
pub struct FieldMap {
    pub msg_fields: Vec<String>,
    pub time_fields: Vec<String>,
    pub ignore_fields: Vec<String>,
}

/// Convert RFC3339 or a signed decimal Unix timestamp to UTC nanoseconds.
/// Absolute values below 10^13 are milliseconds, below 10^16 microseconds,
/// otherwise nanoseconds. Use RFC3339 for ambiguous dates near the epoch.
pub fn parse_timestamp(input: &str) -> Result<i64> {
    let input = input.trim();
    let digits = input.strip_prefix(['-', '+']).unwrap_or(input);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        let n = input.parse::<i64>().context("timestamp out of range")?;
        let scale = match n.unsigned_abs() {
            0..10_000_000_000_000 => 1_000_000,
            10_000_000_000_000..10_000_000_000_000_000 => 1_000,
            _ => 1,
        };
        return n.checked_mul(scale).context("timestamp out of range");
    }
    let date = OffsetDateTime::parse(input, &Rfc3339)
        .context("expected RFC3339 or integer Unix milliseconds, microseconds or nanoseconds")?;
    if let Some((_, fraction)) = input.split_once('.') {
        ensure!(
            fraction.bytes().take_while(u8::is_ascii_digit).count() <= 9,
            "timestamp has sub-nanosecond precision"
        );
    }
    i64::try_from(date.unix_timestamp_nanos()).context("timestamp out of range")
}

/// Parse UTF-8 JSON objects separated by LF or CRLF, ignoring blank lines.
/// The first error rejects the entire batch and identifies its physical line.
/// Each input line is limited to 1 MiB excluding the delimiter. Flattened
/// names together have the same budget. Duplicate JSON keys are errors,
/// even on separate lines. Literal dots in keys are kept in flattened names.
///
/// Missing `_time` uses `received_ns`; missing `_msg` means `""`. When
/// supplied, `_msg` must be a string and `_time` a string or integer.
/// `_stream`, `_stream_id` and `_overflow_fields` are generated, not inputs.
/// Label names select flattened fields; absent/null labels are omitted.
/// The original fields, including label values, remain in the record.
/// Canonical integers fitting i64 are typed. All other numeric tokens are
/// stored verbatim as UTF-8 to preserve their spelling across blocks.
///
/// `raw_bytes` counts compact UTF-8 JSON (`_time` in ns, `_msg`, normalized
/// fields) plus one LF, without duplicating labels or internal stream IDs.
pub fn parse_json_lines(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
) -> Result<Vec<InputRecord>> {
    parse_json_lines_with_map(body, stream_fields, received_ns, &FieldMap::default())
}

/// As [`parse_json_lines`], then apply `_msg_field`, `_time_field` and
/// `ignore_fields` mapping. The first non-empty mapped field wins.
pub fn parse_json_lines_with_map(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
    map: &FieldMap,
) -> Result<Vec<InputRecord>> {
    parse_json_lines_with_depth_map(body, stream_fields, received_ns, DEFAULT_DEPTH, map)
}

/// As [`parse_json_lines`], with a limit on dotted field path components
/// (1..=64, default 5, root keys are level 1). Deeper objects, empty objects
/// and arrays become compact JSON strings; containers nested beyond level
/// 64 are rejected. At most 1,000 dynamic columns are emitted, including a
/// JSON string `_overflow_fields` when needed. Label sources have priority.
pub fn parse_json_lines_with_depth(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
    max_depth: usize,
) -> Result<Vec<InputRecord>> {
    parse_json_lines_with_depth_map(
        body,
        stream_fields,
        received_ns,
        max_depth,
        &FieldMap::default(),
    )
}

fn parse_json_lines_with_depth_map(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
    max_depth: usize,
    map: &FieldMap,
) -> Result<Vec<InputRecord>> {
    ensure!(
        (1..=json::MAX_DEPTH).contains(&max_depth),
        "flatten depth must be between 1 and {}",
        json::MAX_DEPTH
    );
    let keys = stream_keys(stream_fields)?;

    let mut records = Vec::new();
    let mut scratch = Vec::new();
    for (i, bytes) in body.split(|&b| b == b'\n').enumerate() {
        let line = bytes.strip_suffix(b"\r").unwrap_or(bytes);
        ensure!(
            line.len() <= MAX_LINE_BYTES,
            "line {}: exceeds 1 MiB",
            i + 1
        );
        if line.iter().all(|b| matches!(b, b' ' | b'\t' | b'\r')) {
            continue;
        }
        let row = parse_line(line, &keys, received_ns, max_depth, map, &mut scratch)
            .map_err(|err| anyhow!("line {}: {err:#}", i + 1))?;
        records.push(row);
    }
    Ok(records)
}

pub(crate) fn stream_keys(stream_fields: &[String]) -> Result<BTreeSet<&str>> {
    let mut keys = BTreeSet::new();
    for key in stream_fields {
        // canonical_stream quotes label values, but not label names.
        // Commas and `=` would break `{name="value"}` rendering.
        ensure!(
            !key.is_empty()
                && !RESERVED.contains(&key.as_str())
                && !key.contains([',', '=', '{', '}']),
            "invalid or reserved stream field name"
        );
        keys.insert(key.as_str());
    }
    ensure!(
        keys.len() < MAX_FIELDS,
        "at most 999 distinct stream fields allowed"
    );
    Ok(keys)
}

pub(crate) fn parse_mapped_line(
    line: &[u8],
    stream_fields: &[String],
    received_ns: i64,
    map: &FieldMap,
) -> Result<InputRecord> {
    ensure!(line.len() <= MAX_LINE_BYTES, "line exceeds 1 MiB");
    let keys = stream_keys(stream_fields)?;
    let mut scratch = Vec::new();
    parse_line(line, &keys, received_ns, DEFAULT_DEPTH, map, &mut scratch)
}

fn parse_line(
    line: &[u8],
    keys: &BTreeSet<&str>,
    received_ns: i64,
    depth: usize,
    map: &FieldMap,
    scratch: &mut Vec<u8>,
) -> Result<InputRecord> {
    let mut object = json::object(std::str::from_utf8(line).context("invalid UTF-8")?)?;
    let raw_time = object.remove("_time");
    let raw_msg = object.remove("_msg");
    let mut fields = fold_overflow(json::flatten(object, depth)?, keys)?;
    let timestamp = mapped_timestamp(&raw_time, &fields, &map.time_fields, received_ns)?;
    let message = mapped_message(&raw_msg, &fields, &map.msg_fields)?;
    ignore_fields(&mut fields, &map.ignore_fields);
    let mut labels = StreamLabels::new();
    for &key in keys {
        let value = match fields.get(key) {
            None | Some(ScalarValue::Null | ScalarValue::Missing) => continue,
            Some(ScalarValue::Utf8(s)) => s.clone(),
            Some(ScalarValue::Bool(b)) => b.to_string(),
            Some(ScalarValue::Int64(n)) => n.to_string(),
            Some(ScalarValue::Float64(n)) => n.to_string(),
        };
        labels.insert(key.to_owned(), value);
    }

    #[derive(Serialize)]
    struct Payload<'a> {
        _time: i64,
        _msg: &'a str,
        #[serde(flatten)]
        fields: JsonFields<'a>,
    }
    scratch.clear();
    serde_json::to_writer(
        &mut *scratch,
        &Payload {
            _time: timestamp,
            _msg: &message,
            fields: JsonFields(&fields),
        },
    )?;
    Ok(InputRecord {
        record: LogRecord {
            timestamp,
            stream_id: 0,
            message,
            fields,
        },
        labels,
        raw_bytes: scratch.len() as u64 + 1,
    })
}

fn mapped_timestamp(
    raw_time: &Option<&serde_json::value::RawValue>,
    fields: &Fields,
    names: &[String],
    received_ns: i64,
) -> Result<i64> {
    if names.is_empty() {
        return match raw_time.as_ref().map(|v| v.get()) {
            None => Ok(received_ns),
            Some(s) if s.starts_with('"') => {
                parse_timestamp(&serde_json::from_str::<String>(s)?).context("invalid _time")
            }
            Some(s) => parse_timestamp(s).context("invalid _time"),
        };
    }
    for name in names {
        if name == "_time" {
            if let Some(value) = raw_time.as_ref()
                && let Some(timestamp) = timestamp_value(value.get(), received_ns)?
            {
                return Ok(timestamp);
            }
            continue;
        }
        if let Some(value) = fields.get(name)
            && let Some(timestamp) = scalar_timestamp(value, received_ns)?
        {
            return Ok(timestamp);
        }
    }
    Ok(received_ns)
}

fn timestamp_value(raw: &str, received_ns: i64) -> Result<Option<i64>> {
    let text = if raw.starts_with('"') {
        serde_json::from_str::<String>(raw)?
    } else {
        raw.to_owned()
    };
    if text.is_empty() {
        return Ok(None);
    }
    if text == "0" {
        return Ok(Some(received_ns));
    }
    Ok(Some(parse_timestamp(&text).context("invalid _time")?))
}

fn scalar_timestamp(value: &ScalarValue, received_ns: i64) -> Result<Option<i64>> {
    match value {
        ScalarValue::Missing | ScalarValue::Null => Ok(None),
        ScalarValue::Utf8(text) if text.is_empty() => Ok(None),
        ScalarValue::Utf8(text) if text == "0" => Ok(Some(received_ns)),
        ScalarValue::Utf8(text) => Ok(Some(parse_timestamp(text).context("invalid _time")?)),
        ScalarValue::Int64(0) => Ok(Some(received_ns)),
        ScalarValue::Int64(n) => Ok(Some(
            parse_timestamp(&n.to_string()).context("invalid _time")?,
        )),
        _ => Err(anyhow!("_time field must be a string or integer")),
    }
}

fn mapped_message(
    raw_msg: &Option<&serde_json::value::RawValue>,
    fields: &Fields,
    names: &[String],
) -> Result<String> {
    if names.is_empty() {
        return match raw_msg {
            Some(value) => serde_json::from_str(value.get()).context("_msg must be a string"),
            None => Ok(String::new()),
        };
    }
    for name in names {
        if name == "_msg" {
            if let Some(value) = raw_msg {
                let text: String =
                    serde_json::from_str(value.get()).context("_msg must be a string")?;
                if !text.is_empty() {
                    return Ok(text);
                }
            }
            continue;
        }
        match fields.get(name) {
            None | Some(ScalarValue::Missing | ScalarValue::Null) => continue,
            Some(ScalarValue::Utf8(text)) if text.is_empty() => continue,
            Some(ScalarValue::Utf8(text)) => return Ok(text.clone()),
            Some(ScalarValue::Bool(v)) => return Ok(v.to_string()),
            Some(ScalarValue::Int64(v)) => return Ok(v.to_string()),
            Some(ScalarValue::Float64(v)) => return Ok(v.to_string()),
        }
    }
    Ok(String::new())
}

fn ignore_fields(fields: &mut Fields, patterns: &[String]) {
    if patterns.is_empty() {
        return;
    }
    fields.retain(|name, _| {
        !patterns.iter().any(|pattern| {
            pattern
                .strip_suffix('*')
                .map(|prefix| name.starts_with(prefix))
                .unwrap_or(name == pattern)
        })
    });
}

fn fold_overflow(mut fields: Fields, keys: &BTreeSet<&str>) -> Result<Fields> {
    if fields.len() <= MAX_FIELDS {
        return Ok(fields);
    }
    // Keep label sources, then fill in lexical order. The remaining entries
    // stay in the original tree, even on extremely wide rows.
    let mut kept: Fields = keys
        .iter()
        .filter_map(|&k| fields.remove_entry(k))
        .collect();
    while kept.len() < MAX_FIELDS - 1 {
        let Some((name, value)) = fields.pop_first() else {
            break;
        };
        kept.insert(name, value);
    }
    kept.insert(
        OVERFLOW.into(),
        ScalarValue::Utf8(serde_json::to_string(&JsonFields(&fields))?),
    );
    Ok(kept)
}

// ScalarValue's derived serialization is tagged. The normalized payload and
// overflow object both need ordinary untagged JSON instead.
struct JsonFields<'a>(&'a Fields);

impl Serialize for JsonFields<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, value) in self.0 {
            match value {
                ScalarValue::Missing => continue,
                ScalarValue::Null => map.serialize_entry(name, &())?,
                ScalarValue::Utf8(s) => map.serialize_entry(name, s)?,
                ScalarValue::Int64(n) => map.serialize_entry(name, n)?,
                ScalarValue::Float64(n) => map.serialize_entry(name, n)?,
                ScalarValue::Bool(b) => map.serialize_entry(name, b)?,
            }
        }
        map.end()
    }
}
