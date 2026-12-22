//! Controlled Parquet export. Missing and explicit null stay distinct:
//! `_extra_json` omits missing keys and keeps JSON `null`, and `_present_json`
//! records the same distinction for promoted columns.
#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use sf_query::Row;
use sf_types::{ScalarValue, canonical_stream};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

const PROMOTED: &[&str] = &["app", "host", "env", "level", "status", "trace_id"];

pub fn write_parquet(path: &Path, mut rows: Vec<Row>) -> Result<u64> {
    rows.sort_by(|a, b| {
        canonical_stream(&a.labels)
            .cmp(&canonical_stream(&b.labels))
            .then(a.time.cmp(&b.time))
    });
    let mut time_ns = Vec::with_capacity(rows.len());
    let mut time_us = Vec::with_capacity(rows.len());
    let mut streams = Vec::with_capacity(rows.len());
    let mut messages = Vec::with_capacity(rows.len());
    let mut promoted: Vec<Vec<Option<String>>> = PROMOTED.iter().map(|_| Vec::new()).collect();
    let mut extra = Vec::with_capacity(rows.len());
    let mut present = Vec::with_capacity(rows.len());
    for row in &rows {
        time_ns.push(row.time);
        time_us.push(row.time.div_euclid(1_000));
        streams.push(canonical_stream(&row.labels));
        messages.push(text(row.fields.get("_msg")).unwrap_or_default());
        for (index, name) in PROMOTED.iter().enumerate() {
            promoted[index].push(promoted_text(row, name));
        }
        extra.push(extra_json(row)?);
        present.push(present_json(row)?);
    }
    let mut fields = vec![
        Field::new(
            "_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("_time_ns", DataType::Int64, false),
        Field::new("_stream", DataType::Utf8, false),
        Field::new("_msg", DataType::Utf8, false),
    ];
    for name in PROMOTED {
        fields.push(Field::new(*name, DataType::Utf8, true));
    }
    fields.push(Field::new("_extra_json", DataType::Utf8, false));
    fields.push(Field::new("_present_json", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(fields));
    let mut columns: Vec<Arc<dyn arrow_array::Array>> = vec![
        Arc::new(TimestampMicrosecondArray::from(time_us).with_timezone("UTC")),
        Arc::new(Int64Array::from(time_ns)),
        Arc::new(StringArray::from(streams)),
        Arc::new(StringArray::from(messages)),
    ];
    for values in promoted {
        columns.push(Arc::new(StringArray::from(values)));
    }
    columns.push(Arc::new(StringArray::from(extra)));
    columns.push(Arc::new(StringArray::from(present)));
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_column_dictionary_enabled(ColumnPath::from("_time"), false)
        .set_column_dictionary_enabled(ColumnPath::from("_time_ns"), false)
        .set_column_encoding(ColumnPath::from("_time"), Encoding::DELTA_BINARY_PACKED)
        .set_column_encoding(ColumnPath::from("_time_ns"), Encoding::DELTA_BINARY_PACKED)
        .build();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(rows.len() as u64)
}

fn text(value: Option<&ScalarValue>) -> Option<String> {
    match value? {
        ScalarValue::Missing | ScalarValue::Null => None,
        ScalarValue::Utf8(text) => Some(text.clone()),
        ScalarValue::Int64(n) => Some(n.to_string()),
        ScalarValue::Float64(n) => Some(n.to_string()),
        ScalarValue::Bool(b) => Some(b.to_string()),
    }
}

fn promoted_text(row: &Row, name: &str) -> Option<String> {
    match row.fields.get(name) {
        Some(ScalarValue::Missing) | None => row.labels.get(name).cloned(),
        other => text(other),
    }
}

fn promoted_presence(row: &Row, name: &str) -> &'static str {
    match row.fields.get(name) {
        Some(ScalarValue::Null) => "null",
        Some(ScalarValue::Missing) | None => {
            if row.labels.contains_key(name) {
                "value"
            } else {
                "missing"
            }
        }
        Some(_) => "value",
    }
}

fn extra_json(row: &Row) -> Result<String> {
    let mut map = serde_json::Map::new();
    for (name, value) in &row.fields {
        if name == "_msg" || PROMOTED.contains(&name.as_str()) {
            continue;
        }
        match value {
            ScalarValue::Missing => {}
            ScalarValue::Null => {
                map.insert(name.clone(), serde_json::Value::Null);
            }
            ScalarValue::Utf8(text) => {
                map.insert(name.clone(), serde_json::Value::String(text.clone()));
            }
            ScalarValue::Int64(n) => {
                map.insert(name.clone(), serde_json::json!(n));
            }
            ScalarValue::Float64(n) => {
                map.insert(name.clone(), serde_json::json!(n));
            }
            ScalarValue::Bool(b) => {
                map.insert(name.clone(), serde_json::json!(b));
            }
        }
    }
    Ok(serde_json::Value::Object(map).to_string())
}

fn present_json(row: &Row) -> Result<String> {
    let mut map = serde_json::Map::new();
    for name in PROMOTED {
        map.insert(
            (*name).into(),
            serde_json::Value::String(promoted_presence(row, name).into()),
        );
    }
    Ok(serde_json::Value::Object(map).to_string())
}

/// Rebuild a promoted value from the nullable column and `_present_json`.
pub fn promoted_state(present_json: &str, name: &str) -> Result<&'static str> {
    let value: serde_json::Value = serde_json::from_str(present_json)?;
    Ok(match value.get(name).and_then(|v| v.as_str()) {
        Some("null") => "null",
        Some("value") => "value",
        _ => "missing",
    })
}
