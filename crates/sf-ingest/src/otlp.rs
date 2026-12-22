use super::parse_json_lines;
use anyhow::{Context, Result};
use serde_json::Value;
use sf_types::InputRecord;

/// Parse OTLP HTTP/JSON logs into normalized records.
pub fn parse_otlp(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
) -> Result<Vec<InputRecord>> {
    let root: Value = serde_json::from_slice(body).context("invalid OTLP JSON")?;
    let mut lines = Vec::new();
    for resource in root
        .get("resourceLogs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let resource_attrs = attributes(resource.pointer("/resource/attributes"));
        for scope in resource
            .get("scopeLogs")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            for record in scope
                .get("logRecords")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let mut object = resource_attrs.clone();
                object.extend(attributes(record.get("attributes")));
                if let Some(time) = record.get("timeUnixNano").and_then(Value::as_str) {
                    object.insert("_time".into(), Value::String(time.into()));
                }
                let message = record
                    .pointer("/body/stringValue")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                object.insert("_msg".into(), Value::String(message));
                lines.push(Value::Object(object).to_string());
            }
        }
    }
    parse_json_lines(lines.join("\n").as_bytes(), stream_fields, received_ns)
}

fn attributes(value: Option<&Value>) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for item in value.and_then(Value::as_array).into_iter().flatten() {
        let Some(key) = item.get("key").and_then(Value::as_str) else {
            continue;
        };
        let value = item.get("value").cloned().unwrap_or(Value::Null);
        let scalar = if let Some(text) = value.get("stringValue") {
            text.clone()
        } else if let Some(text) = value.get("intValue") {
            text.clone()
        } else if let Some(flag) = value.get("boolValue") {
            flag.clone()
        } else {
            value
        };
        out.insert(key.to_owned(), scalar);
    }
    out
}
