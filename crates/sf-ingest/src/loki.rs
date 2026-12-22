use super::parse_json_lines;
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use sf_types::InputRecord;
use std::collections::BTreeMap;

#[derive(Deserialize)]
struct Push {
    streams: Vec<Stream>,
}

#[derive(Deserialize)]
struct Stream {
    stream: BTreeMap<String, String>,
    values: Vec<Vec<serde_json::Value>>,
}

/// Parse a Loki push payload into the same normalized records as JSON Lines.
pub fn parse_loki(body: &[u8], received_ns: i64) -> Result<Vec<InputRecord>> {
    let push: Push = serde_json::from_slice(body).context("invalid Loki push payload")?;
    let mut rows = Vec::new();
    for stream in push.streams {
        for value in stream.values {
            ensure!(value.len() >= 2, "Loki value needs timestamp and line");
            let timestamp = value[0]
                .as_str()
                .context("Loki timestamp must be a string")?;
            let line = value[1].as_str().context("Loki line must be a string")?;
            let mut object = serde_json::Map::new();
            object.insert("_time".into(), serde_json::Value::String(timestamp.into()));
            object.insert("_msg".into(), serde_json::Value::String(line.into()));
            for (key, label) in &stream.stream {
                object.insert(key.clone(), serde_json::Value::String(label.clone()));
            }
            let encoded = serde_json::Value::Object(object).to_string();
            let fields: Vec<String> = stream.stream.keys().cloned().collect();
            rows.extend(parse_json_lines(encoded.as_bytes(), &fields, received_ns)?);
        }
    }
    Ok(rows)
}
