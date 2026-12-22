use super::{FieldMap, parse_mapped_line};
use anyhow::{Context, Result, anyhow, ensure};
use sf_types::InputRecord;
use std::collections::BTreeMap;

/// Parse an Elasticsearch / OpenSearch bulk body.
/// Only `index` and `create` actions are accepted. Action metadata such as
/// `_index` and `_id` is ignored. The first bad line rejects the batch.
pub fn parse_elasticsearch_bulk(
    body: &[u8],
    stream_fields: &[String],
    received_ns: i64,
    map: &FieldMap,
) -> Result<(Vec<InputRecord>, Vec<&'static str>)> {
    let mut lines = body
        .split(|&b| b == b'\n')
        .enumerate()
        .filter_map(|(i, bytes)| {
            let line = bytes.strip_suffix(b"\r").unwrap_or(bytes);
            if line.iter().all(|b| matches!(b, b' ' | b'\t' | b'\r')) {
                None
            } else {
                Some((i + 1, line))
            }
        });
    let mut rows = Vec::new();
    let mut actions = Vec::new();
    while let Some((action_line, action)) = lines.next() {
        let kind = bulk_action(action).with_context(|| format!("line {action_line}"))?;
        let Some((doc_line, doc)) = lines.next() else {
            return Err(anyhow!("line {action_line}: bulk action needs a document"));
        };
        let row = parse_mapped_line(doc, stream_fields, received_ns, map)
            .map_err(|err| anyhow!("line {doc_line}: {err:#}"))?;
        rows.push(row);
        actions.push(kind);
    }
    Ok((rows, actions))
}

fn bulk_action(line: &[u8]) -> Result<&'static str> {
    let text = std::str::from_utf8(line).context("invalid UTF-8")?;
    let value: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(text).context("bulk action must be a JSON object")?;
    ensure!(value.len() == 1, "bulk action must contain one operation");
    let (name, meta) = value.into_iter().next().unwrap();
    ensure!(meta.is_object(), "bulk action metadata must be an object");
    match name.as_str() {
        "index" => Ok("index"),
        "create" => Ok("create"),
        other => Err(anyhow!("unsupported bulk action {other}")),
    }
}
