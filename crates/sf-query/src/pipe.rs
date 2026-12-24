use super::Query;
use anyhow::{Context, Result, bail, ensure};
use regex::Regex;
use sf_types::{ColumnBatch, ScalarValue, StreamLabels};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
pub enum Pipe {
    Fields(Vec<String>),
    Delete(Vec<String>),
    Rename(String, String),
    Copy(String, String),
    Filter(Box<Query>),
    Sort {
        field: String,
        desc: bool,
    },
    Limit(usize),
    Offset(usize),
    UnpackJson(String),
    Extract {
        pattern: String,
        from: String,
    },
    Format(String),
    Stats {
        by: Vec<String>,
        funcs: Vec<(String, Option<String>, String)>,
    },
    Uniq(Vec<String>),
    First(usize),
    Last(usize),
    Math {
        expr: String,
        dest: String,
    },
}

#[derive(Debug, Clone)]
pub struct Row {
    pub time: i64,
    pub labels: StreamLabels,
    pub fields: BTreeMap<String, ScalarValue>,
}

impl Pipe {
    pub fn blocks_stream(&self) -> bool {
        matches!(
            self,
            Self::Sort { .. }
                | Self::Stats { .. }
                | Self::Uniq(_)
                | Self::First(_)
                | Self::Last(_)
                | Self::Offset(_)
        )
    }

    pub fn collect_fields(&self, names: &mut Vec<String>) {
        match self {
            Self::Fields(fields) | Self::Delete(fields) | Self::Uniq(fields) => {
                names.extend(fields.iter().cloned());
            }
            Self::Rename(from, _) | Self::Copy(from, _) => names.push(from.clone()),
            Self::Filter(query) => query.collect_filter_fields(names),
            Self::Sort { field, .. } => names.push(field.clone()),
            Self::UnpackJson(from) | Self::Extract { from, .. } => names.push(from.clone()),
            Self::Format(template) | Self::Math { expr: template, .. } => {
                for part in template.split('<').skip(1) {
                    if let Some((name, _)) = part.split_once('>') {
                        names.push(name.to_owned());
                    }
                }
            }
            Self::Stats { by, funcs } => {
                names.extend(by.iter().cloned());
                for (_, arg, _) in funcs {
                    if let Some(arg) = arg {
                        names.push(arg.clone());
                    }
                }
            }
            Self::Limit(_) | Self::Offset(_) | Self::First(_) | Self::Last(_) => {}
        }
    }
}

/// `labels_of` returns the labels of one row. A batch that packs several small
/// streams holds rows with different labels.
pub fn batch_rows<'l>(
    batch: &ColumnBatch,
    labels_of: impl Fn(&ColumnBatch, usize) -> &'l StreamLabels,
) -> Vec<Row> {
    let indices: Vec<usize> = match &batch.selection {
        Some(selection) => selection.iter().map(|row| *row as usize).collect(),
        None => (0..batch.num_rows).collect(),
    };
    indices
        .into_iter()
        .map(|row| {
            let mut fields = BTreeMap::new();
            for column in &batch.columns {
                fields.insert(column.name.clone(), column.value(row));
            }
            Row {
                time: batch.timestamps[row],
                labels: labels_of(batch, row).clone(),
                fields,
            }
        })
        .collect()
}

pub fn apply_pipes(mut rows: Vec<Row>, pipes: &[Pipe]) -> Result<Vec<Row>> {
    for pipe in pipes {
        rows = apply_one(rows, pipe)?;
    }
    Ok(rows)
}

fn apply_one(mut rows: Vec<Row>, pipe: &Pipe) -> Result<Vec<Row>> {
    match pipe {
        Pipe::Fields(names) => {
            let keep: BTreeSet<_> = names.iter().cloned().collect();
            for row in &mut rows {
                row.fields.retain(|name, _| {
                    keep.contains(name) || name == "_msg" && keep.contains("_msg")
                });
                if !keep.contains("_msg") {
                    row.fields.remove("_msg");
                }
            }
        }
        Pipe::Delete(names) => {
            for row in &mut rows {
                for name in names {
                    row.fields.remove(name);
                }
            }
        }
        Pipe::Rename(from, to) => {
            for row in &mut rows {
                if let Some(value) = row.fields.remove(from) {
                    row.fields.insert(to.clone(), value);
                }
            }
        }
        Pipe::Copy(from, to) => {
            for row in &mut rows {
                if let Some(value) = row.fields.get(from).cloned() {
                    row.fields.insert(to.clone(), value);
                }
            }
        }
        Pipe::Filter(query) => {
            rows.retain(|row| row_matches(query, row));
        }
        Pipe::Sort { field, desc } => {
            rows.sort_by(|a, b| {
                let order = cmp_field(a, b, field);
                if *desc { order.reverse() } else { order }
            });
        }
        Pipe::Limit(n) => rows.truncate(*n),
        Pipe::Offset(n) => {
            if *n >= rows.len() {
                rows.clear();
            } else {
                rows.drain(..*n);
            }
        }
        Pipe::UnpackJson(from) => {
            for row in &mut rows {
                let Some(ScalarValue::Utf8(text)) = row.fields.get(from).cloned() else {
                    continue;
                };
                if let Ok(serde_json::Value::Object(map)) = serde_json::from_str(&text) {
                    for (key, value) in map {
                        row.fields.insert(key, json_scalar(value));
                    }
                }
            }
        }
        Pipe::Extract { pattern, from } => {
            let regex = Regex::new(pattern)?;
            for row in &mut rows {
                let Some(text) = field_text(row, from) else {
                    continue;
                };
                if let Some(caps) = regex.captures(&text) {
                    for name in regex.capture_names().flatten() {
                        if let Some(value) = caps.name(name) {
                            row.fields
                                .insert(name.to_owned(), ScalarValue::Utf8(value.as_str().into()));
                        }
                    }
                }
            }
        }
        Pipe::Format(template) => {
            for row in &mut rows {
                row.fields
                    .insert("_msg".into(), ScalarValue::Utf8(expand(template, row)));
            }
        }
        Pipe::Stats { by, funcs } => return stats(rows, by, funcs),
        Pipe::Uniq(by) => {
            let mut seen = BTreeSet::new();
            rows.retain(|row| {
                let key = if by.is_empty() {
                    format!("{:?}", row.fields)
                } else {
                    by.iter()
                        .map(|name| field_text(row, name).unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join("\0")
                };
                seen.insert(key)
            });
        }
        Pipe::First(n) => {
            rows.sort_by_key(|row| row.time);
            rows.truncate(*n);
        }
        Pipe::Last(n) => {
            rows.sort_by_key(|row| row.time);
            if rows.len() > *n {
                rows.drain(..rows.len() - *n);
            }
        }
        Pipe::Math { expr, dest } => {
            for row in &mut rows {
                row.fields
                    .insert(dest.clone(), ScalarValue::Float64(eval_math(expr, row)?));
            }
        }
    }
    Ok(rows)
}

fn stats(
    rows: Vec<Row>,
    by: &[String],
    funcs: &[(String, Option<String>, String)],
) -> Result<Vec<Row>> {
    let mut groups: BTreeMap<Vec<String>, Vec<Row>> = BTreeMap::new();
    for row in rows {
        let key = by
            .iter()
            .map(|name| field_text(&row, name).unwrap_or_default())
            .collect();
        groups.entry(key).or_default().push(row);
    }
    let mut out = Vec::new();
    for (key, group) in groups {
        let mut fields = BTreeMap::new();
        for (name, value) in by.iter().zip(key) {
            fields.insert(name.clone(), ScalarValue::Utf8(value));
        }
        for (func, arg, alias) in funcs {
            fields.insert(alias.clone(), aggregate(func, arg.as_deref(), &group)?);
        }
        out.push(Row {
            time: group.first().map(|row| row.time).unwrap_or(0),
            labels: StreamLabels::new(),
            fields,
        });
    }
    Ok(out)
}

fn aggregate(func: &str, arg: Option<&str>, rows: &[Row]) -> Result<ScalarValue> {
    let numbers: Vec<f64> = arg
        .map(|name| {
            rows.iter()
                .filter_map(|row| field_number(row, name))
                .collect()
        })
        .unwrap_or_default();
    Ok(match func {
        "count" => ScalarValue::Int64(rows.len() as i64),
        "sum" => ScalarValue::Float64(numbers.iter().sum()),
        "avg" => ScalarValue::Float64(if numbers.is_empty() {
            0.0
        } else {
            numbers.iter().sum::<f64>() / numbers.len() as f64
        }),
        "min" => ScalarValue::Float64(numbers.iter().copied().fold(f64::INFINITY, f64::min)),
        "max" => ScalarValue::Float64(numbers.iter().copied().fold(f64::NEG_INFINITY, f64::max)),
        "count_uniq" => {
            let name = arg.context("count_uniq needs a field")?;
            let uniq: BTreeSet<_> = rows
                .iter()
                .filter_map(|row| field_text(row, name))
                .collect();
            ScalarValue::Int64(uniq.len() as i64)
        }
        "quantile" => {
            let mut values = numbers;
            values.sort_by(|a, b| a.total_cmp(b));
            let value = if values.is_empty() {
                0.0
            } else {
                values[values.len() / 2]
            };
            ScalarValue::Float64(value)
        }
        other => bail!("unsupported stats function {other}"),
    })
}

fn row_matches(query: &Query, row: &Row) -> bool {
    let mut batch = ColumnBatch {
        num_rows: 1,
        timestamps: vec![row.time],
        stream_ids: vec![0],
        columns: row
            .fields
            .iter()
            .map(|(name, value)| sf_types::NamedColumn {
                name: name.clone(),
                presence: None,
                data: sf_types::ColumnData::Constant(value.clone()),
            })
            .collect(),
        selection: None,
    };
    query.filter_with_labels(&mut batch, &row.labels).is_ok()
        && batch.selection.as_ref().is_none_or(|rows| !rows.is_empty())
}

fn field_text(row: &Row, name: &str) -> Option<String> {
    if name == "_time" {
        return Some(row.time.to_string());
    }
    if name == "_stream" {
        return Some(sf_types::canonical_stream(&row.labels));
    }
    match row.fields.get(name)? {
        ScalarValue::Missing => None,
        ScalarValue::Null => Some("null".into()),
        ScalarValue::Utf8(text) => Some(text.clone()),
        ScalarValue::Int64(n) => Some(n.to_string()),
        ScalarValue::Float64(n) => Some(n.to_string()),
        ScalarValue::Bool(b) => Some(b.to_string()),
    }
}

fn field_number(row: &Row, name: &str) -> Option<f64> {
    if name == "_time" {
        return Some(row.time as f64);
    }
    match row.fields.get(name)? {
        ScalarValue::Int64(n) => Some(*n as f64),
        ScalarValue::Float64(n) => Some(*n),
        ScalarValue::Utf8(text) => text.parse().ok(),
        _ => None,
    }
}

fn cmp_field(a: &Row, b: &Row, field: &str) -> std::cmp::Ordering {
    match (field_number(a, field), field_number(b, field)) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        _ => field_text(a, field).cmp(&field_text(b, field)),
    }
}

fn expand(template: &str, row: &Row) -> String {
    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('<') {
        out.push_str(&rest[..start]);
        rest = &rest[start + 1..];
        if let Some(end) = rest.find('>') {
            out.push_str(&field_text(row, &rest[..end]).unwrap_or_default());
            rest = &rest[end + 1..];
        } else {
            out.push('<');
            break;
        }
    }
    out.push_str(rest);
    out
}

fn eval_math(expr: &str, row: &Row) -> Result<f64> {
    let mut values = expr.split_whitespace();
    let left = atom(values.next().context("math expression")?, row)?;
    let Some(op) = values.next() else {
        return Ok(left);
    };
    let right = atom(values.next().context("math operand")?, row)?;
    ensure!(values.next().is_none(), "math supports one operator");
    Ok(match op {
        "+" => left + right,
        "-" => left - right,
        "*" => left * right,
        "/" => left / right,
        other => bail!("unsupported math operator {other}"),
    })
}

fn atom(token: &str, row: &Row) -> Result<f64> {
    if let Ok(value) = token.parse() {
        return Ok(value);
    }
    field_number(row, token).with_context(|| format!("math field {token}"))
}

fn json_scalar(value: serde_json::Value) -> ScalarValue {
    match value {
        serde_json::Value::Null => ScalarValue::Null,
        serde_json::Value::Bool(v) => ScalarValue::Bool(v),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(ScalarValue::Int64)
            .or_else(|| n.as_f64().map(ScalarValue::Float64))
            .unwrap_or_else(|| ScalarValue::Utf8(n.to_string())),
        serde_json::Value::String(s) => ScalarValue::Utf8(s),
        other => ScalarValue::Utf8(other.to_string()),
    }
}
