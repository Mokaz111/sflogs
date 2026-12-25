//! LogsQL filters, pipes and NDJSON output. Stream matching and the global
//! limit belong to the scanner, not to individual batches.
#![forbid(unsafe_code)]

mod parse;
mod pipe;

use anyhow::{Context, Result, ensure};
use regex::Regex;
use serde::ser::{SerializeMap, Serializer};
use sf_types::{
    ColumnBatch, ColumnData, ColumnPrune, NamedColumn, ScalarValue, StreamLabels, TimeRange,
    canonical_stream,
};

pub use pipe::{Pipe, Row, apply_pipes, batch_rows};
pub use sf_types::Cmp;

#[derive(Debug, Clone)]
pub struct Query {
    pub range: TimeRange,
    pub labels: StreamLabels,
    pub stream_regex: Vec<(String, String)>,
    pub limit: Option<usize>,
    pub pipes: Vec<Pipe>,
    filter: Expr,
    bloom: Vec<String>,
    prunes: Vec<ColumnPrune>,
}

#[derive(Debug, Clone)]
struct Pattern {
    source: String,
    regex: Regex,
}

impl Pattern {
    fn new(source: String) -> Result<Self> {
        let regex = Regex::new(&source).with_context(|| format!("invalid regex: {source}"))?;
        Ok(Self { source, regex })
    }

    fn is_match(&self, value: &str) -> bool {
        self.regex.is_match(value)
    }
}

#[derive(Debug, Clone)]
enum Expr {
    True,
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    Time(TimeRange),
    StreamEq(String, String),
    StreamRe(String, Pattern),
    Token(String),
    Prefix(String),
    Phrase(String),
    FieldEq(String, String),
    FieldHas(String, String),
    FieldCmp(String, Cmp, f64),
    FieldRe(String, Pattern),
    FieldAny(String),
    FieldPrefixEq(String, String),
    FieldPrefixHas(String, String),
    FieldPrefixCmp(String, Cmp, f64),
    FieldPrefixRe(String, Pattern),
    FieldPrefixAny(String),
}

impl Query {
    /// Complete tokens that a Bloom filter may use as a negative test.
    /// Prefix, negation and OR are excluded; the exact `_msg` check still runs.
    pub fn bloom_tokens(&self) -> Vec<&str> {
        self.bloom.iter().map(String::as_str).collect()
    }

    /// Conservative block-level hints: `_msg` tokens plus positive field constraints.
    pub fn prune_hints(&self) -> Vec<ColumnPrune> {
        let mut hints = Vec::new();
        if !self.bloom.is_empty() {
            hints.push(ColumnPrune::Tokens {
                column: "_msg".into(),
                tokens: self.bloom.clone(),
            });
        }
        hints.extend(self.prunes.iter().cloned());
        hints
    }

    pub fn needs_full_scan(&self) -> bool {
        self.pipes.iter().any(Pipe::blocks_stream)
    }

    pub fn scan_columns(&self) -> Vec<String> {
        let restrict = self
            .pipes
            .iter()
            .any(|pipe| matches!(pipe, Pipe::Fields(_) | Pipe::Stats { .. } | Pipe::Uniq(_)));
        if !restrict || self.filter.has_field_prefix() {
            return Vec::new();
        }
        let mut names = vec!["_msg".into()];
        self.filter.collect_fields(&mut names);
        for pipe in &self.pipes {
            pipe.collect_fields(&mut names);
        }
        names.sort();
        names.dedup();
        names
    }

    pub fn matches_stream(&self, labels: &StreamLabels) -> bool {
        self.filter.matches_stream(labels)
    }

    /// Intersect the current selection with the time range and filter.
    pub fn filter(&self, batch: &mut ColumnBatch) -> Result<()> {
        self.filter_with_labels(batch, &StreamLabels::new())
    }

    pub fn filter_with_labels(&self, batch: &mut ColumnBatch, labels: &StreamLabels) -> Result<()> {
        self.filter_with(batch, |_, _| Ok(labels))
    }

    /// Like [`Self::filter_with_labels`], for a batch whose rows come from
    /// several streams: `labels_of` resolves the labels of one row.
    pub fn filter_with<'l>(
        &self,
        batch: &mut ColumnBatch,
        labels_of: impl Fn(&ColumnBatch, usize) -> Result<&'l StreamLabels>,
    ) -> Result<()> {
        ensure!(
            batch.timestamps.len() == batch.num_rows,
            "invalid timestamp count"
        );
        let rows = u32::try_from(batch.num_rows)?;
        let mut kept = Vec::new();
        let source: Vec<u32> = match &batch.selection {
            Some(selection) => {
                ensure!(selection.iter().all(|&row| row < rows), "invalid selection");
                selection.clone()
            }
            None => (0..rows).collect(),
        };
        for row in source {
            let (batch, index) = (&*batch, row as usize);
            if !(self.range.start..=self.range.end).contains(&batch.timestamps[index]) {
                continue;
            }
            if self
                .filter
                .matches_row(batch, index, labels_of(batch, index)?)
                .unwrap_or(false)
            {
                kept.push(row);
            }
        }
        if kept.len() != batch.num_rows || batch.selection.is_some() {
            batch.selection = Some(kept);
        }
        Ok(())
    }

    pub fn collect_filter_fields(&self, names: &mut Vec<String>) {
        self.filter.collect_fields(names);
    }
}

impl Expr {
    fn collect_fields(&self, names: &mut Vec<String>) {
        match self {
            Self::And(items) | Self::Or(items) => {
                for item in items {
                    item.collect_fields(names);
                }
            }
            Self::Not(inner) => inner.collect_fields(names),
            Self::FieldEq(name, _)
            | Self::FieldHas(name, _)
            | Self::FieldCmp(name, _, _)
            | Self::FieldRe(name, _)
            | Self::FieldAny(name) => names.push(name.clone()),
            _ => {}
        }
    }

    fn has_field_prefix(&self) -> bool {
        match self {
            Self::And(items) | Self::Or(items) => items.iter().any(Self::has_field_prefix),
            Self::Not(inner) => inner.has_field_prefix(),
            Self::FieldPrefixEq(_, _)
            | Self::FieldPrefixHas(_, _)
            | Self::FieldPrefixCmp(_, _, _)
            | Self::FieldPrefixRe(_, _)
            | Self::FieldPrefixAny(_) => true,
            _ => false,
        }
    }

    fn matches_stream(&self, labels: &StreamLabels) -> bool {
        match self {
            Self::True | Self::Time(_) | Self::Token(_) | Self::Prefix(_) | Self::Phrase(_) => true,
            Self::And(items) => items.iter().all(|item| item.matches_stream(labels)),
            Self::Or(items) => items.iter().any(|item| item.matches_stream(labels)),
            Self::Not(inner) => !inner.matches_stream(labels) || !inner.stream_only(),
            Self::StreamEq(name, value) => labels.get(name) == Some(value),
            Self::StreamRe(name, pattern) => labels
                .get(name)
                .is_some_and(|value| pattern.is_match(value)),
            Self::FieldEq(_, _)
            | Self::FieldHas(_, _)
            | Self::FieldCmp(_, _, _)
            | Self::FieldRe(_, _)
            | Self::FieldAny(_)
            | Self::FieldPrefixEq(_, _)
            | Self::FieldPrefixHas(_, _)
            | Self::FieldPrefixCmp(_, _, _)
            | Self::FieldPrefixRe(_, _)
            | Self::FieldPrefixAny(_) => true,
        }
    }

    fn stream_only(&self) -> bool {
        match self {
            Self::StreamEq(_, _) | Self::StreamRe(_, _) => true,
            Self::And(items) | Self::Or(items) => items.iter().all(Self::stream_only),
            Self::Not(inner) => inner.stream_only(),
            Self::True => true,
            _ => false,
        }
    }

    fn matches_row(&self, batch: &ColumnBatch, row: usize, labels: &StreamLabels) -> Result<bool> {
        Ok(match self {
            Self::True => true,
            Self::And(items) => {
                for item in items {
                    if !item.matches_row(batch, row, labels)? {
                        return Ok(false);
                    }
                }
                true
            }
            Self::Or(items) => {
                for item in items {
                    if item.matches_row(batch, row, labels)? {
                        return Ok(true);
                    }
                }
                false
            }
            Self::Not(inner) => !inner.matches_row(batch, row, labels)?,
            Self::Time(range) => (range.start..=range.end).contains(&batch.timestamps[row]),
            Self::StreamEq(name, value) => labels.is_empty() || labels.get(name) == Some(value),
            Self::StreamRe(name, pattern) => {
                labels.is_empty()
                    || labels
                        .get(name)
                        .is_some_and(|value| pattern.is_match(value))
            }
            Self::Token(token) => message(batch, row).is_some_and(|text| {
                text.split(|c: char| !c.is_alphanumeric())
                    .any(|word| word == token)
            }),
            Self::Prefix(prefix) => message(batch, row).is_some_and(|text| {
                text.split(|c: char| !c.is_alphanumeric())
                    .any(|word| word.starts_with(prefix))
            }),
            Self::Phrase(phrase) => message(batch, row).is_some_and(|text| text.contains(phrase)),
            Self::FieldEq(name, value) => field_text(batch, row, name).as_deref() == Some(value),
            Self::FieldHas(name, value) => {
                field_text(batch, row, name).is_some_and(|text| text.contains(value))
            }
            Self::FieldCmp(name, cmp, bound) => {
                field_number(batch, row, name).is_some_and(|value| match cmp {
                    Cmp::Ne => value != *bound,
                    Cmp::Lt => value < *bound,
                    Cmp::Le => value <= *bound,
                    Cmp::Gt => value > *bound,
                    Cmp::Ge => value >= *bound,
                })
            }
            Self::FieldRe(name, pattern) => {
                field_text(batch, row, name).is_some_and(|text| pattern.is_match(&text))
            }
            Self::FieldAny(name) => field_text(batch, row, name).is_some(),
            Self::FieldPrefixEq(prefix, value) => {
                prefix_texts(batch, row, prefix).any(|text| text == *value)
            }
            Self::FieldPrefixHas(prefix, value) => {
                prefix_texts(batch, row, prefix).any(|text| text.contains(value))
            }
            Self::FieldPrefixCmp(prefix, cmp, bound) => {
                prefix_numbers(batch, row, prefix).any(|value| match cmp {
                    Cmp::Ne => value != *bound,
                    Cmp::Lt => value < *bound,
                    Cmp::Le => value <= *bound,
                    Cmp::Gt => value > *bound,
                    Cmp::Ge => value >= *bound,
                })
            }
            Self::FieldPrefixRe(prefix, pattern) => {
                prefix_texts(batch, row, prefix).any(|text| pattern.is_match(&text))
            }
            Self::FieldPrefixAny(prefix) => prefix_texts(batch, row, prefix).next().is_some(),
        })
    }
}

fn message(batch: &ColumnBatch, row: usize) -> Option<&str> {
    batch
        .columns
        .iter()
        .find(|col| col.name == "_msg")
        .and_then(|col| text_at(col, row))
}

fn prefix_names<'a>(batch: &'a ColumnBatch, prefix: &'a str) -> impl Iterator<Item = &'a str> {
    let mut names = Vec::new();
    if "_msg".starts_with(prefix) {
        names.push("_msg");
    }
    if "_time".starts_with(prefix) {
        names.push("_time");
    }
    names.extend(
        batch
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .filter(|name| name.starts_with(prefix) && *name != "_msg" && *name != "_time"),
    );
    names.into_iter()
}

fn prefix_texts<'a>(
    batch: &'a ColumnBatch,
    row: usize,
    prefix: &'a str,
) -> impl Iterator<Item = String> + 'a {
    prefix_names(batch, prefix).filter_map(move |name| field_text(batch, row, name))
}

fn prefix_numbers<'a>(
    batch: &'a ColumnBatch,
    row: usize,
    prefix: &'a str,
) -> impl Iterator<Item = f64> + 'a {
    prefix_names(batch, prefix).filter_map(move |name| field_number(batch, row, name))
}

fn field_text(batch: &ColumnBatch, row: usize, name: &str) -> Option<String> {
    if name == "_msg" {
        return message(batch, row).map(str::to_owned);
    }
    if name == "_time" {
        return Some(batch.timestamps[row].to_string());
    }
    let column = batch.columns.iter().find(|col| col.name == name)?;
    match column.value(row) {
        ScalarValue::Missing => None,
        ScalarValue::Null => Some("null".into()),
        ScalarValue::Utf8(text) => Some(text),
        ScalarValue::Int64(n) => Some(n.to_string()),
        ScalarValue::Float64(n) => Some(n.to_string()),
        ScalarValue::Bool(b) => Some(b.to_string()),
    }
}

fn field_number(batch: &ColumnBatch, row: usize, name: &str) -> Option<f64> {
    if name == "_time" {
        return Some(batch.timestamps[row] as f64);
    }
    let column = batch.columns.iter().find(|col| col.name == name)?;
    match column.value(row) {
        ScalarValue::Int64(n) => Some(n as f64),
        ScalarValue::Float64(n) => Some(n),
        ScalarValue::Utf8(text) => text.parse().ok(),
        _ => None,
    }
}

fn text_at(column: &NamedColumn, row: usize) -> Option<&str> {
    if column
        .presence
        .as_ref()
        .is_some_and(|p| p.get(row) != Some(true))
    {
        return None;
    }
    match &column.data {
        ColumnData::Constant(ScalarValue::Utf8(s)) => Some(s),
        ColumnData::Dictionary { dict, codes, nulls } => {
            if nulls.as_ref().is_some_and(|n| n.get(row) == Some(true)) {
                return None;
            }
            dict.get(*codes.get(row)? as usize)
        }
        ColumnData::Utf8 {
            data,
            offsets,
            nulls,
        } => {
            if nulls.as_ref().is_some_and(|n| n.get(row) == Some(true)) {
                return None;
            }
            let bytes = data.get(*offsets.get(row)? as usize..*offsets.get(row + 1)? as usize)?;
            std::str::from_utf8(bytes).ok()
        }
        _ => None,
    }
}

/// Render one physical row as NDJSON, omitting missing fields but retaining nulls.
pub fn render_row(batch: &ColumnBatch, row: usize, labels: &StreamLabels) -> Result<Vec<u8>> {
    ensure!(
        row < batch.num_rows && row < batch.timestamps.len(),
        "invalid row index"
    );
    let mut fields = std::collections::BTreeMap::new();
    for column in &batch.columns {
        ensure!(
            !matches!(column.name.as_str(), "_time" | "_stream"),
            "reserved column: {}",
            column.name
        );
        fields.insert(column.name.clone(), column.value(row));
    }
    render_fields(batch.timestamps[row], labels, &fields)
}

pub fn render_fields(
    time: i64,
    labels: &StreamLabels,
    fields: &std::collections::BTreeMap<String, ScalarValue>,
) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut json = serde_json::Serializer::new(&mut line);
    let mut object = json.serialize_map(None)?;
    object.serialize_entry("_time", &time)?;
    object.serialize_entry("_stream", &canonical_stream(labels))?;
    for (name, value) in fields {
        if matches!(name.as_str(), "_time" | "_stream") {
            continue;
        }
        match value {
            ScalarValue::Missing => continue,
            ScalarValue::Null => object.serialize_entry(name, &())?,
            ScalarValue::Utf8(s) => object.serialize_entry(name, s)?,
            ScalarValue::Int64(n) => object.serialize_entry(name, n)?,
            ScalarValue::Float64(n) => {
                ensure!(n.is_finite(), "non-finite JSON number in {name}");
                object.serialize_entry(name, n)?;
            }
            ScalarValue::Bool(b) => object.serialize_entry(name, b)?,
        }
    }
    object.end()?;
    line.push(b'\n');
    Ok(line)
}
