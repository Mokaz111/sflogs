//! M1 LogsQL filters and row output. Stream matching and the global limit
//! belong to the scanner, not to individual batches.
#![forbid(unsafe_code)]

mod parse;

use anyhow::{Result, ensure};
use serde::ser::{SerializeMap, Serializer};
use sf_types::{
    ColumnBatch, ColumnData, NamedColumn, ScalarValue, StreamLabels, TimeRange, canonical_stream,
};

#[derive(Debug, Clone)]
pub struct Query {
    pub range: TimeRange,
    pub labels: StreamLabels,
    pub limit: Option<usize>,
    terms: Vec<Term>,
}

impl Query {
    /// Complete tokens that a Bloom filter may use as a negative test.
    /// Phrase punctuation is ignored here; the exact `_msg` check still runs.
    pub fn bloom_tokens(&self) -> Vec<&str> {
        let mut tokens = Vec::new();
        for term in &self.terms {
            match term {
                Term::Token(token) => tokens.push(token.as_str()),
                Term::Phrase(phrase) => tokens.extend(
                    phrase
                        .split(|c: char| !c.is_alphanumeric())
                        .filter(|token| !token.is_empty()),
                ),
            }
        }
        tokens
    }
}

#[derive(Debug, Clone)]
enum Term {
    Token(String),
    Phrase(String),
}

impl Term {
    fn matches(&self, message: &str) -> bool {
        match self {
            Self::Token(token) => message
                .split(|c: char| !c.is_alphanumeric())
                .any(|word| word == token),
            Self::Phrase(phrase) => message.contains(phrase),
        }
    }
}

impl Query {
    /// Intersect the current selection with the inclusive time range and
    /// case-sensitive `_msg` terms. Row numbers always refer to original data.
    pub fn filter(&self, batch: &mut ColumnBatch) -> Result<()> {
        if self.range == TimeRange::ALL && self.terms.is_empty() {
            return Ok(());
        }
        ensure!(
            batch.timestamps.len() == batch.num_rows,
            "invalid timestamp count"
        );
        let rows = u32::try_from(batch.num_rows)?;
        let msg = batch.columns.iter().find(|col| col.name == "_msg");
        let matches = |row: u32| {
            let row = row as usize;
            (self.range.start..=self.range.end).contains(&batch.timestamps[row])
                && (self.terms.is_empty()
                    || msg
                        .and_then(|col| message_at(col, row))
                        .is_some_and(|s| self.terms.iter().all(|term| term.matches(s))))
        };
        if let Some(selection) = &mut batch.selection {
            ensure!(selection.iter().all(|&row| row < rows), "invalid selection");
            selection.retain(|&row| matches(row));
        } else {
            // Keep None for an all-match batch; only allocate on the first miss.
            let mut remaining = 0..rows;
            if let Some(first_miss) = remaining.find(|&row| !matches(row)) {
                batch.selection = Some(
                    (0..first_miss)
                        .chain(remaining.filter(|&r| matches(r)))
                        .collect(),
                );
            }
        }
        Ok(())
    }
}

// Borrow the text in place instead of cloning a String for every candidate.
fn message_at(column: &NamedColumn, row: usize) -> Option<&str> {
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
    let mut line = Vec::new();
    let mut json = serde_json::Serializer::new(&mut line);
    let mut object = json.serialize_map(None)?;
    object.serialize_entry("_time", &batch.timestamps[row])?;
    object.serialize_entry("_stream", &canonical_stream(labels))?;
    for column in &batch.columns {
        let name = &column.name;
        ensure!(
            !matches!(name.as_str(), "_time" | "_stream"),
            "reserved column: {name}"
        );
        match column.value(row) {
            ScalarValue::Missing => continue,
            ScalarValue::Null => object.serialize_entry(name, &())?,
            ScalarValue::Utf8(s) => object.serialize_entry(name, &s)?,
            ScalarValue::Int64(n) => object.serialize_entry(name, &n)?,
            ScalarValue::Float64(n) => {
                ensure!(n.is_finite(), "non-finite JSON number in {name}");
                object.serialize_entry(name, &n)?;
            }
            ScalarValue::Bool(b) => object.serialize_entry(name, &b)?,
        }
    }
    object.end()?;
    line.push(b'\n');
    Ok(line)
}
