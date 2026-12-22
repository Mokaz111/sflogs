use super::{Query, Term};
use anyhow::{Context, Result, bail, ensure};
use sf_ingest::parse_timestamp;
use sf_types::{StreamLabels, TimeRange};

impl Query {
    /// Parse whitespace-conjoined filters and an optional trailing `| limit N`.
    /// Bare words are whole alphanumeric tokens; JSON strings are literal phrases.
    pub fn parse(input: &str, now_ns: i64) -> Result<Self> {
        let mut rest = input.trim();
        ensure!(
            !rest.is_empty() && !rest.starts_with('|'),
            "expected a filter"
        );
        let mut range = None;
        let mut labels = StreamLabels::new();
        let mut terms = Vec::new();

        while !rest.is_empty() && !rest.starts_with('|') {
            if let Some(tail) = rest.strip_prefix("_time:") {
                ensure!(range.is_none(), "duplicate _time filter");
                rest = tail;
                range = Some(time_range(&mut rest, now_ns)?);
            } else if let Some(tail) = rest.strip_prefix('{') {
                rest = tail;
                stream_labels(&mut rest, &mut labels)?;
            } else if rest.starts_with('"') {
                let phrase = quoted(&mut rest)?;
                ensure!(!phrase.is_empty(), "empty phrase");
                terms.push(Term::Phrase(phrase));
            } else {
                let word = bare(&mut rest);
                if word != "*" {
                    ensure!(
                        word.chars().all(char::is_alphanumeric)
                            && !["and", "or", "not"]
                                .iter()
                                .any(|op| word.eq_ignore_ascii_case(op)),
                        "unsupported filter: {word}"
                    );
                    terms.push(Term::Token(word.to_owned()));
                }
            }
            ensure!(
                rest.is_empty() || rest.starts_with('|') || rest.starts_with(char::is_whitespace),
                "expected whitespace between filters"
            );
            rest = rest.trim_start();
        }

        let limit = if let Some(pipe) = rest.strip_prefix('|') {
            let mut args = pipe.split_whitespace();
            ensure!(
                args.next() == Some("limit"),
                "only `| limit N` is supported"
            );
            let n = args.next().context("missing limit")?;
            ensure!(
                n.bytes().all(|b| b.is_ascii_digit()) && args.next().is_none(),
                "expected `| limit N`"
            );
            Some(n.parse().context("limit out of range")?)
        } else {
            None
        };
        Ok(Self {
            range: range.unwrap_or(TimeRange::ALL),
            labels,
            limit,
            terms,
        })
    }
}

fn bare<'a>(rest: &mut &'a str) -> &'a str {
    let end = rest
        .find(|c: char| c.is_whitespace() || c == '|')
        .unwrap_or(rest.len());
    let (word, tail) = rest.split_at(end);
    *rest = tail;
    word
}

// Use the JSON decoder's consumed length so pipes, commas, braces and escaped
// quotes inside strings never become query syntax.
fn quoted(rest: &mut &str) -> Result<String> {
    ensure!(rest.starts_with('"'), "expected double-quoted string");
    let mut strings = serde_json::Deserializer::from_str(rest).into_iter::<String>();
    let value = strings.next().context("expected string")??;
    *rest = &rest[strings.byte_offset()..];
    Ok(value)
}

fn stream_labels(rest: &mut &str, labels: &mut StreamLabels) -> Result<()> {
    loop {
        let (key, value) = rest.split_once('=').context("expected label equality")?;
        let key = key.trim();
        ensure!(
            !key.is_empty()
                && key
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-')),
            "invalid label name or unsupported matcher: {key}"
        );
        *rest = value.trim_start();
        let value = quoted(rest)?;
        ensure!(
            labels.insert(key.to_owned(), value).is_none(),
            "duplicate label: {key}"
        );
        *rest = rest.trim_start();
        if let Some(tail) = rest.strip_prefix('}') {
            *rest = tail;
            return Ok(());
        }
        *rest = rest
            .strip_prefix(',')
            .context("expected `,` or `}` after label")?;
    }
}

fn time_range(rest: &mut &str, now_ns: i64) -> Result<TimeRange> {
    if let Some(tail) = rest.strip_prefix('[') {
        let (bounds, tail) = tail.split_once(']').context("missing `]` in time range")?;
        let (start, end) = bounds.split_once(',').context("expected two timestamps")?;
        let start = parse_timestamp(start.trim()).context("invalid start timestamp")?;
        let end = parse_timestamp(end.trim()).context("invalid end timestamp")?;
        ensure!(start <= end, "reversed time range");
        *rest = tail;
        return Ok(TimeRange { start, end });
    }

    let duration = bare(rest);
    let digits = duration.bytes().take_while(u8::is_ascii_digit).count();
    let (count, unit) = duration.split_at(digits);
    let count: i64 = count.parse().context("invalid time window")?;
    ensure!(count > 0, "time window must be positive");
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("unsupported time unit: {unit}"),
    };
    let start = count
        .checked_mul(seconds * 1_000_000_000)
        .and_then(|ns| now_ns.checked_sub(ns))
        .context("time window out of range")?;
    Ok(TimeRange { start, end: now_ns })
}
