use super::{Cmp, Expr, Pattern, Pipe, Query};
use anyhow::{Context, Result, bail, ensure};
use sf_ingest::parse_timestamp;
use sf_types::{ColumnPrune, StreamLabels, TimeRange};

impl Query {
    /// Parse a LogsQL filter and optional pipes.
    pub fn parse(input: &str, now_ns: i64) -> Result<Self> {
        let mut parser = Parser {
            rest: input.trim(),
            now_ns,
        };
        ensure!(
            !parser.rest.is_empty() && !parser.rest.starts_with('|'),
            "expected a filter"
        );
        let filter = parser.or_expr()?;
        let mut pipes = Vec::new();
        parser.skip();
        while let Some(tail) = parser.rest.strip_prefix('|') {
            parser.rest = tail;
            pipes.push(parser.pipe()?);
            parser.skip();
        }
        ensure!(parser.rest.is_empty(), "unexpected query suffix");
        ensure!(
            pipes
                .iter()
                .filter(|pipe| matches!(pipe, Pipe::Limit(_)))
                .count()
                <= 1,
            "duplicate limit"
        );
        let mut range = TimeRange::ALL;
        let mut labels = StreamLabels::new();
        let mut stream_regex = Vec::new();
        let mut bloom = Vec::new();
        let mut prunes = Vec::new();
        let mut saw_time = false;
        let bloom_safe = filter.collect_simple(
            &mut range,
            &mut labels,
            &mut stream_regex,
            &mut bloom,
            &mut prunes,
            &mut saw_time,
        )?;
        if !bloom_safe {
            bloom.clear();
            prunes.clear();
        }
        let limit = pipes.iter().rev().find_map(|pipe| match pipe {
            Pipe::Limit(n) => Some(*n),
            _ => None,
        });
        Ok(Self {
            range,
            labels,
            stream_regex,
            limit,
            pipes,
            filter,
            bloom,
            prunes,
        })
    }
}

impl Expr {
    fn collect_simple(
        &self,
        range: &mut TimeRange,
        labels: &mut StreamLabels,
        regex: &mut Vec<(String, String)>,
        bloom: &mut Vec<String>,
        prunes: &mut Vec<ColumnPrune>,
        saw_time: &mut bool,
    ) -> Result<bool> {
        match self {
            Self::True => Ok(true),
            Self::And(items) => {
                let mut safe = true;
                for item in items {
                    safe &= item.collect_simple(range, labels, regex, bloom, prunes, saw_time)?;
                }
                Ok(safe)
            }
            Self::Time(value) => {
                ensure!(!*saw_time, "duplicate time filter");
                *saw_time = true;
                *range = *value;
                Ok(true)
            }
            Self::StreamEq(name, value) => {
                labels.insert(name.clone(), value.clone());
                Ok(true)
            }
            Self::StreamRe(name, pattern) => {
                regex.push((name.clone(), pattern.source.clone()));
                Ok(true)
            }
            Self::Token(token) => {
                bloom.push(token.clone());
                Ok(true)
            }
            Self::Phrase(phrase) => {
                bloom.extend(
                    phrase
                        .split(|c: char| !c.is_alphanumeric())
                        .filter(|token| !token.is_empty())
                        .map(str::to_owned),
                );
                Ok(true)
            }
            Self::FieldEq(name, value) => {
                // Null rows render as "null" in field filters but are absent from Bloom.
                if !matches!(name.as_str(), "_time" | "_stream") && value != "null" {
                    let tokens: Vec<String> = value
                        .split(|c: char| !c.is_alphanumeric())
                        .filter(|token| !token.is_empty())
                        .map(str::to_owned)
                        .collect();
                    if !tokens.is_empty() {
                        prunes.push(ColumnPrune::Tokens {
                            column: name.clone(),
                            tokens,
                        });
                    }
                }
                Ok(true)
            }
            Self::FieldCmp(name, cmp, bound) => {
                if !matches!(name.as_str(), "_time" | "_msg" | "_stream") {
                    prunes.push(ColumnPrune::Numeric {
                        column: name.clone(),
                        cmp: *cmp,
                        bound: *bound,
                    });
                }
                Ok(true)
            }
            Self::FieldHas(_, _)
            | Self::FieldRe(_, _)
            | Self::FieldAny(_)
            | Self::FieldPrefixEq(_, _)
            | Self::FieldPrefixHas(_, _)
            | Self::FieldPrefixCmp(_, _, _)
            | Self::FieldPrefixRe(_, _)
            | Self::FieldPrefixAny(_) => Ok(true),
            Self::Or(_) | Self::Not(_) | Self::Prefix(_) => Ok(false),
        }
    }
}

struct Parser<'a> {
    rest: &'a str,
    now_ns: i64,
}

impl<'a> Parser<'a> {
    fn skip(&mut self) {
        self.rest = self.rest.trim_start();
    }

    fn or_expr(&mut self) -> Result<Expr> {
        let mut items = vec![self.and_expr()?];
        loop {
            self.skip();
            if !self.keyword("or") {
                break;
            }
            items.push(self.and_expr()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            Expr::Or(items)
        })
    }

    fn and_expr(&mut self) -> Result<Expr> {
        let mut items = vec![self.unary()?];
        loop {
            self.skip();
            if self.rest.is_empty()
                || self.rest.starts_with('|')
                || self.rest.starts_with(')')
                || self.looking_at_keyword("or")
            {
                break;
            }
            if self.keyword("and") {
                items.push(self.unary()?);
                continue;
            }
            items.push(self.unary()?);
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            Expr::And(items)
        })
    }

    fn unary(&mut self) -> Result<Expr> {
        self.skip();
        if self.keyword("not") || self.rest.starts_with('-') {
            if self.rest.starts_with('-') {
                self.rest = &self.rest[1..];
            }
            return Ok(Expr::Not(Box::new(self.unary()?)));
        }
        if let Some(tail) = self.rest.strip_prefix('(') {
            self.rest = tail;
            let expr = self.or_expr()?;
            self.skip();
            self.rest = self.rest.strip_prefix(')').context("missing `)`")?;
            return Ok(expr);
        }
        self.atom()
    }

    fn atom(&mut self) -> Result<Expr> {
        self.skip();
        if let Some(tail) = self.rest.strip_prefix("_time:") {
            self.rest = tail;
            return Ok(Expr::Time(time_range(&mut self.rest, self.now_ns)?));
        }
        if let Some(tail) = self.rest.strip_prefix('{') {
            self.rest = tail;
            return self.stream();
        }
        if let Some(field) = self.field_filter()? {
            return Ok(field);
        }
        if self.rest.starts_with(['"', '\'', '`']) {
            let phrase = quoted_text(&mut self.rest)?;
            ensure!(!phrase.is_empty(), "empty phrase");
            ensure!(
                self.rest.is_empty()
                    || self
                        .rest
                        .starts_with(|c: char| c.is_whitespace() || matches!(c, '|' | ')')),
                "unexpected query suffix"
            );
            return Ok(Expr::Phrase(phrase));
        }
        let word = bare(&mut self.rest);
        ensure!(!word.is_empty(), "expected a filter");
        if word == "*" {
            return Ok(Expr::True);
        }
        if let Some(prefix) = word.strip_suffix('*') {
            ensure!(
                !prefix.is_empty() && prefix.chars().all(char::is_alphanumeric),
                "invalid prefix"
            );
            return Ok(Expr::Prefix(prefix.to_owned()));
        }
        ensure!(
            word.chars().all(char::is_alphanumeric),
            "unsupported filter: {word}"
        );
        Ok(Expr::Token(word.to_owned()))
    }

    fn stream(&mut self) -> Result<Expr> {
        let mut items = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        loop {
            self.skip();
            let name = stream_name(&mut self.rest)?;
            ensure!(seen.insert(name.clone()), "duplicate label: {name}");
            self.skip();
            if let Some(tail) = self.rest.strip_prefix("=~") {
                self.rest = tail;
                self.skip();
                items.push(Expr::StreamRe(name, Pattern::new(quoted(&mut self.rest)?)?));
            } else {
                self.rest = self
                    .rest
                    .strip_prefix('=')
                    .context("expected `=` or `=~`")?;
                self.skip();
                items.push(Expr::StreamEq(name, quoted(&mut self.rest)?));
            }
            self.skip();
            if let Some(tail) = self.rest.strip_prefix('}') {
                self.rest = tail;
                break;
            }
            self.rest = self
                .rest
                .strip_prefix(',')
                .context("expected `,` or `}` after label")?;
        }
        Ok(if items.len() == 1 {
            items.pop().unwrap()
        } else {
            Expr::And(items)
        })
    }

    fn field_filter(&mut self) -> Result<Option<Expr>> {
        let start = self.rest;
        let Ok((name, prefix)) = field_selector(&mut self.rest) else {
            self.rest = start;
            return Ok(None);
        };
        let Some(tail) = self.rest.strip_prefix(':') else {
            self.rest = start;
            return Ok(None);
        };
        self.rest = tail;
        if let Some(rest) = self.rest.strip_prefix(":=") {
            self.rest = rest;
            let value = self.value()?;
            return Ok(Some(if prefix {
                Expr::FieldPrefixEq(name, value)
            } else {
                Expr::FieldEq(name, value)
            }));
        }
        if let Some(rest) = self.rest.strip_prefix('=') {
            self.rest = rest;
            let value = self.value()?;
            return Ok(Some(if prefix {
                Expr::FieldPrefixEq(name, value)
            } else {
                Expr::FieldEq(name, value)
            }));
        }
        if self.rest.starts_with('*') && !self.rest[1..].starts_with(|c: char| c.is_alphanumeric())
        {
            self.rest = &self.rest[1..];
            return Ok(Some(if prefix {
                Expr::FieldPrefixAny(name)
            } else {
                Expr::FieldAny(name)
            }));
        }
        if let Some(rest) = self.rest.strip_prefix('~') {
            self.rest = rest;
            let pattern = Pattern::new(self.value()?)?;
            return Ok(Some(if prefix {
                Expr::FieldPrefixRe(name, pattern)
            } else {
                Expr::FieldRe(name, pattern)
            }));
        }
        for (token, cmp) in [
            (">=", Cmp::Ge),
            ("<=", Cmp::Le),
            ("!=", Cmp::Ne),
            (">", Cmp::Gt),
            ("<", Cmp::Lt),
        ] {
            if let Some(rest) = self.rest.strip_prefix(token) {
                self.rest = rest;
                let value = self.value()?;
                let bound = value.parse().context("numeric comparison")?;
                return Ok(Some(if prefix {
                    Expr::FieldPrefixCmp(name, cmp, bound)
                } else {
                    Expr::FieldCmp(name, cmp, bound)
                }));
            }
        }
        let value = self.value()?;
        Ok(Some(if prefix {
            Expr::FieldPrefixHas(name, value)
        } else {
            Expr::FieldHas(name, value)
        }))
    }

    fn value(&mut self) -> Result<String> {
        self.skip();
        if self.rest.starts_with(['"', '\'', '`']) {
            quoted_text(&mut self.rest)
        } else {
            let word = bare(&mut self.rest);
            ensure!(!word.is_empty(), "expected a value");
            Ok(word.to_owned())
        }
    }

    fn pipe(&mut self) -> Result<Pipe> {
        self.skip();
        let name = ident(&mut self.rest)?;
        self.skip();
        Ok(match name.as_str() {
            "fields" => Pipe::Fields(self.names()?),
            "delete" => Pipe::Delete(self.names()?),
            "rename" => {
                let from = field_name(&mut self.rest)?;
                self.skip();
                ensure!(self.keyword("as"), "expected `as`");
                Pipe::Rename(from, field_name(&mut self.rest)?)
            }
            "copy" => {
                let from = field_name(&mut self.rest)?;
                self.skip();
                ensure!(self.keyword("as"), "expected `as`");
                Pipe::Copy(from, field_name(&mut self.rest)?)
            }
            "filter" => Pipe::Filter(Box::new(Query {
                range: TimeRange::ALL,
                labels: StreamLabels::new(),
                stream_regex: Vec::new(),
                limit: None,
                pipes: Vec::new(),
                filter: self.or_expr()?,
                bloom: Vec::new(),
                prunes: Vec::new(),
            })),
            "sort" => {
                self.skip();
                if self.keyword("by") {
                    self.skip();
                }
                let desc = if self.rest.starts_with('(') {
                    self.rest = &self.rest[1..];
                    true
                } else {
                    false
                };
                let field = field_name(&mut self.rest)?;
                self.skip();
                let desc = if desc {
                    self.rest = self.rest.strip_prefix(')').context("missing `)`")?;
                    let _ = self.keyword("desc");
                    true
                } else {
                    self.keyword("desc")
                };
                Pipe::Sort { field, desc }
            }
            "limit" => Pipe::Limit(self.number()?),
            "offset" => Pipe::Offset(self.number()?),
            "unpack_json" => {
                let from = if self.keyword("from") {
                    field_name(&mut self.rest)?
                } else {
                    "_msg".into()
                };
                Pipe::UnpackJson(from)
            }
            "extract" => {
                let pattern = quoted(&mut self.rest)?;
                self.skip();
                let from = if self.keyword("from") {
                    field_name(&mut self.rest)?
                } else {
                    "_msg".into()
                };
                Pipe::Extract { pattern, from }
            }
            "format" => Pipe::Format(quoted(&mut self.rest)?),
            "stats" => self.stats()?,
            "uniq" => {
                self.skip();
                let by = if self.keyword("by") {
                    self.skip();
                    self.paren_names()?
                } else {
                    Vec::new()
                };
                Pipe::Uniq(by)
            }
            "first" => Pipe::First(self.number()?),
            "last" => Pipe::Last(self.number()?),
            "math" => {
                let expr = bare_math(&mut self.rest);
                self.skip();
                ensure!(self.keyword("as"), "expected `as`");
                Pipe::Math {
                    expr,
                    dest: field_name(&mut self.rest)?,
                }
            }
            other => bail!("unsupported pipe: {other}"),
        })
    }

    fn stats(&mut self) -> Result<Pipe> {
        self.skip();
        let by = if self.keyword("by") {
            self.skip();
            self.paren_names()?
        } else {
            Vec::new()
        };
        let mut funcs = Vec::new();
        loop {
            self.skip();
            if self.rest.is_empty() || self.rest.starts_with('|') {
                break;
            }
            let name = ident(&mut self.rest)?;
            self.rest = self.rest.strip_prefix('(').context("expected `(`")?;
            self.skip();
            let arg = if self.rest.starts_with(')') {
                None
            } else {
                Some(field_name(&mut self.rest)?)
            };
            self.skip();
            self.rest = self.rest.strip_prefix(')').context("expected `)`")?;
            self.skip();
            let alias = if self.keyword("as") {
                field_name(&mut self.rest)?
            } else {
                name.clone()
            };
            funcs.push((name, arg, alias));
            self.skip();
            if self.rest.starts_with(',') {
                self.rest = &self.rest[1..];
            }
        }
        ensure!(!funcs.is_empty(), "stats needs a function");
        Ok(Pipe::Stats { by, funcs })
    }

    fn names(&mut self) -> Result<Vec<String>> {
        let mut names = vec![field_name(&mut self.rest)?];
        loop {
            self.skip();
            if !self.rest.starts_with(',') {
                break;
            }
            self.rest = &self.rest[1..];
            names.push(field_name(&mut self.rest)?);
        }
        Ok(names)
    }

    fn paren_names(&mut self) -> Result<Vec<String>> {
        self.skip();
        self.rest = self.rest.strip_prefix('(').context("expected `(`")?;
        let names = self.names()?;
        self.skip();
        self.rest = self.rest.strip_prefix(')').context("expected `)`")?;
        Ok(names)
    }

    fn number(&mut self) -> Result<usize> {
        self.skip();
        let word = bare(&mut self.rest);
        ensure!(
            !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit()),
            "expected a number"
        );
        Ok(word.parse()?)
    }

    fn keyword(&mut self, word: &str) -> bool {
        self.skip();
        if self.looking_at_keyword(word) {
            self.rest = &self.rest[word.len()..];
            true
        } else {
            false
        }
    }

    fn looking_at_keyword(&self, word: &str) -> bool {
        let rest = self.rest.trim_start();
        rest.len() >= word.len()
            && rest[..word.len()].eq_ignore_ascii_case(word)
            && rest[word.len()..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_alphanumeric() && c != '_')
    }
}

fn ident(rest: &mut &str) -> Result<String> {
    *rest = rest.trim_start();
    let end = rest
        .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '.' | '-')))
        .unwrap_or(rest.len());
    ensure!(end > 0, "expected a name");
    let (name, tail) = rest.split_at(end);
    *rest = tail;
    Ok(name.to_owned())
}

fn field_name(rest: &mut &str) -> Result<String> {
    *rest = rest.trim_start();
    if rest.starts_with(['"', '\'', '`']) {
        quoted_text(rest)
    } else {
        ident(rest)
    }
}

fn stream_name(rest: &mut &str) -> Result<String> {
    *rest = rest.trim_start();
    if rest.starts_with(['"', '\'', '`']) {
        return quoted_text(rest);
    }
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '=' | ',' | '}'))
        .unwrap_or(rest.len());
    ensure!(end > 0, "expected a name");
    let (name, tail) = rest.split_at(end);
    *rest = tail;
    Ok(name.to_owned())
}

fn field_selector(rest: &mut &str) -> Result<(String, bool)> {
    *rest = rest.trim_start();
    if rest.starts_with(['"', '\'', '`']) {
        let name = quoted_text(rest)?;
        let prefix = rest.starts_with('*');
        if prefix {
            *rest = &rest[1..];
        }
        ensure!(!name.is_empty(), "expected a name");
        return Ok((name, prefix));
    }
    if let Some(tail) = rest.strip_prefix('*') {
        *rest = tail;
        return Ok((String::new(), true));
    }
    let name = ident(rest)?;
    let prefix = rest.starts_with('*');
    if prefix {
        *rest = &rest[1..];
    }
    Ok((name, prefix))
}

fn bare<'a>(rest: &mut &'a str) -> &'a str {
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '|' | ')' | ','))
        .unwrap_or(rest.len());
    let (word, tail) = rest.split_at(end);
    *rest = tail;
    word
}

fn bare_math(rest: &mut &str) -> String {
    let end = rest.find(" as ").unwrap_or(rest.len());
    let (word, tail) = rest.split_at(end);
    *rest = tail;
    word.trim().to_owned()
}

fn quoted(rest: &mut &str) -> Result<String> {
    ensure!(rest.starts_with('"'), "expected double-quoted string");
    quoted_text(rest)
}

fn quoted_text(rest: &mut &str) -> Result<String> {
    let quote = rest.chars().next().context("expected quoted string")?;
    ensure!(matches!(quote, '"' | '\'' | '`'), "expected quoted string");
    if quote == '"' {
        let mut strings = serde_json::Deserializer::from_str(rest).into_iter::<String>();
        let value = strings.next().context("expected string")??;
        *rest = &rest[strings.byte_offset()..];
        return Ok(value);
    }
    let body = &rest[quote.len_utf8()..];
    let end = body.find(quote).context("unterminated quoted string")?;
    let value = body[..end].to_owned();
    *rest = &body[end + quote.len_utf8()..];
    Ok(value)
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
