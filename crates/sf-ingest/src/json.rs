//! Borrow raw values so duplicate keys and numbers outside i64/f64 can be
//! handled before a generic JSON value tree would overwrite or round them.
use super::{Fields, MAX_LINE_BYTES, RESERVED};
use anyhow::{Result, ensure};
use serde::de::{Deserializer, Error, MapAccess, Visitor};
use serde_json::value::RawValue;
use sf_types::ScalarValue;
use std::collections::BTreeMap;
use std::fmt;

// Separate from the flattening threshold: cap traversal of opaque JSON too.
pub(super) const MAX_DEPTH: usize = 64;
type Object<'a> = BTreeMap<String, &'a RawValue>;

struct UniqueObject;

impl<'de> Visitor<'de> for UniqueObject {
    type Value = Object<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut result = Object::new();
        while let Some((key, raw)) = map.next_entry()? {
            if result.insert(key, raw).is_some() {
                return Err(A::Error::custom("duplicate JSON key"));
            }
        }
        Ok(result)
    }
}

pub(super) fn object(input: &str) -> Result<Object<'_>> {
    let mut de = serde_json::Deserializer::from_str(input);
    let value = de.deserialize_map(UniqueObject)?;
    de.end()?;
    Ok(value)
}

pub(super) fn flatten(object: Object<'_>, max_depth: usize) -> Result<Fields> {
    let mut fields = Fields::new();
    let mut budget = MAX_LINE_BYTES;
    flatten_into(object, "", 1, max_depth, &mut fields, &mut budget)?;
    Ok(fields)
}

fn flatten_into(
    values: Object<'_>,
    prefix: &str,
    level: usize,
    max_depth: usize,
    fields: &mut Fields,
    budget: &mut usize,
) -> Result<()> {
    for (name, raw) in values {
        ensure!(!name.is_empty(), "empty field name");
        ensure!(
            !name.contains('.'),
            "literal dots in field names are ambiguous"
        );
        let path = if prefix.is_empty() {
            ensure!(!RESERVED.contains(&name.as_str()), "reserved field {name}");
            name
        } else {
            format!("{prefix}.{name}")
        };
        let s = raw.get();
        if level < max_depth && s.starts_with('{') {
            let children = object(s)?;
            if !children.is_empty() {
                flatten_into(children, &path, level + 1, max_depth, fields, budget)?;
                continue;
            }
        }
        // A long prefix repeated across many short keys can amplify 1 MiB
        // of input to gigabytes of field names, even in the overflow object.
        ensure!(path.len() <= *budget, "flattened field names exceed 1 MiB");
        *budget -= path.len();
        let value = match s.as_bytes()[0] {
            b'n' => ScalarValue::Null,
            b't' | b'f' => ScalarValue::Bool(s == "true"),
            b'"' => ScalarValue::Utf8(serde_json::from_str(s)?),
            b'{' | b'[' => {
                let mut buf = Vec::with_capacity(s.len());
                compact(s, level, &mut buf)?;
                ScalarValue::Utf8(String::from_utf8(buf)?)
            }
            _ => number(s),
        };
        ensure!(
            fields.insert(path, value).is_none(),
            "duplicate flattened field name"
        );
    }
    Ok(())
}

fn number(s: &str) -> ScalarValue {
    // Decimal, exponent, signed zero and oversized integer spellings must
    // survive a later type conflict, including after a restart or merge.
    // JSON's grammar makes every other i64 spelling canonical already.
    if s != "-0"
        && let Ok(n) = s.parse::<i64>()
    {
        return ScalarValue::Int64(n);
    }
    ScalarValue::Utf8(s.into())
}

// Compact opaque containers without converting numeric tokens through f64.
// Re-encode strings and sort keys so formatting differences don't change
// normalized bytes or label values.
fn compact(s: &str, level: usize, buf: &mut Vec<u8>) -> Result<()> {
    match s.as_bytes()[0] {
        b'{' => {
            ensure!(level <= MAX_DEPTH, "JSON nesting exceeds {MAX_DEPTH}");
            buf.push(b'{');
            for (i, (key, value)) in object(s)?.into_iter().enumerate() {
                if i != 0 {
                    buf.push(b',');
                }
                serde_json::to_writer(&mut *buf, &key)?;
                buf.push(b':');
                compact(value.get(), level + 1, buf)?;
            }
            buf.push(b'}');
        }
        b'[' => {
            ensure!(level <= MAX_DEPTH, "JSON nesting exceeds {MAX_DEPTH}");
            buf.push(b'[');
            for (i, value) in serde_json::from_str::<Vec<&RawValue>>(s)?
                .iter()
                .enumerate()
            {
                if i != 0 {
                    buf.push(b',');
                }
                compact(value.get(), level + 1, buf)?;
            }
            buf.push(b']');
        }
        b'"' => serde_json::to_writer(buf, &serde_json::from_str::<String>(s)?)?,
        _ => buf.extend_from_slice(s.as_bytes()),
    }
    Ok(())
}
