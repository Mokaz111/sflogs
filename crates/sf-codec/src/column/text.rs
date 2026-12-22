use super::{Encoding, ints, put_ints, scatter};
use crate::{MAX_BYTES, fixed, pack, read_varint, take, unpack, write_varint};
use sf_types::{Bitmap, ColumnData, Error, Result, StringArena};
use std::{collections::HashMap, net::Ipv4Addr};

const MAX_DICT: usize = 1024;

pub(super) fn put(s: &str, dst: &mut Vec<u8>) -> Result<()> {
    if s.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    write_varint(s.len() as u64, dst);
    dst.extend(s.as_bytes());
    Ok(())
}

pub(super) fn get<'a>(src: &mut &'a [u8]) -> Result<&'a str> {
    let len = usize::try_from(read_varint(src)?).map_err(|_| Error::Limit)?;
    std::str::from_utf8(take(src, len)?).map_err(|_| Error::Invalid("UTF-8"))
}

fn dictionary<'a>(strings: &[&'a str], total_bytes: usize) -> Option<Vec<&'a str>> {
    let limit = MAX_DICT.min(strings.len() / 4);
    let budget = total_bytes * 2 / 5;
    let mut bytes = 0;
    let mut counts = HashMap::new();
    for &s in strings {
        let count = counts.entry(s).or_insert(0usize);
        *count += 1;
        if *count == 1 {
            bytes += s.len();
            if counts.len() > limit || bytes > budget {
                return None;
            }
        }
    }
    let mut pairs: Vec<_> = counts.into_iter().collect();
    pairs.sort_unstable_by(|(a, x), (b, y)| y.cmp(x).then_with(|| a.cmp(b)));
    Some(pairs.into_iter().map(|(s, _)| s).collect())
}

fn common_prefix<'a>(strings: &[&'a str]) -> &'a str {
    let mut prefix = strings[0];
    for s in &strings[1..] {
        let mut bytes = prefix
            .bytes()
            .zip(s.bytes())
            .take_while(|(x, y)| x == y)
            .count();
        while !prefix.is_char_boundary(bytes) {
            bytes -= 1;
        }
        if bytes < 4 {
            return "";
        }
        prefix = &prefix[..bytes];
    }
    prefix
}

pub(super) fn encode(strings: &[&str], dst: &mut Vec<u8>) -> Result<Encoding> {
    // Numeric-to-text fallback can grow a mixed column. Apply the decoder's
    // expansion bound before prefix removal, not only to the stored bytes.
    let total_bytes = strings.iter().map(|s| s.len()).sum::<usize>();
    if total_bytes > MAX_BYTES {
        return Err(Error::Limit);
    }
    // Only canonical decimal text round-trips: never lose leading zeroes or '+'.
    let numbers: Option<Vec<i64>> = strings
        .iter()
        .map(|s| s.parse::<i64>().ok().filter(|n| n.to_string() == *s))
        .collect();
    if let Some(numbers) = numbers {
        put_ints(&numbers, dst)?;
        return Ok(Encoding::DecimalText);
    }
    let ips: Option<Vec<_>> = strings.iter().map(|s| s.parse::<Ipv4Addr>().ok()).collect();
    if let Some(ips) = ips {
        for ip in ips {
            dst.extend(u32::from(ip).to_le_bytes());
        }
        return Ok(Encoding::Ipv4);
    }
    if let Some(dict) = dictionary(strings, total_bytes) {
        write_varint(dict.len() as u64, dst);
        let mut codes = HashMap::new();
        for (i, s) in dict.into_iter().enumerate() {
            put(s, dst)?;
            codes.insert(s, i as u64);
        }
        let ids: Vec<_> = strings.iter().map(|s| codes[s]).collect();
        pack(&ids, dst)?;
        return Ok(Encoding::Dictionary);
    }
    let prefix = common_prefix(strings);
    let encoding = if prefix.is_empty() {
        Encoding::Raw
    } else {
        put(prefix, dst)?;
        Encoding::Prefix
    };
    for s in strings {
        put(&s[prefix.len()..], dst)?;
    }
    Ok(encoding)
}

pub(super) fn decode(
    tag: u8,
    src: &mut &[u8],
    rows: usize,
    positions: &[usize],
    nulls: Option<Bitmap>,
) -> Result<ColumnData> {
    let count = positions.len();
    if tag == Encoding::Dictionary as u8 {
        let size = read_varint(src)?;
        if size == 0 || size > MAX_DICT.min(count / 4) as u64 {
            return Err(Error::Invalid("dictionary size"));
        }
        let mut dict = StringArena {
            data: Vec::new(),
            offsets: vec![0],
        };
        for _ in 0..size {
            dict.data.extend(get(src)?.as_bytes());
            dict.offsets.push(dict.data.len() as u32);
        }
        let ids = unpack(src, count)?;
        if ids.iter().any(|&id| id >= size) {
            return Err(Error::Invalid("dictionary code"));
        }
        let codes = scatter(
            positions,
            rows,
            ids.into_iter().map(|id| id as u32).collect(),
        );
        return Ok(ColumnData::Dictionary { dict, codes, nulls });
    }
    let mut data = Vec::new();
    let mut offsets = vec![0];
    let prefix = if tag == Encoding::Prefix as u8 {
        get(src)?
    } else {
        ""
    };
    let numbers = if tag == Encoding::DecimalText as u8 {
        ints(src, count)?
    } else {
        Vec::new()
    };
    for (j, &row) in positions.iter().enumerate() {
        offsets.resize(row + 1, data.len() as u32);
        match tag {
            6 | 8 => {
                let suffix = get(src)?;
                if data.len() + prefix.len() + suffix.len() > MAX_BYTES {
                    return Err(Error::Limit);
                }
                data.extend(prefix.as_bytes());
                data.extend(suffix.as_bytes());
            }
            9 => {
                let ip = Ipv4Addr::from(u32::from_le_bytes(fixed(src)?));
                data.extend(ip.to_string().bytes());
            }
            10 => data.extend(numbers[j].to_string().bytes()),
            _ => unreachable!("text tag validated by caller"),
        }
        offsets.push(data.len() as u32);
    }
    offsets.resize(rows + 1, data.len() as u32);
    Ok(ColumnData::Utf8 {
        data,
        offsets,
        nulls,
    })
}
