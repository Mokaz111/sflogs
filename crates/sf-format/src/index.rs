use anyhow::{Context, Result, ensure};
use bytes::Buf;
use roaring::RoaringTreemap;
use sf_codec::{MAX_ROWS, read_varint, write_varint};

use crate::io::{HEADERS, INDEX, META_INDEX, NAMES, OFFSETS, SHARDS, Span, Storage, TIME, string};
use crate::{NativePart, PartMeta, PushdownPredicate};

/// Size of one `index.bin` entry. V2 appends the last stream and the range of
/// the stream-run frame, so a page holds fewer blocks.
pub const ENTRY_SIZE: usize = 64;
pub const V2_ENTRY_SIZE: usize = ENTRY_SIZE + 8 + 12;
pub const PAGE_BLOCKS: usize = (64 * 1024 - 4) / V2_ENTRY_SIZE;

#[derive(Debug, Clone, Copy)]
pub struct BlockLocator {
    /// Stream of the first row. Rows are sorted by (stream, time), so every
    /// stream of the block lies in `stream_id..=last_stream`.
    pub stream_id: u64,
    pub last_stream: u64,
    pub rows: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub(crate) timestamps: Span,
    pub(crate) headers: Span,
    pub(crate) offsets: Span,
    /// Stream runs of a block holding several streams; absent otherwise.
    pub(crate) streams: Span,
}

/// Rows are ordered by stream, so a block or page spanning `first..=last`
/// can only hold a selected stream when one lies in that range.
fn intersects(streams: &RoaringTreemap, first: u64, last: u64) -> bool {
    streams.contains(first) || streams.rank(last) > streams.rank(first)
}

impl BlockLocator {
    pub(crate) fn put(&self, dst: &mut Vec<u8>) {
        dst.extend(self.stream_id.to_le_bytes());
        dst.extend(self.rows.to_le_bytes());
        dst.extend(self.min_ts.to_le_bytes());
        dst.extend(self.max_ts.to_le_bytes());
        self.timestamps.put(dst);
        self.headers.put(dst);
        self.offsets.put(dst);
        dst.extend(self.last_stream.to_le_bytes());
        self.streams.put(dst);
    }

    fn get(src: &mut &[u8], meta: &PartMeta) -> Result<Self> {
        let mut loc = Self {
            stream_id: src.try_get_u64_le()?,
            last_stream: 0,
            rows: src.try_get_u32_le()?,
            min_ts: src.try_get_i64_le()?,
            max_ts: src.try_get_i64_le()?,
            timestamps: Span::get(src)?,
            headers: Span::get(src)?,
            offsets: Span::get(src)?,
            streams: Span::default(),
        };
        if meta.format_version == 2 {
            loc.last_stream = src.try_get_u64_le()?;
            loc.streams = Span::get(src)?;
        } else {
            loc.last_stream = loc.stream_id;
        }
        ensure!(
            (1..=MAX_ROWS).contains(&(loc.rows as usize)),
            "invalid block row count"
        );
        ensure!(loc.stream_id <= loc.last_stream, "invalid stream bounds");
        ensure!(
            meta.streams.contains_key(&loc.stream_id)
                && meta.streams.contains_key(&loc.last_stream),
            "unknown stream"
        );
        ensure!(loc.min_ts <= loc.max_ts, "invalid block time bounds");
        ensure!(
            (loc.streams == Span::default()) == (loc.stream_id == loc.last_stream),
            "invalid stream runs range"
        );
        for (name, span) in [
            (TIME, loc.timestamps),
            (HEADERS, loc.headers),
            (OFFSETS, loc.offsets),
        ] {
            span.check(meta.files.get(name).context("missing file metadata")?.size)?;
        }
        if loc.streams != Span::default() {
            loc.streams
                .check(meta.files[TIME].size)
                .context("missing file metadata")?;
        }
        Ok(loc)
    }
}

/// Stream runs of one multi-stream block: `runs:u32`, then the length of the
/// first run, then `V(delta) V(length)` for every further run. The first run
/// starts at the block's first stream and each delta is positive.
pub(crate) fn encode_runs(runs: &[(u64, u32)]) -> Vec<u8> {
    let mut dst = (runs.len() as u32).to_le_bytes().to_vec();
    for (i, &(stream, len)) in runs.iter().enumerate() {
        if i > 0 {
            write_varint(stream - runs[i - 1].0, &mut dst);
        }
        write_varint(u64::from(len), &mut dst);
    }
    dst
}

pub(crate) fn decode_runs(mut src: &[u8], first: u64, rows: usize) -> Result<Vec<u64>> {
    let count = src.try_get_u32_le()? as usize;
    ensure!(count >= 2, "invalid stream run count");
    let mut ids = Vec::with_capacity(rows);
    let mut stream = first;
    for i in 0..count {
        if i > 0 {
            let delta = read_varint(&mut src)?;
            ensure!(delta > 0, "unordered stream runs");
            stream = stream.checked_add(delta).context("stream id overflow")?;
        }
        let len = usize::try_from(read_varint(&mut src)?)?;
        ensure!(
            len > 0 && len <= rows - ids.len(),
            "stream runs exceed block rows"
        );
        ids.extend(std::iter::repeat_n(stream, len));
    }
    ensure!(src.is_empty() && ids.len() == rows, "invalid stream runs");
    Ok(ids)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub min_stream: u64,
    pub max_stream: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub index: Span,
}

impl Page {
    pub fn covering(blocks: &[BlockLocator], index: Span) -> Self {
        // Both writer and reader reject empty pages.
        Self {
            min_stream: blocks[0].stream_id,
            max_stream: blocks[blocks.len() - 1].last_stream,
            min_ts: blocks.iter().map(|b| b.min_ts).min().unwrap(),
            max_ts: blocks.iter().map(|b| b.max_ts).max().unwrap(),
            index,
        }
    }

    pub fn put(&self, dst: &mut Vec<u8>) {
        dst.extend(self.min_stream.to_le_bytes());
        dst.extend(self.max_stream.to_le_bytes());
        dst.extend(self.min_ts.to_le_bytes());
        dst.extend(self.max_ts.to_le_bytes());
        self.index.put(dst);
    }

    fn matches(&self, pred: &PushdownPredicate) -> bool {
        pred.range.overlaps(self.min_ts, self.max_ts)
            && pred
                .streams
                .as_ref()
                .is_none_or(|s| intersects(s, self.min_stream, self.max_stream))
    }
}

pub fn dictionary(storage: &Storage, meta: &PartMeta) -> Result<(Vec<String>, Vec<u8>)> {
    let mut names = Vec::new();
    storage.list(NAMES, &meta.files[NAMES], |src| {
        let id = src.try_get_u32_le()? as usize;
        let name = string(src)?;
        ensure!(
            id == names.len() && (id == 0) == (name == "_msg"),
            "invalid column id"
        );
        ensure!(!matches!(name, "_time" | "_stream"), "reserved column");
        names.push(name.to_owned());
        Ok(())
    })?;
    let mut shards = vec![0]; // ID zero is not sharded.
    storage.list(SHARDS, &meta.files[SHARDS], |src| {
        let id = src.try_get_u32_le()? as usize;
        let shard = src.try_get_u8()?;
        ensure!(
            id == shards.len() && shard < meta.num_shards,
            "invalid column shard"
        );
        shards.push(shard);
        Ok(())
    })?;
    ensure!(names.len() == shards.len(), "incomplete column dictionary");
    Ok((names, shards))
}

pub fn pages(storage: &Storage, meta: &PartMeta) -> Result<Vec<Page>> {
    let mut pages = Vec::new();
    let mut pos = 0;
    let len = meta.files[INDEX].size;
    storage.list(META_INDEX, &meta.files[META_INDEX], |src| {
        let page = Page {
            min_stream: src.try_get_u64_le()?,
            max_stream: src.try_get_u64_le()?,
            min_ts: src.try_get_i64_le()?,
            max_ts: src.try_get_i64_le()?,
            index: Span::get(src)?,
        };
        page.index.check(len)?;
        ensure!(
            page.index.offset == pos
                && page.min_stream <= page.max_stream
                && page.min_ts <= page.max_ts
                && meta.streams.contains_key(&page.min_stream)
                && meta.streams.contains_key(&page.max_stream)
                && pages
                    .last()
                    .is_none_or(|p: &Page| p.max_stream <= page.min_stream),
            "invalid metaindex bounds or order"
        );
        pos += u64::from(page.index.size);
        pages.push(page);
        Ok(())
    })?;
    ensure!(
        pos == len
            && pages.len() as u64 <= meta.blocks
            && pages.iter().map(|p| p.min_ts).min() == Some(meta.min_ts)
            && pages.iter().map(|p| p.max_ts).max() == Some(meta.max_ts),
        "metaindex does not cover part"
    );
    Ok(pages)
}

impl NativePart {
    pub(crate) fn candidates(&self, pred: &PushdownPredicate) -> Result<Vec<BlockLocator>> {
        let mut result = Vec::new();
        if pred.range.start > pred.range.end
            || !pred.range.overlaps(self.meta.min_ts, self.meta.max_ts)
        {
            return Ok(result);
        }
        let mut pages = self.pages.iter().filter(|p| p.matches(pred)).peekable();
        if pages.peek().is_none() {
            return Ok(result);
        }
        let reader = self.storage.reader(INDEX)?;
        let entry = match self.meta.format_version {
            1 => ENTRY_SIZE,
            _ => V2_ENTRY_SIZE,
        };
        let mut previous = None;
        let mut rows = 0_u64;
        let mut blocks = 0_u64;
        let mut visited = 0;
        for page in pages {
            let raw = page.index.read(&*reader, None)?;
            let mut src = raw.as_slice();
            let count = src.try_get_u32_le()? as usize;
            ensure!(
                count > 0 && count.checked_mul(entry) == Some(src.len()),
                "invalid index page length"
            );
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let loc = BlockLocator::get(&mut src, &self.meta)?;
                // Blocks are ordered by stream. A single-stream block that the
                // next block continues also ends before it in time; the time
                // range of a merged block says nothing about where any one of
                // its streams stopped.
                ensure!(
                    previous.is_none_or(|(first, last, max_ts)| {
                        last <= loc.stream_id
                            && (first != last || last < loc.stream_id || max_ts <= loc.min_ts)
                    }),
                    "unordered block index"
                );
                previous = Some((loc.stream_id, loc.last_stream, loc.max_ts));
                rows = rows
                    .checked_add(u64::from(loc.rows))
                    .context("row count overflow")?;
                entries.push(loc);
            }
            ensure!(
                Page::covering(&entries, page.index) == *page,
                "index page bounds mismatch"
            );
            blocks += count as u64;
            visited += 1;
            result.extend(entries.into_iter().filter(|loc| {
                pred.range.overlaps(loc.min_ts, loc.max_ts)
                    && pred
                        .streams
                        .as_ref()
                        .is_none_or(|s| intersects(s, loc.stream_id, loc.last_stream))
            }));
        }
        if visited == self.pages.len() {
            ensure!(
                rows == self.meta.rows && blocks == self.meta.blocks,
                "index counts mismatch"
            );
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_runs_round_trip_and_reject_malformed_frames() {
        let runs = [(3, 1), (u64::MAX - 1, 7), (u64::MAX, 2)];
        let frame = encode_runs(&runs);
        let mut expected = vec![3];
        expected.extend([u64::MAX - 1; 7]);
        expected.extend([u64::MAX; 2]);
        assert_eq!(decode_runs(&frame, 3, 10).unwrap(), expected);
        assert!(decode_runs(&frame, 3, 9).is_err());
        assert!(decode_runs(&frame, 3, 11).is_err());
        assert!(decode_runs(&frame[..frame.len() - 1], 3, 10).is_err());
        let mut extra = frame.clone();
        extra.push(0);
        assert!(decode_runs(&extra, 3, 10).is_err());
        // A single run belongs in the index entry, not in a frame.
        assert_eq!(
            decode_runs(&[1, 0, 0, 0, 5][..], 1, 5)
                .unwrap_err()
                .to_string(),
            "invalid stream run count"
        );
        // Runs must move forward and stay inside the stream ID domain.
        let repeated = [2, 0, 0, 0, 1, 0, 1];
        assert!(decode_runs(&repeated, 1, 2).is_err());
        let overflow = [2, 0, 0, 0, 1, 1, 1];
        assert!(decode_runs(&overflow, u64::MAX, 2).is_err());
    }
}
