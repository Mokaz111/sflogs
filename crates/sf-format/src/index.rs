use anyhow::{Context, Result, ensure};
use bytes::Buf;
use sf_codec::MAX_ROWS;

use crate::io::{HEADERS, INDEX, META_INDEX, NAMES, OFFSETS, SHARDS, Span, Storage, TIME, string};
use crate::{NativePart, PartMeta, PushdownPredicate};

pub const ENTRY_SIZE: usize = 64;
pub const PAGE_BLOCKS: usize = (64 * 1024 - 4) / ENTRY_SIZE;

#[derive(Debug, Clone, Copy)]
pub struct BlockLocator {
    pub stream_id: u64,
    pub rows: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub(crate) timestamps: Span,
    pub(crate) headers: Span,
    pub(crate) offsets: Span,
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
    }

    fn get(src: &mut &[u8], meta: &PartMeta) -> Result<Self> {
        let loc = Self {
            stream_id: src.try_get_u64_le()?,
            rows: src.try_get_u32_le()?,
            min_ts: src.try_get_i64_le()?,
            max_ts: src.try_get_i64_le()?,
            timestamps: Span::get(src)?,
            headers: Span::get(src)?,
            offsets: Span::get(src)?,
        };
        ensure!(
            (1..=MAX_ROWS).contains(&(loc.rows as usize)),
            "invalid block row count"
        );
        ensure!(meta.streams.contains_key(&loc.stream_id), "unknown stream");
        ensure!(loc.min_ts <= loc.max_ts, "invalid block time bounds");
        for (name, span) in [
            (TIME, loc.timestamps),
            (HEADERS, loc.headers),
            (OFFSETS, loc.offsets),
        ] {
            span.check(meta.files.get(name).context("missing file metadata")?.size)?;
        }
        Ok(loc)
    }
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
            max_stream: blocks[blocks.len() - 1].stream_id,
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
            && pred.streams.as_ref().is_none_or(|s| {
                s.contains(self.min_stream) || s.rank(self.max_stream) > s.rank(self.min_stream)
            })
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
        let mut previous = None;
        let mut rows = 0_u64;
        let mut blocks = 0_u64;
        let mut visited = 0;
        for page in pages {
            let raw = page.index.read(&*reader, None)?;
            let mut src = raw.as_slice();
            let count = src.try_get_u32_le()? as usize;
            ensure!(
                count > 0 && count.checked_mul(ENTRY_SIZE) == Some(src.len()),
                "invalid index page length"
            );
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let loc = BlockLocator::get(&mut src, &self.meta)?;
                ensure!(
                    previous.is_none_or(|key| key <= (loc.stream_id, loc.min_ts)),
                    "unordered block index"
                );
                previous = Some((loc.stream_id, loc.max_ts));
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
                        .is_none_or(|s| s.contains(loc.stream_id))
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
