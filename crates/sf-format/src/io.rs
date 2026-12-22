use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, ensure};
use bytes::{Buf, Bytes};
use sf_codec::{MAX_BYTES, decode_frame, encode_frame, read_varint};

use crate::{FileMeta, PartMeta};

pub const HEADER: usize = 24;
pub const INDEX: &str = "index.bin";
pub const META_INDEX: &str = "metaindex.bin";
pub const NAMES: &str = "column_names.bin";
pub const SHARDS: &str = "column_idxs.bin";
pub const TIME: &str = "timestamps.bin";
pub const HEADERS: &str = "columns_header.bin";
pub const OFFSETS: &str = "columns_header_index.bin";
pub const MESSAGES: &str = "message_values.bin";
const MESSAGE_BLOOM: &str = "message_bloom.bin";

pub fn file_names(shards: u8) -> Vec<String> {
    let mut names = [
        META_INDEX,
        INDEX,
        NAMES,
        SHARDS,
        TIME,
        HEADERS,
        OFFSETS,
        MESSAGES,
        MESSAGE_BLOOM,
    ]
    .map(String::from)
    .to_vec();
    for i in 0..shards {
        names.push(format!("values.bin.{i}"));
        names.push(format!("bloom.bin.{i}"));
    }
    names
}

pub fn value_file(id: u32, shard: u8) -> String {
    if id == 0 {
        MESSAGES.into()
    } else {
        format!("values.bin.{shard}")
    }
}

pub fn bloom_file(id: u32, shard: u8) -> String {
    if id == 0 {
        MESSAGE_BLOOM.into()
    } else {
        format!("bloom.bin.{shard}")
    }
}

pub trait RangeReader: Send + Sync {
    fn read_exact_at(&self, offset: u64, len: usize) -> Result<Bytes>;

    fn read_vectored_ranges(&self, ranges: &[(u64, usize)]) -> Result<Vec<Bytes>> {
        ranges
            .iter()
            .map(|&(off, len)| self.read_exact_at(off, len))
            .collect()
    }
}

impl RangeReader for Bytes {
    fn read_exact_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let start = usize::try_from(offset)?;
        let end = start.checked_add(len).context("range overflow")?;
        ensure!(end <= self.len(), "range beyond memory file");
        Ok(self.slice(start..end))
    }
}

impl RangeReader for File {
    fn read_exact_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let end = offset.checked_add(len as u64).context("range overflow")?;
        ensure!(end <= self.metadata()?.len(), "range beyond disk file");
        let mut buf = vec![0; len];
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(self, &mut buf, offset)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut pos = 0;
            while pos < len {
                let n = self.seek_read(&mut buf[pos..], offset + pos as u64)?;
                ensure!(n != 0, "truncated disk file");
                pos += n;
            }
        }
        Ok(Bytes::from(buf))
    }
}

/// One path indirection per day. A query can continue opening files after
/// retention atomically moved the entire day to the reclamation directory.
#[derive(Debug, Default)]
pub struct PartitionDir(RwLock<PathBuf>);

impl PartitionDir {
    pub fn new(path: &Path) -> Self {
        Self(RwLock::new(path.to_owned()))
    }

    pub fn retire(&self, target: &Path) -> Result<()> {
        let mut dir = self.0.write().unwrap();
        std::fs::rename(&*dir, target)?;
        *dir = target.to_owned();
        Ok(())
    }

    pub fn with_path<T>(&self, f: impl FnOnce(&Path) -> T) -> T {
        f(&self.0.read().unwrap())
    }
}

#[derive(Debug)]
pub enum Storage {
    Memory(BTreeMap<String, Bytes>),
    Disk(Arc<PartitionDir>, PathBuf),
}

impl Storage {
    // Readers live only for the duration of a scan, not for every Part in a snapshot.
    pub fn reader(&self, name: &str) -> Result<Box<dyn RangeReader>> {
        Ok(match self {
            Self::Memory(files) => Box::new(files.get(name).context("unknown part file")?.clone()),
            Self::Disk(dir, relative) => Box::new(
                dir.with_path(|path| File::open(path.join(relative).join(name)))
                    .with_context(|| name.to_owned())?,
            ),
        })
    }

    pub fn validate_files(&self, meta: &PartMeta) -> Result<()> {
        if let Self::Disk(dir, relative) = self {
            for (name, expected) in &meta.files {
                let actual = dir
                    .with_path(|path| path.join(relative).join(name).symlink_metadata())
                    .with_context(|| name.clone())?;
                ensure!(
                    actual.is_file() && actual.len() == expected.size,
                    "invalid file or size: {name}"
                );
            }
        }
        Ok(())
    }

    pub fn copy_checked(&self, name: &str, info: &FileMeta, out: &mut impl Write) -> Result<()> {
        let reader = self.reader(name)?;
        let mut pos = 0;
        let mut crc = 0;
        while pos < info.size {
            let bytes = reader.read_exact_at(pos, (info.size - pos).min(1 << 20) as usize)?;
            crc = crc32c::crc32c_append(crc, &bytes);
            out.write_all(&bytes)?;
            pos += bytes.len() as u64;
        }
        ensure!(crc == info.crc32c, "{name}: CRC32C mismatch");
        Ok(())
    }

    /// Only unindexed files (dictionaries and metaindex) require frame walking.
    pub fn list(
        &self,
        name: &str,
        info: &FileMeta,
        mut visit: impl FnMut(&mut &[u8]) -> Result<()>,
    ) -> Result<()> {
        let reader = self.reader(name)?;
        let mut offset = 0;
        let mut crc = 0;
        while offset < info.size {
            let head = reader.read_exact_at(offset, HEADER)?;
            let size = (&head[12..])
                .try_get_u32_le()?
                .checked_add(HEADER as u32)
                .context("frame size overflow")?;
            let span = Span { offset, size };
            span.check(info.size)?;
            let bytes = reader.read_exact_at(offset, size as usize)?;
            crc = crc32c::crc32c_append(crc, &bytes);
            let raw = decode_frame(&bytes)?;
            let mut src = raw.as_slice();
            for _ in 0..src.try_get_u32_le()? {
                visit(&mut src)?;
            }
            ensure!(src.is_empty(), "{name}: trailing list bytes");
            offset += u64::from(size);
        }
        ensure!(crc == info.crc32c, "{name}: CRC32C mismatch");
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Span {
    pub offset: u64,
    pub size: u32,
}

impl Span {
    pub fn get(src: &mut &[u8]) -> Result<Self> {
        Ok(Self {
            offset: src.try_get_u64_le()?,
            size: src.try_get_u32_le()?,
        })
    }

    pub fn put(self, dst: &mut Vec<u8>) {
        dst.extend(self.offset.to_le_bytes());
        dst.extend(self.size.to_le_bytes());
    }

    pub fn check(self, len: u64) -> Result<()> {
        ensure!(
            (HEADER..=MAX_BYTES + HEADER).contains(&(self.size as usize)),
            "invalid frame size"
        );
        ensure!(
            self.offset
                .checked_add(self.size.into())
                .is_some_and(|end| end <= len),
            "frame out of bounds"
        );
        Ok(())
    }

    pub fn read(self, reader: &dyn RangeReader, crc: Option<u32>) -> Result<Vec<u8>> {
        self.check(u64::MAX)?;
        let bytes = reader.read_exact_at(self.offset, self.size as usize)?;
        let raw = decode_frame(&bytes)?;
        if let Some(expected) = crc {
            ensure!(
                (&bytes[20..]).try_get_u32_le()? == expected,
                "column header CRC32C mismatch"
            );
        }
        Ok(raw)
    }
}

pub fn string<'a>(src: &mut &'a [u8]) -> Result<&'a str> {
    let len = usize::try_from(read_varint(src)?)?;
    Ok(std::str::from_utf8(
        src.split_off(..len).context("truncated string")?,
    )?)
}

pub struct Files(BTreeMap<String, Vec<u8>>);

impl Files {
    pub fn new(shards: u8) -> Self {
        Self(
            file_names(shards)
                .into_iter()
                .map(|n| (n, Vec::new()))
                .collect(),
        )
    }

    pub fn append(&mut self, name: &str, raw: &[u8]) -> Result<(Span, u32)> {
        let frame = encode_frame(raw, 1)?;
        let crc = (&frame[20..]).try_get_u32_le()?;
        let file = self.0.get_mut(name).context("unknown part file")?;
        let span = Span {
            offset: file.len() as u64,
            size: frame.len() as u32,
        };
        file.extend(frame);
        Ok((span, crc))
    }

    /// Files are append-only, with a fixed set of keys. Undo all ranges of
    /// a failed block before retrying with a smaller slice.
    pub fn try_block<T>(&mut self, encode: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let mark: Vec<_> = self.0.values().map(Vec::len).collect();
        let result = encode(self);
        if result.is_err() {
            for (file, len) in self.0.values_mut().zip(mark) {
                file.truncate(len);
            }
        }
        result
    }

    pub fn finish(self, meta: &mut PartMeta) -> Storage {
        let mut memory = BTreeMap::new();
        for (name, bytes) in self.0 {
            let size = bytes.len() as u64;
            meta.compressed_bytes += size;
            meta.files.insert(
                name.clone(),
                FileMeta {
                    size,
                    crc32c: sf_codec::crc32c(&bytes),
                },
            );
            memory.insert(name, Bytes::from(bytes));
        }
        Storage::Memory(memory)
    }
}
