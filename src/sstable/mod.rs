//! Sorted string tables: immutable files of sorted key-value pairs.
//!
//! ```text
//! data block* | filter block | index block | footer
//! block:   contents | compression u8 (0 = none) | crc u32
//! index:   a block mapping each data block's last key to offset u64 | len u32
//! footer:  filter handle | index handle | entries u64 | tombstones u64
//!          | last_seq u64 | version u32 | crc u32 | magic[8]
//! ```
//!
//! The filter and index stay in memory, so a lookup reads at most one block.
//! A table holds only the newest version of each key: older versions are only
//! needed by readers that still hold the memtables or tables they came from.

mod block;
mod bloom;

pub use block::{Block, BlockBuilder};

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use crate::cache::{BlockCache, TableFiles};
use crate::error::{Error, Result, corrupt};
use crate::slice::{Entry, Reader, Slice};
use crate::vfs::{ReadableFile, WritableFile};

const MAGIC: &[u8; 8] = b"DORRASST";
const VERSION: u32 = 1;
const TRAILER: usize = 5; // compression and crc after each block
const HANDLE: usize = 12;
const FOOTER: usize = HANDLE * 2 + 8 * 3 + 4 + 4 + 8;
const WRITE_BUFFER: usize = 256 << 10;

#[derive(Clone, Copy)]
struct Handle {
    offset: u64,
    len: u32, // without the trailer
}

impl Handle {
    fn encode(self) -> [u8; HANDLE] {
        let mut out = [0; HANDLE];
        out[..8].copy_from_slice(&self.offset.to_le_bytes());
        out[8..].copy_from_slice(&self.len.to_le_bytes());
        out
    }

    fn decode(r: &mut Reader) -> Option<Self> {
        Some(Self {
            offset: r.u64()?,
            len: r.u32()?,
        })
    }
}

/// What the manifest records about a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    pub id: u64,
    pub size: u64,
    pub first: Vec<u8>,
    pub last: Vec<u8>,
}

/// Writes one table. Keys must arrive in strictly increasing order.
pub struct TableBuilder {
    id: u64,
    file: Box<dyn WritableFile>,
    block_bytes: usize,
    buf: Vec<u8>,
    offset: u64, // of the end of `buf`
    block: BlockBuilder,
    index: BlockBuilder,
    hashes: Vec<u64>,
    first: Option<Slice>,
    last: Option<Slice>,
    tombstones: u64,
    last_seq: u64,
}

impl TableBuilder {
    pub fn new(files: &TableFiles, id: u64, block_bytes: usize) -> Result<Self> {
        Ok(Self {
            id,
            file: files.vfs.create(&files.path(id))?,
            block_bytes,
            buf: Vec::new(),
            offset: 0,
            block: BlockBuilder::default(),
            index: BlockBuilder::default(),
            hashes: Vec::new(),
            first: None,
            last: None,
            tombstones: 0,
            last_seq: 0,
        })
    }

    pub fn add(&mut self, e: Entry) -> Result<()> {
        debug_assert!(self.last.as_ref().is_none_or(|last| *last < e.key));
        self.block.add(&e.key, e.seq, e.value.as_deref());
        self.hashes.push(bloom::hash(&e.key));
        self.tombstones += e.value.is_none() as u64;
        self.last_seq = self.last_seq.max(e.seq);
        self.first.get_or_insert_with(|| e.key.clone());
        self.last = Some(e.key);
        if self.block.size() >= self.block_bytes {
            self.end_block()?;
        }
        Ok(())
    }

    /// Bytes so far, not counting the filter and index.
    pub fn size(&self) -> u64 {
        self.offset + self.block.size() as u64
    }

    fn end_block(&mut self) -> Result<()> {
        let contents = self.block.finish();
        let handle = self.write_block(&contents)?;
        if let Some(last) = &self.last {
            self.index.add(last, 0, Some(&handle.encode()));
        }
        Ok(())
    }

    fn write_block(&mut self, contents: &[u8]) -> Result<Handle> {
        let handle = Handle {
            offset: self.offset,
            len: contents.len() as u32,
        };
        let start = self.buf.len();
        self.buf.extend(contents);
        self.buf.push(0);
        let crc = crc32fast::hash(&self.buf[start..]);
        self.buf.extend(crc.to_le_bytes());
        self.offset += (contents.len() + TRAILER) as u64;
        if self.buf.len() >= WRITE_BUFFER {
            self.file.append(&self.buf)?;
            self.buf.clear();
        }
        Ok(handle)
    }

    /// Writes what is left and syncs the file. The table must not be empty.
    pub fn finish(mut self) -> Result<TableMeta> {
        if !self.block.is_empty() {
            self.end_block()?;
        }
        let filter = self.write_block(&bloom::build(&self.hashes))?;
        let index = self.index.finish();
        let index = self.write_block(&index)?;

        let mut footer = Vec::with_capacity(FOOTER);
        footer.extend(filter.encode());
        footer.extend(index.encode());
        footer.extend((self.hashes.len() as u64).to_le_bytes());
        footer.extend(self.tombstones.to_le_bytes());
        footer.extend(self.last_seq.to_le_bytes());
        footer.extend(VERSION.to_le_bytes());
        footer.extend(crc32fast::hash(&footer).to_le_bytes());
        footer.extend(MAGIC);
        self.buf.extend(footer);
        self.file.append(&self.buf)?;
        self.file.sync()?;
        Ok(TableMeta {
            id: self.id,
            size: self.offset + FOOTER as u64,
            first: self.first.as_deref().unwrap_or_default().to_vec(),
            last: self.last.as_deref().unwrap_or_default().to_vec(),
        })
    }
}

/// An open table. When marked obsolete, its file is deleted as soon as the last
/// reader lets go of it.
pub struct Table {
    pub meta: TableMeta,
    pub entries: u64,
    pub tombstones: u64,
    last_seq: u64,
    index: Block,
    filter: Vec<u8>,
    files: Arc<TableFiles>,
    cache: Arc<BlockCache>,
    obsolete: AtomicBool,
}

impl Table {
    pub fn open(meta: TableMeta, files: Arc<TableFiles>, cache: Arc<BlockCache>) -> Result<Self> {
        let file = files.get(meta.id)?;
        let name = format!("table {:06}", meta.id);
        let size = file.len()?;
        if size != meta.size || size < FOOTER as u64 {
            return corrupt(format!("{name}: {size} bytes, expected {}", meta.size));
        }
        let mut footer = [0; FOOTER];
        file.read_exact_at(&mut footer, size - FOOTER as u64)?;
        let Some(f) = Footer::decode(&footer) else {
            return corrupt(format!("{name}: bad footer"));
        };
        if f.version != VERSION {
            return Err(Error::UnsupportedVersion(format!(
                "{name}: version {}",
                f.version
            )));
        }
        let filter = read_block(&**file, meta.id, size, f.filter)?;
        let index = Block::parse(read_block(&**file, meta.id, size, f.index)?)?;
        if index.len() == 0 {
            return corrupt(format!("{name}: empty index"));
        }
        Ok(Self {
            meta,
            entries: f.entries,
            tombstones: f.tombstones,
            last_seq: f.last_seq,
            index,
            filter,
            files,
            cache,
            obsolete: AtomicBool::new(false),
        })
    }

    pub fn covers(&self, key: &[u8]) -> bool {
        *self.meta.first <= *key && *key <= *self.meta.last
    }

    /// The outer `None` means the table knows nothing about the key; the inner
    /// one is a delete marker.
    pub fn get(&self, key: &[u8]) -> Result<Option<Option<Slice>>> {
        if !self.may_contain(key) {
            return Ok(None);
        }
        let (at, _) = self.index.seek(key)?;
        if at == self.index.len() {
            return Ok(None);
        }
        let block = self.block(at, true)?;
        let (i, exact) = block.seek(key)?;
        if !exact {
            return Ok(None);
        }
        Ok(Some(block.find(i)?.value.map(|v| block.slice(v))))
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        bloom::may_contain(&self.filter, bloom::hash(key))
    }

    fn block(&self, i: usize, fill_cache: bool) -> Result<Block> {
        let entry = self.index.find(i)?;
        let handle = entry
            .value
            .and_then(|v| Handle::decode(&mut Reader(self.index.bytes(v))));
        let Some(handle) = handle else {
            return corrupt(format!("table {:06}: bad index entry", self.meta.id));
        };
        let id = (self.meta.id, handle.offset);
        if let Some(block) = self.cache.get(id) {
            return Ok(block);
        }
        let file = self.files.get(self.meta.id)?;
        let data = read_block(&**file, self.meta.id, self.meta.size, handle)?;
        let block = Block::parse(data)?;
        if fill_cache {
            self.cache.insert(id, block.clone());
        }
        Ok(block)
    }

    /// Entries from `start` on. Big scans such as compaction should pass
    /// `fill_cache: false` so they don't push out blocks that readers use.
    pub fn iter_from(self: &Arc<Self>, start: Bound<&[u8]>, fill_cache: bool) -> TableIter {
        let mut iter = TableIter {
            table: self.clone(),
            next_block: 0,
            block: None,
            at: 0,
            fill_cache,
            error: None,
        };
        if let Err(e) = iter.seek(start) {
            iter.error = Some(e);
        }
        iter
    }

    pub fn mark_obsolete(&self) {
        self.obsolete.store(true, Relaxed);
    }

    /// Reads the whole table and checks it against its metadata.
    pub fn verify(self: &Arc<Self>) -> Result<()> {
        let name = format!("table {:06}", self.meta.id);
        let (mut entries, mut tombstones, mut last_seq) = (0, 0, 0);
        let mut previous: Option<Slice> = None;
        for e in self.iter_from(Bound::Unbounded, false) {
            let e = e?;
            if previous.as_ref().is_some_and(|p| *p >= e.key) {
                return corrupt(format!("{name}: keys out of order"));
            }
            if previous.is_none() && *e.key != *self.meta.first {
                return corrupt(format!("{name}: wrong first key"));
            }
            if !self.may_contain(&e.key) {
                return corrupt(format!("{name}: filter misses a key"));
            }
            entries += 1;
            tombstones += e.value.is_none() as u64;
            last_seq = last_seq.max(e.seq);
            previous = Some(e.key);
        }
        let last = previous.as_deref().unwrap_or_default();
        if *last != *self.meta.last
            || (entries, tombstones, last_seq) != (self.entries, self.tombstones, self.last_seq)
        {
            return corrupt(format!("{name}: contents don't match the footer"));
        }
        Ok(())
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if *self.obsolete.get_mut() {
            self.files.remove(self.meta.id);
        }
    }
}

struct Footer {
    filter: Handle,
    index: Handle,
    entries: u64,
    tombstones: u64,
    last_seq: u64,
    version: u32,
}

impl Footer {
    fn decode(data: &[u8; FOOTER]) -> Option<Self> {
        let mut r = Reader(data);
        let footer = Footer {
            filter: Handle::decode(&mut r)?,
            index: Handle::decode(&mut r)?,
            entries: r.u64()?,
            tombstones: r.u64()?,
            last_seq: r.u64()?,
            version: r.u32()?,
        };
        let crc = r.u32()?;
        let sum = crc32fast::hash(&data[..FOOTER - 12]);
        (crc == sum && r.0 == MAGIC).then_some(footer)
    }
}

fn read_block(file: &dyn ReadableFile, id: u64, size: u64, h: Handle) -> Result<Vec<u8>> {
    let len = h.len as usize + TRAILER;
    let end = h.offset.checked_add(len as u64);
    if end.is_none_or(|end| end > size) {
        return corrupt(format!("table {id:06}: block outside the file"));
    }
    let mut data = vec![0; len];
    file.read_exact_at(&mut data, h.offset)?;
    let body = len - 4;
    if crc32fast::hash(&data[..body]).to_le_bytes() != data[body..] {
        return corrupt(format!("table {id:06}: bad checksum at byte {}", h.offset));
    }
    if data[body - 1] != 0 {
        return Err(Error::UnsupportedVersion(format!(
            "table {id:06}: compression type {}",
            data[body - 1]
        )));
    }
    data.truncate(body - 1);
    Ok(data)
}

pub struct TableIter {
    table: Arc<Table>,
    next_block: usize,
    block: Option<Block>,
    at: usize,
    fill_cache: bool,
    error: Option<Error>,
}

impl TableIter {
    fn seek(&mut self, start: Bound<&[u8]>) -> Result<()> {
        let (Bound::Included(key) | Bound::Excluded(key)) = start else {
            return Ok(());
        };
        (self.next_block, _) = self.table.index.seek(key)?;
        if self.next_block == self.table.index.len() {
            return Ok(());
        }
        let block = self.table.block(self.next_block, self.fill_cache)?;
        let (at, exact) = block.seek(key)?;
        self.at = at + (exact && matches!(start, Bound::Excluded(_))) as usize;
        self.next_block += 1;
        self.block = Some(block);
        Ok(())
    }

    fn try_next(&mut self) -> Result<Option<Entry>> {
        loop {
            if let Some(block) = &self.block
                && self.at < block.len()
            {
                self.at += 1;
                return block.entry(self.at - 1).map(Some);
            }
            if self.next_block == self.table.index.len() {
                return Ok(None);
            }
            self.block = Some(self.table.block(self.next_block, self.fill_cache)?);
            self.next_block += 1;
            self.at = 0;
        }
    }
}

impl Iterator for TableIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(e) = self.error.take() {
            self.block = None;
            self.next_block = self.table.index.len();
            return Some(Err(e));
        }
        self.try_next().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::{SimFs, Vfs};
    use std::path::Path;

    fn setup(fs: &SimFs) -> (Arc<TableFiles>, Arc<BlockCache>) {
        let files = TableFiles::new(Arc::new(fs.clone()), "/".into(), 4);
        (Arc::new(files), Arc::new(BlockCache::new(1 << 20)))
    }

    fn key(i: u32) -> Vec<u8> {
        format!("key{:05}", i * 2).into_bytes()
    }

    fn build(fs: &SimFs, n: u32) -> Result<Arc<Table>> {
        let (files, cache) = setup(fs);
        let mut b = TableBuilder::new(&files, 1, 128)?;
        for i in 0..n {
            b.add(Entry {
                key: key(i).into(),
                seq: i as u64 + 1,
                value: (i % 5 != 0).then(|| vec![i as u8; i as usize % 40].into()),
            })?;
        }
        Ok(Arc::new(Table::open(b.finish()?, files, cache)?))
    }

    #[test]
    fn get_and_iterate() {
        let t = build(&SimFs::new(), 500).unwrap();
        t.verify().unwrap();
        for i in 0..500 {
            let want = (i % 5 != 0).then(|| vec![i as u8; i as usize % 40]);
            let got = t.get(&key(i)).unwrap().expect("present");
            assert_eq!(got.map(|v| v.to_vec()), want);
            let absent = format!("key{:05}", i * 2 + 1);
            assert!(t.get(absent.as_bytes()).unwrap().is_none());

            let present = key(i);
            let count = |start: Bound<&[u8]>| t.iter_from(start, true).map(Result::unwrap).count();
            assert_eq!(count(Bound::Included(&present)), 500 - i as usize);
            assert_eq!(count(Bound::Excluded(&present)), 499 - i as usize);
            assert_eq!(count(Bound::Included(absent.as_bytes())), 499 - i as usize);
        }
        assert_eq!(t.iter_from(Bound::Included(b"z"), true).count(), 0);
    }

    #[test]
    fn any_flipped_byte_is_detected() {
        let fs = SimFs::new();
        let meta = build(&fs, 60).unwrap().meta.clone();
        let mut data = vec![0; meta.size as usize];
        let path = Path::new("/000001.sst");
        fs.open(path).unwrap().read_exact_at(&mut data, 0).unwrap();
        for at in 0..data.len() {
            let mut bad = data.clone();
            bad[at] ^= 1 << (at % 8);
            let fs = SimFs::new();
            fs.create(path).unwrap().append(&bad).unwrap();
            let (files, cache) = setup(&fs);
            let result = Table::open(meta.clone(), files, cache).and_then(|t| Arc::new(t).verify());
            assert!(matches!(result, Err(Error::Corrupt(_))), "byte {at}");
        }
    }

    #[test]
    fn obsolete_table_is_deleted_after_its_last_reader() {
        let fs = SimFs::new();
        let t = build(&fs, 10).unwrap();
        let mut iter = t.iter_from(Bound::Unbounded, true);
        t.mark_obsolete();
        drop(t);
        assert_eq!(iter.by_ref().map(Result::unwrap).count(), 10);
        assert_eq!(fs.list(Path::new("/")).unwrap().len(), 1);
        drop(iter);
        assert_eq!(fs.list(Path::new("/")).unwrap().len(), 0);
    }
}
