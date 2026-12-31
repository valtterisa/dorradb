//! Bounded caches: recently read blocks, and open table files.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};

use crate::sstable::Block;
use crate::vfs::{ReadableFile, Vfs};

const SHARDS: usize = 16;

/// (table id, offset in the table)
type BlockId = (u64, u64);

/// Block cache with CLOCK eviction, an LRU approximation. It is split into
/// shards so that readers rarely wait for each other.
pub struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    shard_bytes: usize,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}

#[derive(Default)]
struct Shard {
    index: HashMap<BlockId, usize>,
    slots: Vec<Slot>,
    hand: usize,
    bytes: usize,
}

struct Slot {
    id: BlockId,
    block: Block,
    used: bool,
}

impl BlockCache {
    pub fn new(bytes: usize) -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            shard_bytes: bytes / SHARDS,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, id: BlockId) -> &Mutex<Shard> {
        let hash = (id.0 ^ id.1.rotate_left(32)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        &self.shards[(hash >> 60) as usize % SHARDS]
    }

    pub fn get(&self, id: BlockId) -> Option<Block> {
        let mut shard = self.shard(id).lock().unwrap();
        let slot = shard.index.get(&id).copied();
        let block = slot.map(|i| {
            shard.slots[i].used = true;
            shard.slots[i].block.clone()
        });
        drop(shard);
        let counter = if block.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Relaxed);
        block
    }

    pub fn insert(&self, id: BlockId, block: Block) {
        if block.size() > self.shard_bytes {
            return;
        }
        let mut shard = self.shard(id).lock().unwrap();
        if shard.index.contains_key(&id) {
            return; // another reader loaded it first
        }
        shard.bytes += block.size();
        while shard.bytes > self.shard_bytes {
            shard.evict_one();
        }
        let at = shard.slots.len();
        shard.index.insert(id, at);
        shard.slots.push(Slot {
            id,
            block,
            used: false,
        });
    }
}

impl Shard {
    /// Sweeps past recently used slots, giving each a second chance.
    fn evict_one(&mut self) {
        loop {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            let slot = &mut self.slots[self.hand];
            if !std::mem::take(&mut slot.used) {
                break;
            }
            self.hand += 1;
        }
        let old = self.slots.swap_remove(self.hand);
        self.bytes -= old.block.size();
        self.index.remove(&old.id);
        if let Some(moved) = self.slots.get(self.hand) {
            self.index.insert(moved.id, self.hand);
        }
    }
}

/// Opens table files on demand and keeps a limited number open. A database can
/// have far more tables than the OS allows open files (256 on macOS).
pub struct TableFiles {
    pub vfs: Arc<dyn Vfs>,
    pub dir: PathBuf,
    max_open: usize,
    open: RwLock<HashMap<u64, Arc<OpenFile>>>,
    clock: AtomicU64,
}

pub struct OpenFile {
    file: Box<dyn ReadableFile>,
    used: AtomicU64,
}

impl std::ops::Deref for OpenFile {
    type Target = dyn ReadableFile;
    fn deref(&self) -> &Self::Target {
        &*self.file
    }
}

impl TableFiles {
    pub fn new(vfs: Arc<dyn Vfs>, dir: PathBuf, max_open: usize) -> Self {
        Self {
            vfs,
            dir,
            max_open: max_open.max(1),
            open: RwLock::default(),
            clock: AtomicU64::new(0),
        }
    }

    pub fn path(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id:06}.sst"))
    }

    pub fn get(&self, id: u64) -> io::Result<Arc<OpenFile>> {
        let now = self.clock.fetch_add(1, Relaxed);
        if let Some(f) = self.open.read().unwrap().get(&id) {
            f.used.store(now, Relaxed);
            return Ok(f.clone());
        }
        let file = Arc::new(OpenFile {
            file: self.vfs.open(&self.path(id))?,
            used: AtomicU64::new(now),
        });
        let mut open = self.open.write().unwrap();
        while open.len() >= self.max_open {
            let oldest = open.iter().min_by_key(|(_, f)| f.used.load(Relaxed));
            let Some(oldest) = oldest.map(|(id, _)| *id) else {
                break;
            };
            open.remove(&oldest);
        }
        open.insert(id, file.clone());
        Ok(file)
    }

    /// Closes and deletes a table. If deleting fails, the next open of the
    /// database tries again.
    pub fn remove(&self, id: u64) {
        self.open.write().unwrap().remove(&id);
        let _ = self.vfs.remove(&self.path(id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::BlockBuilder;

    fn block(n: usize) -> Block {
        let mut b = BlockBuilder::default();
        b.add(b"k", 1, Some(&vec![0; n]));
        Block::parse(b.finish()).unwrap()
    }

    #[test]
    fn stays_within_budget_and_keeps_used_blocks() {
        let cache = BlockCache::new(16 * 10_000);
        cache.insert((1, 0), block(1000));
        for i in 1..2000 {
            assert!(cache.get((1, 0)).is_some(), "hot block evicted at {i}");
            cache.insert((2, i), block(1000));
        }
        for shard in &cache.shards {
            let s = shard.lock().unwrap();
            assert!(s.bytes <= 10_000 && s.slots.len() > 1);
            assert_eq!(s.index.len(), s.slots.len());
            assert_eq!(s.bytes, s.slots.iter().map(|x| x.block.size()).sum());
            assert!(s.slots.iter().enumerate().all(|(i, x)| s.index[&x.id] == i));
        }
        cache.insert((3, 0), block(20_000));
        assert!(cache.get((3, 0)).is_none());
    }
}
