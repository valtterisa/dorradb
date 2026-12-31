//! The in-memory sorted buffer that receives every write.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

use crossbeam_skiplist::SkipMap;

use crate::slice::{Entry, Slice};

/// Rough memory cost of an entry besides its key and value: the skip-list node,
/// the buffer that holds the bytes, and the allocator's rounding.
const OVERHEAD: usize = 128;

/// Sorted by key, then newest first. One thread inserts while any number read.
pub struct Memtable {
    /// The log that holds the same entries on disk.
    pub wal_id: u64,
    map: SkipMap<MemKey, Option<Slice>>,
    bytes: AtomicUsize,
    last_seq: AtomicU64,
}

struct MemKey {
    key: Slice,
    seq: u64,
}

/// Lets lookups borrow their key instead of allocating a `MemKey`.
trait Position {
    fn parts(&self) -> (&[u8], u64);
}

impl Position for MemKey {
    fn parts(&self) -> (&[u8], u64) {
        (&self.key, self.seq)
    }
}

impl Position for (&[u8], u64) {
    fn parts(&self) -> (&[u8], u64) {
        *self
    }
}

impl<'a> Borrow<dyn Position + 'a> for MemKey {
    fn borrow(&self) -> &(dyn Position + 'a) {
        self
    }
}

impl Ord for dyn Position + '_ {
    fn cmp(&self, other: &Self) -> Ordering {
        let ((a, a_seq), (b, b_seq)) = (self.parts(), other.parts());
        a.cmp(b).then(b_seq.cmp(&a_seq))
    }
}
impl PartialOrd for dyn Position + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for dyn Position + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for dyn Position + '_ {}

impl Ord for MemKey {
    fn cmp(&self, other: &Self) -> Ordering {
        (self as &dyn Position).cmp(other as &dyn Position)
    }
}
impl PartialOrd for MemKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for MemKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for MemKey {}

impl Memtable {
    pub fn new(wal_id: u64) -> Self {
        Self {
            wal_id,
            map: SkipMap::new(),
            bytes: AtomicUsize::new(0),
            last_seq: AtomicU64::new(0),
        }
    }

    pub fn insert(&self, e: Entry) {
        let size = e.key.len() + e.value.as_ref().map_or(0, |v| v.len()) + OVERHEAD;
        self.bytes.fetch_add(size, Relaxed);
        self.last_seq.store(e.seq, Relaxed);
        self.map.insert(
            MemKey {
                key: e.key,
                seq: e.seq,
            },
            e.value,
        );
    }

    /// Newest version at or below `seq`. The inner `None` is a delete marker.
    pub fn get(&self, key: &[u8], seq: u64) -> Option<Option<Slice>> {
        let from = (key, seq);
        let from: &dyn Position = &from;
        let found = self
            .map
            .range::<dyn Position, _>((Bound::Included(from), Bound::Unbounded))
            .next()?;
        (*found.key().key == *key).then(|| found.value().clone())
    }

    /// All versions of all keys from `start` on.
    pub fn iter_from(&self, start: Bound<&[u8]>) -> impl Iterator<Item = Entry> + '_ {
        // The newest version of a key sorts first and the oldest last.
        let start = match start {
            Bound::Included(k) => Bound::Included(MemKey {
                key: k.into(),
                seq: u64::MAX,
            }),
            Bound::Excluded(k) => Bound::Excluded(MemKey {
                key: k.into(),
                seq: 0,
            }),
            Bound::Unbounded => Bound::Unbounded,
        };
        self.map
            .range::<MemKey, _>((start, Bound::Unbounded))
            .map(|e| Entry {
                key: e.key().key.clone(),
                seq: e.key().seq,
                value: e.value().clone(),
            })
    }

    pub fn bytes(&self) -> usize {
        self.bytes.load(Relaxed)
    }

    pub fn last_seq(&self) -> u64 {
        self.last_seq.load(Relaxed)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}
