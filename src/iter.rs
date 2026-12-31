//! Merging sorted runs, the heart of reads, flushes and compaction.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;

use crate::error::Result;
use crate::slice::{Entry, Slice};

/// A run sorted by key, then newest first.
pub type Source<'a> = Box<dyn Iterator<Item = Result<Entry>> + 'a>;

struct Head<'a> {
    entry: Entry,
    rest: Source<'a>,
}

impl Ord for Head<'_> {
    /// Reversed, because `BinaryHeap` pops the largest.
    fn cmp(&self, other: &Self) -> Ordering {
        let (a, b) = (&self.entry, &other.entry);
        b.key.cmp(&a.key).then(a.seq.cmp(&b.seq))
    }
}
impl PartialOrd for Head<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Head<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Head<'_> {}

/// K-way merge that yields only the newest version of each key at or below
/// `seq`, delete markers included. Stops after the first error.
pub struct Merge<'a> {
    heap: BinaryHeap<Head<'a>>,
    seq: u64,
    last: Option<Slice>,
    error: Option<crate::Error>,
}

impl<'a> Merge<'a> {
    pub fn new(sources: impl IntoIterator<Item = Source<'a>>, seq: u64) -> Self {
        let mut merge = Merge {
            heap: BinaryHeap::new(),
            seq,
            last: None,
            error: None,
        };
        for mut rest in sources {
            match rest.next() {
                Some(Ok(entry)) => merge.heap.push(Head { entry, rest }),
                Some(Err(e)) => merge.error = Some(e),
                None => {}
            }
        }
        merge
    }

    fn pop(&mut self) -> Option<Entry> {
        let mut head = self.heap.peek_mut()?;
        match head.rest.next() {
            Some(Ok(next)) => Some(std::mem::replace(&mut head.entry, next)),
            Some(Err(e)) => {
                self.error = Some(e);
                None
            }
            None => Some(PeekMut::pop(head).entry),
        }
    }
}

impl Iterator for Merge<'_> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.error.is_none() {
            let Some(entry) = self.pop() else { break };
            if entry.seq <= self.seq && self.last.as_ref() != Some(&entry.key) {
                self.last = Some(entry.key.clone());
                return Some(Ok(entry));
            }
        }
        let error = self.error.take()?;
        self.heap.clear();
        Some(Err(error))
    }
}
