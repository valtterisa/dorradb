//! A sorted group of entries, read from disk as one unit.
//!
//! ```text
//! entry*  | offset u32 * count | count u32
//! entry:  key_len u16 | kind u8 | seq u64 | value_len u32 | key | value
//! ```
//!
//! The offsets make binary search possible within the block.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use crate::error::{Result, corrupt};
use crate::slice::{Entry, Reader, Slice};

const DELETE: u8 = 0;
const SET: u8 = 1;
const ENTRY_HEADER: usize = 15;

#[derive(Default)]
pub struct BlockBuilder {
    buf: Vec<u8>,
    offsets: Vec<u32>,
}

impl BlockBuilder {
    pub fn add(&mut self, key: &[u8], seq: u64, value: Option<&[u8]>) {
        self.offsets.push(self.buf.len() as u32);
        self.buf.extend((key.len() as u16).to_le_bytes());
        self.buf.push(if value.is_some() { SET } else { DELETE });
        self.buf.extend(seq.to_le_bytes());
        let value = value.unwrap_or(&[]);
        self.buf.extend((value.len() as u32).to_le_bytes());
        self.buf.extend(key);
        self.buf.extend(value);
    }

    pub fn size(&self) -> usize {
        self.buf.len() + self.offsets.len() * 4 + 4
    }

    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Returns the finished block and resets the builder.
    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for o in &self.offsets {
            out.extend(o.to_le_bytes());
        }
        out.extend((self.offsets.len() as u32).to_le_bytes());
        self.offsets.clear();
        out
    }
}

#[derive(Clone)]
pub struct Block {
    data: Arc<Vec<u8>>,
    offsets: usize, // where the offset array starts
    count: usize,
}

/// One entry's location inside its block.
pub struct Found {
    pub key: Range<usize>,
    pub seq: u64,
    pub value: Option<Range<usize>>,
}

impl Block {
    pub fn parse(data: Vec<u8>) -> Result<Self> {
        let parsed = data.split_last_chunk::<4>().and_then(|(rest, n)| {
            let count = u32::from_le_bytes(*n) as usize;
            let offsets = rest.len().checked_sub(count.checked_mul(4)?)?;
            Some((count, offsets))
        });
        let Some((count, offsets)) = parsed else {
            return corrupt("bad block layout");
        };
        Ok(Self {
            data: Arc::new(data),
            offsets,
            count,
        })
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn size(&self) -> usize {
        self.data.len()
    }

    pub fn bytes(&self, range: Range<usize>) -> &[u8] {
        &self.data[range]
    }

    /// Locates entry `i`, which must be below `len()`.
    pub fn find(&self, i: usize) -> Result<Found> {
        self.try_find(i)
            .map_or_else(|| corrupt("bad block entry"), Ok)
    }

    fn try_find(&self, i: usize) -> Option<Found> {
        let start = Reader(&self.data[self.offsets + i * 4..]).u32()? as usize;
        let mut r = Reader(self.data.get(start..self.offsets)?);
        let key_len = r.u16()? as usize;
        let kind = r.u8()?;
        let seq = r.u64()?;
        let value_len = r.u32()? as usize;
        r.take(key_len.checked_add(value_len)?)?;
        let key = start + ENTRY_HEADER..start + ENTRY_HEADER + key_len;
        let value = key.end..key.end + value_len;
        Some(Found {
            key,
            seq,
            value: match kind {
                SET => Some(value),
                DELETE => None,
                _ => return None,
            },
        })
    }

    pub fn entry(&self, i: usize) -> Result<Entry> {
        let f = self.find(i)?;
        Ok(Entry {
            key: self.slice(f.key),
            seq: f.seq,
            value: f.value.map(|v| self.slice(v)),
        })
    }

    pub fn slice(&self, range: Range<usize>) -> Slice {
        Slice::new(self.data.clone(), range)
    }

    /// Index of the first entry with a key at or after `key`, and whether it
    /// is an exact match.
    pub fn seek(&self, key: &[u8]) -> Result<(usize, bool)> {
        let (mut lo, mut hi, mut exact) = (0, self.count, false);
        while lo < hi {
            let mid = (lo + hi) / 2;
            let found = self.find(mid)?;
            match self.bytes(found.key).cmp(key) {
                Ordering::Less => lo = mid + 1,
                Ordering::Equal => (hi, exact) = (mid, true),
                Ordering::Greater => hi = mid,
            }
        }
        Ok((lo, exact))
    }
}
