//! Shared byte strings, and helpers for the little-endian file formats.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::ops::{Deref, Range};
use std::sync::Arc;

/// Part of a shared buffer. Cloning copies no bytes, so a key read from a
/// cached block can travel through the iterators for free.
#[derive(Clone)]
pub struct Slice {
    buf: Arc<Vec<u8>>,
    start: u32,
    end: u32,
}

impl Slice {
    /// `range` must lie inside `buf`, and `buf` must be under 4 GiB.
    pub fn new(buf: Arc<Vec<u8>>, range: Range<usize>) -> Self {
        debug_assert!(range.end <= buf.len() && buf.len() <= u32::MAX as usize);
        Self {
            buf,
            start: range.start as u32,
            end: range.end as u32,
        }
    }
}

impl From<Vec<u8>> for Slice {
    fn from(v: Vec<u8>) -> Self {
        let len = v.len();
        Self::new(Arc::new(v), 0..len)
    }
}

impl From<&[u8]> for Slice {
    fn from(v: &[u8]) -> Self {
        v.to_vec().into()
    }
}

impl Deref for Slice {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf[self.start as usize..self.end as usize]
    }
}

impl Borrow<[u8]> for Slice {
    fn borrow(&self) -> &[u8] {
        self
    }
}

impl PartialEq for Slice {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}
impl Eq for Slice {}
impl PartialOrd for Slice {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Slice {
    fn cmp(&self, other: &Self) -> Ordering {
        (**self).cmp(&**other)
    }
}

/// One version of a key. `value` is `None` for a delete marker (tombstone).
#[derive(Clone)]
pub struct Entry {
    pub key: Slice,
    pub seq: u64,
    pub value: Option<Slice>,
}

/// Writes `n` so that [`Reader::varint`] can read it.
pub fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// Reads fields off the front of a byte string. Returns `None` past the end,
/// so damaged input can never cause a panic.
pub struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*head)
    }
    pub fn u8(&mut self) -> Option<u8> {
        self.array::<1>().map(|b| b[0])
    }
    /// Seven bits per byte, low bits first; the high bit means more follow.
    pub fn varint(&mut self) -> Option<u64> {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            n |= u64::from(b & 0x7F) << shift;
            if b < 0x80 {
                return Some(n);
            }
        }
        None
    }
    pub fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_le_bytes)
    }
    pub fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_le_bytes)
    }
    pub fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }
}
