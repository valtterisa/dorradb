//! Write-ahead log. Each transaction is one checksummed record, so after a
//! crash it is either completely there or not there at all.
//!
//! ```text
//! file:    magic[8] | version u32 | flags u32 | crc u32 | record*
//! record:  len u32 | crc u32 | payload[len]        crc covers len + payload
//! payload: seq u64 | count u32 | op*
//! op:      kind u8 | key_len u16 | key | (value_len u32 | value)  if kind = SET
//! ```
//!
//! Sequence numbers go up by exactly one per record, across files too. That
//! lets replay notice a missing record or file.

use std::sync::Arc;

use crate::error::{Error, Result, corrupt};
use crate::slice::{Entry, Reader, Slice};

const MAGIC: &[u8; 8] = b"DORRAWAL";
const VERSION: u32 = 1;
pub const HEADER_LEN: usize = 20;
const RECORD_HEADER: usize = 8;

/// Every commit is synced before the next is written, so only the very last
/// record can be damaged by a crash.
const FLAG_SYNCED: u32 = 1;

const DELETE: u8 = 0;
const SET: u8 = 1;

pub fn header(synced: bool) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend(VERSION.to_le_bytes());
    out.extend(if synced { FLAG_SYNCED } else { 0 }.to_le_bytes());
    out.extend(crc32fast::hash(&out).to_le_bytes());
    out
}

/// Builds one record. The returned entries point into it, so the bytes written
/// to the log are the same ones the memtable then keeps.
pub fn encode<'a>(
    seq: u64,
    writes: impl ExactSizeIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
) -> Result<(Arc<Vec<u8>>, Vec<Entry>)> {
    let count = u32::try_from(writes.len()).map_err(|_| Error::TooLarge)?;
    let mut out = vec![0; RECORD_HEADER];
    out.extend(seq.to_le_bytes());
    out.extend(count.to_le_bytes());
    let mut ranges = Vec::with_capacity(writes.len());
    for (key, value) in writes {
        out.reserve(7 + key.len() + value.map_or(0, <[u8]>::len));
        out.push(if value.is_some() { SET } else { DELETE });
        out.extend((key.len() as u16).to_le_bytes());
        out.extend(key);
        let key = out.len() - key.len()..out.len();
        let value = value.map(|value| {
            out.extend((value.len() as u32).to_le_bytes());
            out.extend(value);
            out.len() - value.len()..out.len()
        });
        ranges.push((key, value));
        if out.len() > u32::MAX as usize {
            return Err(Error::TooLarge);
        }
    }
    let len = (out.len() - RECORD_HEADER) as u32;
    out[..4].copy_from_slice(&len.to_le_bytes());
    let crc = checksum(&out[..4], &out[RECORD_HEADER..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());

    let out = Arc::new(out);
    let slice = |range| Slice::new(out.clone(), range);
    let entries = ranges.into_iter().map(|(key, value)| Entry {
        key: slice(key),
        seq,
        value: value.map(slice),
    });
    let entries = entries.collect();
    Ok((out, entries))
}

fn checksum(len: &[u8], payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(len);
    h.update(payload);
    h.finalize()
}

/// Reads the record at the start of `data`: its sequence number, operations
/// and total length.
fn decode(data: &[u8]) -> Option<(u64, Vec<Entry>, usize)> {
    let mut r = Reader(data);
    let len = r.u32()? as usize;
    let crc = r.u32()?;
    let payload = r.take(len)?;
    if checksum(&data[..4], payload) != crc {
        return None;
    }
    let mut r = Reader(payload);
    let seq = r.u64()?;
    let count = r.u32()?;
    let mut entries = Vec::new();
    for _ in 0..count {
        let kind = r.u8()?;
        let key_len = r.u16()? as usize;
        let key = r.take(key_len)?.into();
        let value = match kind {
            DELETE => None,
            SET => {
                let len = r.u32()? as usize;
                Some(r.take(len)?.into())
            }
            _ => return None,
        };
        entries.push(Entry { key, seq, value });
    }
    r.0.is_empty()
        .then_some((seq, entries, RECORD_HEADER + len))
}

/// True if a whole record numbered `seq` starts anywhere in `data`.
fn contains_record(data: &[u8], seq: u64) -> bool {
    let seq = seq.to_le_bytes();
    (0..data.len()).any(|at| {
        data.get(at + RECORD_HEADER..at + RECORD_HEADER + 8) == Some(&seq)
            && decode(&data[at..]).is_some()
    })
}

/// True if the file holds nothing beyond its header.
pub fn is_empty(data: &[u8]) -> bool {
    data.len() <= HEADER_LEN
}

/// How far [`replay`] got.
#[derive(Debug, PartialEq, Eq)]
pub struct Replayed {
    /// The last sequence number that is known to be good.
    pub last: u64,
    /// False if a crash cut the log off here. Later logs must be ignored.
    pub complete: bool,
}

/// Feeds every transaction to `apply`.
///
/// `last` is the sequence number before this file. `newest` says that nothing
/// was logged after it, so a damaged tail means a crash cut off a commit that
/// was never acknowledged. Any other damage is reported as corruption.
///
/// Logs written without syncing are different. The OS may have saved any parts
/// of them, so replay just stops at the first thing that is missing or damaged.
pub fn replay(
    name: &str,
    data: &[u8],
    newest: bool,
    mut last: u64,
    mut apply: impl FnMut(Vec<Entry>),
) -> Result<Replayed> {
    let mut r = Reader(data);
    let magic = r.take(8);
    let (version, flags, crc) = (r.u32(), r.u32(), r.u32());
    let sum = data.get(..HEADER_LEN - 4).map(crc32fast::hash);
    if magic != Some(MAGIC) || crc.is_none() || crc != sum {
        // The header is synced before the first record is written, so this log
        // was never used. If it was and lost its records, the numbers in the
        // next log won't follow on.
        if is_empty(data) {
            let complete = true;
            return Ok(Replayed { last, complete });
        }
        return corrupt(format!("{name}: bad header"));
    }
    if version != Some(VERSION) {
        return Err(Error::UnsupportedVersion(format!("{name}: {version:?}")));
    }
    let synced = flags.unwrap_or(0) & FLAG_SYNCED != 0;

    let mut at = HEADER_LEN;
    while at < data.len() {
        match decode(&data[at..]) {
            Some((seq, entries, len)) if seq == last + 1 => {
                last = seq;
                at += len;
                apply(entries);
            }
            _ if !synced => {
                let complete = false;
                return Ok(Replayed { last, complete });
            }
            Some(_) => return corrupt(format!("{name}: commit {} is missing", last + 1)),
            // A good record after a bad one proves that the bad one was once
            // acknowledged.
            None if !newest || contains_record(&data[at + 1..], last + 2) => {
                return corrupt(format!("{name}: bad record at byte {at}"));
            }
            None => {
                let complete = false;
                return Ok(Replayed { last, complete });
            }
        }
    }
    Ok(Replayed {
        last,
        complete: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(synced: bool, n: u64) -> (Vec<u8>, Vec<usize>) {
        let mut data = header(synced);
        let mut ends = vec![data.len()];
        for seq in 1..=n {
            let (key, value) = (format!("k{seq}"), [seq as u8; 9]);
            let writes = [(key.as_bytes(), Some(&value[..])), (b"gone", None)];
            let (record, entries) = encode(seq, writes.into_iter()).unwrap();
            assert_eq!(*entries[0].key, *key.as_bytes());
            assert_eq!(entries[0].value.as_deref(), Some(&value[..]));
            data.extend(&*record);
            ends.push(data.len());
        }
        (data, ends)
    }

    fn count(data: &[u8], newest: bool) -> Result<u64> {
        let mut n = 0;
        let got = replay("wal", data, newest, 0, |e| {
            assert_eq!(e.len(), 2);
            n += 1;
        })?;
        assert_eq!(got.last, n);
        Ok(n)
    }

    #[test]
    fn truncation_keeps_exactly_the_whole_records() {
        let (data, ends) = log(true, 4);
        for cut in 0..=data.len() {
            let whole = ends.iter().filter(|&&e| e <= cut).count().max(1) as u64 - 1;
            assert_eq!(count(&data[..cut], true).unwrap(), whole, "cut {cut}");
            if cut > HEADER_LEN && !ends.contains(&cut) {
                assert!(count(&data[..cut], false).is_err(), "cut {cut}");
            }
        }
    }

    #[test]
    fn damage_before_the_last_record_is_corruption() {
        let (data, ends) = log(true, 4);
        for at in 0..data.len() {
            let mut bad = data.clone();
            bad[at] ^= 0x40;
            let got = count(&bad, true);
            if at >= ends[3] {
                assert_eq!(got.unwrap(), 3, "byte {at}");
            } else {
                assert!(got.is_err(), "byte {at}");
            }
            assert!(count(&bad, false).is_err(), "byte {at}");
        }
    }

    #[test]
    fn unsynced_log_stops_at_damage() {
        let (mut data, ends) = log(false, 4);
        data[ends[1] + 10] ^= 1;
        assert_eq!(count(&data, true).unwrap(), 1);
        assert_eq!(count(&data, false).unwrap(), 1);
        // A log that lost its end, followed by one that didn't.
        let next = [&data[..HEADER_LEN], &data[ends[2]..]].concat();
        let got = replay("wal", &next, true, 1, |_| panic!("applied")).unwrap();
        assert_eq!((got.last, got.complete), (1, false));
    }

    #[test]
    fn missing_commit_and_zero_tail() {
        let (mut data, ends) = log(true, 3);
        data.extend([0; 64]);
        assert_eq!(count(&data, true).unwrap(), 3);
        data.drain(ends[1]..ends[2]);
        assert!(matches!(count(&data, true), Err(Error::Corrupt(_))));
    }
}
