//! Transactions: consistent snapshots, and atomic groups of writes.

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};
use std::sync::{Arc, MutexGuard};

use crate::db::{Db, State, Writer, check_key, check_value};
use crate::error::Result;
use crate::iter::{Merge, Source};
use crate::slice::{Entry, Slice};

/// Everything a reader needs, captured in one step. Holding the memtables and
/// tables keeps them alive, so flushes and compaction never disturb it.
pub(crate) struct Snapshot {
    pub state: Arc<State>,
    pub seq: u64,
}

impl Snapshot {
    pub fn get(&self, key: &[u8]) -> Result<Option<Slice>> {
        let State { mem, frozen, .. } = &*self.state;
        for m in std::iter::once(mem).chain(frozen.iter().rev()) {
            if let Some(found) = m.get(key, self.seq) {
                return Ok(found);
            }
        }
        Ok(self.state.version.get(key)?.flatten())
    }

    fn explain(&self, key: &[u8]) -> Result<(Option<Slice>, Vec<Probe>)> {
        let mut probes = Vec::new();
        let State { mem, frozen, .. } = &*self.state;
        let frozen = frozen.iter().rev();
        let memtables = std::iter::once((Place::Memtable, mem))
            .chain(frozen.map(|m| (Place::FrozenMemtable { wal: m.wal_id }, m)));
        for (place, m) in memtables {
            let found = m.get(key, self.seq);
            probes.push(Probe::new(place, &found));
            if let Some(value) = found {
                return Ok((value, probes));
            }
        }
        for (level, table) in self.state.version.candidates(key) {
            let id = table.meta.id;
            let place = Place::Table { level, id };
            if !table.may_contain(key) {
                let outcome = Outcome::Filtered;
                probes.push(Probe { place, outcome });
                continue;
            }
            let found = table.get(key)?;
            probes.push(Probe::new(place, &found));
            if let Some(value) = found {
                return Ok((value, probes));
            }
        }
        Ok((None, probes))
    }

    fn range<'a>(
        &'a self,
        buffer: Option<&'a Buffer>,
        start: Bound<&[u8]>,
        end: Bound<Vec<u8>>,
    ) -> Range<'a> {
        let mut sources: Vec<Source> = Vec::new();
        // A backwards range is empty, not an error.
        let backwards = match (&start, &end) {
            (Bound::Included(s), Bound::Included(e)) => **s > **e,
            (Bound::Included(s) | Bound::Excluded(s), Bound::Included(e) | Bound::Excluded(e)) => {
                **s >= **e
            }
            _ => false,
        };
        if !backwards {
            if let Some(buffer) = buffer {
                let own = buffer.range::<[u8], _>((start, Bound::Unbounded));
                sources.push(Box::new(own.map(|(key, value)| {
                    Ok(Entry {
                        key: key.clone(),
                        // Later than any commit, but still within the snapshot.
                        seq: self.seq + 1,
                        value: value.clone(),
                    })
                })));
            }
            for m in std::iter::once(&self.state.mem).chain(&self.state.frozen) {
                // Newer commits may be in the memtable; the merge must not see
                // them, because `seq + 1` above is allowed through.
                let seq = self.seq;
                let visible = m.iter_from(start).filter(move |e| e.seq <= seq);
                sources.push(Box::new(visible.map(Ok)));
            }
            sources.extend(self.state.version.sources(start));
        }
        Range {
            merge: Merge::new(sources, self.seq + 1),
            end,
            done: false,
        }
    }
}

/// One place a lookup checked, from [`ReadTx::explain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    pub place: Place,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Memtable,
    FrozenMemtable { wal: u64 },
    Table { level: usize, id: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Found,
    /// Found a delete marker, which ends the search.
    Deleted,
    /// Looked and didn't find it. For a table, the Bloom filter was wrong.
    Missing,
    /// The table's Bloom filter ruled the key out without a disk read.
    Filtered,
}

impl Probe {
    fn new(place: Place, found: &Option<Option<Slice>>) -> Self {
        let outcome = match found {
            Some(Some(_)) => Outcome::Found,
            Some(None) => Outcome::Deleted,
            None => Outcome::Missing,
        };
        Self { place, outcome }
    }
}

type Buffer = BTreeMap<Slice, Option<Slice>>;

/// Key-value pairs in key order. Yields an error at most once, then stops.
pub struct Range<'a> {
    merge: Merge<'a>,
    end: Bound<Vec<u8>>,
    done: bool,
}

impl Iterator for Range<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done {
            let entry = match self.merge.next() {
                Some(Ok(entry)) => entry,
                other => {
                    self.done = true;
                    return other.map(|r| r.map(|_| Default::default()));
                }
            };
            let inside = match &self.end {
                Bound::Included(end) => *entry.key <= **end,
                Bound::Excluded(end) => *entry.key < **end,
                Bound::Unbounded => true,
            };
            if !inside {
                self.done = true;
            } else if let Some(value) = entry.value {
                return Some(Ok((entry.key.to_vec(), value.to_vec())));
            }
        }
        None
    }
}

fn bounds<'a, K: AsRef<[u8]> + 'a>(
    range: &'a impl RangeBounds<K>,
) -> (Bound<&'a [u8]>, Bound<Vec<u8>>) {
    (
        range.start_bound().map(AsRef::as_ref),
        range.end_bound().map(|k| k.as_ref().to_vec()),
    )
}

/// The first key after every key that starts with `prefix`.
fn prefix_end(prefix: &[u8]) -> Bound<Vec<u8>> {
    let Some(at) = prefix.iter().rposition(|&b| b != 0xFF) else {
        return Bound::Unbounded;
    };
    let mut end = prefix[..=at].to_vec();
    end[at] += 1;
    Bound::Excluded(end)
}

/// A read-only view of the database at one moment. It never blocks writers and
/// they never block it. While open it keeps the files it can see on disk.
pub struct ReadTx<'db> {
    pub(crate) snapshot: Snapshot,
    pub(crate) _db: &'db Db,
}

impl ReadTx<'_> {
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        check_key(key.as_ref())?;
        Ok(self.snapshot.get(key.as_ref())?.map(|v| v.to_vec()))
    }

    pub fn contains(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        check_key(key.as_ref())?;
        Ok(self.snapshot.get(key.as_ref())?.is_some())
    }

    /// Like [`get`](Self::get), but also lists every place it looked, in order.
    pub fn explain(&self, key: impl AsRef<[u8]>) -> Result<(Option<Vec<u8>>, Vec<Probe>)> {
        check_key(key.as_ref())?;
        let (value, probes) = self.snapshot.explain(key.as_ref())?;
        Ok((value.map(|v| v.to_vec()), probes))
    }

    /// Pairs with keys in `range`, such as `"a".."b"` or `"a"..`.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Range<'_> {
        let (start, end) = bounds(&range);
        self.snapshot.range(None, start, end)
    }

    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Range<'_> {
        let prefix = prefix.as_ref();
        self.snapshot
            .range(None, Bound::Included(prefix), prefix_end(prefix))
    }

    /// Every pair in the database.
    pub fn iter(&self) -> Range<'_> {
        self.prefix("")
    }
}

/// A read-write transaction. Reads see the database as of the start, plus this
/// transaction's own writes. Dropping it without [`commit`](Self::commit)
/// discards the writes.
///
/// Only one can exist at a time; `begin_write` waits for the previous one. A
/// thread that already holds one will therefore deadlock if it writes to the
/// database in any other way.
pub struct WriteTx<'db> {
    pub(crate) snapshot: Snapshot,
    pub(crate) db: &'db Db,
    pub(crate) writer: MutexGuard<'db, Writer>,
    pub(crate) buffer: Buffer,
}

impl WriteTx<'_> {
    fn find(&self, key: &[u8]) -> Result<Option<Slice>> {
        check_key(key)?;
        match self.buffer.get(key) {
            Some(own) => Ok(own.clone()),
            None => self.snapshot.get(key),
        }
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        Ok(self.find(key.as_ref())?.map(|v| v.to_vec()))
    }

    pub fn contains(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        Ok(self.find(key.as_ref())?.is_some())
    }

    /// See [`ReadTx::range`].
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Range<'_> {
        let (start, end) = bounds(&range);
        self.snapshot.range(Some(&self.buffer), start, end)
    }

    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Range<'_> {
        let prefix = prefix.as_ref();
        let (start, end) = (Bound::Included(prefix), prefix_end(prefix));
        self.snapshot.range(Some(&self.buffer), start, end)
    }

    pub fn iter(&self) -> Range<'_> {
        self.prefix("")
    }

    pub fn set(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let (key, value) = (key.as_ref(), value.as_ref());
        check_key(key)?;
        check_value(value)?;
        self.buffer.insert(key.into(), Some(value.into()));
        Ok(())
    }

    /// Deleting a missing key is not an error.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<()> {
        check_key(key.as_ref())?;
        self.buffer.insert(key.as_ref().into(), None);
        Ok(())
    }

    /// Applies all writes as one unit. On `Ok` they are durable, unless
    /// [`Options::sync`](crate::Options::sync) is off.
    ///
    /// After an error the writes are not visible, but if syncing the log is
    /// what failed they may still appear once the database is reopened.
    pub fn commit(self) -> Result<()> {
        let Self {
            snapshot,
            db,
            mut writer,
            buffer,
        } = self;
        drop(snapshot); // don't keep files alive while waiting for compaction
        db.commit(
            &mut writer,
            buffer.iter().map(|(k, v)| (&**k, v.as_deref())),
        )
    }
}
