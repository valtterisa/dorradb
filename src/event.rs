//! What the engine is doing, step by step. The visualizer is built on this.

use std::sync::Arc;

use crate::slice::Entry;

/// Receives events on the thread that caused them. The engine waits for it to
/// return, so a slow listener slows the engine down. It must not call the `Db`.
pub type Listener = Arc<dyn Fn(Event) + Send + Sync>;

/// One version of a key, as it appears in events. No value means a delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub key: Vec<u8>,
    pub seq: u64,
    pub value: Option<Vec<u8>>,
}

impl From<&Entry> for Item {
    fn from(e: &Entry) -> Self {
        Self {
            key: e.key.to_vec(),
            seq: e.seq,
            value: e.value.as_ref().map(|v| v.to_vec()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableContents {
    pub id: u64,
    pub items: Vec<Item>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// The manifest was read. These tables, oldest first in L0, are live.
    Loaded { levels: Vec<Vec<TableContents>> },
    /// Commits found in the logs were put back into a memtable.
    Replayed { items: Vec<Item> },
    /// Recovery is complete and `wal` takes new writes.
    Opened { wal: u64 },
    /// A transaction was appended to the log but is not yet durable.
    WalAppended {
        wal: u64,
        seq: u64,
        items: Vec<Item>,
    },
    /// The log was synced, so the transaction is durable.
    WalSynced { wal: u64, seq: u64 },
    /// The transaction is in the memtable and visible to new readers.
    Committed { seq: u64 },
    /// The full memtable, backed by log `frozen`, will be flushed. New writes
    /// go to an empty one backed by log `wal`.
    MemtableFrozen { frozen: u64, wal: u64 },
    /// Writes are waiting for flushes or compaction to catch up.
    WritesStalled { l0_tables: usize, frozen: usize },
    /// A table was written and synced. It isn't live until the manifest says so.
    TableWritten { level: usize, table: TableContents },
    /// The memtable backed by log `wal` is now a live L0 table.
    Flushed { wal: u64, table: u64 },
    /// A log was deleted because tables hold everything in it.
    WalDeleted { wal: u64 },
    /// Tables from `level` will be merged with those they overlap one level down.
    CompactionStarted {
        level: usize,
        upper: Vec<u64>,
        lower: Vec<u64>,
    },
    /// The outputs replaced the inputs. If they are the same tables, they had
    /// nothing to merge with and only changed level.
    CompactionFinished {
        level: usize,
        inputs: Vec<u64>,
        outputs: Vec<u64>,
        /// Overwritten versions and unneeded delete markers left out.
        dropped: u64,
    },
}
