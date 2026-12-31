use std::sync::Arc;

use crate::event::Listener;

/// Settings for [`Db::open`](crate::Db::open). None of them are stored in the
/// database, so they can change from one open to the next.
#[derive(Clone)]
pub struct Options {
    /// Fsync the log on every commit. When off, a power cut can lose recent
    /// commits, though never part of one or an earlier one without the later.
    /// Default: on.
    pub sync: bool,
    /// Memtable size that triggers a flush to disk. Default: 4 MiB.
    pub memtable_bytes: usize,
    /// Memory for recently read data blocks. Default: 32 MiB. Table indexes
    /// and Bloom filters come on top, at about 2% of the data size.
    pub block_cache_bytes: usize,
    /// Size of a data block, the unit of disk reads. Default: 4 KiB.
    pub block_bytes: usize,
    /// Target size of the tables compaction writes. Default: 4 MiB.
    pub table_bytes: u64,
    /// Number of L0 tables that triggers compaction. Default: 4.
    pub l0_compact_tables: usize,
    /// Number of L0 tables at which writes wait for compaction. Default: 12.
    pub l0_stall_tables: usize,
    /// Target size of L1. Each deeper level is 10 times larger. Default: 16 MiB.
    pub l1_bytes: u64,
    /// Limit on table files held open at once. Default: 128.
    pub max_open_tables: usize,
    /// Called at every step the engine takes. See [`Event`](crate::Event).
    pub listener: Option<Listener>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            sync: true,
            memtable_bytes: 4 << 20,
            block_cache_bytes: 32 << 20,
            block_bytes: 4 << 10,
            table_bytes: 4 << 20,
            l0_compact_tables: 4,
            l0_stall_tables: 12,
            l1_bytes: 16 << 20,
            max_open_tables: 128,
            listener: None,
        }
    }
}

impl Options {
    /// Sets [`Options::listener`].
    pub fn on_event(mut self, f: impl Fn(crate::Event) + Send + Sync + 'static) -> Self {
        self.listener = Some(Arc::new(f));
        self
    }

    /// Raises values that would stop the engine from making progress.
    pub(crate) fn normalized(mut self) -> Self {
        self.l0_compact_tables = self.l0_compact_tables.max(1);
        self.l0_stall_tables = self.l0_stall_tables.max(self.l0_compact_tables);
        self.l1_bytes = self.l1_bytes.max(1);
        self
    }
}
