//! DorraDB: an embedded key-value store with ACID transactions, built as a
//! log-structured merge tree.
//!
//! ```
//! use dorradb::{Db, Options};
//!
//! # fn main() -> dorradb::Result<()> {
//! # let tmp = tempfile::tempdir().unwrap();
//! # let path = tmp.path().join("app.dorradb");
//! let db = Db::open(path, Options::default())?;
//! db.set("user:1", "Ada")?;
//! assert_eq!(db.get("user:1")?.as_deref(), Some(&b"Ada"[..]));
//!
//! let mut tx = db.begin_write()?;
//! tx.set("user:2", "Grace")?;
//! tx.delete("user:1")?;
//! tx.commit()?; // both or neither; dropping the transaction discards it
//!
//! for pair in db.begin_read().prefix("user:") {
//!     let (key, value) = pair?;
//!     assert_eq!((&key[..], &value[..]), (&b"user:2"[..], &b"Grace"[..]));
//! }
//! db.close()
//! # }
//! ```
//!
//! A write goes to the log (`wal.rs`), then to the memtable (`memtable.rs`).
//! Full memtables become sorted tables (`sstable/`) in L0, and compaction merges
//! those into deeper levels (`version.rs`). The manifest (`manifest.rs`) records
//! which files are live, and `db.rs` ties it all together.

mod cache;
mod db;
mod error;
mod event;
mod iter;
mod manifest;
mod memtable;
mod options;
mod slice;
mod sstable;
mod tx;
mod version;
pub mod vfs;
mod wal;

pub use db::{Db, LevelStats, MAX_KEY_LEN, MAX_VALUE_LEN, Stats};
pub use error::{Error, Result};
pub use event::{Event, Item, Listener, TableContents};
pub use options::Options;
pub use tx::{Outcome, Place, Probe, Range, ReadTx, WriteTx};
