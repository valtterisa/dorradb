//! Virtual file system: the only place DorraDB touches the disk.
//!
//! An LSM tree never overwrites data in place, so the interface is small:
//! files are created, appended to, synced, and from then on only read. That
//! keeps the OS-specific part down to positional reads, directory syncs and
//! locking.
//!
//! Durability follows POSIX, the strictest rules we support:
//! - appended bytes survive power loss only after [`WritableFile::sync`];
//! - a create, rename or remove survives only after [`Vfs::sync_dir`] on the
//!   parent directory.

mod os;
#[cfg(any(test, feature = "sim"))]
mod sim;

pub use os::OsFs;
#[cfg(any(test, feature = "sim"))]
pub use sim::{Crash, Fault, SimFs};

use std::ffi::OsString;
use std::io;
use std::path::Path;

/// A filesystem. Implement this to run DorraDB on something other than the OS.
pub trait Vfs: Send + Sync {
    /// Creates a new file for appending. Fails with `AlreadyExists` if the
    /// path is taken, so live data can never be truncated by accident.
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>>;

    /// Opens an existing file for reading.
    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>>;

    /// Atomically renames a file within one directory, replacing `to`.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Removes a file. Close its handles first: Windows may otherwise keep the
    /// name in use until they are closed.
    fn remove(&self, path: &Path) -> io::Result<()>;

    /// Names of the entries directly inside `dir`, in no particular order.
    fn list(&self, dir: &Path) -> io::Result<Vec<OsString>>;

    /// Creates `dir` and any missing parents.
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;

    /// Makes creates, renames and removes inside `dir` durable.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;

    /// Takes an exclusive lock on `path`, creating the file if needed. Fails
    /// with `WouldBlock` if it is already held, by this process or another.
    fn lock(&self, path: &Path) -> io::Result<Box<dyn FileLock>>;
}

/// An append-only file. Writes are unbuffered, so callers should batch them.
pub trait WritableFile: Send {
    /// Appends all of `data`. After an error, any prefix may have been written.
    fn append(&mut self, data: &[u8]) -> io::Result<()>;

    /// Forces everything appended so far to stable storage.
    ///
    /// Never retry after an error: the OS may have dropped the unwritten data,
    /// and a second sync can then succeed without having saved it.
    fn sync(&mut self) -> io::Result<()>;
}

/// A file open for reading at any offset, from any number of threads.
#[allow(clippy::len_without_is_empty)]
pub trait ReadableFile: Send + Sync {
    /// Fills `buf` from `offset`, or fails with `UnexpectedEof`.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;

    fn len(&self) -> io::Result<u64>;
}

/// A held lock. Dropping it, or exiting the process, releases it.
pub trait FileLock: Send + Sync {}
