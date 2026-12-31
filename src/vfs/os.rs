//! The real filesystem, through `std` only.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::Path;

use super::{FileLock, ReadableFile, Vfs, WritableFile};

/// The operating system's filesystem.
#[derive(Debug, Default, Clone, Copy)]
pub struct OsFs;

impl Vfs for OsFs {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Box::new(OsWritable(file)))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>> {
        Ok(Box::new(positional::OsReadable::new(File::open(path)?)))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        fs::read_dir(dir)?.map(|e| Ok(e?.file_name())).collect()
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        sync_dir(dir)
    }

    fn lock(&self, path: &Path) -> io::Result<Box<dyn FileLock>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(Box::new(OsLock { _file: file })),
            Err(TryLockError::WouldBlock) => Err(io::ErrorKind::WouldBlock.into()),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
}

struct OsWritable(File);

impl WritableFile for OsWritable {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        // The file was created empty and only this handle writes to it, so the
        // cursor is always at the end.
        self.0.write_all(data)
    }

    fn sync(&mut self) -> io::Result<()> {
        // F_FULLFSYNC on Apple systems, FlushFileBuffers on Windows.
        self.0.sync_all()
    }
}

/// The lock belongs to the open file, so closing the file releases it.
struct OsLock {
    _file: File,
}

impl FileLock for OsLock {}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    // Path::parent() of a bare file name is "", which means the current dir.
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    File::open(dir)?.sync_all()
}

/// Windows has no supported way to flush a directory. NTFS journals metadata,
/// so a crash cannot tear a rename, but it may undo the most recent ones.
#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
mod positional {
    use super::*;
    use std::os::unix::fs::FileExt;

    pub struct OsReadable(File);

    impl OsReadable {
        pub fn new(file: File) -> Self {
            Self(file)
        }
    }

    impl ReadableFile for OsReadable {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
            self.0.read_exact_at(buf, offset)
        }

        fn len(&self) -> io::Result<u64> {
            Ok(self.0.metadata()?.len())
        }
    }
}

#[cfg(windows)]
mod positional {
    use super::*;
    use std::os::windows::fs::FileExt;

    pub struct OsReadable(File);

    impl OsReadable {
        pub fn new(file: File) -> Self {
            Self(file)
        }
    }

    impl ReadableFile for OsReadable {
        fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
            // seek_read moves the shared cursor, but every call passes its own
            // offset, so concurrent reads do not disturb each other.
            while !buf.is_empty() {
                match self.0.seek_read(buf, offset) {
                    Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                    Ok(n) => {
                        buf = &mut buf[n..];
                        offset += n as u64;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        }

        fn len(&self) -> io::Result<u64> {
            Ok(self.0.metadata()?.len())
        }
    }
}

/// Everything else (WASI, for example): seek and read under a mutex.
#[cfg(not(any(unix, windows)))]
mod positional {
    use super::*;
    use std::io::{Read, Seek, SeekFrom};
    use std::sync::{Mutex, PoisonError};

    pub struct OsReadable(Mutex<File>);

    impl OsReadable {
        pub fn new(file: File) -> Self {
            Self(Mutex::new(file))
        }
    }

    impl ReadableFile for OsReadable {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
            // Each read seeks first, so a poisoned lock leaves nothing stale.
            let mut file = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(buf)
        }

        fn len(&self) -> io::Result<u64> {
            let file = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(file.metadata()?.len())
        }
    }
}
