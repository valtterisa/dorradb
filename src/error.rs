use std::{fmt, io};

pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong. A missing key is not an error: reads return
/// `None` for it.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The key is empty.
    InvalidKey,
    /// The key, value or whole transaction is over the size limit.
    TooLarge,
    /// Another process, or another `Db` in this one, has the database open.
    Locked,
    /// Data on disk failed a check. The text says what and where.
    Corrupt(String),
    /// The files were written by a version this build can't read.
    UnsupportedVersion(String),
    /// An earlier write or background job failed, so writes are disabled.
    /// Reopen the database to recover from the write-ahead log.
    Fatal(String),
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidKey => write!(f, "key is empty"),
            Error::TooLarge => write!(f, "key, value or transaction is too large"),
            Error::Locked => write!(f, "database is already open elsewhere"),
            Error::Corrupt(what) => write!(f, "corrupt data: {what}"),
            Error::UnsupportedVersion(what) => write!(f, "unsupported format: {what}"),
            Error::Fatal(why) => write!(f, "writes disabled until reopen: {why}"),
            Error::Io(e) => write!(f, "I/O error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

pub(crate) fn corrupt<T>(what: impl Into<String>) -> Result<T> {
    Err(Error::Corrupt(what.into()))
}
