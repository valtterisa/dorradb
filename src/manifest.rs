//! The list of live files. It is the single source of truth: a table that the
//! manifest doesn't name does not exist, whatever is on disk.
//!
//! ```text
//! magic[8] | version u32 | next_file u64 | last_seq u64 | oldest_wal u64
//! | level_count u32 | (table_count u32 | table*)* | crc u32
//! table: id u64 | size u64 | first_len u16 | first | last_len u16 | last
//! ```
//!
//! Each change writes a complete new manifest and renames it over the old one,
//! which readers of the file see as a single step.

use std::io::ErrorKind;
use std::path::Path;

use crate::error::{Error, Result, corrupt};
use crate::slice::Reader;
use crate::sstable::TableMeta;
use crate::vfs::Vfs;

const MAGIC: &[u8; 8] = b"DORRAMAN";
const VERSION: u32 = 1;
const NAME: &str = "MANIFEST";
const TEMP_NAME: &str = "MANIFEST.tmp";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// No file with this number or higher has been used.
    pub next_file: u64,
    /// The last commit stored in the tables. Later ones are in the logs.
    pub last_seq: u64,
    /// Logs with a lower number are fully covered by the tables.
    pub oldest_wal: u64,
    pub levels: Vec<Vec<TableMeta>>,
}

impl Manifest {
    fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.next_file.to_le_bytes());
        out.extend(self.last_seq.to_le_bytes());
        out.extend(self.oldest_wal.to_le_bytes());
        out.extend((self.levels.len() as u32).to_le_bytes());
        for level in &self.levels {
            out.extend((level.len() as u32).to_le_bytes());
            for t in level {
                out.extend(t.id.to_le_bytes());
                out.extend(t.size.to_le_bytes());
                for key in [&t.first, &t.last] {
                    out.extend((key.len() as u16).to_le_bytes());
                    out.extend(key);
                }
            }
        }
        out.extend(crc32fast::hash(&out).to_le_bytes());
        out
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let Some((body, crc)) = data.split_last_chunk::<4>() else {
            return corrupt("manifest: too short");
        };
        if !body.starts_with(MAGIC) || crc32fast::hash(body).to_le_bytes() != *crc {
            return corrupt("manifest: bad checksum");
        }
        let mut r = Reader(&body[MAGIC.len()..]);
        let version = r.u32();
        if version != Some(VERSION) {
            return Err(Error::UnsupportedVersion(format!("manifest: {version:?}")));
        }
        match Self::decode_body(&mut r) {
            Some(m) if r.0.is_empty() => Ok(m),
            _ => corrupt("manifest: bad layout"),
        }
    }

    fn decode_body(r: &mut Reader) -> Option<Self> {
        let (next_file, last_seq, oldest_wal) = (r.u64()?, r.u64()?, r.u64()?);
        let mut levels = Vec::new();
        for _ in 0..r.u32()? {
            let mut level = Vec::new();
            for _ in 0..r.u32()? {
                let (id, size) = (r.u64()?, r.u64()?);
                let mut key = || {
                    let len = r.u16()? as usize;
                    r.take(len).map(<[u8]>::to_vec)
                };
                let (first, last) = (key()?, key()?);
                level.push(TableMeta {
                    id,
                    size,
                    first,
                    last,
                });
            }
            levels.push(level);
        }
        Some(Self {
            next_file,
            last_seq,
            oldest_wal,
            levels,
        })
    }

    /// `None` if the database has never been created.
    pub fn load(vfs: &dyn Vfs, dir: &Path) -> Result<Option<Self>> {
        let file = match vfs.open(&dir.join(NAME)) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            file => file?,
        };
        let mut data = vec![0; file.len()? as usize];
        file.read_exact_at(&mut data, 0)?;
        Self::decode(&data).map(Some)
    }

    /// Durably replaces the manifest on disk. The files it names must already
    /// be synced. Their directory entries needn't be: the one directory sync
    /// here covers them, and filesystems make changes to a directory durable in
    /// the order they were made, so the new manifest can't appear before them.
    pub fn store(&self, vfs: &dyn Vfs, dir: &Path) -> Result<()> {
        let temp = dir.join(TEMP_NAME);
        match vfs.remove(&temp) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut file = vfs.create(&temp)?;
        file.append(&self.encode())?;
        file.sync()?;
        drop(file);
        vfs.rename(&temp, &dir.join(NAME))?;
        vfs.sync_dir(dir)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_damage() {
        let table = |id| TableMeta {
            id,
            size: 99,
            first: b"a".to_vec(),
            last: vec![7; 1024],
        };
        let m = Manifest {
            next_file: 9,
            last_seq: 1 << 40,
            oldest_wal: 3,
            levels: vec![vec![table(1), table(2)], vec![], vec![table(5)]],
        };
        let data = m.encode();
        assert_eq!(Manifest::decode(&data).unwrap(), m);
        for at in 0..data.len() {
            let mut bad = data.clone();
            bad[at] ^= 4;
            assert!(Manifest::decode(&bad).is_err(), "byte {at}");
            assert!(Manifest::decode(&data[..at]).is_err(), "cut {at}");
        }
    }
}
