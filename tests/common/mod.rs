#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use dorradb::vfs::SimFs;
use dorradb::{Db, Options, Result};

pub type Map = BTreeMap<Vec<u8>, Vec<u8>>;

/// Sizes so small that a few dozen writes reach L2 and beyond.
pub fn tiny() -> Options {
    Options {
        memtable_bytes: 1200,
        block_bytes: 64,
        table_bytes: 300,
        l1_bytes: 1500,
        l0_compact_tables: 3,
        l0_stall_tables: 6,
        block_cache_bytes: 16 << 10,
        max_open_tables: 3,
        ..Options::default()
    }
}

pub fn open(fs: &SimFs, opts: Options) -> Result<Db> {
    Db::open_with(Path::new("/data/db"), opts, Arc::new(fs.clone()))
}

pub fn contents(db: &Db) -> Map {
    db.begin_read().iter().map(Result::unwrap).collect()
}

/// Small deterministic random number generator.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}
