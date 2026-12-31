# DorraDB

An embedded key-value store in Rust with ACID transactions, built as a log-structured merge tree (LSM tree). It follows the design in the storage and transaction chapters of *Designing Data-Intensive Applications*.

- Atomic, durable transactions, with one writer at a time
- Snapshot reads that never block writes
- Ordered range and prefix scans
- Leveled compaction, Bloom filters, a block cache and checksums on everything
- Runs wherever Rust's standard library has files, with CI on Linux, macOS and Windows

**Outside pull requests are not accepted.** [Issues](https://github.com/valtterisa/dorradb/issues) are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

The earlier Go version is at the `go-final` tag. Its database files can't be opened by this version.

## Use it

```toml
[dependencies]
dorradb = { git = "https://github.com/valtterisa/dorradb" }
```

```rust
use dorradb::{Db, Options};

let db = Db::open("app.dorradb", Options::default())?;
db.set("user:1", "Ada")?;
let name = db.get("user:1")?; // Option<Vec<u8>>

let mut tx = db.begin_write()?;
tx.set("user:2", "Grace")?;
tx.delete("user:1")?;
tx.commit()?; // both or neither; dropping it discards the writes

let snapshot = db.begin_read();
for pair in snapshot.prefix("user:") {
    let (key, value) = pair?;
}
```

Good to know:

- **Snapshots:** a transaction sees the database as it was when it began, plus its own writes.
- **Writers wait for each other.** A thread that holds a `WriteTx` deadlocks if it also calls `db.set` or opens another one.
- **Old snapshots keep old files.** A long-lived `ReadTx` stops the tables it can see from being deleted.
- **Failed writes stick.** After a failed disk write or sync, writes return `Error::Fatal` until you reopen the database. Reads keep working.
- **Limits:** keys are 1 to 1024 bytes and values up to 4 MiB. One process can have the database open at a time.

## How it works

```text
          commit
            │
   1. append and fsync ──►  write-ahead log     (disk)
            │
   2. insert ───────────►  memtable, 64 MiB     (RAM)
                                │ full: flush
                                ▼
                            L0  tables may overlap
                                │ 4 tables: compact
                                ▼
                            L1  256 MiB, no overlap
                                │ over its size: compact
                                ▼
                            L2  2.5 GiB, then 10x per level
```

- **Write:** a transaction is one checksummed record in the log. Once that is synced, it goes into the memtable and the commit returns. When several threads call `set` or `delete` at once, they share one record and one sync.
- **Flush:** a full memtable is written in the background as a sorted table, and its log is deleted.
- **Compaction:** merges tables into the next level, dropping overwritten values and delete markers that hide nothing.
- **Read:** checks the memtable, then L0 from the newest table, then at most one table per level. Bloom filters skip about 99% of the tables that don't have the key.
- **Recovery:** replays the log into a memtable and flushes it. A torn record at the very end is a commit that was never acknowledged, so it is dropped. Damage anywhere else is reported as `Error::Corrupt`.

The database is a directory:

| File | Contents |
|---|---|
| `MANIFEST` | The live tables and logs. Replaced atomically on each change |
| `000007.wal` | Write-ahead log, one per memtable |
| `000005.sst` | Sorted table |
| `LOCK` | Held while the database is open |

The formats are described at the top of `src/wal.rs`, `src/sstable/mod.rs` and `src/manifest.rs`.

### See it run

```bash
cargo run --release -- viz
```

This runs the real engine on a simulated disk, slowed down so you can follow each write through the log, memtable and levels, step by step. You can also cut the power and watch it recover. Opening `viz/index.html` directly shows a JavaScript model of the same design.

## Options

Sizes and L0 limits default to the same values as in RocksDB. To use less memory, lower `memtable_bytes` and `table_bytes` to a few megabytes and set `l1_bytes` to four times that.

| Field | Default | Meaning |
|---|---|---|
| `sync` | `true` | Fsync the log on every commit. When off, a power cut can lose the latest commits |
| `memtable_bytes` | 64 MiB | Memtable size that triggers a flush. Memory use can reach twice this |
| `block_cache_bytes` | 32 MiB | Memory for recently read blocks |
| `block_bytes` | 4 KiB | Unit of disk reads |
| `table_bytes` | 64 MiB | Size of the tables compaction writes |
| `l0_compact_tables` | 4 | L0 tables that trigger compaction |
| `l0_slowdown_tables` | 20 | L0 tables at which writes slow to 16 MiB/s |
| `l0_stall_tables` | 36 | L0 tables at which writes stop |
| `l1_bytes` | 256 MiB | Size of L1 |
| `max_open_tables` | 128 | Table files open at once |
| `listener` | none | Called at each step the engine takes |

## Command line

```bash
cargo install --path .

dorradb set name Ada      # '-' as the value reads stdin
dorradb get name          # exit code 2 if missing
dorradb delete name
dorradb scan user:        # keys and values in order
dorradb status            # sizes and counters; --json for scripts
dorradb verify            # reads everything and checks it
dorradb                   # interactive shell
```

The database is `./app.dorradb` unless you pass `--db PATH` or set `DORRADB_PATH`.

## Tests

```bash
cargo test
node --test viz/model.test.js
```

- `tests/crash.rs` runs a workload on a simulated disk and breaks it at every I/O operation, by power cut and by I/O error. It then checks that every acknowledged commit survived.
- `tests/model.rs` compares random operations with a `BTreeMap`.
- `tests/db.rs` covers the public API on the real filesystem.
- `tests/vfs.rs` tests both filesystems against the same rules.

## Benchmarks

Against RocksDB 11.8 with its default sizes on both sides: 3 million keys, 331 MiB of data, 64 MiB memtable, 32 MiB block cache, no compression. Median of 3 rounds on an Apple M1.

| | DorraDB | RocksDB |
|---|---:|---:|
| Write, random | 350,425/s | 337,605/s |
| Overwrite, random | 304,445/s | 304,872/s |
| Synced write, 1 thread | 266/s | 262/s |
| Synced write, 8 threads | 1,125/s | 1,084/s |
| Read | 342,510/s | 234,635/s |
| Read, missing key | 3,087,030/s | 1,484,429/s |
| Read, 4 threads | 1,307,207/s | 817,428/s |
| Read, 4 threads, during writes | 691,196/s | 547,708/s |
| Scan of 100 pairs | 44,534/s | 24,377/s |
| Write amplification (lower is better) | 4.20x | 3.22x |
| Space amplification (lower is better) | 1.56x | 1.44x |

DorraDB reads faster and writes about as fast, but it writes more to disk for the same data. With a 4 MiB memtable, RocksDB is about 25% faster at unsynced writes.

This is one machine and one kind of workload, and all the data fits in the operating system's file cache. RocksDB also does far more than this benchmark shows. See [bench/README.md](bench/README.md) for the setup and how to run it.

## Not included

SQL, concurrent write transactions, reverse scans and compression.

## License

[MIT](LICENSE)
