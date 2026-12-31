# DorraDB against RocksDB

This is a separate crate, so that DorraDB itself never needs RocksDB, which is written in C++. The first build compiles RocksDB and takes several minutes.

```bash
cd bench
cargo run --release                        # 3 million keys, 3 rounds
cargo run --release -- --keys 1000000 --memtable-mib 4
cargo run --release -- --dorradb-only
```

## On macOS

RocksDB only forces writes through the disk's own cache if it is built for it, while Rust always does. Without this flag, RocksDB's synced writes look far faster than they are:

```bash
export CXXFLAGS="-DHAVE_FULLFSYNC=1"
```

If the build can't find `libclang`:

```bash
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
export DYLD_FALLBACK_LIBRARY_PATH=$LIBCLANG_PATH
```

## What is the same for both

- 16-byte keys and 100-byte random values
RocksDB's defaults:

- 64 MiB memtable, plus one more being flushed
- 32 MiB block cache, 4 KiB blocks
- Leveled compaction, 64 MiB tables, 256 MiB L1, 10x per level. `--memtable-mib` scales the tables and L1 along with the memtable
- L0 compaction at 4 tables, writes slow down at 20 and stop at 36

Changed from RocksDB's defaults, to match what DorraDB does:

- 10 Bloom filter bits per key
- No compression
- Fixed level sizes (`level_compaction_dynamic_level_bytes` off)
- At most 128 open files

## Reading the results

- Each engine runs in its own process, one after the other. The table shows the median of the rounds.
- Only the "synced" rows wait for the disk. The others test the engine and the operating system.
- The data fits in the operating system's file cache, so a "disk read" here is mostly a copy from memory. On a data set larger than RAM, both would be slower and closer together.
- Write amplification is bytes written to files per byte of user data. Space amplification is the size on disk per byte of live data, logs included.
- DorraDB counts more memory per entry toward its memtable, so its flushes are smaller.
