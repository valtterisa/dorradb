//! DorraDB against RocksDB, with the same settings on both. See README.md.
//!
//! Each engine runs in its own process, one at a time, for several rounds. The
//! table shows medians.

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

const MIB: usize = 1 << 20;
const CACHE: usize = 32 * MIB;
const L0_COMPACT: usize = 4;
const L0_SLOWDOWN: usize = 20;
const L0_STALL: usize = 36;
const MAX_OPEN: usize = 128;
const VALUE_LEN: usize = 100;
const KEY_LEN: usize = 16;

/// What the workloads need. `sync` is fixed when opening.
trait Engine: Sync {
    fn set(&self, key: &[u8], value: &[u8]);
    fn get(&self, key: &[u8]) -> bool;
    /// Reads up to `limit` pairs from `start` on; returns how many.
    fn scan(&self, start: &[u8], limit: usize) -> usize;
    /// Waits for flushes and compaction to finish.
    fn settle(&self);
    /// Bytes written to the log, by flushes and by compaction.
    fn written(&self) -> u64;
}

struct Dorra(dorradb::Db);

impl Dorra {
    fn open(path: &Path, sync: bool, memtable: usize) -> Self {
        let opts = dorradb::Options {
            sync,
            memtable_bytes: memtable,
            block_cache_bytes: CACHE,
            block_bytes: 4 << 10,
            table_bytes: memtable as u64,
            l0_compact_tables: L0_COMPACT,
            l0_slowdown_tables: L0_SLOWDOWN,
            l0_stall_tables: L0_STALL,
            l1_bytes: 4 * memtable as u64,
            max_open_tables: MAX_OPEN,
            ..Default::default()
        };
        Self(dorradb::Db::open(path, opts).unwrap())
    }
}

impl Engine for Dorra {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.0.set(key, value).unwrap();
    }
    fn get(&self, key: &[u8]) -> bool {
        black_box(self.0.get(key).unwrap()).is_some()
    }
    fn scan(&self, start: &[u8], limit: usize) -> usize {
        let tx = self.0.begin_read();
        let pairs = tx.range(start..).take(limit);
        pairs.map(|kv| black_box(kv.unwrap())).count()
    }
    fn settle(&self) {
        self.0.compact().unwrap();
    }
    fn written(&self) -> u64 {
        let s = self.0.stats();
        s.wal_bytes + s.flushed_bytes + s.compacted_bytes
    }
}

struct Rocks {
    db: rocksdb::DB,
    opts: rocksdb::Options,
    sync: bool,
}

impl Rocks {
    fn open(path: &Path, sync: bool, memtable: usize) -> Self {
        let mut table = rocksdb::BlockBasedOptions::default();
        table.set_block_size(4 << 10);
        table.set_block_cache(&rocksdb::Cache::new_lru_cache(CACHE));
        table.set_bloom_filter(10.0, false);

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        opts.set_block_based_table_factory(&table);
        opts.set_compression_type(rocksdb::DBCompressionType::None);
        opts.set_write_buffer_size(memtable);
        opts.set_max_write_buffer_number(2);
        opts.set_target_file_size_base(memtable as u64);
        opts.set_max_bytes_for_level_base(4 * memtable as u64);
        opts.set_max_bytes_for_level_multiplier(10.0);
        opts.set_level_compaction_dynamic_level_bytes(false);
        opts.set_level_zero_file_num_compaction_trigger(L0_COMPACT as i32);
        opts.set_level_zero_slowdown_writes_trigger(L0_SLOWDOWN as i32);
        opts.set_level_zero_stop_writes_trigger(L0_STALL as i32);
        opts.set_max_open_files(MAX_OPEN as i32);
        opts.set_max_background_jobs(2);
        opts.enable_statistics();
        opts.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptHistogramOrTimers);
        let db = rocksdb::DB::open(&opts, path).unwrap();
        Self { db, opts, sync }
    }
}

impl Engine for Rocks {
    fn set(&self, key: &[u8], value: &[u8]) {
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(self.sync);
        self.db.put_opt(key, value, &opts).unwrap();
    }
    fn get(&self, key: &[u8]) -> bool {
        black_box(self.db.get(key).unwrap()).is_some()
    }
    fn scan(&self, start: &[u8], limit: usize) -> usize {
        let mode = rocksdb::IteratorMode::From(start, rocksdb::Direction::Forward);
        let pairs = self.db.iterator(mode).take(limit);
        pairs.map(|kv| black_box(kv.unwrap())).count()
    }
    fn settle(&self) {
        self.db.flush().unwrap();
        let opts = rocksdb::WaitForCompactOptions::default();
        self.db.wait_for_compact(&opts).unwrap();
    }
    fn written(&self) -> u64 {
        use rocksdb::statistics::Ticker;
        ["wal.bytes", "flush.write.bytes", "compact.write.bytes"]
            .map(|name| format!("rocksdb.{name}").parse::<Ticker>().unwrap())
            .map(|t| self.opts.get_ticker_count(t))
            .iter()
            .sum()
    }
}

fn open(engine: &str, path: &Path, sync: bool, memtable: usize) -> Box<dyn Engine> {
    match engine {
        "dorradb" => Box::new(Dorra::open(path, sync, memtable)),
        "rocksdb" => Box::new(Rocks::open(path, sync, memtable)),
        _ => panic!("unknown engine {engine}"),
    }
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn value(&mut self) -> [u8; VALUE_LEN] {
        let mut out = [0; VALUE_LEN];
        for chunk in out.chunks_mut(8) {
            chunk.copy_from_slice(&self.next().to_le_bytes()[..chunk.len()]);
        }
        out
    }
}

/// Stored keys are even numbers, so odd ones are missing but still in range.
fn key(i: u64) -> [u8; KEY_LEN] {
    let mut out = [b'0'; KEY_LEN];
    let mut n = i;
    for b in out.iter_mut().rev() {
        *b = b'0' + (n % 10) as u8;
        n /= 10;
    }
    out
}

/// Prints `name <tab> ops/s <tab> p50 us <tab> p99 us` for the parent process.
fn report(name: &str, elapsed: Duration, mut nanos: Vec<u32>) {
    nanos.sort_unstable();
    let at = |q: f64| nanos[((nanos.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
    let rate = nanos.len() as f64 / elapsed.as_secs_f64();
    println!("{name}\t{rate}\t{}\t{}", at(0.5), at(0.99));
}

fn measure(name: &str, n: u64, mut op: impl FnMut(u64)) {
    let mut nanos = Vec::with_capacity(n as usize);
    let start = Instant::now();
    for i in 0..n {
        let t = Instant::now();
        op(i);
        nanos.push(t.elapsed().as_nanos().min(u32::MAX as u128) as u32);
    }
    report(name, start.elapsed(), nanos);
}

/// Splits `n` operations over `threads`.
fn measure_parallel(name: &str, threads: u64, n: u64, op: impl Fn(&mut Rng) + Sync) {
    let start = Instant::now();
    let nanos = thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|t| {
                let op = &op;
                s.spawn(move || {
                    let mut rng = Rng(t + 100);
                    let mut nanos = Vec::with_capacity((n / threads) as usize);
                    for _ in 0..n / threads {
                        let t = Instant::now();
                        op(&mut rng);
                        nanos.push(t.elapsed().as_nanos().min(u32::MAX as u128) as u32);
                    }
                    nanos
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    report(name, start.elapsed(), nanos);
}

fn dir_size(path: &Path) -> u64 {
    let entries = fs::read_dir(path).unwrap();
    entries.map(|e| e.unwrap().metadata().unwrap().len()).sum()
}

/// Runs every workload on `n` keys and prints the results.
fn run(engine: &str, n: u64, memtable: usize, dir: &Path) {
    let mut rng = Rng(1);
    {
        let db = open(engine, &dir.join("seq"), false, memtable);
        measure("write, sequential", n, |i| {
            db.set(&key(i * 2), &rng.value())
        });
    }

    let path = dir.join("random");
    let db = open(engine, &path, false, memtable);
    // An odd multiplier modulo a power of two visits every slot once, so all
    // keys get written, in scattered order.
    let slots = n.next_power_of_two();
    let mut order = (0..slots)
        .map(|i| i.wrapping_mul(0x9E37_79B9) % slots)
        .filter(|k| *k < n);
    measure("write, random", n, |_| {
        db.set(&key(order.next().unwrap() * 2), &rng.value());
    });
    measure("overwrite", n, |_| {
        let k = key(rng.below(n) * 2);
        db.set(&k, &rng.value());
    });
    let start = Instant::now();
    db.settle();
    println!("settle\t{}\t0\t0", start.elapsed().as_secs_f64());
    let user = (2 * n) as f64 * (KEY_LEN + VALUE_LEN) as f64;
    println!("write amplification\t{}\t0\t0", db.written() as f64 / user);
    println!(
        "space amplification\t{}\t0\t0",
        dir_size(&path) as f64 / (user / 2.0)
    );

    let reads = 300_000;
    let read = |rng: &mut Rng| assert!(db.get(&key(rng.below(n) * 2)));
    (0..reads / 3).for_each(|_| read(&mut rng)); // warm up
    measure("read", reads, |_| read(&mut rng));
    measure("read, missing key", reads, |_| {
        assert!(!db.get(&key(rng.below(n) * 2 + 1)));
    });
    measure_parallel("read, 4 threads", 4, reads * 2, read);
    measure("scan 100 pairs", 10_000, |_| {
        let from = rng.below(n - 100) * 2;
        assert_eq!(db.scan(&key(from), 100), 100);
    });
    let start = Instant::now();
    assert_eq!(db.scan(&key(0), usize::MAX), n as usize);
    println!(
        "full scan, pairs\t{}\t0\t0",
        n as f64 / start.elapsed().as_secs_f64()
    );

    let (stop, writes) = (AtomicBool::new(false), AtomicU64::new(0));
    thread::scope(|s| {
        s.spawn(|| {
            let mut rng = Rng(9);
            while !stop.load(Ordering::Relaxed) {
                db.set(&key(rng.below(n) * 2), &rng.value());
                writes.fetch_add(1, Ordering::Relaxed);
            }
        });
        let start = Instant::now();
        measure_parallel("read, 4 threads + writer", 4, reads * 2, read);
        let rate = writes.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64();
        println!("...writes meanwhile\t{rate}\t0\t0");
        stop.store(true, Ordering::Relaxed);
    });
    drop(db);

    let db = open(engine, &dir.join("sync"), true, memtable);
    let write = |rng: &mut Rng| {
        let k = key(rng.below(n));
        db.set(&k, &rng.value());
    };
    measure("synced write", 200, |_| write(&mut rng));
    measure_parallel("synced write, 8 threads", 8, 800, write);
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if let [child, engine, n, memtable, dir] = &args[..]
        && child == "--child"
    {
        run(
            engine,
            n.parse().unwrap(),
            memtable.parse().unwrap(),
            Path::new(dir),
        );
        return;
    }
    let number = |flag: &str, default: usize| -> usize {
        let at = args.iter().position(|a| a == flag);
        at.map_or(default, |i| args[i + 1].parse().unwrap())
    };
    let n = number("--keys", 3_000_000);
    let rounds = number("--rounds", 3);
    let memtable = number("--memtable-mib", 64) * MIB;
    let engines: &[&str] = if args.iter().any(|a| a == "--dorradb-only") {
        &["dorradb"]
    } else {
        &["dorradb", "rocksdb"]
    };

    if cfg!(target_os = "macos") {
        eprintln!(
            "macOS: build with CXXFLAGS=-DHAVE_FULLFSYNC=1 or RocksDB's synced writes skip the disk's cache."
        );
    }
    let mut names: Vec<String> = Vec::new();
    let mut results: BTreeMap<(String, &str), Vec<[f64; 3]>> = BTreeMap::new();
    for round in 0..rounds {
        for engine in engines {
            eprintln!("round {}, {engine}", round + 1);
            let dir = tempfile::tempdir().unwrap();
            let exe: PathBuf = env::current_exe().unwrap();
            let out = Command::new(exe)
                .args(["--child", engine, &*n.to_string(), &*memtable.to_string()])
                .arg(dir.path())
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            for line in String::from_utf8(out.stdout).unwrap().lines() {
                let mut fields = line.split('\t');
                let name = fields.next().unwrap().to_string();
                let v: Vec<f64> = fields.map(|f| f.parse().unwrap()).collect();
                if !names.contains(&name) {
                    names.push(name.clone());
                }
                results
                    .entry((name, engine))
                    .or_default()
                    .push([v[0], v[1], v[2]]);
            }
        }
    }

    println!(
        "{n} keys, {} MiB of data, {} MiB memtable, {} MiB block cache, {rounds} rounds\n",
        n * (KEY_LEN + VALUE_LEN) / MIB,
        memtable / MIB,
        CACHE / MIB
    );
    println!(
        "| | {} |",
        engines
            .iter()
            .map(|e| format!("{e} | p50 / p99 µs"))
            .collect::<Vec<_>>()
            .join(" | ")
    );
    println!("|---|{}", "---:|---:|".repeat(engines.len()));
    for name in names {
        print!("| {name} |");
        for engine in engines {
            let runs = &results[&(name.clone(), *engine)];
            let median = |i: usize| {
                let mut v: Vec<f64> = runs.iter().map(|r| r[i]).collect();
                v.sort_by(f64::total_cmp);
                v[v.len() / 2]
            };
            let value = median(0);
            let text = match &*name {
                "settle" => format!("{value:.2} s"),
                _ if name.ends_with("amplification") => format!("{value:.2}x"),
                _ => format!("{value:.0}/s"),
            };
            let latency = match median(2) {
                0.0 => String::new(),
                p99 => format!("{:.1} / {p99:.1}", median(1)),
            };
            print!(" {text} | {latency} |");
        }
        println!();
    }
}
