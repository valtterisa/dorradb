//! The engine: opening and recovery, the write path, and background work.
//!
//! Locks, in the order they may be taken: `writer`, `next_wal`, `tables`, `bg`,
//! `state`. Nothing else is locked while holding `queue`.

use std::collections::VecDeque;
use std::io::ErrorKind;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::cache::{BlockCache, TableFiles};
use crate::error::{Error, Result, corrupt};
use crate::event::{Event, Item, TableContents};
use crate::iter::{Merge, Source};
use crate::manifest::Manifest;
use crate::memtable::Memtable;
use crate::options::Options;
use crate::slice::{Entry, Slice};
use crate::sstable::{Table, TableBuilder};
use crate::tx::{ReadTx, Snapshot, WriteTx};
use crate::version::{Compaction, LEVELS, Version, level_bytes, level_iter};
use crate::vfs::{FileLock, OsFs, Vfs, WritableFile};
use crate::wal;

pub const MAX_KEY_LEN: usize = 1024;
pub const MAX_VALUE_LEN: usize = 4 << 20;

/// Memtables waiting to be flushed before writes have to wait too.
const MAX_FROZEN: usize = 1;

/// Write speed when L0 has reached `l0_slowdown_tables`.
const SLOW_BYTES_PER_SEC: usize = 16 << 20;

/// Stop adding waiting writes to a shared commit at this size.
const MAX_BATCH_BYTES: usize = 1 << 20;

pub(crate) fn check_key(key: &[u8]) -> Result<()> {
    match key.len() {
        0 => Err(Error::InvalidKey),
        1..=MAX_KEY_LEN => Ok(()),
        _ => Err(Error::TooLarge),
    }
}

pub(crate) fn check_value(value: &[u8]) -> Result<()> {
    if value.len() > MAX_VALUE_LEN {
        return Err(Error::TooLarge);
    }
    Ok(())
}

/// An open database. All methods can be called from any number of threads.
///
/// Dropping it stops background work and unlocks the directory. Use
/// [`close`](Db::close) instead to learn about errors.
pub struct Db {
    // Dropped in this order: tables close before the lock is released.
    inner: Arc<Inner>,
    threads: Vec<JoinHandle<()>>,
    _lock: Box<dyn FileLock>,
}

/// Where the data currently is. Replaced as a whole when that changes.
pub(crate) struct State {
    pub mem: Arc<Memtable>,
    /// Oldest first.
    pub frozen: Vec<Arc<Memtable>>,
    pub version: Arc<Version>,
}

struct Inner {
    dir: PathBuf,
    vfs: Arc<dyn Vfs>,
    opts: Options,
    files: Arc<TableFiles>,
    cache: Arc<BlockCache>,
    next_file: AtomicU64,

    writer: Mutex<Writer>,
    queue: Mutex<Queue>,
    queue_changed: Condvar,
    /// An empty log made in advance, so that writers needn't wait for one.
    next_wal: Mutex<Option<(u64, Box<dyn WritableFile>)>>,
    /// Held while the set of live tables changes. Contains the manifest's
    /// `last_seq` and `oldest_wal`.
    tables: Mutex<(u64, u64)>,
    state: RwLock<Arc<State>>,
    /// The last commit that new readers can see.
    visible: AtomicU64,

    /// Number of background jobs running. Also the lock that goes with `changed`.
    bg: Mutex<usize>,
    changed: Condvar,
    stop: AtomicBool,
    fatal: OnceLock<String>,
    counters: Counters,
}

#[derive(Default)]
struct Counters {
    user_bytes: AtomicU64,
    wal_bytes: AtomicU64,
    flushed_bytes: AtomicU64,
    compacted_bytes: AtomicU64,
    stalls: AtomicU64,
}

fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

/// The state behind the single-writer lock.
pub(crate) struct Writer {
    wal: Box<dyn WritableFile>,
    seq: u64,
    /// Bytes written while slowed down that haven't been waited for yet.
    owed: usize,
    /// Logs of frozen memtables that still need syncing if the database is
    /// closed before they are flushed. Only used when commits aren't synced.
    unsynced: Vec<(u64, Box<dyn WritableFile>)>,
}

/// Single writes that are waiting for a leader to commit them.
#[derive(Default)]
struct Queue {
    requests: VecDeque<Request>,
    has_leader: bool,
}

/// Steps down when dropped, even if the leader panics, so nobody waits forever.
struct Leader<'a>(&'a Inner);

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        if let Ok(mut queue) = self.0.queue.lock() {
            queue.has_leader = false;
        }
        self.0.queue_changed.notify_all();
    }
}

struct Request {
    key: Slice,
    value: Option<Slice>,
    done: Arc<OnceLock<std::result::Result<(), String>>>,
}

/// A snapshot of sizes and counters. Byte counters start at zero on each open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stats {
    /// Number of the last visible commit.
    pub sequence: u64,
    pub memtable_entries: usize,
    pub memtable_bytes: usize,
    pub frozen_memtables: usize,
    pub levels: Vec<LevelStats>,
    /// Entries in tables that aren't delete markers. Counts a key once per
    /// level that has a version of it, so it can exceed the number of keys.
    pub table_entries: u64,
    pub tombstones: u64,
    /// Keys and values passed to committed writes.
    pub user_bytes: u64,
    pub wal_bytes: u64,
    pub flushed_bytes: u64,
    pub compacted_bytes: u64,
    /// Commits that had to wait for flushes or compaction.
    pub stalls: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LevelStats {
    pub tables: usize,
    pub bytes: u64,
}

impl Stats {
    /// Bytes in all tables.
    pub fn table_bytes(&self) -> u64 {
        self.levels.iter().map(|l| l.bytes).sum()
    }

    /// Bytes written to disk for each byte of user data, log included.
    pub fn write_amplification(&self) -> f64 {
        let written = self.wal_bytes + self.flushed_bytes + self.compacted_bytes;
        written as f64 / self.user_bytes.max(1) as f64
    }
}

impl Db {
    /// Opens the database in directory `path`, creating it if needed.
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        Self::open_with(path, opts, Arc::new(OsFs))
    }

    /// Like [`open`](Db::open), on a filesystem other than the OS one.
    pub fn open_with(path: impl AsRef<Path>, opts: Options, vfs: Arc<dyn Vfs>) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
        refuse_old_format(&*vfs, &dir)?;
        vfs.create_dir_all(&dir)?;
        let lock = vfs.lock(&dir.join("LOCK")).map_err(|e| match e.kind() {
            ErrorKind::WouldBlock => Error::Locked,
            _ => e.into(),
        })?;
        let inner = Arc::new(recover(dir, opts.normalized(), vfs)?);

        let mut db = Db {
            inner,
            threads: Vec::new(),
            _lock: lock,
        };
        // Separate threads, so that a long compaction can't hold up a flush.
        for (name, work) in [
            (
                "dorradb-flush",
                Inner::flush_loop as fn(&Inner) -> Result<()>,
            ),
            ("dorradb-compact", Inner::compact_loop),
        ] {
            let inner = db.inner.clone();
            let thread =
                thread::Builder::new().name(name.into()).spawn(move || {
                    match catch_unwind(AssertUnwindSafe(|| work(&inner))) {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => inner.fail(format!("{name}: {e}")),
                        Err(_) => inner.fail(format!("{name}: panicked")),
                    }
                })?;
            db.threads.push(thread);
        }
        Ok(db)
    }

    pub fn begin_read(&self) -> ReadTx<'_> {
        ReadTx {
            snapshot: self.inner.snapshot(),
            _db: self,
        }
    }

    /// Starts a write transaction, waiting for any other one to end.
    pub fn begin_write(&self) -> Result<WriteTx<'_>> {
        let writer = self.inner.lock_writer()?;
        Ok(WriteTx {
            snapshot: self.inner.snapshot(),
            db: self,
            writer,
            buffer: Default::default(),
        })
    }

    /// Reads one key as of now.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.begin_read().get(key)
    }

    pub fn contains(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        self.begin_read().contains(key)
    }

    /// Sets one key in its own transaction. See [`WriteTx::commit`].
    pub fn set(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let (key, value) = (key.as_ref(), value.as_ref());
        check_key(key)?;
        check_value(value)?;
        self.inner.write_one(key, Some(value))
    }

    /// Deletes one key in its own transaction. A missing key is not an error.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        check_key(key.as_ref())?;
        self.inner.write_one(key.as_ref(), None)
    }

    pub(crate) fn commit<'a>(
        &self,
        writer: &mut Writer,
        writes: impl ExactSizeIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
    ) -> Result<()> {
        self.inner.commit(writer, writes)
    }

    /// Flushes the memtable and waits until no background work is left. Never
    /// needed for correctness; useful before measuring or copying files.
    pub fn compact(&self) -> Result<()> {
        let inner = &self.inner;
        let mut writer = inner.lock_writer()?;
        if !inner.state().mem.is_empty() {
            inner.wait_until(|s, _| s.frozen.len() < MAX_FROZEN)?;
            inner.freeze(&mut writer)?;
        }
        inner.wait_until(|s, jobs| {
            jobs == 0 && s.frozen.is_empty() && !s.version.needs_compaction(&inner.opts)
        })
    }

    /// Reads every table and checks checksums, ordering and counts.
    pub fn verify(&self) -> Result<()> {
        let state = self.inner.state();
        state.version.check()?;
        state
            .version
            .levels
            .iter()
            .flatten()
            .try_for_each(Table::verify)
    }

    pub fn stats(&self) -> Stats {
        let inner = &self.inner;
        let Snapshot { state, seq } = inner.snapshot();
        let tables = || state.version.levels.iter().flatten();
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let c = &inner.counters;
        let tombstones = tables().map(|t| t.tombstones).sum();
        Stats {
            sequence: seq,
            memtable_entries: state.mem.len(),
            memtable_bytes: state.mem.bytes(),
            frozen_memtables: state.frozen.len(),
            levels: (state.version.levels.iter())
                .map(|l| LevelStats {
                    tables: l.len(),
                    bytes: level_bytes(l),
                })
                .collect(),
            table_entries: tables().map(|t| t.entries).sum::<u64>() - tombstones,
            tombstones,
            user_bytes: load(&c.user_bytes),
            wal_bytes: load(&c.wal_bytes),
            flushed_bytes: load(&c.flushed_bytes),
            compacted_bytes: load(&c.compacted_bytes),
            stalls: load(&c.stalls),
            cache_hits: load(&inner.cache.hits),
            cache_misses: load(&inner.cache.misses),
        }
    }

    /// Stops background work and closes the database. Reports any error that
    /// disabled writes. What is still in memory is safe in the log.
    pub fn close(mut self) -> Result<()> {
        self.stop_threads();
        self.inner.check_fatal()?;
        if !self.inner.opts.sync {
            let mut writer = self.inner.lock_writer()?;
            for (_, log) in &mut writer.unsynced {
                log.sync()?;
            }
            writer.wal.sync()?;
        }
        Ok(())
    }

    fn stop_threads(&mut self) {
        self.inner.stop.store(true, Ordering::Relaxed);
        self.inner.notify();
        for t in self.threads.drain(..) {
            let _ = t.join(); // panics are already caught and recorded
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.stop_threads();
    }
}

/// The Go version kept everything in a single file at the same path.
fn refuse_old_format(vfs: &dyn Vfs, path: &Path) -> Result<()> {
    let mut magic = [0; 4];
    if let Ok(file) = vfs.open(path)
        && file.read_exact_at(&mut magic, 0).is_ok()
        && &magic == b"DORA"
    {
        return Err(Error::UnsupportedVersion(format!(
            "{} is a single-file database from DorraDB 0.1 (Go)",
            path.display()
        )));
    }
    Ok(())
}

fn wal_name(id: u64) -> String {
    format!("{id:06}.wal")
}

/// Parses `000123.wal` and the like. Anything else in the directory isn't ours.
fn parse_name(name: &str) -> Option<(u64, &str)> {
    let (id, kind) = name.split_once('.')?;
    let ours = id.len() >= 6 && id.bytes().all(|b| b.is_ascii_digit());
    (ours && matches!(kind, "wal" | "sst")).then_some((id.parse().ok()?, kind))
}

/// The log can't be used until its directory has been synced too.
fn create_wal(vfs: &dyn Vfs, dir: &Path, id: u64, synced: bool) -> Result<Box<dyn WritableFile>> {
    let mut file = vfs.create(&dir.join(wal_name(id)))?;
    file.append(&wal::header(synced))?;
    file.sync()?;
    Ok(file)
}

/// Makes a new database directory itself durable.
fn sync_parents(vfs: &dyn Vfs, dir: &Path) -> Result<()> {
    use ErrorKind::{InvalidInput, PermissionDenied, ReadOnlyFilesystem, Unsupported};
    for (i, parent) in dir.ancestors().skip(1).enumerate() {
        match vfs.sync_dir(parent) {
            // Further up there may be directories we can't sync. If so, we
            // can't have created anything in them either.
            Err(e)
                if i > 0
                    && matches!(
                        e.kind(),
                        PermissionDenied | ReadOnlyFilesystem | InvalidInput | Unsupported
                    ) =>
            {
                break;
            }
            result => result?,
        }
    }
    Ok(())
}

/// Brings the directory to a clean state: every commit in tables, and one new,
/// empty log. A crash at any point in here just means starting over.
fn recover(dir: PathBuf, opts: Options, vfs: Arc<dyn Vfs>) -> Result<Inner> {
    let files = Arc::new(TableFiles::new(
        vfs.clone(),
        dir.clone(),
        opts.max_open_tables,
    ));
    let cache = Arc::new(BlockCache::new(opts.block_cache_bytes));
    let emit = |event: &dyn Fn() -> Result<Event>| -> Result<()> {
        if let Some(listener) = &opts.listener {
            listener(event()?);
        }
        Ok(())
    };

    let mut wals = Vec::new();
    let mut tables = Vec::new();
    for name in vfs.list(&dir)? {
        match name.to_str().and_then(parse_name) {
            Some((id, "wal")) => wals.push(id),
            Some((id, _)) => tables.push(id),
            None => {}
        }
    }
    wals.sort_unstable();

    let manifest = Manifest::load(&*vfs, &dir)?;
    let is_new = manifest.is_none();
    let manifest = manifest.unwrap_or(Manifest {
        next_file: 1,
        last_seq: 0,
        oldest_wal: 0,
        levels: Vec::new(),
    });
    if is_new {
        if !tables.is_empty() {
            return corrupt("MANIFEST is missing but tables exist");
        }
        sync_parents(&*vfs, &dir)?;
    }
    if manifest.levels.len() > LEVELS {
        return corrupt("manifest: too many levels");
    }

    let mut version = Version {
        levels: vec![Vec::new(); LEVELS],
    };
    for (level, metas) in manifest.levels.iter().enumerate() {
        for meta in metas {
            let table = Table::open(meta.clone(), files.clone(), cache.clone())?;
            tables.retain(|id| *id != meta.id);
            version.levels[level].push(Arc::new(table));
        }
    }
    version.check()?;
    emit(&|| {
        let read = |t: &Arc<Table>| table_contents(t);
        let levels = version.levels.iter().map(|l| l.iter().map(read).collect());
        Ok(Event::Loaded {
            levels: levels.collect::<Result<_>>()?,
        })
    })?;

    // Left behind by a crash during a flush or compaction.
    for &id in &tables {
        vfs.remove(&files.path(id))?;
    }

    let highest = wals.iter().chain(&tables).max().map_or(0, |id| id + 1);
    let mut next_file = manifest.next_file.max(highest).max(1);

    // Replay the logs, oldest first.
    let mut logs = Vec::new();
    for &id in wals.iter().filter(|id| **id >= manifest.oldest_wal) {
        let file = vfs.open(&dir.join(wal_name(id)))?;
        let mut data = vec![0; file.len()? as usize];
        file.read_exact_at(&mut data, 0)?;
        logs.push((id, data));
    }
    // A crash in here can leave empty logs after the one that has a torn tail.
    let newest = logs.iter().rposition(|(_, data)| !wal::is_empty(data));
    let mem = Memtable::new(0);
    let mut seq = manifest.last_seq;
    for (i, (id, data)) in logs.iter().enumerate() {
        let newest = newest.is_none_or(|n| i >= n);
        let replayed = wal::replay(&wal_name(*id), data, newest, seq, |entries| {
            entries.into_iter().for_each(|e| mem.insert(e));
        })?;
        seq = replayed.last;
        if !replayed.complete {
            break;
        }
    }
    drop(logs);
    if !mem.is_empty() {
        emit(&|| {
            let items = mem.iter_from(std::ops::Bound::Unbounded);
            Ok(Event::Replayed {
                items: items.map(|e| Item::from(&e)).collect(),
            })
        })?;
    }

    let mut flushed = 0;
    if !mem.is_empty() {
        let table = write_memtable(&mem, next_file, &files, &cache, &opts)?;
        next_file += 1;
        flushed = table.meta.size;
        emit(&|| {
            Ok(Event::TableWritten {
                level: 0,
                table: table_contents(&table)?,
            })
        })?;
        version.levels[0].push(table);
    }
    let wal_id = next_file;
    next_file += 1;
    let wal = create_wal(&*vfs, &dir, wal_id, opts.sync)?;

    let inner = Inner {
        dir,
        vfs,
        files,
        cache,
        next_file: AtomicU64::new(next_file),
        writer: Mutex::new(Writer {
            wal,
            seq,
            owed: 0,
            unsynced: Vec::new(),
        }),
        next_wal: Mutex::new(None),
        queue: Mutex::default(),
        queue_changed: Condvar::new(),
        tables: Mutex::new((seq, wal_id)),
        state: RwLock::new(Arc::new(State {
            mem: Arc::new(Memtable::new(wal_id)),
            frozen: Vec::new(),
            version: Arc::new(version),
        })),
        visible: AtomicU64::new(seq),
        bg: Mutex::new(0),
        changed: Condvar::new(),
        stop: AtomicBool::new(false),
        fatal: OnceLock::new(),
        counters: Counters::default(),
        opts,
    };
    add(&inner.counters.flushed_bytes, flushed);
    inner.store_manifest(&inner.state().version, seq, wal_id)?;
    for id in wals {
        inner.vfs.remove(&inner.dir.join(wal_name(id)))?;
    }
    inner.emit(|| Event::Opened { wal: wal_id });
    Ok(inner)
}

fn table_contents(table: &Arc<Table>) -> Result<TableContents> {
    let items = table.iter_from(std::ops::Bound::Unbounded, false);
    Ok(TableContents {
        id: table.meta.id,
        items: items.map(|e| Ok(Item::from(&e?))).collect::<Result<_>>()?,
    })
}

/// Writes the newest version of every key to a new table.
fn write_memtable(
    mem: &Memtable,
    id: u64,
    files: &Arc<TableFiles>,
    cache: &Arc<BlockCache>,
    opts: &Options,
) -> Result<Arc<Table>> {
    let mut builder = TableBuilder::new(files, id, opts.block_bytes)?;
    let all: Source = Box::new(mem.iter_from(std::ops::Bound::Unbounded).map(Ok));
    for entry in Merge::new([all], u64::MAX) {
        builder.add(entry?)?;
    }
    let table = Table::open(builder.finish()?, files.clone(), cache.clone())?;
    Ok(Arc::new(table))
}

impl Inner {
    fn emit(&self, event: impl FnOnce() -> Event) {
        if let Some(listener) = &self.opts.listener {
            listener(event());
        }
    }

    fn state(&self) -> Arc<State> {
        self.state.read().unwrap().clone()
    }

    /// The sequence number is read under the same lock as the state. A commit
    /// it includes can't be in a newer memtable, since swapping that in needs
    /// the lock. Nor can anything it needs be missing from the tables: flushes
    /// and compaction only drop versions that a visible commit replaced.
    fn snapshot(&self) -> Snapshot {
        let state = self.state.read().unwrap();
        Snapshot {
            seq: self.visible.load(Ordering::Acquire),
            state: state.clone(),
        }
    }

    fn update_state(&self, change: impl FnOnce(&State) -> State) {
        let mut state = self.state.write().unwrap();
        let next = Arc::new(change(&state));
        let old = std::mem::replace(&mut *state, next);
        drop(state);
        drop(old); // may delete files, so not under the lock
        self.notify();
    }

    fn notify(&self) {
        // Taking the lock means a waiter is either before its check of the
        // condition or already waiting, so it can't miss this.
        drop(self.bg.lock().unwrap());
        self.changed.notify_all();
    }

    fn check_fatal(&self) -> Result<()> {
        match self.fatal.get() {
            Some(why) => Err(Error::Fatal(why.clone())),
            None => Ok(()),
        }
    }

    /// Disables writes. Reads keep working: what they see was committed.
    fn fail(&self, why: String) {
        let _ = self.fatal.set(why);
        self.notify();
    }

    fn lock_writer(&self) -> Result<MutexGuard<'_, Writer>> {
        self.check_fatal()?;
        let writer = self
            .writer
            .lock()
            .map_err(|_| Error::Fatal("a writer panicked".into()))?;
        self.check_fatal()?;
        Ok(writer)
    }

    fn wait_until(&self, ready: impl Fn(&State, usize) -> bool) -> Result<()> {
        let mut bg = self.bg.lock().unwrap();
        loop {
            self.check_fatal()?;
            if ready(&self.state(), *bg) {
                return Ok(());
            }
            bg = self.changed.wait(bg).unwrap();
        }
    }

    fn new_file_id(&self) -> u64 {
        self.next_file.fetch_add(1, Ordering::Relaxed)
    }

    // ---- Writing ----

    /// Commits a single write. If another thread is already committing one,
    /// this one joins a queue. When the leader is done, one waiting thread
    /// becomes the next leader and commits the whole queue at once, so many
    /// threads share one sync of the log.
    fn write_one(&self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let mut queue = self.queue.lock().unwrap();
        if !queue.has_leader && queue.requests.is_empty() {
            let _leader = self.lead(queue);
            let mut writer = self.lock_writer()?;
            return self.commit(&mut writer, std::iter::once((key, value)));
        }
        let done = Arc::new(OnceLock::new());
        queue.requests.push_back(Request {
            key: key.into(),
            value: value.map(Into::into),
            done: done.clone(),
        });
        loop {
            if let Some(result) = done.get() {
                return result.clone().map_err(Error::Fatal);
            }
            if queue.has_leader {
                queue = self.queue_changed.wait(queue).unwrap();
            } else {
                let leader = self.lead(queue);
                self.commit_queue();
                drop(leader);
                queue = self.queue.lock().unwrap();
            }
        }
    }

    /// Makes this thread the leader until the returned guard is dropped.
    fn lead<'a>(&'a self, mut queue: MutexGuard<'a, Queue>) -> Leader<'a> {
        queue.has_leader = true;
        Leader(self)
    }

    /// Commits waiting requests as one transaction. They are independent, so
    /// making them atomic together is harmless, and it keeps the rule that the
    /// log never has more than one unsynced record.
    fn commit_queue(&self) {
        // Get the lock first: more requests may arrive while waiting for it.
        let writer = self.lock_writer();
        let batch: Vec<Request> = {
            let requests = &mut self.queue.lock().unwrap().requests;
            let mut bytes = 0;
            let fits = requests.iter().take_while(|r| {
                let before = bytes;
                bytes += r.key.len() + r.value.as_ref().map_or(0, |v| v.len());
                before < MAX_BATCH_BYTES
            });
            let n = fits.count();
            requests.drain(..n).collect()
        };
        let writes = batch.iter().map(|r| (&*r.key, r.value.as_deref()));
        let result = writer
            .and_then(|mut writer| self.commit(&mut writer, writes))
            .map_err(|e| e.to_string());
        for r in &batch {
            let _ = r.done.set(result.clone());
        }
    }

    fn commit<'a>(
        &self,
        writer: &mut Writer,
        writes: impl ExactSizeIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
    ) -> Result<()> {
        if writes.len() == 0 {
            return Ok(());
        }
        self.make_room(writer)?;

        let seq = writer.seq + 1;
        let (record, entries) = wal::encode(seq, writes)?;

        let state = self.state();
        let wal = state.mem.wal_id;
        // Even a partly written record makes the log unusable.
        let logged = writer.wal.append(&record).and_then(|()| {
            self.emit(|| Event::WalAppended {
                wal,
                seq,
                items: entries.iter().map(Item::from).collect(),
            });
            if self.opts.sync {
                writer.wal.sync()?;
                self.emit(|| Event::WalSynced { wal, seq });
            }
            Ok(())
        });
        if let Err(e) = logged {
            self.fail(format!("writing the log: {e}"));
            return Err(e.into());
        }

        writer.seq = seq;
        let size = |e: &Entry| e.key.len() + e.value.as_ref().map_or(0, |v| v.len());
        let user_bytes: usize = entries.iter().map(size).sum();
        add(&self.counters.user_bytes, user_bytes as u64);
        add(&self.counters.wal_bytes, record.len() as u64);
        for e in entries {
            state.mem.insert(e);
        }
        // One store publishes the whole transaction.
        self.visible.store(seq, Ordering::Release);
        self.emit(|| Event::Committed { seq });

        if state.version.levels[0].len() >= self.opts.l0_slowdown_tables {
            // Sleeping is imprecise, so save up for a few milliseconds of it.
            writer.owed += record.len();
            if writer.owed >= SLOW_BYTES_PER_SEC / 200 {
                let seconds = writer.owed as f64 / SLOW_BYTES_PER_SEC as f64;
                thread::sleep(Duration::from_secs_f64(seconds));
                writer.owed = 0;
            }
        }
        Ok(())
    }

    /// Makes sure the active memtable can take a commit.
    fn make_room(&self, writer: &mut Writer) -> Result<()> {
        self.check_fatal()?;
        let has_room = |s: &State| {
            let mem_full = s.mem.bytes() >= self.opts.memtable_bytes;
            s.version.levels[0].len() < self.opts.l0_stall_tables
                && (!mem_full || s.frozen.len() < MAX_FROZEN)
        };
        let state = self.state();
        if !has_room(&state) {
            add(&self.counters.stalls, 1);
            self.emit(|| Event::WritesStalled {
                l0_tables: state.version.levels[0].len(),
                frozen: state.frozen.len(),
            });
            self.wait_until(|s, _| has_room(s))?;
        }
        if state.mem.bytes() >= self.opts.memtable_bytes {
            self.freeze(writer)?;
        }
        Ok(())
    }

    /// Hands the active memtable to the flush thread and starts a new one.
    fn freeze(&self, writer: &mut Writer) -> Result<()> {
        let next = {
            let mut next = self.next_wal.lock().unwrap();
            next.take().map_or_else(
                || {
                    let new = self.new_wal()?;
                    self.vfs.sync_dir(&self.dir)?;
                    Ok(new)
                },
                Ok,
            )
        };
        let (id, wal) = next.inspect_err(|e: &Error| {
            self.fail(format!("starting a new log: {e}"));
        })?;
        let old = std::mem::replace(&mut writer.wal, wal);
        let state = self.state();
        let frozen = state.mem.wal_id;
        if !self.opts.sync {
            let waiting = |id: u64| state.frozen.iter().any(|m| m.wal_id == id);
            writer.unsynced.retain(|(id, _)| waiting(*id));
            writer.unsynced.push((frozen, old));
        }
        drop(state);
        self.emit(|| Event::MemtableFrozen { frozen, wal: id });
        self.update_state(|s| {
            let mut frozen = s.frozen.clone();
            frozen.push(s.mem.clone());
            State {
                mem: Arc::new(Memtable::new(id)),
                frozen,
                version: s.version.clone(),
            }
        });
        Ok(())
    }

    // ---- Background work ----

    /// Waits for `find` to return something to do and counts it as a running
    /// job, until `job_done`. `None` means stop.
    fn wait_for_job<T>(&self, mut find: impl FnMut(&State) -> Option<T>) -> Option<T> {
        let mut bg = self.bg.lock().unwrap();
        loop {
            if self.stop.load(Ordering::Relaxed) || self.fatal.get().is_some() {
                return None;
            }
            if let Some(job) = find(&self.state()) {
                *bg += 1;
                return Some(job);
            }
            bg = self.changed.wait(bg).unwrap();
        }
    }

    fn job_done(&self) {
        *self.bg.lock().unwrap() -= 1;
        self.changed.notify_all();
    }

    fn flush_loop(&self) -> Result<()> {
        while let Some(mem) = self.wait_for_job(|s| s.frozen.first().cloned()) {
            self.flush(&mem)?;
            drop(mem);
            self.job_done();
        }
        Ok(())
    }

    /// Call with `next_wal` locked. Recovery replays logs in number order, so
    /// two threads must not be able to create logs and use them the other way
    /// around.
    fn new_wal(&self) -> Result<(u64, Box<dyn WritableFile>)> {
        let id = self.new_file_id();
        let wal = create_wal(&*self.vfs, &self.dir, id, self.opts.sync)?;
        Ok((id, wal))
    }

    fn compact_loop(&self) -> Result<()> {
        while let Some(job) = self.wait_for_job(|s| s.version.pick(&self.opts)) {
            self.compact(job)?;
            self.job_done();
        }
        Ok(())
    }

    fn store_manifest(&self, version: &Version, last_seq: u64, oldest_wal: u64) -> Result<()> {
        let metas = |l: &Vec<Arc<Table>>| l.iter().map(|t| t.meta.clone()).collect();
        Manifest {
            next_file: self.next_file.load(Ordering::Relaxed),
            last_seq,
            oldest_wal,
            levels: version.levels.iter().map(metas).collect(),
        }
        .store(&*self.vfs, &self.dir)
    }

    fn flush(&self, mem: &Arc<Memtable>) -> Result<()> {
        let id = self.new_file_id();
        let table = write_memtable(mem, id, &self.files, &self.cache, &self.opts)?;
        add(&self.counters.flushed_bytes, table.meta.size);
        self.emit_table(0, &table)?;
        // Make the next log now, so that storing the manifest syncs it as well.
        let mut next_wal = self.next_wal.lock().unwrap();
        let new_wal = match *next_wal {
            None => Some(self.new_wal()?),
            Some(_) => None,
        };

        let mut tables = self.tables.lock().unwrap();
        let state = self.state();
        let next_mem = state.frozen.get(1).unwrap_or(&state.mem);
        let version = Arc::new(state.version.replace(&[], 0, vec![table]));
        let (last_seq, oldest_wal) = (mem.last_seq(), next_mem.wal_id);
        drop(state);
        self.store_manifest(&version, last_seq, oldest_wal)?;
        *tables = (last_seq, oldest_wal);
        *next_wal = next_wal.take().or(new_wal);
        drop(next_wal);
        self.update_state(|s| State {
            mem: s.mem.clone(),
            frozen: s.frozen[1..].to_vec(),
            version,
        });
        drop(tables);

        self.emit(|| Event::Flushed {
            wal: mem.wal_id,
            table: id,
        });
        // If this fails, the next open tries again.
        let _ = self.vfs.remove(&self.dir.join(wal_name(mem.wal_id)));
        self.emit(|| Event::WalDeleted { wal: mem.wal_id });
        Ok(())
    }

    fn compact(&self, job: Compaction) -> Result<()> {
        let to = job.level + 1;
        let ids = |tables: &[Arc<Table>]| tables.iter().map(|t| t.meta.id).collect::<Vec<_>>();
        self.emit(|| Event::CompactionStarted {
            level: job.level,
            upper: ids(&job.upper),
            lower: ids(&job.lower),
        });

        let is_move = job.is_move();
        let outputs = if is_move {
            job.upper.clone()
        } else {
            match self.merge(&job)? {
                Some(outputs) => outputs,
                // Stopping. The next open deletes what was written so far.
                None => return Ok(()),
            }
        };

        let inputs: Vec<_> = job.inputs().map(|t| t.meta.id).collect();
        let output_ids = ids(&outputs);
        let count = |tables: &mut dyn Iterator<Item = &Arc<Table>>| -> u64 {
            tables.map(|t| t.entries).sum()
        };
        let dropped = count(&mut job.inputs()) - count(&mut outputs.iter());

        let tables = self.tables.lock().unwrap();
        // Flushes may have added L0 tables since the job was picked.
        let version = Arc::new(self.state().version.replace(&inputs, to, outputs));
        self.store_manifest(&version, tables.0, tables.1)?;
        self.update_state(|s| State {
            mem: s.mem.clone(),
            frozen: s.frozen.clone(),
            version,
        });
        drop(tables);

        if !is_move {
            job.inputs().for_each(|t| t.mark_obsolete());
        }
        self.emit(|| Event::CompactionFinished {
            level: job.level,
            inputs,
            outputs: output_ids,
            dropped,
        });
        Ok(())
    }

    /// Merges a job's inputs into new tables. `None` if told to stop.
    fn merge(&self, job: &Compaction) -> Result<Option<Vec<Arc<Table>>>> {
        let to = job.level + 1;
        // Only this thread changes the levels below L0, so this stays accurate.
        let version = self.state().version.clone();
        let mut sources: Vec<Source> = Vec::new();
        for t in &job.upper {
            sources.push(Box::new(t.iter_from(std::ops::Bound::Unbounded, false)));
        }
        sources.push(level_iter(&job.lower, std::ops::Bound::Unbounded, false));

        let mut outputs = Vec::new();
        let mut current: Option<(TableBuilder, Slice)> = None;
        for entry in Merge::new(sources, u64::MAX) {
            if self.stop.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let entry = entry?;
            if entry.value.is_none() && !version.may_exist_below(to, &entry.key) {
                continue; // nothing left for the delete marker to hide
            }
            // Also cut a table short if it would overlap too much of the level
            // below, which would make compacting it later expensive.
            if let Some((builder, first)) = &current
                && (builder.size() >= self.opts.table_bytes
                    || version.bytes_overlapping(to + 1, first, &entry.key)
                        > self.opts.table_bytes.saturating_mul(12))
                && let Some((builder, _)) = current.take()
            {
                outputs.push(self.finish_output(builder, to)?);
            }
            if current.is_none() {
                let builder =
                    TableBuilder::new(&self.files, self.new_file_id(), self.opts.block_bytes)?;
                current = Some((builder, entry.key.clone()));
            }
            if let Some((builder, _)) = &mut current {
                builder.add(entry)?;
            }
        }
        if let Some((builder, _)) = current {
            outputs.push(self.finish_output(builder, to)?);
        }
        Ok(Some(outputs))
    }

    fn finish_output(&self, builder: TableBuilder, level: usize) -> Result<Arc<Table>> {
        let meta = builder.finish()?;
        add(&self.counters.compacted_bytes, meta.size);
        let table = Table::open(meta, self.files.clone(), self.cache.clone())?;
        let table = Arc::new(table);
        self.emit_table(level, &table)?;
        Ok(table)
    }

    fn emit_table(&self, level: usize, table: &Arc<Table>) -> Result<()> {
        if self.opts.listener.is_some() {
            let table = table_contents(table)?;
            self.emit(|| Event::TableWritten { level, table });
        }
        Ok(())
    }
}
