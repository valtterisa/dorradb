//! The public contract, on the real filesystem.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{fs, thread};

use common::{Rng, contents, open, tiny};
use dorradb::vfs::SimFs;
use dorradb::{Db, Error, Event, MAX_KEY_LEN, MAX_VALUE_LEN, Options, Result};
use tempfile::TempDir;

fn temp() -> (TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested").join("app.dorradb");
    (dir, path)
}

fn names(path: &std::path::Path, kind: &str) -> Vec<String> {
    let entries = fs::read_dir(path).unwrap();
    let names = entries.map(|e| e.unwrap().file_name().into_string().unwrap());
    names.filter(|n| n.ends_with(kind)).collect()
}

#[test]
fn set_get_delete_and_reopen() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    db.set("name", "Ada").unwrap();
    db.set("empty", "").unwrap();
    db.set("gone", "x").unwrap();
    db.delete("gone").unwrap();
    db.delete("never existed").unwrap();
    db.close().unwrap();

    for _ in 0..3 {
        let db = Db::open(&path, Options::default()).unwrap();
        assert_eq!(db.get("name").unwrap().unwrap(), b"Ada");
        assert_eq!(db.get("empty").unwrap().unwrap(), b"");
        assert_eq!(db.get("gone").unwrap(), None);
        assert_eq!(contents(&db).len(), 2);
        // No explicit close: dropping must be enough.
    }
}

#[test]
fn size_limits() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    assert!(matches!(db.set("", "v"), Err(Error::InvalidKey)));
    assert!(matches!(db.get(""), Err(Error::InvalidKey)));
    let (key, value) = (vec![b'k'; MAX_KEY_LEN], vec![7; MAX_VALUE_LEN]);
    assert!(matches!(
        db.set([&key[..], b"k"].concat(), "v"),
        Err(Error::TooLarge)
    ));
    assert!(matches!(
        db.set("k", [&value[..], b"v"].concat()),
        Err(Error::TooLarge)
    ));
    db.set(&key, &value).unwrap();
    db.compact().unwrap();
    assert_eq!(db.get(&key).unwrap().unwrap(), value);
}

#[test]
fn only_one_open_at_a_time() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    assert!(matches!(
        Db::open(&path, Options::default()),
        Err(Error::Locked)
    ));
    drop(db);
    Db::open(&path, Options::default()).unwrap();
}

#[test]
fn transactions_are_isolated() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    db.set("a", "1").unwrap();
    let before = db.begin_read();

    let mut tx = db.begin_write().unwrap();
    tx.set("a", "2").unwrap();
    tx.set("b", "2").unwrap();
    assert_eq!(tx.get("a").unwrap().unwrap(), b"2");
    assert_eq!(
        db.get("a").unwrap().unwrap(),
        b"1",
        "uncommitted write is visible"
    );
    tx.commit().unwrap();

    assert_eq!(before.get("a").unwrap().unwrap(), b"1");
    assert!(!before.contains("b").unwrap());
    assert_eq!(db.get("b").unwrap().unwrap(), b"2");

    let mut tx = db.begin_write().unwrap();
    tx.delete("a").unwrap();
    assert!(!tx.contains("a").unwrap());
    drop(tx);
    assert!(db.contains("a").unwrap());
}

#[test]
fn ranges() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    for k in ["a", "b", "ba", "c"] {
        db.set(k, k).unwrap();
    }
    let tx = db.begin_read();
    let keys = |r: dorradb::Range| -> Vec<String> {
        r.map(|kv| String::from_utf8(kv.unwrap().0).unwrap())
            .collect()
    };
    assert_eq!(keys(tx.range("b".."c")), ["b", "ba"]);
    assert_eq!(keys(tx.range("b"..="c")), ["b", "ba", "c"]);
    assert_eq!(keys(tx.range("bb"..)), ["c"]);
    assert_eq!(keys(tx.range("c".."a")), [""; 0]);
    assert_eq!(keys(tx.range("b".."b")), [""; 0]);
    assert_eq!(keys(tx.prefix("b")), ["b", "ba"]);
    assert_eq!(keys(tx.iter()), ["a", "b", "ba", "c"]);
}

/// Moves money between accounts in transactions. Every snapshot must add up,
/// whatever flushes and compactions are going on.
#[test]
fn snapshots_stay_consistent_under_load() {
    const ACCOUNTS: u64 = 50;
    // On the simulated disk, because tiny memtables sync all the time.
    let db = open(&SimFs::new(), tiny()).unwrap();
    let mut tx = db.begin_write().unwrap();
    for i in 0..ACCOUNTS {
        tx.set(format!("acct{i:02}"), 100u64.to_le_bytes()).unwrap();
    }
    tx.commit().unwrap();
    let read = |v: Option<Vec<u8>>| u64::from_le_bytes(v.unwrap().try_into().unwrap());

    let done = AtomicBool::new(false);
    thread::scope(|s| {
        for t in 0..3 {
            let (db, done) = (&db, &done);
            s.spawn(move || {
                let mut rng = Rng(t);
                while !done.load(Ordering::Relaxed) {
                    let tx = db.begin_read();
                    if t == 0 {
                        thread::sleep(Duration::from_millis(2)); // let it go stale
                    }
                    let scan: u64 = tx.iter().map(|kv| read(Some(kv.unwrap().1))).sum();
                    assert_eq!(scan, ACCOUNTS * 100);
                    let gets: u64 = (0..ACCOUNTS)
                        .map(|i| read(tx.get(format!("acct{i:02}")).unwrap()))
                        .sum();
                    assert_eq!(gets, ACCOUNTS * 100);
                    if rng.below(4) == 0 {
                        assert!(!db.contains(format!("no{}", rng.below(99))).unwrap());
                    }
                }
            });
        }
        let writers: Vec<_> = (10..12)
            .map(|t| {
                let db = &db;
                s.spawn(move || {
                    let mut rng = Rng(t);
                    for _ in 0..1500 {
                        let (from, to) = (rng.below(ACCOUNTS), rng.below(ACCOUNTS));
                        let mut tx = db.begin_write().unwrap();
                        let (from, to) = (format!("acct{from:02}"), format!("acct{to:02}"));
                        let balance = read(tx.get(&from).unwrap());
                        if from == to || balance == 0 {
                            continue;
                        }
                        let amount = 1 + rng.below(balance);
                        let other = read(tx.get(&to).unwrap());
                        tx.set(&from, (balance - amount).to_le_bytes()).unwrap();
                        tx.set(&to, (other + amount).to_le_bytes()).unwrap();
                        tx.commit().unwrap();
                    }
                })
            })
            .collect();
        let results: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        done.store(true, Ordering::Relaxed);
        results.into_iter().for_each(|r| r.unwrap());
    });
    db.compact().unwrap();
    db.verify().unwrap();
    assert!(db.stats().compacted_bytes > 0);
}

#[test]
fn compaction_keeps_levels_in_shape_and_removes_deleted_data() {
    let (_dir, path) = temp();
    let opts = Options {
        sync: false,
        memtable_bytes: 64 << 10,
        table_bytes: 32 << 10,
        l1_bytes: 128 << 10,
        max_open_tables: 8,
        ..Options::default()
    };
    let db = Db::open(&path, opts.clone()).unwrap();
    let mut rng = Rng(3);
    for _ in 0..20_000 {
        db.set(format!("key{:06}", rng.below(8000)), [b'v'; 100])
            .unwrap();
    }
    db.compact().unwrap();
    db.verify().unwrap();
    let stats = db.stats();
    assert!(stats.levels[0].tables < 4);
    assert!(stats.levels[1].bytes <= 128 << 10);
    assert!(stats.levels[2].bytes > 0);
    let tables: usize = stats.levels.iter().map(|l| l.tables).sum();
    assert_eq!(
        names(&path, ".sst").len(),
        tables,
        "obsolete tables left behind"
    );
    assert_eq!(names(&path, ".wal").len(), 2); // the active one and the next

    let old = db.begin_read();
    let live = old.iter().count();
    for i in 0..8000 {
        db.delete(format!("key{i:06}")).unwrap();
    }
    for i in 0..3000 {
        db.set(format!("key{:06}", i % 8), "x").unwrap(); // push the deletes down
    }
    db.compact().unwrap();
    assert_eq!(
        old.iter().map(Result::unwrap).count(),
        live,
        "old snapshot broke"
    );
    let more = names(&path, ".sst").len();
    drop(old);
    assert!(
        names(&path, ".sst").len() < more,
        "files outlive the last reader"
    );
    assert_eq!(contents(&db).len(), 8);
    // How much is reclaimed by now depends on timing, but some must be.
    assert!(db.stats().table_bytes() < stats.table_bytes());

    db.close().unwrap();
    let db = Db::open(&path, opts).unwrap();
    assert_eq!(contents(&db).len(), 8);
}

#[test]
fn delete_markers_and_what_they_hide_both_disappear() {
    // Levels this small push everything down to where the data is.
    let opts = Options {
        l0_compact_tables: 1,
        l1_bytes: 1,
        ..tiny()
    };
    let db = open(&SimFs::new(), opts).unwrap();
    for i in 0..5 {
        db.set(format!("{i}"), "value").unwrap();
    }
    db.compact().unwrap();
    assert!(db.stats().table_entries == 5 && db.stats().levels[0].tables == 0);
    for i in 0..5 {
        db.delete(format!("{i}")).unwrap();
    }
    db.compact().unwrap();
    assert_eq!(db.stats().table_bytes(), 0);
}

#[test]
fn writes_slow_down_when_l0_is_crowded() {
    let time = |l0_slowdown_tables| {
        let opts = Options {
            l0_compact_tables: 100,
            l0_slowdown_tables,
            ..Options::default()
        };
        let db = open(&SimFs::new(), opts).unwrap();
        db.set("a", "b").unwrap();
        db.compact().unwrap(); // makes one L0 table
        let start = Instant::now();
        for _ in 0..32 {
            db.set("key", [0; 100 << 10]).unwrap(); // 3.1 MiB in total
        }
        start.elapsed()
    };
    let slow = time(1);
    assert!(slow >= Duration::from_millis(180), "{slow:?}");
    assert!(time(2) < slow / 2);
}

#[test]
fn sequential_load_moves_tables_instead_of_rewriting() {
    // On the simulated disk, because tiny memtables sync all the time.
    let db = open(&SimFs::new(), tiny()).unwrap();
    for i in 0..2000 {
        db.set(format!("{i:06}"), "value").unwrap();
    }
    db.compact().unwrap();
    db.verify().unwrap();
    assert_eq!(contents(&db).len(), 2000);
    assert_eq!(db.stats().compacted_bytes, 0);
}

#[test]
fn damage_is_reported() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    for i in 0..500 {
        db.set(format!("{i:06}"), [b'v'; 50]).unwrap();
    }
    db.compact().unwrap();
    db.close().unwrap();

    let table = path.join(&names(&path, ".sst")[0]);
    let good = fs::read(&table).unwrap();
    let mut bad = good.clone();
    bad[100] ^= 1;
    fs::write(&table, &bad).unwrap();
    let db = Db::open(&path, Options::default()).unwrap();
    assert!(matches!(db.get("000000"), Err(Error::Corrupt(_))));
    assert!(matches!(db.verify(), Err(Error::Corrupt(_))));
    assert_eq!(db.begin_read().iter().filter(Result::is_err).count(), 1);
    assert!(
        db.get("000499").unwrap().is_some(),
        "other blocks still work"
    );
    drop(db);

    fs::remove_file(&table).unwrap();
    assert!(Db::open(&path, Options::default()).is_err());
    fs::write(&table, &good).unwrap();
    let manifest = path.join("MANIFEST");
    let saved = fs::read(&manifest).unwrap();
    fs::remove_file(&manifest).unwrap();
    assert!(matches!(
        Db::open(&path, Options::default()),
        Err(Error::Corrupt(_))
    ));
    assert!(
        table.exists(),
        "must not delete tables when the manifest is lost"
    );
    fs::write(&manifest, saved).unwrap();
    Db::open(&path, Options::default())
        .unwrap()
        .verify()
        .unwrap();
}

#[test]
fn a_missing_log_is_reported() {
    let (_dir, path) = temp();
    let db = Db::open(&path, Options::default()).unwrap();
    db.set("a", "1").unwrap();
    db.close().unwrap();
    // Skip a commit number by editing the log out from under it.
    let mut wals = names(&path, ".wal");
    wals.sort(); // the last may be an empty one, prepared in advance
    let wal = path.join(&wals[0]);
    let data = fs::read(&wal).unwrap();
    let record = data[20..].to_vec();
    fs::write(&wal, [data, record].concat()).unwrap();
    assert!(matches!(
        Db::open(&path, Options::default()),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn old_go_database_is_refused_and_untouched() {
    let (dir, _) = temp();
    let path = dir.path().join("app.dorradb");
    fs::write(&path, b"DORA and the rest").unwrap();
    let result = Db::open(&path, Options::default());
    assert!(matches!(result, Err(Error::UnsupportedVersion(_))));
    assert_eq!(fs::read(&path).unwrap(), b"DORA and the rest");
}

#[test]
fn other_files_in_the_directory_are_left_alone() {
    let (_dir, path) = temp();
    fs::create_dir_all(&path).unwrap();
    for name in ["notes.txt", "1.sst", "000001.sst.bak", "holiday.wal"] {
        fs::write(path.join(name), "mine").unwrap();
    }
    for _ in 0..2 {
        Db::open(&path, Options::default())
            .unwrap()
            .set("a", "b")
            .unwrap();
    }
    for name in ["notes.txt", "1.sst", "000001.sst.bak", "holiday.wal"] {
        assert_eq!(fs::read(path.join(name)).unwrap(), b"mine");
    }
}

#[test]
fn events_follow_a_write() {
    let (_dir, path) = temp();
    let (tx, rx) = std::sync::mpsc::channel();
    let opts = Options::default().on_event(move |e| drop(tx.send(e)));
    let db = Db::open(&path, opts).unwrap();
    db.set("a", "1").unwrap();
    db.compact().unwrap();
    drop(db);
    let kinds: Vec<_> = rx
        .iter()
        .map(|e| match e {
            Event::Loaded { .. } => "loaded",
            Event::Opened { .. } => "opened",
            Event::WalAppended { .. } => "append",
            Event::WalSynced { .. } => "sync",
            Event::Committed { .. } => "commit",
            Event::MemtableFrozen { .. } => "freeze",
            Event::TableWritten { .. } => "table",
            Event::Flushed { .. } => "flushed",
            Event::WalDeleted { .. } => "wal deleted",
            _ => "other",
        })
        .collect();
    let want = [
        "loaded",
        "opened",
        "append",
        "sync",
        "commit",
        "freeze",
        "table",
        "flushed",
        "wal deleted",
    ];
    assert_eq!(kinds, want);
}
