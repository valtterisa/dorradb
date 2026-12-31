//! Runs a workload on the simulated disk and breaks it at every single I/O
//! operation. Whatever happens, reopening must give exactly the state after
//! some commit, and no acknowledged commit may be missing.

mod common;

use common::{Map, Rng, contents, open, tiny};
use dorradb::vfs::{Crash, Fault, SimFs};
use dorradb::{Error, Options};

const COMMITS: usize = 70;

type Commit = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// The writes of each commit, and the full contents after each one.
struct Plan {
    commits: Vec<Commit>,
    states: Vec<Map>,
}

fn plan(seed: u64) -> Plan {
    let mut rng = Rng(seed);
    let mut state = Map::new();
    let mut plan = Plan {
        commits: Vec::new(),
        states: vec![state.clone()],
    };
    for n in 0..COMMITS {
        let mut writes = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let key = format!("key{:02}", rng.below(60)).into_bytes();
            let value = (rng.below(4) > 0).then(|| {
                let len = rng.below(40) as usize;
                [format!("{n}:").into_bytes(), vec![b'x'; len]].concat()
            });
            match &value {
                Some(v) => state.insert(key.clone(), v.clone()),
                None => state.remove(&key),
            };
            writes.push((key, value));
        }
        plan.commits.push(writes);
        plan.states.push(state.clone());
    }
    plan
}

/// Runs the plan until it finishes or fails. Returns how many commits were
/// acknowledged and whether everything succeeded.
fn run(fs: &SimFs, plan: &Plan, opts: Options) -> (usize, bool) {
    let mut acked = 0;
    let work = || {
        let db = open(fs, opts)?;
        for writes in &plan.commits {
            let mut tx = db.begin_write()?;
            for (key, value) in writes {
                match value {
                    Some(v) => tx.set(key, v)?,
                    None => tx.delete(key)?,
                }
            }
            tx.commit()?;
            acked += 1;
        }
        db.compact()?;
        db.close()
    };
    let ok = work().is_ok();
    (acked, ok)
}

fn check(fs: &SimFs, plan: &Plan, opts: &Options, at_least: usize, at_most: usize, what: &str) {
    let db = open(fs, opts.clone()).unwrap_or_else(|e| panic!("{what}: reopen: {e}"));
    let got = contents(&db);
    let range = at_least..=at_most.min(COMMITS);
    assert!(
        plan.states[range.clone()].contains(&got),
        "{what}: contents don't match any state in {range:?}"
    );
    db.verify().unwrap_or_else(|e| panic!("{what}: {e}"));

    // The database must still work, and recovery must not leave junk behind.
    db.set("after", "crash").unwrap();
    db.compact().unwrap();
    assert_eq!(db.get("after").unwrap().unwrap(), b"crash");
    db.close().unwrap();
}

/// `part` of `parts` lets the test harness run slices of this in parallel.
fn break_everywhere(fault: fn(u64) -> Fault, sync: bool, part: u64, parts: u64) {
    let opts = Options { sync, ..tiny() };
    let plan = plan(1);
    let clean = SimFs::new();
    assert_eq!(run(&clean, &plan, opts.clone()), (COMMITS, true));
    let total = clean.ops();
    assert!(total > 300, "only {total} operations");

    // Background threads make the exact order vary from run to run, so go a
    // little past the end too.
    for at in (0..total + 10).filter(|at| at % parts == part) {
        let fs = SimFs::new();
        fs.set_fault(Some(fault(at)));
        let (acked, _) = run(&fs, &plan, opts.clone());
        let at_least = if sync { acked } else { 0 };

        let random = (0..3).map(|i| Crash::Random(at * 3 + i));
        for mode in [Crash::LoseUnsynced, Crash::KeepAll]
            .into_iter()
            .chain(random)
        {
            let what = format!("{:?}, acked {acked}, {mode:?}", fault(at));
            // One more than acknowledged is fine: the commit that failed may
            // have reached the disk.
            check(&fs.crash(mode), &plan, &opts, at_least, acked + 1, &what);

            // Crash again somewhere in recovery.
            let again = fs.crash(mode);
            again.set_fault(Some(Fault::PowerOff(at % 23)));
            drop(open(&again, opts.clone()));
            let again = again.crash(Crash::Random(at));
            let what = format!("{what}, then power off during recovery");
            check(&again, &plan, &opts, at_least, acked + 1, &what);
        }
    }
}

macro_rules! in_parts {
    ($($name:ident: $fault:expr, $sync:expr, $part:expr;)*) => {
        $(#[test] fn $name() { break_everywhere($fault, $sync, $part, 3); })*
    };
}

in_parts! {
    power_off_0: Fault::PowerOff, true, 0;
    power_off_1: Fault::PowerOff, true, 1;
    power_off_2: Fault::PowerOff, true, 2;
    io_error_0: Fault::Error, true, 0;
    io_error_1: Fault::Error, true, 1;
    io_error_2: Fault::Error, true, 2;
    power_off_without_sync_0: Fault::PowerOff, false, 0;
    power_off_without_sync_1: Fault::PowerOff, false, 1;
    power_off_without_sync_2: Fault::PowerOff, false, 2;
}

/// Threads writing at once share commits. Each must still be able to trust its
/// own acknowledgements, and find its writes in order.
#[test]
fn shared_commits_survive_power_loss() {
    const THREADS: usize = 6;
    const WRITES: usize = 25;
    let key = |t: usize, i: usize| format!("t{t}:{i:03}");
    let mut shared = false;
    for at in (0..400).step_by(3) {
        let fs = SimFs::new();
        fs.set_fault(Some(Fault::PowerOff(at)));
        let mut acked = [0; THREADS];
        if let Ok(db) = open(&fs, tiny()) {
            std::thread::scope(|s| {
                for (t, acked) in acked.iter_mut().enumerate() {
                    let db = &db;
                    s.spawn(move || {
                        while *acked < WRITES && db.set(key(t, *acked), "x").is_ok() {
                            // With the power off a read may fail, but not deny it.
                            assert!(!matches!(db.contains(key(t, *acked)), Ok(false)));
                            *acked += 1;
                        }
                    });
                }
            });
            shared |= db.stats().sequence < acked.iter().sum::<usize>() as u64;
        }
        for mode in [Crash::LoseUnsynced, Crash::Random(at)] {
            let db = open(&fs.crash(mode), tiny()).unwrap();
            for (t, &acked) in acked.iter().enumerate() {
                let found = db.begin_read().prefix(format!("t{t}:")).count();
                assert!(
                    (acked..=acked + 1).contains(&found),
                    "{at}: {acked} acked, {found} found"
                );
                assert!((0..found).all(|i| db.contains(key(t, i)).unwrap()));
            }
            db.verify().unwrap();
        }
    }
    assert!(shared, "no commit was ever shared");
}

/// With `sync` off, a clean close still has to make everything durable, even
/// memtables that were waiting to be flushed.
#[test]
fn close_makes_unsynced_commits_durable() {
    for n in 1..120 {
        let opts = Options {
            sync: false,
            ..tiny()
        };
        let fs = SimFs::new();
        let db = open(&fs, opts.clone()).unwrap();
        for i in 0..n {
            db.set(format!("{i:03}"), [b'x'; 60]).unwrap();
        }
        db.close().unwrap();
        let db = open(&fs.crash(Crash::LoseUnsynced), opts).unwrap();
        assert_eq!(contents(&db).len(), n);
    }
}

#[test]
fn failed_sync_disables_writes_but_not_reads() {
    let fs = SimFs::new();
    let db = open(&fs, Options::default()).unwrap();
    db.set("a", "1").unwrap();
    fs.set_fault(Some(Fault::Error(fs.ops() + 1))); // append, then sync
    assert!(matches!(db.set("b", "2"), Err(Error::Io(_))));

    assert!(matches!(db.set("c", "3"), Err(Error::Fatal(_))));
    assert!(matches!(db.begin_write(), Err(Error::Fatal(_))));
    assert_eq!(db.get("a").unwrap().unwrap(), b"1");
    assert_eq!(db.get("b").unwrap(), None);
    assert!(matches!(db.close(), Err(Error::Fatal(_))));

    let db = open(&fs.crash(Crash::LoseUnsynced), Options::default()).unwrap();
    assert_eq!(contents(&db).len(), 1);
}

#[test]
fn unfinished_transaction_leaves_no_trace() {
    let fs = SimFs::new();
    let db = open(&fs, Options::default()).unwrap();
    let mut tx = db.begin_write().unwrap();
    tx.set("a", "1").unwrap();
    let db = open(&fs.crash(Crash::KeepAll), Options::default()).unwrap();
    assert!(contents(&db).is_empty());
}
