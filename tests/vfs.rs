//! Contract tests run against both filesystems, then crash tests for `SimFs`.

use std::io::{self, ErrorKind};
use std::path::Path;

use dorradb::vfs::{Crash, Fault, OsFs, SimFs, Vfs};

fn on_every_fs(test: impl Fn(&dyn Vfs, &Path)) {
    let tmp = tempfile::tempdir().unwrap();
    test(&OsFs, tmp.path());

    let sim = SimFs::new();
    sim.create_dir_all(Path::new("/db")).unwrap();
    test(&sim, Path::new("/db"));
}

fn write(fs: &dyn Vfs, path: &Path, data: &[u8]) -> io::Result<()> {
    let mut f = fs.create(path)?;
    f.append(data)?;
    f.sync()
}

fn read(fs: &dyn Vfs, path: &Path) -> io::Result<Vec<u8>> {
    let f = fs.open(path)?;
    let mut buf = vec![0; f.len()? as usize];
    f.read_exact_at(&mut buf, 0)?;
    Ok(buf)
}

fn kind<T>(r: io::Result<T>) -> ErrorKind {
    r.err().expect("expected an error").kind()
}

#[test]
fn append_and_read_at_offsets() {
    on_every_fs(|fs, dir| {
        let path = dir.join("a");
        let mut w = fs.create(&path).unwrap();
        w.append(b"hello ").unwrap();
        w.append(b"world").unwrap();

        // Unsynced bytes are visible to readers.
        let r = fs.open(&path).unwrap();
        assert_eq!(r.len().unwrap(), 11);
        let mut buf = [0; 5];
        r.read_exact_at(&mut buf, 6).unwrap();
        assert_eq!(&buf, b"world");
        assert_eq!(kind(r.read_exact_at(&mut buf, 7)), ErrorKind::UnexpectedEof);
        assert_eq!(
            kind(r.read_exact_at(&mut buf, 99)),
            ErrorKind::UnexpectedEof
        );
    });
}

#[test]
fn create_never_truncates() {
    on_every_fs(|fs, dir| {
        let path = dir.join("a");
        write(fs, &path, b"keep").unwrap();
        assert_eq!(kind(fs.create(&path)), ErrorKind::AlreadyExists);
        assert_eq!(read(fs, &path).unwrap(), b"keep");
    });
}

#[test]
fn rename_replaces_target() {
    on_every_fs(|fs, dir| {
        let (tmp, dst) = (dir.join("m.tmp"), dir.join("m"));
        write(fs, &dst, b"old").unwrap();
        write(fs, &tmp, b"new").unwrap();
        fs.rename(&tmp, &dst).unwrap();
        fs.sync_dir(dir).unwrap();
        assert_eq!(read(fs, &dst).unwrap(), b"new");
        assert_eq!(kind(fs.open(&tmp)), ErrorKind::NotFound);
    });
}

#[test]
fn list_remove_and_nested_dirs() {
    on_every_fs(|fs, dir| {
        let sub = dir.join("x").join("y");
        fs.create_dir_all(&sub).unwrap();
        fs.create_dir_all(&sub).unwrap();
        write(fs, &sub.join("1"), b"").unwrap();
        write(fs, &sub.join("2"), b"").unwrap();
        fs.remove(&sub.join("1")).unwrap();
        assert_eq!(fs.list(&sub).unwrap(), ["2"]);
        assert_eq!(kind(fs.remove(&sub.join("1"))), ErrorKind::NotFound);
        assert_eq!(kind(fs.list(&dir.join("none"))), ErrorKind::NotFound);
    });
}

#[test]
fn lock_is_exclusive_until_dropped() {
    on_every_fs(|fs, dir| {
        let path = dir.join("LOCK");
        let held = fs.lock(&path).unwrap();
        assert_eq!(kind(fs.lock(&path)), ErrorKind::WouldBlock);
        drop(held);
        fs.lock(&path).unwrap();
    });
}

#[test]
fn concurrent_positional_reads() {
    on_every_fs(|fs, dir| {
        let path = dir.join("a");
        let data: Vec<u8> = (0..64u8).flat_map(|b| [b; 512]).collect();
        write(fs, &path, &data).unwrap();
        let file = fs.open(&path).unwrap();
        std::thread::scope(|s| {
            for t in 0..8 {
                let file = &file;
                s.spawn(move || {
                    for i in 0..500 {
                        let block = (i * 7 + t) % 64;
                        let mut buf = [0; 512];
                        file.read_exact_at(&mut buf, block as u64 * 512).unwrap();
                        assert_eq!(buf, [block as u8; 512]);
                    }
                });
            }
        });
    });
}

// ---- SimFs only ----

/// A filesystem with a durable, empty `/db`.
fn sim() -> (SimFs, &'static Path) {
    let fs = SimFs::new();
    fs.create_dir_all(Path::new("/db")).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();
    (fs, Path::new("/db"))
}

#[test]
fn crash_drops_unsynced_bytes() {
    let (fs, dir) = sim();
    let path = dir.join("wal");
    let mut f = fs.create(&path).unwrap();
    fs.sync_dir(dir).unwrap();
    f.append(b"saved").unwrap();
    f.sync().unwrap();
    f.append(b"lost").unwrap();

    assert_eq!(
        read(&fs.crash(Crash::LoseUnsynced), &path).unwrap(),
        b"saved"
    );
    assert_eq!(
        read(&fs.crash(Crash::KeepAll), &path).unwrap(),
        b"savedlost"
    );
}

#[test]
fn crash_drops_unsynced_directory_changes() {
    let (fs, dir) = sim();
    let (a, b, c) = (dir.join("a"), dir.join("b"), dir.join("c"));
    write(&fs, &a, b"a").unwrap();
    write(&fs, &b, b"b").unwrap();
    fs.sync_dir(dir).unwrap();

    fs.rename(&a, &b).unwrap();
    // Syncing a new file does not make its name durable.
    write(&fs, &c, b"c").unwrap();

    let after = fs.crash(Crash::LoseUnsynced);
    assert_eq!(read(&after, &a).unwrap(), b"a");
    assert_eq!(read(&after, &b).unwrap(), b"b");
    assert_eq!(kind(after.open(&c)), ErrorKind::NotFound);

    fs.sync_dir(dir).unwrap();
    let after = fs.crash(Crash::LoseUnsynced);
    assert_eq!(kind(after.open(&a)), ErrorKind::NotFound);
    assert_eq!(read(&after, &b).unwrap(), b"a");
    assert_eq!(read(&after, &c).unwrap(), b"c");
}

#[test]
fn crash_undoes_unsynced_remove_and_new_directory() {
    let (fs, dir) = sim();
    let a = dir.join("a");
    write(&fs, &a, b"a").unwrap();
    fs.sync_dir(dir).unwrap();
    fs.remove(&a).unwrap();
    assert_eq!(read(&fs.crash(Crash::LoseUnsynced), &a).unwrap(), b"a");

    // Syncing inside a new directory does not save the directory itself.
    let sub = dir.join("sub");
    fs.create_dir_all(&sub).unwrap();
    write(&fs, &sub.join("f"), b"f").unwrap();
    fs.sync_dir(&sub).unwrap();
    let after = fs.crash(Crash::LoseUnsynced);
    assert_eq!(kind(after.list(&sub)), ErrorKind::NotFound);
}

#[test]
fn crash_releases_locks_and_isolates_old_handles() {
    let (fs, dir) = sim();
    let path = dir.join("wal");
    let mut f = fs.create(&path).unwrap();
    fs.sync_dir(dir).unwrap();
    let _held = fs.lock(&dir.join("LOCK")).unwrap();

    let after = fs.crash(Crash::KeepAll);
    after.lock(&dir.join("LOCK")).unwrap();
    f.append(b"ghost").unwrap();
    assert_eq!(read(&after, &path).unwrap(), b"");
}

#[test]
fn random_crash_keeps_synced_data_and_is_repeatable() {
    let (fs, dir) = sim();
    let path = dir.join("wal");
    let mut f = fs.create(&path).unwrap();
    fs.sync_dir(dir).unwrap();
    f.append(b"saved").unwrap();
    f.sync().unwrap();
    f.append(b"0123456789").unwrap();

    let (mut lengths, mut corrupted) = (std::collections::BTreeSet::new(), false);
    for seed in 0..200 {
        let got = read(&fs.crash(Crash::Random(seed)), &path).unwrap();
        assert_eq!(got, read(&fs.crash(Crash::Random(seed)), &path).unwrap());
        assert!(got.starts_with(b"saved"));
        lengths.insert(got.len());
        corrupted |= !b"saved0123456789".starts_with(&got[..]);
    }
    assert_eq!(lengths.len(), 11, "every torn length should occur");
    assert!(corrupted);
}

#[test]
fn failed_append_is_torn() {
    let (fs, dir) = sim();
    let path = dir.join("wal");
    let mut f = fs.create(&path).unwrap();
    fs.set_fault(Some(Fault::Error(fs.ops())));
    f.append(b"abcd").unwrap_err();
    assert_eq!(read(&fs, &path).unwrap(), b"ab");
    f.append(b"ef").unwrap();
    assert_eq!(read(&fs, &path).unwrap(), b"abef");
}

#[test]
fn retrying_a_failed_sync_saves_nothing() {
    let (fs, dir) = sim();
    let path = dir.join("wal");
    let mut f = fs.create(&path).unwrap();
    fs.sync_dir(dir).unwrap();
    f.append(b"data").unwrap();
    fs.set_fault(Some(Fault::Error(fs.ops())));
    f.sync().unwrap_err();
    f.sync().unwrap();
    assert_eq!(read(&fs.crash(Crash::LoseUnsynced), &path).unwrap(), b"");
}

/// The pattern the manifest will use, with power cut at every operation.
#[test]
fn atomic_replace_survives_power_loss_at_every_step() {
    let (cur, tmp) = (Path::new("/db/M"), Path::new("/db/M.tmp"));
    let setup = || {
        let (fs, dir) = sim();
        write(&fs, cur, b"old").unwrap();
        fs.sync_dir(dir).unwrap();
        fs
    };
    let replace = |fs: &SimFs| -> io::Result<()> {
        write(fs, tmp, b"new")?;
        fs.rename(tmp, cur)?;
        fs.sync_dir(Path::new("/db"))
    };

    let fs = setup();
    let start = fs.ops();
    replace(&fs).unwrap();
    let end = fs.ops();
    assert_eq!(end - start, 5);

    for at in start..=end {
        let fs = setup();
        fs.set_fault(Some(Fault::PowerOff(at)));
        let done = replace(&fs).is_ok();
        assert_eq!(done, at == end);
        let modes = [Crash::LoseUnsynced, Crash::KeepAll];
        for mode in modes.into_iter().chain((0..50).map(Crash::Random)) {
            let got = read(&fs.crash(mode), cur).unwrap();
            assert!(
                got == b"new" || (!done && got == b"old"),
                "power off at {at}, {mode:?}: {got:?}"
            );
        }
    }
}
