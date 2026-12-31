//! In-memory filesystem that can lose power and fail on demand.
//!
//! It keeps two versions of everything: what a running program sees, and what
//! has been synced. [`SimFs::crash`] returns the disk as the next boot finds it.
//! To test every crash point, run a workload once, read [`SimFs::ops`], then
//! rerun it with [`Fault::PowerOff`] at each operation number.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Component, Path};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{FileLock, ReadableFile, Vfs, WritableFile};

/// How much unsynced state survives [`SimFs::crash`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// Nothing unsynced survives.
    LoseUnsynced,
    /// Everything survives, as when the process dies but the OS does not.
    KeepAll,
    /// Each file keeps a random prefix of its unsynced bytes, sometimes with
    /// one corrupted byte. Each directory keeps a random prefix of its unsynced
    /// changes, in order, as a journaling filesystem would.
    Random(u64),
}

/// A fault that fires at a given mutating operation, counted from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// This operation fails; later ones work.
    Error(u64),
    /// This operation and everything after it fails.
    PowerOff(u64),
}

/// An in-memory filesystem. Clones share the same disk.
#[derive(Clone)]
pub struct SimFs(Arc<Mutex<State>>);

type Id = usize;
type Entries = BTreeMap<OsString, Id>;

const ROOT: Id = 0;

struct State {
    nodes: Vec<Node>, // never shrinks, so open handles outlive a remove
    ops: u64,
    fault: Option<Fault>,
    powered_off: bool,
}

#[derive(Clone)]
enum Node {
    File(FileNode),
    Dir(DirNode),
}

#[derive(Clone, Default)]
struct FileNode {
    data: Vec<u8>,
    synced: usize,
    /// A sync failed. Later syncs report success but save nothing more, which
    /// is how Linux behaves once it has dropped the dirty pages.
    sync_failed: bool,
    locked: bool,
}

#[derive(Clone, Default)]
struct DirNode {
    live: Entries,
    durable: Entries,
    pending: Vec<Change>,
}

#[derive(Clone)]
enum Change {
    Link(OsString, Id),
    Unlink(OsString),
    Rename(OsString, OsString),
}

impl Change {
    fn apply(&self, entries: &mut Entries) {
        match self {
            Change::Link(name, id) => {
                entries.insert(name.clone(), *id);
            }
            Change::Unlink(name) => {
                entries.remove(name);
            }
            Change::Rename(from, to) => {
                if let Some(id) = entries.remove(from) {
                    entries.insert(to.clone(), id);
                }
            }
        }
    }
}

impl DirNode {
    fn change(&mut self, change: Change) {
        change.apply(&mut self.live);
        self.pending.push(change);
    }
}

impl Default for SimFs {
    fn default() -> Self {
        Self::new()
    }
}

impl SimFs {
    pub fn new() -> Self {
        Self::from_nodes(vec![Node::Dir(DirNode::default())])
    }

    fn from_nodes(nodes: Vec<Node>) -> Self {
        Self(Arc::new(Mutex::new(State {
            nodes,
            ops: 0,
            fault: None,
            powered_off: false,
        })))
    }

    /// Mutating operations attempted so far.
    pub fn ops(&self) -> u64 {
        self.state().ops
    }

    pub fn set_fault(&self, fault: Option<Fault>) {
        self.state().fault = fault;
    }

    /// Returns the disk as it looks after a crash and reboot. `self` and its
    /// open handles are unaffected and share nothing with the result.
    pub fn crash(&self, mode: Crash) -> SimFs {
        let mut nodes = self.state().nodes.clone();
        let mut rng = Rng(match mode {
            Crash::Random(seed) => seed,
            _ => 0,
        });
        for node in &mut nodes {
            match node {
                Node::File(file) => {
                    let unsynced = file.data.len() - file.synced;
                    let kept = match mode {
                        Crash::LoseUnsynced => 0,
                        Crash::KeepAll => unsynced,
                        Crash::Random(_) => rng.up_to(unsynced),
                    };
                    file.data.truncate(file.synced + kept);
                    if matches!(mode, Crash::Random(_)) && kept > 0 && rng.up_to(3) == 0 {
                        let at = file.synced + rng.up_to(kept - 1);
                        file.data[at] ^= 0xFF;
                    }
                    file.synced = file.data.len();
                    file.sync_failed = false;
                    file.locked = false;
                }
                Node::Dir(dir) => {
                    let kept = match mode {
                        Crash::LoseUnsynced => 0,
                        Crash::KeepAll => dir.pending.len(),
                        Crash::Random(_) => rng.up_to(dir.pending.len()),
                    };
                    for change in dir.pending.drain(..).take(kept) {
                        change.apply(&mut dir.durable);
                    }
                    dir.live = dir.durable.clone();
                }
            }
        }
        Self::from_nodes(nodes)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}

impl State {
    fn check_power(&self) -> io::Result<()> {
        if self.powered_off {
            return Err(io::Error::other("simulated power loss"));
        }
        Ok(())
    }

    /// Counts a mutating operation and fails it if a fault is due.
    fn begin_op(&mut self) -> io::Result<()> {
        self.check_power()?;
        let op = self.ops;
        self.ops += 1;
        match self.fault {
            Some(Fault::Error(at)) if at == op => Err(io::Error::other("simulated I/O error")),
            Some(Fault::PowerOff(at)) if op >= at => {
                self.powered_off = true;
                self.check_power()
            }
            _ => Ok(()),
        }
    }

    fn file(&mut self, id: Id) -> io::Result<&mut FileNode> {
        match &mut self.nodes[id] {
            Node::File(file) => Ok(file),
            Node::Dir(_) => Err(io::ErrorKind::IsADirectory.into()),
        }
    }

    fn dir(&mut self, id: Id) -> io::Result<&mut DirNode> {
        match &mut self.nodes[id] {
            Node::Dir(dir) => Ok(dir),
            Node::File(_) => Err(io::ErrorKind::NotADirectory.into()),
        }
    }

    fn resolve(&mut self, path: &Path) -> io::Result<Id> {
        let mut id = ROOT;
        for name in names(path)? {
            id = *self
                .dir(id)?
                .live
                .get(name)
                .ok_or(io::ErrorKind::NotFound)?;
        }
        Ok(id)
    }

    /// Splits a path into its parent directory's id and its own name.
    fn locate(&mut self, path: &Path) -> io::Result<(Id, OsString)> {
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let parent = self.resolve(path.parent().unwrap_or(Path::new("")))?;
        self.dir(parent)?;
        Ok((parent, name.to_owned()))
    }

    fn add(&mut self, parent: Id, name: OsString, node: Node) -> io::Result<Id> {
        let id = self.nodes.len();
        self.nodes.push(node);
        self.dir(parent)?.change(Change::Link(name, id));
        Ok(id)
    }
}

/// Path components from the root. Relative paths start at the root too.
fn names(path: &Path) -> io::Result<Vec<&OsStr>> {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(name) => Some(Ok(name)),
            Component::ParentDir => Some(Err(io::ErrorKind::InvalidInput.into())),
            Component::Prefix(_) | Component::RootDir | Component::CurDir => None,
        })
        .collect()
}

impl Vfs for SimFs {
    fn create(&self, path: &Path) -> io::Result<Box<dyn WritableFile>> {
        let mut st = self.state();
        st.begin_op()?;
        let (parent, name) = st.locate(path)?;
        if st.dir(parent)?.live.contains_key(&name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let id = st.add(parent, name, Node::File(FileNode::default()))?;
        Ok(Box::new(SimFile {
            fs: self.clone(),
            id,
        }))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn ReadableFile>> {
        let mut st = self.state();
        st.check_power()?;
        let id = st.resolve(path)?;
        st.file(id)?;
        Ok(Box::new(SimFile {
            fs: self.clone(),
            id,
        }))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut st = self.state();
        st.begin_op()?;
        let (from_dir, from) = st.locate(from)?;
        let (to_dir, to) = st.locate(to)?;
        if from_dir != to_dir {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let dir = st.dir(from_dir)?;
        if !dir.live.contains_key(&from) {
            return Err(io::ErrorKind::NotFound.into());
        }
        dir.change(Change::Rename(from, to));
        Ok(())
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        let mut st = self.state();
        st.begin_op()?;
        let id = st.resolve(path)?;
        st.file(id)?;
        let (parent, name) = st.locate(path)?;
        st.dir(parent)?.change(Change::Unlink(name));
        Ok(())
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        let mut st = self.state();
        st.check_power()?;
        let id = st.resolve(dir)?;
        Ok(st.dir(id)?.live.keys().cloned().collect())
    }

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        let mut st = self.state();
        st.begin_op()?;
        let mut id = ROOT;
        for name in names(dir)? {
            let existing = st.dir(id)?.live.get(name).copied();
            id = match existing {
                Some(child) => child,
                None => st.add(id, name.to_owned(), Node::Dir(DirNode::default()))?,
            };
        }
        st.dir(id)?;
        Ok(())
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut st = self.state();
        st.begin_op()?;
        let id = st.resolve(dir)?;
        let dir = st.dir(id)?;
        dir.durable = dir.live.clone();
        dir.pending.clear();
        Ok(())
    }

    fn lock(&self, path: &Path) -> io::Result<Box<dyn FileLock>> {
        let mut st = self.state();
        st.begin_op()?;
        let (parent, name) = st.locate(path)?;
        let existing = st.dir(parent)?.live.get(&name).copied();
        let id = match existing {
            Some(id) => id,
            None => st.add(parent, name, Node::File(FileNode::default()))?,
        };
        let file = st.file(id)?;
        if file.locked {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        file.locked = true;
        Ok(Box::new(SimLock {
            fs: self.clone(),
            id,
        }))
    }
}

struct SimFile {
    fs: SimFs,
    id: Id,
}

impl WritableFile for SimFile {
    fn append(&mut self, data: &[u8]) -> io::Result<()> {
        let mut st = self.fs.state();
        st.check_power()?;
        let result = st.begin_op();
        // A failed append is torn: half of it reaches the file.
        let written = if result.is_ok() {
            data.len()
        } else {
            data.len() / 2
        };
        st.file(self.id)?.data.extend_from_slice(&data[..written]);
        result
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut st = self.fs.state();
        st.check_power()?;
        let result = st.begin_op();
        let file = st.file(self.id)?;
        if result.is_err() {
            file.sync_failed = true;
        } else if !file.sync_failed {
            file.synced = file.data.len();
        }
        result
    }
}

impl ReadableFile for SimFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let mut st = self.fs.state();
        st.check_power()?;
        let data = &st.file(self.id)?.data;
        let bytes = usize::try_from(offset)
            .ok()
            .and_then(|start| data.get(start..start.checked_add(buf.len())?))
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(bytes);
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        let mut st = self.fs.state();
        st.check_power()?;
        Ok(st.file(self.id)?.data.len() as u64)
    }
}

struct SimLock {
    fs: SimFs,
    id: Id,
}

impl FileLock for SimLock {}

impl Drop for SimLock {
    fn drop(&mut self) {
        // Never panic in drop, even if a failing test poisoned the mutex.
        if let Ok(mut st) = self.fs.0.lock()
            && let Ok(file) = st.file(self.id)
        {
            file.locked = false;
        }
    }
}

/// SplitMix64. Small, and the same seed always gives the same crash.
struct Rng(u64);

impl Rng {
    /// A number in `0..=max`.
    fn up_to(&mut self, max: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        (z % (max as u64 + 1)) as usize
    }
}
