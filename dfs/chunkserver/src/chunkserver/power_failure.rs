//! What a ChunkServer still has after a power failure.
//!
//! The server under test is the real one, on a real directory. `disk.rs` tells
//! this test of every change that it makes there. The test keeps what is
//! certain to be on the disk apart from what was not synced yet, and after
//! every single change makes each directory that a power failure could leave:
//!
//! - of the changes to names (create, link, rename, remove) that were not
//!   synced, any may be there and any may be missing, in whatever order they
//!   were made, but one rename is there entirely or not at all;
//! - of data that was not synced, there may be nothing, a part, zeros, or all.
//!
//! On each of them the server is started again, and has to have what it
//! answered for (`Promise`). Its own repairs at the start can be cut off in the
//! same way. A server can also be killed without a power failure: the next
//! process then sees the changes, but they are still not certain.
//!
//! Not covered: a disk that loses synced data, and damage to files that nobody
//! writes to (the hashes find that).

use super::*;
use crate::disk::Event;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::LazyLock;

const BLOCK: &str = "00000000-0000-4000-8000-000000000001";
const SHARD: &str = "s";
const GOOD: &str = "the block";
const JUNK: &str = "something else";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Node {
    Dir,
    /// An index into `Disk::files`.
    File(usize),
}

#[derive(Debug, Clone, Default)]
struct File {
    synced: Vec<u8>,
    /// What was written since.
    written: Option<Vec<u8>>,
}

/// One change to names: what each path is after it.
type Change = Vec<(PathBuf, Option<Node>)>;

/// The files of a directory with their data; None is a directory.
type Tree = BTreeMap<PathBuf, Option<Vec<u8>>>;

/// A disk, by paths below the root of the test.
#[derive(Debug, Clone, Default)]
struct Disk {
    certain: BTreeMap<PathBuf, Node>,
    /// Changes that were not synced, in their order.
    pending: Vec<Change>,
    files: Vec<File>,
}

fn apply(names: &mut BTreeMap<PathBuf, Node>, change: &Change) {
    for (path, node) in change {
        match node {
            Some(node) => names.insert(path.clone(), *node),
            None => names.remove(path),
        };
    }
}

impl Disk {
    /// A disk on which all of `tree` is certain.
    fn of(tree: &Tree) -> Self {
        let mut disk = Disk::default();
        for (path, data) in tree {
            let node = match data {
                None => Node::Dir,
                Some(data) => {
                    disk.files.push(File {
                        synced: data.clone(),
                        written: None,
                    });
                    Node::File(disk.files.len() - 1)
                }
            };
            disk.certain.insert(path.clone(), node);
        }
        disk
    }

    /// The names that a process sees.
    fn seen(&self) -> BTreeMap<PathBuf, Node> {
        let mut names = self.certain.clone();
        for change in &self.pending {
            apply(&mut names, change);
        }
        names
    }

    fn file(&mut self, path: &Path) -> &mut File {
        match self.seen()[path] {
            Node::File(n) => &mut self.files[n],
            Node::Dir => panic!("{path:?} is a directory"),
        }
    }

    fn change(&mut self, event: Event, root: &Path) {
        let name = |path: &Path| path.strip_prefix(root).unwrap().to_path_buf();
        match event {
            Event::CreateDir(path) => self.pending.push(vec![(name(path), Some(Node::Dir))]),
            Event::Create(path) => {
                if self.seen().contains_key(&name(path)) {
                    self.file(&name(path)).written = Some(vec![]);
                } else {
                    self.files.push(File::default());
                    let new = Node::File(self.files.len() - 1);
                    self.pending.push(vec![(name(path), Some(new))]);
                }
            }
            Event::Write(path, data) => self.file(&name(path)).written = Some(data.to_vec()),
            Event::SyncFile(path) => {
                let file = self.file(&name(path));
                if let Some(written) = file.written.take() {
                    file.synced = written;
                }
            }
            Event::Link(from, to) => {
                let node = self.seen()[&name(from)];
                self.pending.push(vec![(name(to), Some(node))]);
            }
            Event::Rename(from, to) => {
                let node = self.seen()[&name(from)];
                let change = vec![(name(from), None), (name(to), Some(node))];
                self.pending.push(change);
            }
            Event::Remove(path) => self.pending.push(vec![(name(path), None)]),
            Event::SyncDir(dir) => self.sync_dir(&name(dir)),
        }
    }

    /// Makes the changes certain that have a name in `dir`. A rename from
    /// another directory is certain there, too, and what happened to its old
    /// name before does not count any more.
    fn sync_dir(&mut self, dir: &Path) {
        let mut left: Vec<Change> = vec![];
        for change in std::mem::take(&mut self.pending) {
            if change.iter().any(|(path, _)| path.parent() == Some(dir)) {
                for earlier in &mut left {
                    earlier.retain(|(path, _)| change.iter().all(|(now, _)| now != path));
                }
                apply(&mut self.certain, &change);
            } else {
                left.push(change);
            }
        }
        left.retain(|change| !change.is_empty());
        self.pending = left;
    }

    fn tree(&self, names: &BTreeMap<PathBuf, Node>, data: impl Fn(usize) -> Vec<u8>) -> Tree {
        let mut tree = Tree::new();
        for (path, node) in names {
            let parent = path.parent().unwrap();
            // The names in a directory that is missing are, too.
            if parent == Path::new("") || tree.get(parent) == Some(&None) {
                let data = match node {
                    Node::Dir => None,
                    Node::File(n) => Some(data(*n)),
                };
                tree.insert(path.clone(), data);
            }
        }
        tree
    }

    /// What a process sees.
    fn now(&self) -> Tree {
        self.tree(&self.seen(), |n| {
            let file = &self.files[n];
            file.written.as_ref().unwrap_or(&file.synced).clone()
        })
    }

    /// Everything that a power failure can leave.
    fn after_power_failure(&self) -> Vec<Tree> {
        assert!(self.pending.len() <= 16, "{:?}", self.pending);
        let unsynced: Vec<usize> = (0..self.files.len())
            .filter(|n| self.files[*n].written.is_some())
            .collect();
        let mut trees = BTreeSet::new();
        for some in 0u32..1 << self.pending.len() {
            let mut names = self.certain.clone();
            for (n, change) in self.pending.iter().enumerate() {
                if some & 1 << n != 0 {
                    apply(&mut names, change);
                }
            }
            for mut left in 0..4usize.pow(unsynced.len() as u32) {
                let mut data = HashMap::new();
                for n in &unsynced {
                    let file = &self.files[*n];
                    let written = file.written.as_ref().unwrap();
                    let kept = match left % 4 {
                        0 => file.synced.clone(),
                        1 => written[..written.len() / 2].to_vec(),
                        2 => vec![0; written.len()],
                        _ => written.clone(),
                    };
                    data.insert(*n, kept);
                    left /= 4;
                }
                trees.insert(self.tree(&names, |n| {
                    let kept = data.get(&n);
                    kept.unwrap_or(&self.files[n].synced).clone()
                }));
            }
        }
        trees.into_iter().collect()
    }

    /// Equal for disks that differ only in the numbers of files and in the
    /// names of temporary ones.
    fn key(&self) -> String {
        let show = |names: &mut dyn Iterator<Item = (&PathBuf, Option<Node>)>| {
            let mut shown: Vec<String> = names
                .map(|(path, node)| match node {
                    Some(Node::File(n)) => format!("{} {:?}", plain(path), self.files[n]),
                    other => format!("{} {other:?}", plain(path)),
                })
                .collect();
            shown.sort();
            shown
        };
        let certain = show(&mut self.certain.iter().map(|(p, n)| (p, Some(*n))));
        let pending = self.pending.iter();
        let pending: Vec<_> = pending
            .map(|c| show(&mut c.iter().map(|(p, n)| (p, *n))))
            .collect();
        format!("{certain:?} {pending:?}")
    }
}

/// A path without what makes the name of a temporary file unique.
fn plain(path: &Path) -> String {
    let path = path.to_str().unwrap();
    match path.strip_suffix(".tmp").map(|p| p.rsplitn(3, '.')) {
        Some(mut parts) => format!("{}.tmp", parts.nth(2).unwrap_or(path)),
        None => path.to_string(),
    }
}

/// What the server has answered for, and what else may be there.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
struct Promise {
    /// It has a copy.
    held: bool,
    /// The data that a copy may have.
    data: BTreeSet<&'static str>,
    /// A copy may be one that its own hashes show to be bad.
    bad: bool,
    /// The names that a copy may have.
    names: BTreeSet<u64>,
    /// The term below which writes are refused.
    term: u64,
}

/// What a server does.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Op {
    /// A client's write of this data.
    Write(&'static str),
    /// A REPLICATE: a copy with this name and the good data.
    Copy(u64),
    /// Repairs its copy with the good data.
    Repair,
    MoveToCold,
    /// A DELETE of the copy that is there.
    Delete,
    /// A Master with the next term.
    Term,
}

const OPS: [Op; 8] = [
    Op::Write(GOOD),
    Op::Write(JUNK),
    Op::Copy(1),
    Op::Copy(2),
    Op::Repair,
    Op::MoveToCold,
    Op::Delete,
    Op::Term,
];

#[derive(Debug, Clone, Default)]
struct State {
    disk: Disk,
    promise: Promise,
}

struct Recording {
    state: State,
    /// The state after each change.
    history: Vec<State>,
    /// Syncs of block directories until one fails.
    fail_in: Option<usize>,
}

/// The directories whose changes are recorded.
static RECORDINGS: LazyLock<Mutex<HashMap<PathBuf, Arc<Mutex<Recording>>>>> =
    LazyLock::new(Default::default);

/// Runs a change of `disk.rs`, and records it if it is in a directory of this
/// test.
pub(crate) fn change<'a, T>(
    path: &Path,
    run: impl FnOnce() -> std::io::Result<T>,
    event: impl FnOnce() -> Event<'a>,
) -> std::io::Result<T> {
    let found = {
        let recordings = RECORDINGS.lock().unwrap();
        let mut found = recordings.iter().filter(|(root, _)| path.starts_with(root));
        found.next().map(|(root, r)| (root.clone(), r.clone()))
    };
    let Some((root, recording)) = found else {
        return run();
    };
    let mut recording = recording.lock().unwrap();
    let event = event();
    if matches!(event, Event::SyncDir(dir) if dir.ends_with("hot") || dir.ends_with("cold")) {
        if recording.fail_in == Some(0) {
            recording.fail_in = None;
            return Err(std::io::Error::other("the disk does not answer"));
        }
        recording.fail_in = recording.fail_in.map(|n| n - 1);
    }
    let done = run()?;
    recording.state.disk.change(event, &root);
    let state = recording.state.clone();
    recording.history.push(state);
    Ok(done)
}

fn read_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(root).unwrap().to_path_buf();
            if path.is_dir() {
                tree.insert(name, None);
                dirs.push(path);
            } else {
                tree.insert(name, Some(std::fs::read(path).unwrap()));
            }
        }
    }
    tree
}

/// One process of the server, from its start on.
struct Life {
    root: tempfile::TempDir,
    server: MyChunkServer,
    recording: Arc<Mutex<Recording>>,
}

impl Life {
    fn start(from: &State, fail_in: Option<usize>) -> Life {
        static TLS: LazyLock<ClusterTls> =
            LazyLock::new(|| dfs_common::security::test_certs::throwaway(&[Role::ChunkServer]));
        let root = tempfile::tempdir().unwrap();
        for (path, data) in from.disk.now() {
            let path = root.path().join(path);
            match data {
                None => std::fs::create_dir(path).unwrap(),
                Some(data) => std::fs::write(path, data).unwrap(),
            }
        }
        let recording = Arc::new(Mutex::new(Recording {
            state: from.clone(),
            history: vec![],
            fail_in: None,
        }));
        let mut recordings = RECORDINGS.lock().unwrap();
        recordings.insert(root.path().to_path_buf(), recording.clone());
        drop(recordings);
        let dir = |name| root.path().join("data").join(name);
        let server = MyChunkServer::new(dir("hot"), Some(dir("cold")), vec![], TLS.clone());
        recording.lock().unwrap().fail_in = fail_in;
        Life {
            root,
            server,
            recording,
        }
    }

    fn promise(&self, change: impl FnOnce(&mut Promise)) {
        let mut recording = self.recording.lock().unwrap();
        change(&mut recording.state.promise);
        let state = recording.state.clone();
        recording.history.push(state);
    }

    async fn run(&self, op: Op) {
        let server = &self.server;
        let term = server.fences.current(SHARD);
        let before = self.recording.lock().unwrap().state.promise.clone();
        // A command that is answered with an error may have been carried out
        // in part.
        let made = |data, name| {
            move |p: &mut Promise| {
                p.held = true;
                p.data = BTreeSet::from([data]);
                p.bad = false;
                p.names = BTreeSet::from([name]);
            }
        };
        match op {
            Op::Write(data) => {
                let request = WriteBlockRequest {
                    block_id: BLOCK.into(),
                    data: data.into(),
                    expected_blake3: integrity::hash(data.as_bytes()).to_vec(),
                    master_term: term,
                    shard_id: SHARD.into(),
                    ..Default::default()
                };
                self.promise(|p| {
                    p.data.insert(data);
                    // The hashes of one write that was cut off, and the data
                    // of another.
                    p.bad |= p.data.len() > 1;
                    p.names.insert(0);
                });
                let answer = server.write_block(Request::new(request)).await;
                if answer.is_ok_and(|a| a.into_inner().success) {
                    // The name of a REPLICATE that failed may be there: too
                    // high a name, which copy_name.rs allows.
                    let name = copy_name::read(&server.storage_dir, BLOCK).unwrap();
                    self.promise(made(data, name));
                } else if before.held {
                    self.promise(|p| *p = before);
                }
            }
            Op::Copy(name) => {
                let request = crate::dfs::ReplicateBlockRequest {
                    block_id: BLOCK.into(),
                    data: GOOD.into(),
                    expected_blake3: integrity::hash(GOOD.as_bytes()).to_vec(),
                    master_term: term,
                    shard_id: SHARD.into(),
                    restore: true,
                    copy_name: name,
                    ..Default::default()
                };
                self.promise(|p| {
                    p.bad |= p.data.contains(JUNK);
                    p.data.insert(GOOD);
                    p.names.insert(name);
                });
                let answer = server.replicate_block(Request::new(request)).await;
                if answer.is_ok_and(|a| a.into_inner().success) {
                    self.promise(made(GOOD, name));
                }
            }
            Op::Repair => {
                self.promise(|p| {
                    p.bad |= p.data.contains(JUNK);
                    p.data.insert(GOOD);
                });
                let _block = server.block_lock(BLOCK).lock().await;
                let hash = integrity::hash(GOOD.as_bytes());
                let done = server.replace_block(BLOCK, GOOD.into(), &hash).await;
                if done.is_ok() {
                    self.promise(|p| {
                        p.held = true;
                        p.data = BTreeSet::from([GOOD]);
                        p.bad = false;
                    });
                }
            }
            Op::MoveToCold => {
                let _ = server.move_block_to_cold(BLOCK).await;
            }
            Op::Delete => {
                // A copy that comes back may have lost its name.
                self.promise(|p| {
                    p.held = false;
                    p.names.insert(0);
                });
                let name = copy_name::read(&server.storage_dir, BLOCK).unwrap();
                let done = server.delete_copy(SHARD, term, BLOCK, Some(name)).await;
                if done.is_ok() {
                    assert!(!server.holds(BLOCK));
                }
            }
            Op::Term => {
                server.observe_master_term(SHARD, term + 1).await;
                self.promise(|p| p.term = term + 1);
            }
        }
    }

    /// What is wrong with the server, just started after a power failure.
    fn check(&self, promise: &Promise) -> Result<(), String> {
        let server = &self.server;
        let term = server.fences.current(SHARD);
        if term < promise.term {
            return Err(format!("the term is {term}"));
        }
        if !server.holds(BLOCK) {
            return match promise.held {
                true => Err("the block is gone".into()),
                false => self.leftovers(),
            };
        }
        match server.read_verified(BLOCK) {
            Ok((data, _)) if promise.data.iter().any(|d| d.as_bytes() == data) => {}
            Ok((data, _)) => return Err(format!("the block has {data:?}")),
            Err(_) if promise.bad => {}
            Err(e) => return Err(e),
        }
        let name = copy_name::read(&server.storage_dir, BLOCK).map_err(|e| e.to_string())?;
        if !promise.names.contains(&name) {
            return Err(format!("the copy has the name {name}"));
        }
        self.leftovers()
    }

    /// Files that belong to nothing.
    fn leftovers(&self) -> Result<(), String> {
        let tree = read_tree(self.root.path());
        let files = tree.keys().filter(|p| !p.starts_with("data/hot/.state"));
        for path in files {
            let text = path.to_str().unwrap();
            let left = match (text.strip_suffix(".b3"), text.strip_suffix(".name")) {
                (Some(block), _) => !tree.contains_key(Path::new(block)),
                (_, Some(_)) => !self.server.holds(BLOCK),
                _ => text.ends_with(".tmp"),
            };
            if left {
                return Err(format!("{text} was left"));
            }
        }
        Ok(())
    }

    /// The states of this process, one after each change.
    fn end(self) -> Vec<State> {
        RECORDINGS.lock().unwrap().remove(self.root.path());
        let recording = self.recording.lock().unwrap();
        // Nothing changes the disk without `disk.rs`.
        assert_eq!(read_tree(self.root.path()), recording.state.disk.now());
        recording.history.clone()
    }
}

/// Looks at everything that a power failure can leave, each thing once.
#[derive(Default)]
struct Checks {
    done: Mutex<HashSet<(String, Promise)>>,
    /// The disks that were found, with all on them certain, repaired.
    found: Mutex<Vec<State>>,
}

impl Checks {
    /// Checks each state that a power failure can leave of one in `history`,
    /// and of the repairs after it.
    fn power_failure(&self, history: &[State]) -> Result<(), String> {
        let mut todo: Vec<(State, usize)> = history.iter().map(|s| (s.clone(), 0)).collect();
        while let Some((state, failures)) = todo.pop() {
            for tree in state.disk.after_power_failure() {
                let left = State {
                    disk: Disk::of(&tree),
                    promise: state.promise.clone(),
                };
                let key = (left.disk.key(), left.promise.clone());
                if !self.done.lock().unwrap().insert(key) {
                    continue;
                }
                let life = Life::start(&left, None);
                life.check(&left.promise)
                    .map_err(|e| format!("{e}\n  of {:?}\n  was left {tree:?}", state.promise))?;
                let repairs = life.end();
                let repaired = repairs.last().unwrap_or(&left).clone();
                self.found.lock().unwrap().push(repaired);
                // Each failure can leave one more temporary file, so there is no
                // end to them.
                if failures < 1 {
                    todo.extend(repairs.into_iter().map(|s| (s, failures + 1)));
                }
            }
        }
        Ok(())
    }
}

/// Every sequence of `n` ops.
fn sequences(n: usize) -> Vec<Vec<Op>> {
    (0..n).fold(vec![vec![]], |all, _| {
        all.iter()
            .flat_map(|ops| OPS.iter().map(move |op| [&ops[..], &[*op]].concat()))
            .collect()
    })
}

/// Runs a process from `state` for these ops, and looks at what a power
/// failure leaves; with `failing`, one more for each of its syncs of a block
/// directory, which fails. Returns every state in which it can be killed.
fn live(state: &State, ops: &[Op], failing: bool, checks: &Checks) -> Result<Vec<State>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut killed = vec![];
    let mut fail_in = failing.then_some(0);
    loop {
        let life = Life::start(state, fail_in);
        if life.server.fences.current(SHARD) == 0 {
            runtime.block_on(life.run(Op::Term));
        }
        for op in ops {
            runtime.block_on(life.run(*op));
        }
        let failed = life.recording.lock().unwrap().fail_in.is_none();
        let history = life.end();
        checks
            .power_failure(&history)
            .map_err(|e| format!("{ops:?}, failing sync {fail_in:?}: {e}"))?;
        killed.extend(history);
        // Until no sync was left to fail.
        match fail_in {
            Some(n) if failed => fail_in = Some(n + 1),
            _ => return Ok(killed),
        }
    }
}

/// `live` from each state for each of these sequences of ops.
fn lives(
    from: &[State],
    ops: &[Vec<Op>],
    failing: bool,
    checks: &Checks,
) -> Result<Vec<State>, String> {
    let all: Vec<_> = from
        .iter()
        .flat_map(|state| ops.iter().map(move |ops| (state, ops)))
        .collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let run = || {
        let (mut seen, mut killed) = (HashSet::new(), vec![]);
        while let Some((state, ops)) =
            all.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
        {
            for state in live(state, ops, failing, checks)? {
                if seen.insert((state.disk.key(), state.promise.clone())) {
                    killed.push(state);
                }
            }
        }
        Ok(killed)
    };
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..threads).map(|_| scope.spawn(run)).collect();
        let killed = threads.into_iter().map(|t| t.join().unwrap());
        Ok(killed.collect::<Result<Vec<_>, String>>()?.concat())
    })
}

/// `CONFORMANCE_FULL=1` (formal/check.sh) runs longer lives.
#[test]
fn what_was_answered_survives_a_power_failure_conformance() {
    let full = std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1");
    let run = |first: &[Vec<Op>], failing| -> Result<(), String> {
        let checks = Checks::default();
        let mut from = lives(&[State::default()], first, failing, &checks)?;
        // A server goes on after a power failure as well.
        let mut seen = HashSet::new();
        from.extend(checks.found.lock().unwrap().drain(..));
        from.retain(|s| seen.insert((s.disk.key(), s.promise.clone())));
        lives(&from, &sequences(1), false, &checks)?;
        let checked = checks.done.lock().unwrap().len();
        println!("{} states to go on from, {checked} checked", from.len());
        Ok(())
    };
    let result = if full {
        run(&sequences(3), false).and_then(|()| run(&sequences(2), true))
    } else {
        // A copy in one directory and its name in the other, which need a
        // sync each.
        let apart = vec![Op::Write(JUNK), Op::MoveToCold, Op::Copy(1)];
        run(&[sequences(2), vec![apart]].concat(), false)
    };
    result.unwrap_or_else(|e| panic!("{e}"));
}
