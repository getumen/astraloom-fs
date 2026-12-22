//! Checks a replica on disk against formal/tla/DiskState.tla
//! (DiskState.cfg), with `RaftCore`, `RangeDisk` and RocksDB, over power
//! failures.
//!
//! The replica is a follower: it appends entries and installs snapshots that
//! a leader sends, applies what is committed, and cuts its log. A power
//! failure is a copy of the database's files in which the write-ahead log
//! ends after some of the writes since the last sync: RocksDB hands each
//! write to the operating system at once, so the length of the file after it
//! says where it ends.
//!
//! The test explores every reachable state, each reached again from an empty
//! database, checks AppliedOnce and NothingMissing, and that a snapshot
//! taken from the replica holds exactly the state the log was cut at. It
//! must reach as many states as TLC. A restart also cuts the log
//! (`RangeDisk::resume`), which the model has as a step of its own, so the
//! test takes the state between the two into account.

use super::*;
use crate::power_failure::{copy_cut, wal_len};
use crate::raft::{
    load_raft_state, AppendEntriesArgs, ClusterConfiguration, Command, InstallSnapshotArgs,
    LogEntry,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

const MAX_INDEX: usize = 4;
const MAX_CRASHES: usize = 2;
/// Distinct states TLC finds for DiskState.cfg.
const TLC_STATES: usize = 200;

#[derive(Clone, Copy, Debug)]
enum Step {
    Append,
    Apply,
    Compact,
    Install(usize),
    /// A power failure that leaves this many of the unsynced writes.
    Crash(usize),
    /// A power failure while the last write was on its way: its end is
    /// missing, so none of it may show. This is a Crash before that write.
    Torn,
}

fn key(i: usize) -> Vec<u8> {
    format!("entry{i}").into_bytes()
}

fn batch(i: usize) -> WriteBatch {
    let mut batch = WriteBatch::default();
    batch.put(key(i), [i as u8]);
    // Shows an entry applied after a later one.
    batch.put("last", [i as u8]);
    batch
}

/// What the state holds after the first `n` entries.
fn state_after(n: usize) -> Vec<(Key, Value)> {
    let mut pairs: Vec<_> = (1..=n).map(|i| (key(i), vec![i as u8])).collect();
    if n > 0 {
        pairs.push((b"last".to_vec(), vec![n as u8]));
    }
    pairs
}

fn config() -> ClusterConfiguration {
    ClusterConfiguration::Simple {
        members: (1..=3)
            .map(|n| (n, format!("https://n{n}:1")))
            .collect::<HashMap<_, _>>(),
        version: 0,
    }
}

struct Replica {
    root: tempfile::TempDir,
    dir: PathBuf,
    disk: RangeDisk,
    core: RaftCore<WriteBatch>,
    /// Length of the write-ahead log after the last sync, and after each
    /// write since.
    ends: Vec<u64>,
    /// The applied index at each of `ends`.
    applied: Vec<usize>,
    crashes: usize,
}

fn open(dir: &Path) -> (RangeDisk, RaftCore<WriteBatch>) {
    let db = Arc::new(crate::power_failure::open(dir));
    let bounds = Bounds {
        start: b"a".to_vec(),
        end: Some(b"z".to_vec()),
    };
    let disk = RangeDisk::new(db, 7, bounds);
    let persisted = load_raft_state(&disk).unwrap();
    let core = RaftCore::new(1, "n1".into(), persisted, config());
    (disk, core)
}

impl Replica {
    fn new() -> Self {
        // On a file system in memory if there is one: thousands of syncs.
        let shm = Path::new("/dev/shm");
        let root = if shm.is_dir() {
            tempfile::tempdir_in(shm).unwrap()
        } else {
            tempfile::tempdir().unwrap()
        };
        let dir = root.path().join("0");
        let (disk, core) = open(&dir);
        let mut replica = Replica {
            root,
            dir,
            disk,
            core,
            ends: vec![],
            applied: vec![],
            crashes: 0,
        };
        replica.synced();
        replica
    }

    fn end(&self) -> u64 {
        wal_len(&self.dir)
    }

    fn synced(&mut self) {
        self.ends = vec![self.end()];
        self.applied = vec![self.disk.applied().unwrap()];
    }

    fn append_args(
        &self,
        entries: Vec<LogEntry<WriteBatch>>,
        commit: usize,
    ) -> AppendEntriesArgs<WriteBatch> {
        let last = self.core.last_log_index();
        AppendEntriesArgs {
            term: 1,
            leader_id: 2,
            prev_log_index: last,
            prev_log_term: if last == 0 { 0 } else { 1 },
            entries,
            leader_commit: commit,
            leader_address: "n2".into(),
            read_round: 0,
        }
    }

    fn take(&mut self, step: Step) {
        match step {
            Step::Append => {
                let index = self.core.last_log_index() + 1;
                let entry = LogEntry {
                    term: 1,
                    command: Command::App(batch(index)),
                };
                let args = self.append_args(vec![entry], index);
                let reply = self.core.handle_append_entries(&args, &self.disk).unwrap();
                assert!(reply.success);
                self.synced();
            }
            Step::Apply => {
                let index = self.disk.applied().unwrap() + 1;
                assert!(index <= self.core.commit_index);
                let entry = &self.core.log[index - self.core.last_included_index];
                let Command::App(batch) = &entry.command else {
                    panic!("{entry:?}")
                };
                self.disk.apply(index, Some(batch)).unwrap();
                self.ends.push(self.end());
                self.applied.push(index);
            }
            Step::Compact => {
                let applied = self.disk.applied().unwrap();
                self.core.compact(applied, &[], &self.disk).unwrap();
                self.synced();
            }
            Step::Install(n) => {
                let data = encode_parts(&self.disk.descriptor(), state_after(n)).unwrap();
                let args = InstallSnapshotArgs {
                    term: 1,
                    leader_id: 2,
                    last_included_index: n,
                    last_included_term: 1,
                    config: config(),
                    data,
                    read_round: 0,
                };
                let applied = self.disk.applied().unwrap();
                self.core
                    .handle_install_snapshot(&args, applied, &self.disk)
                    .unwrap();
                self.synced();
            }
            Step::Crash(left) => {
                let survived = self.applied[left];
                self.power_failure(self.ends[left]);
                assert_eq!(self.disk.applied().unwrap(), survived);
            }
            Step::Torn => self.power_failure(self.end() - 1),
        }
    }

    /// Starts again from the files as they are, but with the write-ahead log
    /// cut at `end`.
    fn power_failure(&mut self, end: u64) {
        self.crashes += 1;
        let dir = self.root.path().join(self.crashes.to_string());
        copy_cut(&self.dir, &dir, end);
        let (disk, core) = open(&dir);
        (self.dir, self.disk, self.core) = (dir, disk, core);
        // What is in the log is taken to be committed.
        self.core.resume(self.disk.applied().unwrap()).unwrap();
        self.core.commit_index = self.core.last_log_index();
        self.synced();
    }

    fn steps(&self) -> Vec<Step> {
        let (last, applied) = (self.core.last_log_index(), self.disk.applied().unwrap());
        let mut steps = Vec::new();
        if last < MAX_INDEX {
            steps.push(Step::Append);
        }
        if applied < last {
            steps.push(Step::Apply);
        }
        if applied > self.core.last_included_index {
            steps.push(Step::Compact);
        }
        steps.extend(((last + 1)..=MAX_INDEX).map(Step::Install));
        if self.crashes < MAX_CRASHES {
            steps.extend((0..self.ends.len()).map(Step::Crash));
            if self.end() > 0 {
                steps.push(Step::Torn);
            }
        }
        steps
    }

    /// The model's variables: the state follows from the applied index.
    fn key(&self) -> (usize, usize, Vec<usize>, usize) {
        (
            self.core.last_included_index,
            self.core.last_log_index(),
            self.applied.clone(),
            self.crashes,
        )
    }

    fn check(&self, path: &[Step]) {
        let applied = self.disk.applied().unwrap();
        assert_eq!(
            self.disk.view().scan(b"", None, 100).unwrap(),
            state_after(applied),
            "AppliedOnce: after {path:?}"
        );
        assert!(
            applied >= self.core.last_included_index && applied <= self.core.last_log_index(),
            "NothingMissing: after {path:?}"
        );
        let pinned = self.disk.read_snapshot().unwrap();
        if let Some(data) = &pinned {
            assert_eq!(
                decode(data).unwrap().1,
                state_after(self.core.last_included_index),
                "the snapshot to send, after {path:?}"
            );
        }
        // It is there whenever this process cut the log.
        if matches!(path.last(), Some(Step::Compact | Step::Install(_))) {
            assert!(pinned.is_some(), "after {path:?}");
        }
    }
}

#[test]
fn a_replica_on_disk_conforms_to_the_model_over_power_failures() {
    let mut seen = HashSet::from([Replica::new().key()]);
    let mut paths: Vec<Vec<Step>> = vec![vec![]];
    while let Some(path) = paths.pop() {
        let replay = |path: &[Step]| {
            let mut replica = Replica::new();
            for step in path {
                replica.take(*step);
            }
            replica
        };
        for step in replay(&path).steps() {
            let mut next = path.clone();
            next.push(step);
            // Checked even if the state is known: its key says what the state
            // should be, not what it is.
            let replica = replay(&next);
            replica.check(&next);
            if seen.insert(replica.key()) {
                paths.push(next);
            }
        }
    }
    assert_eq!(seen.len(), TLC_STATES);
}

/// A restarted replica goes on where it was, and has a snapshot for a peer
/// that is behind; a snapshot older than its state only cuts the log.
#[test]
fn a_restarted_replica_has_a_snapshot_to_send() {
    for compacted in [false, true] {
        let mut replica = Replica::new();
        for step in [
            Step::Append,
            Step::Append,
            Step::Append,
            Step::Apply,
            Step::Apply,
        ] {
            replica.take(step);
        }
        if compacted {
            replica.take(Step::Compact);
        }
        let dir = replica.root.path().join("0");
        let root = replica.root;
        drop(replica.disk);
        let (disk, mut core) = open(&dir);
        disk.resume(&mut core).unwrap();
        assert_eq!((core.commit_index, core.last_included_index), (2, 2));
        disk.apply(3, Some(&batch(3))).unwrap();
        let args = core.snapshot_args(&disk).unwrap();
        assert_eq!(args.last_included_index, 2);
        assert_eq!(decode(&args.data).unwrap().1, state_after(2));
        drop(root);
    }
    // Entries 1 to 3 applied, then a snapshot at 2.
    let mut replica = Replica::new();
    for step in [
        Step::Append,
        Step::Append,
        Step::Append,
        Step::Apply,
        Step::Apply,
        Step::Apply,
    ] {
        replica.take(step);
    }
    let mut older = Replica::new();
    older.take(Step::Install(2));
    let mut args = older.core.snapshot_args(&older.disk).unwrap();
    args.term = 1;
    let (_, restore) = replica
        .core
        .handle_install_snapshot(&args, 3, &replica.disk)
        .unwrap();
    assert!(!restore);
    assert_eq!(replica.core.last_included_index, 2);
    assert_eq!(replica.disk.applied().unwrap(), 3);
    assert_eq!(
        replica.disk.view().scan(b"", None, 100).unwrap(),
        state_after(3)
    );
}

/// Ranges side by side in one database do not see each other's keys.
#[test]
fn a_view_shows_only_its_range() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(DB::open_default(dir.path()).unwrap());
    let range = |id, start: &str, end: Option<&str>| {
        let bounds = Bounds {
            start: start.into(),
            end: end.map(Into::into),
        };
        RangeDisk::new(db.clone(), id, bounds)
    };
    let (left, right) = (range(1, "", Some("m")), range(2, "m", None));
    let put = |key: &str| {
        let mut batch = WriteBatch::default();
        batch.put(key, "v");
        batch
    };
    left.apply(1, Some(&put("lz"))).unwrap();
    right.apply(1, Some(&put("m"))).unwrap();
    right.apply(2, Some(&put("\u{10ffff}"))).unwrap();
    assert!(left.apply(2, Some(&put("m"))).is_err());
    assert!(right.apply(3, Some(&put("lz"))).is_err());
    assert!(right.apply(5, None).is_err(), "not the next entry");
    let keys = |disk: &RangeDisk| {
        let pairs = disk.view().scan(b"", None, 9).unwrap();
        pairs.into_iter().map(|(k, _)| k).collect::<Vec<_>>()
    };
    assert_eq!(keys(&left), [b"lz".to_vec()]);
    assert_eq!(keys(&right), [b"m".to_vec(), "\u{10ffff}".into()]);
    assert!(left.view().get(b"m").is_err());
    let before = left.view();
    left.apply(2, Some(&put("a"))).unwrap();
    assert_eq!(
        before.scan(b"", None, 9).unwrap().len(),
        1,
        "a view is fixed"
    );
}

/// A power failure at any byte of a split leaves one range with all keys, or
/// two that share them.
#[test]
fn a_split_is_there_entirely_or_not_at_all() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("db");
    let db = Arc::new(crate::power_failure::open(&dir));
    let all = Bounds {
        start: vec![],
        end: None,
    };
    let disk = RangeDisk::new(db.clone(), 1, all.clone());
    disk.create().unwrap();
    let mut batch = WriteBatch::default();
    for key in ["a", "m", "z"] {
        batch.put(key, "v");
    }
    disk.apply(1, Some(&batch)).unwrap();
    let before = wal_len(&dir);
    disk.apply_split((2, 1), b"m", 2, config()).unwrap();
    let after = wal_len(&dir);
    drop((disk, db));

    let keys = |disk: &RangeDisk| -> Vec<Key> {
        let pairs = disk.view().scan(b"", None, 9).unwrap();
        pairs.into_iter().map(|(key, _)| key).collect()
    };
    let mut split = 0;
    for end in before..=after {
        let copy = root.path().join(end.to_string());
        copy_cut(&dir, &copy, end);
        let db = Arc::new(crate::power_failure::open(&copy));
        let left = RangeDisk::load(&db, 1).unwrap().unwrap();
        let right = RangeDisk::load(&db, 2).unwrap();
        let ranges = ranges_on_disk(&db).unwrap();
        match (left.applied().unwrap(), right) {
            (1, None) => {
                assert_eq!((left.descriptor().bounds, ranges), (all.clone(), vec![1]));
                assert_eq!(keys(&left).len(), 3);
            }
            (2, Some(right)) => {
                split += 1;
                assert_eq!(ranges, [1, 2]);
                assert_eq!(keys(&left), [b"a"]);
                assert_eq!(keys(&right), [b"m", b"z"]);
                let versions = (left.descriptor().version, right.descriptor().version);
                assert_eq!(versions, (1, 1));
                let state = load_raft_state::<WriteBatch, _>(&right).unwrap();
                assert_eq!((state.0, state.3, state.4), (1, 1, 1), "term and start");
                let mut core = RaftCore::new(1, "n1".into(), state, no_config());
                right.resume(&mut core).unwrap();
                assert!(core.is_voter(), "it knows its members");
                assert!(right.read_snapshot().unwrap().is_some());
            }
            (applied, right) => panic!("at byte {end}: {applied}, {}", right.is_some()),
        }
    }
    assert_eq!(split, 1, "only when all of it is there");
}

fn no_config() -> ClusterConfiguration {
    ClusterConfiguration::Simple {
        members: HashMap::new(),
        version: 0,
    }
}
