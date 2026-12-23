//! A replica of a range on disk: its Raft log and its state, in the node's
//! database (docs/multi_raft.md).
//!
//! The state is where it is used: applying an entry writes its changes and
//! the applied index in one write, not synced, because the synced log applies
//! again what a power failure loses. The rules that make this safe are those
//! of formal/tla/DiskState.tla; two of them are that everything is in one
//! database, whose log keeps the order of all writes, and that installing a
//! snapshot is one write.
//!
//! A snapshot costs nothing until it is sent: when the Raft log is cut, the
//! database's own snapshot pins the state as it is then.

use crate::kv::{Key, Value, View, WriteBatch};
use crate::raft::{write_synced, ClusterConfiguration, Entry, RaftCore, RaftStore, SnapshotMeta};
use crate::range_store::{RangeId, RangeStore, STATE_KEYS};
use anyhow::{ensure, Context, Result};
use rocksdb::{Direction, IteratorMode, ReadOptions, SnapshotWithThreadMode, DB};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex, RwLock};

/// The keys `start <= key`, and `key < end` if there is an end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bounds {
    pub start: Key,
    pub end: Option<Key>,
}

/// What a range is. Part of its replicated state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Descriptor {
    pub range: RangeId,
    pub bounds: Bounds,
    /// Rises whenever the bounds change.
    pub version: u64,
    /// The index and term of every split of this range. A replica must not
    /// jump over one that is in its log (formal/tla/SplitQuorum.tla).
    pub splits: Vec<(usize, u64)>,
    /// See `View::floor`.
    pub floor: u64,
    /// The entry (index and term) that froze the range, to merge it into its
    /// left neighbour: until it is thawed nothing is written or read.
    pub frozen: Option<(usize, u64)>,
    /// For right neighbours that did not merge into this range: the index of
    /// the last freeze that was given up. No merge for it does anything.
    pub gave_up: Vec<(RangeId, usize)>,
    /// The ranges whose keys came here by merges.
    pub merged: Vec<Merged>,
}

/// A range that is no more. A replica of it can be left somewhere.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Merged {
    pub range: RangeId,
    pub into: RangeId,
    /// Its last entry that matters, and its splits.
    pub freeze: (usize, u64),
    pub splits: Vec<(usize, u64)>,
}

impl Descriptor {
    /// Whether merging `right` as of the entry `freeze` was given up here.
    pub fn has_given_up(&self, right: RangeId, freeze: usize) -> bool {
        let same = |(range, at): &(RangeId, usize)| *range == right && *at >= freeze;
        self.gave_up.iter().any(same)
    }

    pub(crate) fn give_up(&mut self, right: RangeId, freeze: usize) {
        if !self.has_given_up(right, freeze) {
            self.gave_up.retain(|(range, _)| *range != right);
            self.gave_up.push((right, freeze));
        }
    }
}

/// A snapshot of the database that keeps the database open.
struct OwnedSnapshot {
    /// Borrows from `db`; declared first, so dropped first.
    snapshot: SnapshotWithThreadMode<'static, DB>,
    _db: Arc<DB>,
}

impl OwnedSnapshot {
    fn new(db: &Arc<DB>) -> Self {
        // SAFETY: the reference points into the Arc's allocation, which does
        // not move and lives as long as `_db`; the snapshot is dropped before
        // `_db` and is not handed out with the 'static lifetime.
        let db_ref: &'static DB = unsafe { &*Arc::as_ptr(db) };
        OwnedSnapshot {
            snapshot: db_ref.snapshot(),
            _db: db.clone(),
        }
    }
}

/// The state of a range at one moment.
#[derive(Clone)]
pub struct DiskView {
    snapshot: Arc<OwnedSnapshot>,
    descriptor: Descriptor,
}

impl DiskView {
    /// The range as it was at that moment.
    pub fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }
}

impl View for DiskView {
    fn end(&self) -> Option<Key> {
        self.descriptor.bounds.end.clone()
    }

    fn floor(&self) -> u64 {
        self.descriptor.floor
    }

    fn get(&self, key: &[u8]) -> Result<Option<Value>> {
        ensure!(
            self.descriptor.bounds.contains(key),
            "a key of another range"
        );
        Ok(self.snapshot.snapshot.get(state_key(key))?)
    }

    fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<(Key, Value)>> {
        let (start, end) = self.descriptor.bounds.clip(start, end);
        if end.is_some_and(|end| end <= start) {
            return Ok(vec![]);
        }
        let mut options = ReadOptions::default();
        options.set_iterate_upper_bound(end.map_or(vec![STATE_KEYS + 1], state_key));
        self.snapshot
            .snapshot
            .iterator_opt(
                IteratorMode::From(&state_key(start), Direction::Forward),
                options,
            )
            .take(limit)
            .map(|item| {
                let (key, value) = item?;
                Ok((key[1..].to_vec(), value.to_vec()))
            })
            .collect()
    }
}

impl Bounds {
    pub fn overlaps(&self, other: &Bounds) -> bool {
        let before = |a: &Bounds, b: &Bounds| a.end.as_ref().is_some_and(|end| *end <= b.start);
        !before(self, other) && !before(other, self)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && self.end.as_deref().is_none_or(|end| key < end)
    }

    fn clip<'a>(&'a self, start: &'a [u8], end: Option<&'a [u8]>) -> (&'a [u8], Option<&'a [u8]>) {
        let end = match (end, self.end.as_deref()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        (start.max(&self.start), end)
    }
}

fn state_key(key: &[u8]) -> Vec<u8> {
    [&[STATE_KEYS], key].concat()
}

/// The index of the last entry in the state, among the range's Raft keys.
const APPLIED: &[u8] = b"applied";
const DESCRIPTOR: &[u8] = b"descriptor";

/// The entry a range made by a split starts after, and its term: its state is
/// not empty, so no replica may start from an empty log.
pub(crate) const SPLIT_START: (usize, u64) = (1, 1);

pub struct RangeDisk {
    db: Arc<DB>,
    log: RangeStore,
    descriptor: RwLock<Descriptor>,
    /// The state as of the entry the log was cut at last.
    pinned: Mutex<Option<DiskView>>,
    /// Raft keys of replicas that go with the next snapshot that is installed:
    /// their ranges are part of this one there.
    replaces: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
}

impl RangeDisk {
    /// A replica that is new, or whose descriptor on disk is `bounds` at
    /// version 0.
    pub fn new(db: Arc<DB>, range: RangeId, bounds: Bounds) -> Self {
        let descriptor = Descriptor {
            range,
            bounds,
            version: 0,
            splits: vec![],
            floor: 0,
            frozen: None,
            gave_up: vec![],
            merged: vec![],
        };
        Self {
            log: RangeStore::new(db.clone(), range),
            db,
            descriptor: RwLock::new(descriptor),
            pinned: Mutex::new(None),
            replaces: Default::default(),
        }
    }

    /// The replica of `range` that is on disk, if there is one.
    pub fn load(db: &Arc<DB>, range: RangeId) -> Result<Option<Self>> {
        let log = RangeStore::new(db.clone(), range);
        let Some(bytes) = log.get(DESCRIPTOR)? else {
            return Ok(None);
        };
        let descriptor = serde_json::from_slice(&bytes).context("Corrupted descriptor")?;
        Ok(Some(Self {
            log,
            db: db.clone(),
            descriptor: RwLock::new(descriptor),
            pinned: Mutex::new(None),
            replaces: Default::default(),
        }))
    }

    /// Stores a new replica's descriptor, so that `load` finds it.
    pub fn create(&self) -> Result<()> {
        let descriptor = serde_json::to_vec(&self.descriptor())?;
        self.log
            .write_batch(vec![(DESCRIPTOR.to_vec(), descriptor)], vec![])
    }

    /// Deletes the replica: its state, its log, and what it voted. The caller
    /// makes sure that nobody counts on it.
    pub fn destroy(&self) -> Result<()> {
        let bounds = self.descriptor().bounds;
        let mut write = rocksdb::WriteBatch::default();
        let end = bounds
            .end
            .as_deref()
            .map_or(vec![STATE_KEYS + 1], state_key);
        write.delete_range(state_key(&bounds.start), end);
        let (first, last) = self.log.span();
        write.delete_range(first, last);
        let mut synced = rocksdb::WriteOptions::default();
        synced.set_sync(true);
        Ok(self.db.write_opt(write, &synced)?)
    }

    pub fn descriptor(&self) -> Descriptor {
        self.descriptor.read().expect("Lock poisoned").clone()
    }

    /// The last entry whose changes are in the state.
    pub fn applied(&self) -> Result<usize> {
        self.log.get(APPLIED)?.map_or(Ok(0), |bytes| {
            let bytes = bytes.try_into().ok().context("Corrupted applied index")?;
            Ok(u64::from_be_bytes(bytes) as usize)
        })
    }

    /// Applies entry `index`, which must be the next one: the changes of
    /// `batch`, or none for an entry that is not for the state.
    pub fn apply(&self, index: usize, batch: Option<&WriteBatch>) -> Result<()> {
        ensure!(
            index == self.applied()? + 1,
            "entry {index} is not the next"
        );
        let bounds = self.descriptor().bounds;
        let mut write = rocksdb::WriteBatch::default();
        for (key, value) in batch.iter().flat_map(|b| &b.ops) {
            ensure!(bounds.contains(key), "a write outside the range");
            match value {
                Some(value) => write.put(state_key(key), value),
                None => write.delete(state_key(key)),
            }
        }
        write.put(self.log.key(APPLIED), (index as u64).to_be_bytes());
        Ok(self.db.write(write)?)
    }

    /// Applies entry `index`, which changes the descriptor only.
    pub fn apply_descriptor(&self, index: usize, descriptor: Descriptor) -> Result<()> {
        ensure!(
            index == self.applied()? + 1,
            "entry {index} is not the next"
        );
        let mut write = rocksdb::WriteBatch::default();
        write.put(self.log.key(DESCRIPTOR), serde_json::to_vec(&descriptor)?);
        write.put(self.log.key(APPLIED), (index as u64).to_be_bytes());
        self.db.write(write)?;
        *self.descriptor.write().expect("Lock poisoned") = descriptor;
        Ok(())
    }

    /// Applies entry `index`, which takes in the replica `right` of the next range,
    /// frozen by the entry `freeze`: its keys are this range's from now on, and
    /// its log goes with the same write.
    pub fn apply_merge(&self, index: usize, right: &RangeDisk, freeze: (usize, u64)) -> Result<()> {
        ensure!(
            index == self.applied()? + 1,
            "entry {index} is not the next"
        );
        let (mut left, right_was) = (self.descriptor(), right.descriptor());
        ensure!(
            right_was.frozen == Some(freeze)
                && left.bounds.end.as_ref() == Some(&right_was.bounds.start),
            "{right_was:?} cannot merge into {left:?}"
        );
        left.bounds.end = right_was.bounds.end;
        left.version = left.version.max(right_was.version) + 1;
        left.floor = left.floor.max(right_was.floor);
        for (range, at) in right_was.gave_up {
            left.give_up(range, at);
        }
        left.gave_up.retain(|(range, _)| *range != right_was.range);
        // A split gives both sides the list.
        for merged in right_was.merged {
            if !left.merged.contains(&merged) {
                left.merged.push(merged);
            }
        }
        left.merged.push(Merged {
            range: right_was.range,
            into: left.range,
            freeze,
            splits: right_was.splits,
        });
        let mut write = rocksdb::WriteBatch::default();
        let (first, last) = right.log.span();
        write.delete_range(first, last);
        write.put(self.log.key(DESCRIPTOR), serde_json::to_vec(&left)?);
        write.put(self.log.key(APPLIED), (index as u64).to_be_bytes());
        self.db.write(write)?;
        *self.descriptor.write().expect("Lock poisoned") = left;
        Ok(())
    }

    /// The next snapshot that is installed takes the place of `others`, too, in
    /// the same write.
    pub fn will_replace<'a>(&self, others: impl Iterator<Item = &'a RangeDisk>) {
        let spans = others.map(|other| other.log.span()).collect();
        *self.replaces.lock().expect("Mutex poisoned") = spans;
    }

    /// Whether the replica is still on disk.
    pub fn exists(&self) -> Result<bool> {
        Ok(self.log.get(DESCRIPTOR)?.is_some())
    }

    /// Applies the entry of `index` and `term`, which splits the range at
    /// `at`: the keys from there on belong to the new range `right`, whose
    /// replica starts on this node with this write, with the members `config`.
    pub fn apply_split(
        &self,
        (index, split_term): (usize, u64),
        at: &[u8],
        right: RangeId,
        config: ClusterConfiguration,
    ) -> Result<()> {
        ensure!(
            index == self.applied()? + 1,
            "entry {index} is not the next"
        );
        let mut left = self.descriptor();
        ensure!(
            left.bounds.contains(at) && at != left.bounds.start,
            "a split outside the range"
        );
        ensure!(
            Self::load(&self.db, right)?.is_none(),
            "range {right} is there already"
        );
        left.version += 1;
        left.splits.push((index, split_term));
        let new = Descriptor {
            range: right,
            bounds: Bounds {
                start: at.to_vec(),
                end: left.bounds.end.replace(at.to_vec()),
            },
            version: left.version,
            splits: vec![],
            floor: left.floor,
            frozen: None,
            gave_up: left.gave_up.clone(),
            merged: left.merged.clone(),
        };
        let (start, term) = SPLIT_START;
        let meta = SnapshotMeta {
            last_included_index: start,
            last_included_term: term,
            config,
        };
        let log = RangeStore::new(self.db.clone(), right);
        let applied = |index: usize| (index as u64).to_be_bytes();
        let mut write = rocksdb::WriteBatch::default();
        write.put(self.log.key(DESCRIPTOR), serde_json::to_vec(&left)?);
        write.put(self.log.key(APPLIED), applied(index));
        write.put(log.key(DESCRIPTOR), serde_json::to_vec(&new)?);
        write.put(log.key(APPLIED), applied(start));
        write.put(log.key(b"term"), term.to_be_bytes());
        write.put(log.key(b"snapshot_meta"), serde_json::to_vec(&meta)?);
        self.db.write(write)?;
        *self.descriptor.write().expect("Lock poisoned") = left;
        Ok(())
    }

    /// Makes `config` the configuration that the log begins with, in a new term
    /// and without a vote. The log must have been cut at its end.
    pub fn restart_with(&self, config: ClusterConfiguration) -> Result<()> {
        let bytes = self.log.get(b"snapshot_meta")?.context("no snapshot")?;
        let mut meta: SnapshotMeta = serde_json::from_slice(&bytes)?;
        ensure!(
            meta.last_included_index == self.applied()?,
            "the log was not cut"
        );
        let term = self.log.get(b"term")?.map_or(Ok(0), |bytes| {
            let bytes = bytes.try_into().ok().context("Corrupted term")?;
            anyhow::Ok(u64::from_be_bytes(bytes))
        })?;
        meta.config = config;
        let pairs = vec![
            (b"snapshot_meta".to_vec(), serde_json::to_vec(&meta)?),
            (b"term".to_vec(), (term + 1).to_be_bytes().to_vec()),
        ];
        self.log.write_batch(pairs, vec![b"vote".to_vec()])
    }

    /// After a restart: `core` goes on from the state on disk. The log is cut
    /// there, so that there is a snapshot to send.
    pub fn resume<C: Entry>(&self, core: &mut RaftCore<C>) -> Result<()> {
        let applied = self.applied()?;
        core.resume(applied)?;
        if applied > core.last_included_index {
            core.compact(applied, &[], self)
        } else {
            *self.pinned.lock().expect("Mutex poisoned") = Some(self.view());
            Ok(())
        }
    }

    /// The database key of the Raft key `key`.
    pub(crate) fn raft_key(&self, key: &[u8]) -> Vec<u8> {
        self.log.key(key)
    }

    pub fn view(&self) -> DiskView {
        DiskView {
            snapshot: Arc::new(OwnedSnapshot::new(&self.db)),
            descriptor: self.descriptor(),
        }
    }
}

fn encode(view: &DiskView) -> Result<Vec<u8>> {
    encode_parts(&view.descriptor, view.scan(b"", None, usize::MAX)?)
}

/// A snapshot: the descriptor, then all keys and values in turn, each with its
/// length before it (4 bytes, big endian).
fn encode_parts(descriptor: &Descriptor, pairs: Vec<(Key, Value)>) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let descriptor = serde_json::to_vec(descriptor)?;
    let pairs = pairs.into_iter().flat_map(|(k, v)| [k, v]);
    for part in std::iter::once(descriptor).chain(pairs) {
        out.extend(u32::try_from(part.len())?.to_be_bytes());
        out.extend(part);
    }
    Ok(out)
}

/// The descriptor in a snapshot.
pub(crate) fn descriptor_of(data: &[u8]) -> Result<Descriptor> {
    let (len, rest) = data.split_first_chunk::<4>().context("a cut length")?;
    let part = rest.get(..u32::from_be_bytes(*len) as usize);
    Ok(serde_json::from_slice(part.context("a cut descriptor")?)?)
}

fn decode(mut data: &[u8]) -> Result<(Descriptor, Vec<(Key, Value)>)> {
    let mut part = || -> Result<Option<Vec<u8>>> {
        if data.is_empty() {
            return Ok(None);
        }
        let (len, rest) = data.split_first_chunk::<4>().context("a cut length")?;
        let (part, rest) = rest
            .split_at_checked(u32::from_be_bytes(*len) as usize)
            .context("a cut entry")?;
        data = rest;
        Ok(Some(part.to_vec()))
    };
    let descriptor = serde_json::from_slice(&part()?.context("no descriptor")?)?;
    let mut pairs = Vec::new();
    while let Some(key) = part()? {
        pairs.push((key, part()?.context("a key without its value")?));
    }
    Ok((descriptor, pairs))
}

fn index_of(meta: &[u8]) -> Result<usize> {
    Ok(serde_json::from_slice::<SnapshotMeta>(meta)?.last_included_index)
}

impl RaftStore for RangeDisk {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.log.get(key)
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        self.log.write_batch(pairs, deletes)
    }

    fn save_compaction(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        _data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        let index = index_of(&meta.1)?;
        ensure!(
            index == self.applied()?,
            "the state is not at entry {index}"
        );
        // Synced, and with it every apply before it.
        self.write_batch(vec![meta], replaced)?;
        *self.pinned.lock().expect("Mutex poisoned") = Some(self.view());
        Ok(())
    }

    fn save_install(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        let index = index_of(&meta.1)?;
        // The state can be past the snapshot, if this replica knew that the
        // entries were committed: then only the log is cut.
        let newer = index >= self.applied()?;
        let mut write = rocksdb::WriteBatch::default();
        for key in replaced {
            write.delete(self.log.key(&key));
        }
        write.put(self.log.key(&meta.0), meta.1);
        if newer {
            let (descriptor, pairs) = decode(data).context("Corrupted snapshot data")?;
            let old = self.view();
            ensure!(
                descriptor.range == old.descriptor.range,
                "a snapshot of another range"
            );
            // The range may have been split since: then the keys that left it
            // go too, and come back with the new range's own snapshot. Where
            // the new bounds reach further, there can be remains of a range
            // that was here.
            let new = DiskView {
                descriptor: descriptor.clone(),
                ..old.clone()
            };
            for view in [&old, &new] {
                for (key, _) in view.scan(b"", None, usize::MAX)? {
                    write.delete(state_key(&key));
                }
            }
            for (key, value) in pairs {
                ensure!(
                    descriptor.bounds.contains(&key),
                    "a snapshot with another range's key"
                );
                write.put(state_key(&key), value);
            }
            for (first, last) in self.replaces.lock().expect("Mutex poisoned").drain(..) {
                write.delete_range(first, last);
            }
            write.put(self.log.key(APPLIED), (index as u64).to_be_bytes());
            write.put(self.log.key(DESCRIPTOR), serde_json::to_vec(&descriptor)?);
            write_synced(&self.db, write)?;
            *self.descriptor.write().expect("Lock poisoned") = descriptor;
        } else {
            write_synced(&self.db, write)?;
        }
        *self.pinned.lock().expect("Mutex poisoned") = newer.then(|| self.view());
        Ok(())
    }

    /// None if the state has moved on since the log was cut and the pinned
    /// state is gone (after a restart): the log must be cut again first.
    fn read_snapshot(&self) -> Result<Option<Vec<u8>>> {
        let pinned = self.pinned.lock().expect("Mutex poisoned").clone();
        pinned.map(|view| encode(&view)).transpose()
    }
}

/// The ranges with a replica in `db`.
pub(crate) fn ranges_on_disk(db: &DB) -> Result<Vec<RangeId>> {
    let mut ranges = Vec::new();
    for item in db.iterator(IteratorMode::Start) {
        let (key, _) = item?;
        match crate::range_store::parse_key(&key) {
            Some((range, DESCRIPTOR)) => ranges.push(range),
            Some(_) => {}
            None => break,
        }
    }
    Ok(ranges)
}

#[cfg(test)]
mod conformance;
