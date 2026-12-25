//! The Raft groups of one node.
//!
//! `MultiRaft` drives the replicas of many ranges over one database. It does
//! no networking and reads no clock: `step` takes what has arrived and how
//! many ticks have passed, and returns what to send and to answer. So it
//! runs the same under a real clock and under a test's.
//!
//! A step is a round (formal/tla/RoundSync.tla): every range decides on its
//! inputs, one synced write stores what all of them have to persist, and only
//! then the messages go out and committed entries are applied. One sync
//! serves every range that had something to say.

use crate::kv::WriteBatch;
use crate::raft::{
    load_raft_state, write_synced, AppendEntriesArgs, AppendEntriesReply, CatchUpProgress,
    ClusterConfiguration, Command, ConfigChangeState, InstallSnapshotArgs, LogEntry, PendingRead,
    RaftCore, RaftStore, Rejection, Replication, Role, RpcMessage, TimeoutNowArgs,
};
use crate::range_disk::{
    descriptor_of, ranges_on_disk, Bounds, Descriptor, DiskView, Merged, RangeDisk,
};
use crate::range_store::{RangeId, RangeStore};
use anyhow::{Context, Result};
use rand::{rngs::StdRng, Rng, SeedableRng};
use rocksdb::DB;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub type NodeId = usize;

/// Election timeouts, in ticks (of 100 ms): random in this range, per
/// election. A leader that has not heard from a majority for the longest one
/// steps down, and a node that has heard from its leader within the shortest
/// one ignores other candidates.
const ELECTION_TICKS: std::ops::Range<u64> = 15..30;
/// Ticks between a leader's heartbeats, and before entries that were not
/// acknowledged are sent again.
const HEARTBEAT_TICKS: u64 = 5;
/// Ticks before a snapshot that was not acknowledged is sent again.
const SNAPSHOT_TICKS: u64 = 50;
/// Members that have not caught up after this are given up, for now.
const CATCH_UP_TICKS: u64 = 300;
/// How long a removed replica waits before it is deleted.
const REMOVED_TICKS: u64 = if cfg!(test) { 60 } else { 600 };
/// A merge that takes longer is given up.
const MERGE_TICKS: u64 = 100;
/// How long a leader waits for the next one to have the whole log.
const HAND_OVER_TICKS: u64 = 30;
/// Entries in a range's log before it is cut.
const MAX_LOG: usize = 1_000;

/// An entry of a range's log. All kinds name the version of the range they
/// were made for, and do nothing in another one: the keys of a write may
/// belong to another range by then (formal/tla/RangeSplit.tla).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeCommand {
    Write {
        version: u64,
        batch: WriteBatch,
    },
    /// The keys from `at` on become the range `right`, on the same nodes.
    Split {
        version: u64,
        at: Vec<u8>,
        right: RangeId,
    },
    /// Raises `View::floor`, if it is lower.
    RaiseFloor {
        version: u64,
        floor: u64,
    },
    /// Stops the range, to merge it into its left neighbour. What follows does
    /// nothing until `Thaw` (formal/tla/RangeMerge.tla).
    Freeze {
        version: u64,
    },
    /// Ends the freeze by entry `freeze`, once the left neighbour gave it up.
    Thaw {
        freeze: usize,
    },
    /// In the left neighbour: no merge of `right` as of `freeze` counts any more.
    GiveUp {
        version: u64,
        right: RangeId,
        freeze: usize,
    },
    /// In the left neighbour: takes in `right`, which begins at `at` and was
    /// frozen by the entry `freeze`, on the nodes `members`, which all have that
    /// entry.
    Merge {
        version: u64,
        right: RangeId,
        at: Vec<u8>,
        freeze: (usize, u64),
        members: Vec<NodeId>,
    },
}

/// A Raft message of a range between two nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeMessage {
    pub range: RangeId,
    pub from: NodeId,
    pub to: NodeId,
    pub message: RpcMessage<RangeCommand>,
}

/// What a node has to deal with. `id`s are the caller's, to match answers.
pub enum Input {
    Message(RangeMessage),
    /// Replicate a batch that was decided on a view (`view_in`) of `term`,
    /// whose descriptor had `version`; or split the range of that version.
    Propose {
        id: u64,
        range: RangeId,
        term: u64,
        command: RangeCommand,
    },
    /// Ask for the term in which this node leads, once the state has
    /// everything that was committed before the call.
    Read {
        id: u64,
        range: RangeId,
    },
    /// The members that the range should have. If this node leads it, it takes
    /// the next step there: it adds who is missing, and then removes who is
    /// too many. To be repeated until `ReplicaStatus` shows them.
    Members {
        range: RangeId,
        members: Vec<NodeId>,
    },
    /// Lets the member `to` lead, if this node leads and `to` has all entries.
    Transfer {
        range: RangeId,
        to: NodeId,
    },
    /// Merges the range into its left neighbour, if this node leads it and both
    /// have the same members. It ends without help, one way or the other.
    MergeLeft {
        range: RangeId,
    },
}

#[derive(Debug)]
pub enum Output {
    Send(RangeMessage),
    /// The command is applied, or why not.
    Proposed {
        id: u64,
        result: Result<(), Refusal>,
    },
    /// The term to pass to `view_in`, now.
    Read {
        id: u64,
        result: Result<u64, Option<String>>,
    },
}

/// Why a command was not applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Raft(Rejection),
    /// The range has changed since the command was made. Nothing happened.
    RangeChanged,
}

/// The address of a node in a range's configuration: its id.
pub fn address(node: NodeId) -> String {
    node.to_string()
}

/// What a replica needs of its disk beside the Raft log: its state, and how
/// far that has applied the log. `RangeDisk` in the product; conformance.rs
/// has one in memory, to run `Replica` through every interleaving.
trait Disk: RaftStore {
    fn descriptor(&self) -> Descriptor;
    fn applied(&self) -> Result<usize>;
    fn apply(&self, index: usize, batch: Option<&WriteBatch>) -> Result<()>;
    fn apply_descriptor(&self, index: usize, descriptor: Descriptor) -> Result<()>;
    fn apply_split(
        &self,
        entry: (usize, u64),
        at: &[u8],
        right: RangeId,
        config: ClusterConfiguration,
    ) -> Result<()>;
}

impl Disk for RangeDisk {
    fn descriptor(&self) -> Descriptor {
        RangeDisk::descriptor(self)
    }
    fn applied(&self) -> Result<usize> {
        RangeDisk::applied(self)
    }
    fn apply(&self, index: usize, batch: Option<&WriteBatch>) -> Result<()> {
        RangeDisk::apply(self, index, batch)
    }
    fn apply_descriptor(&self, index: usize, descriptor: Descriptor) -> Result<()> {
        RangeDisk::apply_descriptor(self, index, descriptor)
    }
    fn apply_split(
        &self,
        entry: (usize, u64),
        at: &[u8],
        right: RangeId,
        config: ClusterConfiguration,
    ) -> Result<()> {
        RangeDisk::apply_split(self, entry, at, right, config)
    }
}

struct Replica<D = RangeDisk> {
    disk: Arc<D>,
    core: RaftCore<RangeCommand>,
    applied: usize,
    /// When the election timer fires.
    election_at: u64,
    /// When this replica was opened.
    hosted_at: u64,
    /// When this leader began to add members.
    adding_since: u64,
    /// When this replica last asked whether it was removed, and the question,
    /// until a leader speaks to it. Whether the leader said yes to that.
    asked_at: u64,
    question: Option<u64>,
    confirmed: bool,
    /// Term and index of the last committed entry that it was told of, as of
    /// which this node is not a member, or the range has merged into another.
    removed_by: Option<(u64, usize)>,
    /// The range that it has merged into, by what it was told.
    merged_into: Option<RangeId>,
    /// Since when this leader sees the range frozen, and when it last asked
    /// somebody to help end that.
    frozen_since: Option<u64>,
    merge_asked: u64,
    /// Whom this leader is to let lead as soon as they have the whole log, and
    /// until when. Just after a write no other member has.
    hand_to: Option<(NodeId, u64)>,
    /// Term and time of the last message from a leader.
    leader_contact: Option<(u64, u64)>,
    /// When this leader was elected, and last heard from each member.
    leader_since: u64,
    heard: HashMap<NodeId, u64>,
    /// When to send each peer its next message at the latest, and whether
    /// entries on their way to it are not acknowledged yet.
    next_send: HashMap<NodeId, u64>,
    in_flight: HashSet<NodeId>,
    proposals: BTreeMap<usize, u64>,
    reads: Vec<(PendingRead, u64)>,
}

/// What the ranges want to persist in a round.
#[derive(Default)]
struct Round {
    batch: rocksdb::WriteBatch,
    /// The Raft keys the batch changes, to read them back.
    changed: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

/// The store a range's `RaftCore` writes to in a round. A write is durable
/// when the round's batch is, not when it returns: `MultiRaft::step` lets
/// nothing out before that.
struct RoundStore<'a> {
    disk: Arc<RangeDisk>,
    db: &'a DB,
    round: &'a RefCell<Round>,
}

impl RoundStore<'_> {
    fn sync(&self) -> Result<()> {
        let round = self.round.take();
        if round.batch.is_empty() {
            return Ok(());
        }
        write_synced(self.db, round.batch)
    }
}

impl RaftStore for RoundStore<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.round.borrow().changed.get(&self.disk.raft_key(key)) {
            Some(value) => Ok(value.clone()),
            None => self.disk.get(key),
        }
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        let round = &mut *self.round.borrow_mut();
        for key in deletes {
            let key = self.disk.raft_key(&key);
            round.batch.delete(&key);
            round.changed.insert(key, None);
        }
        for (key, value) in pairs {
            let key = self.disk.raft_key(&key);
            round.batch.put(&key, &value);
            round.changed.insert(key, Some(value));
        }
        Ok(())
    }

    /// Installing a snapshot has a write of its own, after what the round
    /// has so far.
    fn save_install(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        self.sync()?;
        self.disk.save_install(meta, data, replaced)
    }

    fn read_snapshot(&self) -> Result<Option<Vec<u8>>> {
        self.disk.read_snapshot()
    }
}

pub struct MultiRaft {
    id: NodeId,
    db: Arc<DB>,
    ranges: BTreeMap<RangeId, Replica>,
    now: u64,
    rng: StdRng,
}

impl MultiRaft {
    /// `seed` decides the election timeouts.
    pub fn new(id: NodeId, db: Arc<DB>, seed: u64) -> Self {
        Self {
            id,
            db,
            ranges: BTreeMap::new(),
            now: 0,
            rng: StdRng::seed_from_u64(seed),
        }
    }

    /// Hosts a replica of `range`: what the database has of it, or a new one,
    /// whose first members are `members`. Only once: a replica that was
    /// removed since is not made again. It would have forgotten what it voted
    /// and acknowledged.
    pub fn open(&mut self, range: RangeId, bounds: Bounds, members: &[NodeId]) -> Result<()> {
        let disk = match RangeDisk::load(&self.db, range)? {
            Some(disk) => disk,
            None => {
                // The highest id is no range; its keys are for the node.
                let node = RangeStore::new(self.db.clone(), RangeId::MAX);
                let opened = [b"opened".as_slice(), &range.to_be_bytes()].concat();
                if node.get(&opened)?.is_some() {
                    return Ok(());
                }
                let disk = RangeDisk::new(self.db.clone(), range, bounds);
                disk.create()?;
                node.write_batch(vec![(opened, vec![])], vec![])?;
                disk
            }
        };
        let first = ClusterConfiguration::Simple {
            members: members.iter().map(|n| (*n, address(*n))).collect(),
            version: 0,
        };
        self.host(range, disk, first)
    }

    /// Hosts the replicas that splits and snapshots have made, after a
    /// restart. Those of `open` come first: only they know their first
    /// members.
    pub fn open_others(&mut self) -> Result<()> {
        for range in ranges_on_disk(&self.db)? {
            if !self.ranges.contains_key(&range) {
                self.host_made(range)?;
            }
        }
        Ok(())
    }

    /// Hosts a replica that a split or a snapshot has made on disk.
    fn host_made(&mut self, range: RangeId) -> Result<()> {
        let disk = RangeDisk::load(&self.db, range)?.context("a range without descriptor")?;
        self.host(range, disk, no_members())
    }

    fn host(&mut self, range: RangeId, disk: RangeDisk, first: ClusterConfiguration) -> Result<()> {
        let persisted = load_raft_state(&disk).with_context(|| format!("range {range}"))?;
        let mut core = RaftCore::new(self.id, address(self.id), persisted, first);
        disk.resume(&mut core)
            .with_context(|| format!("range {range}"))?;
        let election_at = self.now + self.rng.gen_range(ELECTION_TICKS);
        let replica = Replica::new(Arc::new(disk), core, self.now, election_at)?;
        self.ranges.insert(range, replica);
        Ok(())
    }

    /// Makes this node the only member of every range, after the other members
    /// were lost for good, on a node that does not run. Everything that was
    /// committed must be here: that is so if no majority was possible without
    /// this node, as with two members. Refused otherwise, before anything is
    /// changed, as if a part of the keys has no replica here.
    ///
    /// What the others had only proposed may be committed by this. None of them
    /// may come back and do the same: both would go on, each for itself.
    pub fn recover_alone(&mut self) -> Result<Vec<Descriptor>> {
        let mut bounds: Vec<Bounds> = self.descriptors().into_iter().map(|d| d.bounds).collect();
        bounds.sort_by(|a, b| a.start.cmp(&b.start));
        let mut next = Some(vec![]);
        for bounds in bounds {
            anyhow::ensure!(
                next.as_ref() == Some(&bounds.start),
                "no replica here has the keys from {next:?} on"
            );
            next = bounds.end;
        }
        anyhow::ensure!(
            next.is_none(),
            "no replica here has the keys from {next:?} on"
        );
        for (range, replica) in &self.ranges {
            let core = &replica.core;
            // Any configuration from the last one that is surely committed on
            // may be in force at the others.
            let known = core.last_included_index.max(replica.applied);
            let first = core.config_at(known);
            let later = (known + 1..=core.last_log_index()).map(|at| core.config_at(at));
            for config in std::iter::once(first).chain(later) {
                anyhow::ensure!(
                    needs(&config, self.id),
                    "range {range} could commit without this node: {config:?}"
                );
            }
        }
        let mut done = HashSet::new();
        // Splits in the logs make more.
        while let Some(range) = self.ranges.keys().find(|r| !done.contains(*r)).copied() {
            let replica = self.ranges.get_mut(&range).expect("just found");
            replica.core.commit_index = replica.core.last_log_index();
            self.apply(range, &mut vec![])?;
            done.insert(range);
        }
        let me = ClusterConfiguration::Simple {
            members: HashMap::from([(self.id, address(self.id))]),
            version: 0,
        };
        for replica in self.ranges.values_mut() {
            if replica.applied > replica.core.last_included_index {
                replica.core.compact(replica.applied, &[], &*replica.disk)?;
            }
            let mut config = me.clone();
            let ClusterConfiguration::Simple { version, .. } = &mut config else {
                unreachable!("made above");
            };
            *version = replica.core.cluster_config.version() + 1;
            replica.disk.restart_with(config)?;
        }
        Ok(self.descriptors())
    }

    /// The ranges with a replica here.
    pub fn descriptors(&self) -> Vec<Descriptor> {
        self.ranges.values().map(|r| r.disk.descriptor()).collect()
    }

    /// The members of a range as its replica here knows them, and whether no
    /// change of them is under way.
    fn members_of(&self, range: RangeId) -> (Vec<NodeId>, bool) {
        let Some(replica) = self.ranges.get(&range) else {
            return (vec![], false);
        };
        let core = &replica.core;
        let mut members: Vec<NodeId> = core.cluster_config.all_members().into_keys().collect();
        members.sort();
        let simple = matches!(core.cluster_config, ClusterConfiguration::Simple { .. });
        let idle = matches!(core.config_change_state, ConfigChangeState::None);
        let committed = core.config_index() <= core.commit_index;
        (members, simple && idle && committed)
    }

    /// Whether there is no replica on this disk.
    pub fn is_empty(db: &Arc<DB>) -> Result<bool> {
        Ok(ranges_on_disk(db)?.is_empty())
    }

    /// A number that this disk got when it was first used, and keeps.
    pub fn disk_id(db: &Arc<DB>) -> Result<u64> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        if let Some(bytes) = node.get(b"disk")? {
            let bytes = bytes.try_into().ok().context("Corrupted disk id")?;
            return Ok(u64::from_be_bytes(bytes));
        }
        let id: u64 = rand::random();
        node.write_batch(vec![(b"disk".to_vec(), id.to_be_bytes().to_vec())], vec![])?;
        Ok(id)
    }

    /// The number of the cluster that this disk belongs to, if it was written
    /// down.
    pub fn cluster(db: &Arc<DB>) -> Result<Option<u64>> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        let Some(bytes) = node.get(b"cluster")? else {
            return Ok(None);
        };
        let bytes = bytes.try_into().ok().context("Corrupted cluster number")?;
        Ok(Some(u64::from_be_bytes(bytes)))
    }

    /// Writes it down. It is on disk when this returns.
    pub fn set_cluster(db: &Arc<DB>, cluster: u64) -> Result<()> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        let cluster = cluster.to_be_bytes().to_vec();
        node.write_batch(vec![(b"cluster".to_vec(), cluster)], vec![])
    }

    /// Writes down that the node `other` has the disk `disk`, unless it had
    /// another one: whether it may take part (formal/tla/DiskId.tla). It is on
    /// disk when this returns.
    pub fn meet(db: &Arc<DB>, other: NodeId, disk: u64) -> Result<bool> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        let met = [b"met".as_slice(), &(other as u64).to_be_bytes()].concat();
        if let Some(known) = node.get(&met)? {
            return Ok(known == disk.to_be_bytes());
        }
        node.write_batch(vec![(met, disk.to_be_bytes().to_vec())], vec![])?;
        Ok(true)
    }

    /// What `set_contacts` wrote last.
    pub fn contacts(db: &Arc<DB>) -> Result<BTreeMap<NodeId, String>> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        match node.get(b"contacts")? {
            Some(bytes) => postcard::from_bytes(&bytes).context("Corrupted contacts"),
            None => Ok(BTreeMap::new()),
        }
    }

    /// Writes down the URLs of other nodes. They are on disk when this returns.
    pub fn set_contacts(db: &Arc<DB>, urls: &BTreeMap<NodeId, String>) -> Result<()> {
        let node = RangeStore::new(db.clone(), RangeId::MAX);
        let urls = postcard::to_stdvec(urls)?;
        node.write_batch(vec![(b"contacts".to_vec(), urls)], vec![])
    }

    /// The range here that has all of `keys`.
    fn range_of(&self, keys: &[Vec<u8>]) -> Option<RangeId> {
        self.ranges
            .iter()
            .find(|(_, r)| {
                let bounds = r.disk.descriptor().bounds;
                !keys.is_empty() && keys.iter().all(|key| bounds.contains(key))
            })
            .map(|(range, _)| *range)
    }

    /// The state of `range`, if this node leads it in `term`.
    pub fn view_in(&self, range: RangeId, term: u64) -> Option<DiskView> {
        let replica = self.ranges.get(&range)?;
        // A frozen range may be part of another one already, which has newer
        // values.
        let works = replica.core.leads_in(term) && replica.disk.descriptor().frozen.is_none();
        works.then(|| replica.disk.view())
    }

    /// One round. An error is one of the database: the node must stop.
    pub fn step(&mut self, ticks: u64, inputs: Vec<Input>) -> Result<Vec<Output>> {
        self.now += ticks;
        let round = RefCell::new(Round::default());
        let mut out = Vec::new();
        // The proposals of a range are one write to its log.
        let mut proposals: BTreeMap<RangeId, Vec<(u64, u64, RangeCommand)>> = BTreeMap::new();
        let mut touched = HashSet::new();
        for input in inputs {
            match input {
                Input::Message(mut m) => {
                    if !self.take_merges(&mut m, &mut out) {
                        continue;
                    }
                    let mut replaced = vec![];
                    if let RpcMessage::InstallSnapshot(args) = &m.message {
                        let new = descriptor_of(&args.data)?;
                        match self.make_room(&new, &round, &mut out)? {
                            Some(others) => replaced = others,
                            None => continue,
                        }
                    }
                    if !self.ranges.contains_key(&m.range) {
                        self.meet_unknown(&m, &mut out)?;
                    }
                    if !self.ranges.contains_key(&m.range) {
                        continue;
                    }
                    if !replaced.is_empty() {
                        let disks = replaced.iter().map(|r| &*self.ranges[r].disk);
                        self.ranges[&m.range].disk.will_replace(disks);
                    }
                    let to = m.range;
                    if let Some(replica) = self.ranges.get_mut(&m.range) {
                        touched.insert(m.range);
                        let store = replica.store(&self.db, &round);
                        replica.receive(&store, self.now, &mut self.rng, m, &mut out)?;
                    }
                    for other in replaced {
                        if !self.ranges[&other].disk.exists()? {
                            let mut other = self.ranges.remove(&other).expect("just seen");
                            other.abandon(&mut out);
                        }
                        self.ranges[&to].disk.will_replace([].into_iter());
                    }
                }
                Input::Propose {
                    id,
                    range,
                    term,
                    command,
                } => proposals
                    .entry(range)
                    .or_default()
                    .push((id, term, command)),
                Input::Members { range, members } => {
                    if let Some(replica) = self.ranges.get_mut(&range) {
                        touched.insert(range);
                        let store = replica.store(&self.db, &round);
                        replica.want_members(&members, self.now, &store);
                    }
                }
                Input::Transfer { range, to } => {
                    if let Some(replica) = self.ranges.get_mut(&range) {
                        touched.insert(range);
                        if replica.core.role == Role::Leader {
                            replica.hand_to = Some((to, self.now + HAND_OVER_TICKS));
                        }
                    }
                }
                Input::MergeLeft { range } => {
                    if let Some(version) = self.can_freeze(range) {
                        touched.insert(range);
                        self.append(range, RangeCommand::Freeze { version }, &round);
                    }
                }
                Input::Read { id, range } => {
                    touched.insert(range);
                    match self.ranges.get_mut(&range) {
                        Some(replica) => replica.read(id, &mut out),
                        None => out.push(Output::Read {
                            id,
                            result: Err(None),
                        }),
                    }
                }
            }
        }
        for (range, batches) in proposals {
            touched.insert(range);
            match self.ranges.get_mut(&range) {
                Some(replica) => {
                    let store = replica.store(&self.db, &round);
                    replica.propose(batches, &store, &mut out);
                }
                None => {
                    for (id, ..) in batches {
                        let result = Err(Refusal::Raft(Rejection::NotLeader(None)));
                        out.push(Output::Proposed { id, result });
                    }
                }
            }
        }
        if ticks > 0 {
            self.go_on_merging(&round, &mut out);
        }
        for (range, replica) in self.ranges.iter_mut() {
            if ticks == 0 && !touched.contains(range) {
                continue;
            }
            let store = replica.store(&self.db, &round);
            let ticked = ticks > 0;
            replica.advance(&store, *range, ticked, self.now, &mut self.rng, &mut out)?;
        }

        // Nothing has left the node yet.
        if let Some(replica) = self.ranges.values().next() {
            replica.store(&self.db, &round).sync()?;
        }

        let here: Vec<RangeId> = self.ranges.keys().copied().collect();
        for range in here {
            if ticks > 0 || touched.contains(&range) {
                self.apply(range, &mut out)?;
            }
        }
        // One that has merged into a range that is here waits for the replica
        // of that one, which may need it. It does if it has the merge in its log.
        let waits = |range: RangeId, r: &Replica| {
            let merges = |c: &RangeCommand| matches!(c, RangeCommand::Merge { right, .. } if *right == range);
            r.merged_into.is_some_and(|i| self.ranges.contains_key(&i))
                || self.ranges.values().any(|r| r.is_pending(merges))
        };
        let gone: Vec<RangeId> = self
            .ranges
            .iter()
            .filter(|(id, r)| ticks > 0 && r.is_removed(self.now) && !waits(**id, r))
            .map(|(range, _)| *range)
            .collect();
        for range in gone {
            tracing::info!("Node {} deletes its replica of range {range}", self.id);
            let replica = self.ranges.remove(&range).expect("listed above");
            replica.disk.destroy()?;
        }
        Ok(out)
    }

    /// Applies what is committed in `range`, and hosts what splits make.
    fn apply(&mut self, range: RangeId, out: &mut Vec<Output>) -> Result<()> {
        loop {
            // Merged into another one meanwhile.
            let Some(replica) = self.ranges.get_mut(&range) else {
                return Ok(());
            };
            let mut made = Vec::new();
            let merge = replica.apply(out, &mut made)?;
            for (new, leads) in made {
                self.host_made(new)?;
                if leads {
                    // The new range is without a leader, and this node is sure
                    // to have its state: it need not wait for a timeout.
                    let replica = self.ranges.get_mut(&new).expect("hosted above");
                    replica.election_at = self.now;
                }
            }
            let Some((right, freeze)) = merge else {
                return Ok(());
            };
            // It has the freeze in its log, and that is committed, or nobody
            // had proposed the merge.
            let other = self.ranges.get_mut(&right);
            let other = other.with_context(|| format!("range {right} is not here to merge"))?;
            anyhow::ensure!(
                other.core.last_log_index() >= freeze.0,
                "no freeze to merge by"
            );
            other.core.commit_index = other.core.commit_index.max(freeze.0);
            self.apply(right, out)?;
            let mut other = self
                .ranges
                .remove(&right)
                .context("the range merged twice")?;
            other.abandon(out);
            let replica = self.ranges.get_mut(&range).expect("applied above");
            let index = replica.applied + 1;
            replica.disk.apply_merge(index, &other.disk, freeze)?;
            replica.applied = index;
        }
    }

    /// Cuts entries off that merge a range whose replica is not here any more:
    /// it was told that it had merged, before the replica of the left range was
    /// made by a split. So a merge in the log can always be applied. Without any
    /// entry left, asks for a snapshot; returns whether the message is to be
    /// handled.
    fn take_merges(&mut self, m: &mut RangeMessage, out: &mut Vec<Output>) -> bool {
        let RpcMessage::AppendEntries(args) = &mut m.message else {
            return true;
        };
        let Some(replica) = self.ranges.get(&m.range) else {
            return true;
        };
        let first = args.prev_log_index + 1;
        let lacks = |(i, entry): (usize, &LogEntry<RangeCommand>)| {
            let Command::App(RangeCommand::Merge { right, freeze, .. }) = &entry.command else {
                return false;
            };
            let core = &replica.core;
            let known = first + i <= core.last_included_index
                || first + i <= core.last_log_index() && core.term_at(first + i) == entry.term;
            let ready = self.ranges.get(right).is_some_and(|r| {
                r.applied >= freeze.0
                    || r.core.last_log_index() >= freeze.0 && r.core.term_at(freeze.0) == freeze.1
            });
            !known && !ready
        };
        match args.entries.iter().enumerate().position(lacks) {
            None => true,
            Some(0) => {
                let (term, now) = (args.term, self.now);
                let replica = self.ranges.get_mut(&m.range).expect("seen above");
                replica.heard_leader(term, now, &mut self.rng);
                out.push(Output::Send(RangeMessage {
                    range: m.range,
                    from: m.to,
                    to: m.from,
                    message: RpcMessage::AppendEntriesResponse(has_nothing(self.id, term)),
                }));
                false
            }
            Some(at) => {
                args.entries.truncate(at);
                true
            }
        }
    }

    /// The replicas here that go when a snapshot with the descriptor `new` is
    /// installed, because their ranges are part of that one: None if another one
    /// is in its way.
    fn make_room(
        &mut self,
        new: &Descriptor,
        round: &RefCell<Round>,
        out: &mut Vec<Output>,
    ) -> Result<Option<Vec<RangeId>>> {
        let mut going: Vec<Merged> = vec![];
        // The last one into which others merged comes last in the list.
        for merged in new.merged.iter().rev() {
            // One that merged into a range that is here is left to that.
            let into = merged.into;
            let free = into == new.range
                || !self.ranges.contains_key(&into)
                || going.iter().any(|g| g.range == into);
            if self.ranges.contains_key(&merged.range) && free {
                going.push(merged.clone());
            }
        }
        let in_the_way = |(range, r): (&RangeId, &Replica)| {
            *range != new.range
                && r.disk.descriptor().bounds.overlaps(&new.bounds)
                && !going.iter().any(|g| g.range == *range)
        };
        if self.ranges.iter().any(in_the_way) {
            return Ok(None);
        }
        for merged in &going {
            // A split in its log may count on this node, as in `committed_by`.
            let Some(replica) = self.ranges.get_mut(&merged.range) else {
                continue;
            };
            let mut committed = merged.splits.clone();
            committed.push(merged.freeze);
            if let Some((index, _)) = replica.last_held(committed) {
                replica.store(&self.db, round).sync()?;
                replica.core.commit_index = replica.core.commit_index.max(index);
                self.apply(merged.range, out)?;
            }
        }
        // What the splits made can be in the way now.
        let going: Vec<RangeId> = going.iter().map(|g| g.range).collect();
        let in_the_way = |(range, r): (&RangeId, &Replica)| {
            *range != new.range
                && r.disk.descriptor().bounds.overlaps(&new.bounds)
                && !going.contains(range)
        };
        if self.ranges.iter().any(in_the_way) {
            return Ok(None);
        }
        let here = going.into_iter().filter(|r| self.ranges.contains_key(r));
        Ok(Some(here.collect()))
    }

    /// Appends a command of this node's own, if it leads the range.
    fn append(&mut self, range: RangeId, command: RangeCommand, round: &RefCell<Round>) {
        let Some(replica) = self.ranges.get_mut(&range) else {
            return;
        };
        if replica.core.role == Role::Leader {
            let store = replica.store(&self.db, round);
            let command = vec![Command::App(command)];
            replica.core.append_commands(command, &store);
        }
    }

    /// The range here that ends where `range` begins.
    fn left_of(&self, range: RangeId) -> Option<RangeId> {
        let start = self.ranges.get(&range)?.disk.descriptor().bounds.start;
        let ends_there = |r: &Replica| r.disk.descriptor().bounds.end.as_ref() == Some(&start);
        let left = self.ranges.iter().find(|(_, r)| ends_there(r));
        left.map(|(range, _)| *range)
    }

    /// The version of `range`, if it can be frozen now.
    fn can_freeze(&self, range: RangeId) -> Option<u64> {
        let left = self.left_of(range)?;
        let (replica, neighbour) = (&self.ranges[&range], &self.ranges[&left]);
        let descriptor = replica.disk.descriptor();
        let (members, settled) = self.members_of(range);
        let works = replica.core.role == Role::Leader
            && settled
            && descriptor.frozen.is_none()
            && replica.may_change()
            && neighbour.disk.descriptor().frozen.is_none()
            && self.members_of(left) == (members, true);
        works.then_some(descriptor.version)
    }

    /// Takes the next step of every merge whose right range this node leads.
    fn go_on_merging(&mut self, round: &RefCell<Round>, out: &mut Vec<Output>) {
        let ids: Vec<RangeId> = self.ranges.keys().copied().collect();
        for right in ids {
            let now = self.now;
            let left = self.left_of(right);
            let (members, _) = self.members_of(right);
            let replica = self.ranges.get_mut(&right).expect("listed above");
            let descriptor = replica.disk.descriptor();
            let (Role::Leader, Some(freeze)) = (&replica.core.role, descriptor.frozen) else {
                replica.frozen_since = None;
                continue;
            };
            let late = now > *replica.frozen_since.get_or_insert(now) + MERGE_TICKS;
            let ask = now >= replica.merge_asked + ELECTION_TICKS.end;
            if ask {
                replica.merge_asked = now;
            }
            let Some(left) = left else {
                // Another member may have the neighbour.
                let others: Vec<NodeId> = members.into_iter().filter(|n| *n != self.id).collect();
                if ask && !others.is_empty() {
                    let next = others[self.rng.gen_range(0..others.len())];
                    self.ranges[&right].transfer(right, next, out);
                }
                continue;
            };
            let (replica, neighbour) = (&self.ranges[&right], &self.ranges[&left]);
            let known = neighbour.disk.descriptor();
            if known.has_given_up(right, freeze.0) {
                let thaws = |c: &RangeCommand| matches!(c, RangeCommand::Thaw { .. });
                if !replica.is_pending(thaws) {
                    self.append(right, RangeCommand::Thaw { freeze: freeze.0 }, round);
                }
                continue;
            }
            if neighbour.core.role != Role::Leader {
                let leader = neighbour.core.current_leader.filter(|n| *n != self.id);
                if let Some(leader) = leader.filter(|_| ask) {
                    replica.transfer(right, leader, out);
                    if late {
                        out.push(Output::Send(RangeMessage {
                            range: left,
                            from: self.id,
                            to: leader,
                            message: RpcMessage::GiveUp {
                                right,
                                freeze: freeze.0,
                            },
                        }));
                    }
                }
                continue;
            }
            let ends = |c: &RangeCommand| {
                matches!(c, RangeCommand::Merge { .. } | RangeCommand::GiveUp { .. })
            };
            if neighbour.is_pending(ends) || known.frozen.is_some() {
                continue;
            }
            let version = known.version;
            let everywhere = replica.core.match_index.iter().all(|at| *at >= freeze.0);
            if late {
                let freeze = freeze.0;
                let command = RangeCommand::GiveUp {
                    version,
                    right,
                    freeze,
                };
                self.append(left, command, round);
            } else if everywhere && self.members_of(left) == (members.clone(), true) {
                let command = RangeCommand::Merge {
                    version,
                    right,
                    at: descriptor.bounds.start,
                    freeze,
                    members,
                };
                self.append(left, command, round);
            }
        }
    }

    /// A message for a range that has no replica here. If this node is to
    /// apply a split that makes it, that comes. If its replica of the split
    /// range jumped over the split by a snapshot, it does not: then the new
    /// range's leader has to send a snapshot too, and that makes the replica,
    /// unless a replica here still has some of the keys.
    fn meet_unknown(&mut self, m: &RangeMessage, out: &mut Vec<Output>) -> Result<()> {
        let known = self.ranges.values().map(|r| r.disk.descriptor().merged);
        if let Some(merged) = known.flatten().find(|merged| merged.range == m.range) {
            // It is part of another range now.
            if !matches!(m.message, RpcMessage::Removed { .. }) {
                out.push(Output::Send(RangeMessage {
                    range: m.range,
                    from: m.to,
                    to: m.from,
                    message: RpcMessage::Removed {
                        at: merged.freeze,
                        splits: merged.splits,
                        into: Some(merged.into),
                        answers: None,
                    },
                }));
            }
            return Ok(());
        }
        match &m.message {
            RpcMessage::InstallSnapshot(args) => {
                // Empty, and with no members: it installs the snapshot as any
                // replica does, which stores its descriptor.
                let bounds = descriptor_of(&args.data)?.bounds;
                let nothing = Bounds {
                    start: bounds.start.clone(),
                    end: Some(bounds.start),
                };
                let disk = RangeDisk::new(self.db.clone(), m.range, nothing);
                self.host(m.range, disk, no_members())?;
            }
            RpcMessage::AppendEntries(args) => {
                // Refused as by a replica with an empty log. It is not part of
                // any read's majority (read_round 0): it promises nothing.
                let reply = has_nothing(self.id, args.term);
                out.push(Output::Send(RangeMessage {
                    range: m.range,
                    from: m.to,
                    to: m.from,
                    message: RpcMessage::AppendEntriesResponse(reply),
                }));
            }
            // It cannot vote: what it knows is not on its disk.
            _ => {}
        }
        Ok(())
    }
}

/// The configuration of a replica that gets its own from its log's start.
fn no_members() -> ClusterConfiguration {
    ClusterConfiguration::Simple {
        members: HashMap::new(),
        version: 0,
    }
}

impl Replica {
    fn store<'a>(&self, db: &'a DB, round: &'a RefCell<Round>) -> RoundStore<'a> {
        RoundStore {
            disk: self.disk.clone(),
            db,
            round,
        }
    }
}

impl<D: Disk> Replica<D> {
    fn new(disk: Arc<D>, core: RaftCore<RangeCommand>, now: u64, election_at: u64) -> Result<Self> {
        Ok(Replica {
            applied: disk.applied()?,
            disk,
            core,
            election_at,
            hosted_at: now,
            adding_since: 0,
            asked_at: 0,
            question: None,
            confirmed: false,
            removed_by: None,
            merged_into: None,
            frozen_since: None,
            merge_asked: 0,
            hand_to: None,
            leader_contact: None,
            leader_since: 0,
            heard: HashMap::new(),
            next_send: HashMap::new(),
            in_flight: HashSet::new(),
            proposals: BTreeMap::new(),
            reads: vec![],
        })
    }

    /// `Input::Read`.
    fn read(&mut self, id: u64, out: &mut Vec<Output>) {
        if self.core.role != Role::Leader {
            let result = Err(self.hint());
            out.push(Output::Read { id, result });
            return;
        }
        let read = self.core.register_read();
        self.reads.push((read, id));
        // Its round has to be confirmed.
        self.next_send.clear();
    }

    /// The `Input::Propose`s of a round, one write to the log. Called after
    /// the round's messages, which may have deposed this node.
    fn propose(
        &mut self,
        batches: Vec<(u64, u64, RangeCommand)>,
        store: &impl RaftStore,
        out: &mut Vec<Output>,
    ) {
        let (mut ids, mut commands) = (Vec::new(), Vec::new());
        for (id, term, command) in batches {
            if self.core.leads_in(term) {
                ids.push(id);
                commands.push(Command::App(command));
            } else {
                let result = Err(Refusal::Raft(Rejection::NotLeader(self.hint())));
                out.push(Output::Proposed { id, result });
            }
        }
        if !ids.is_empty() {
            let indices = self.core.append_commands(commands, store);
            self.proposals.extend(indices.into_iter().zip(ids));
        }
    }

    /// What follows the inputs of a round.
    fn advance(
        &mut self,
        store: &impl RaftStore,
        range: RangeId,
        ticked: bool,
        now: u64,
        rng: &mut StdRng,
        out: &mut Vec<Output>,
    ) -> Result<()> {
        if ticked {
            self.tick(store, range, now, rng, out)?;
        }
        self.replicate(store, range, now, out)?;
        self.hand_over(range, now, out);
        Ok(())
    }

    fn hint(&self) -> Option<String> {
        self.core.current_leader_address.clone()
    }

    fn restart_election_timer(&mut self, now: u64, rng: &mut StdRng) {
        self.election_at = now + rng.gen_range(ELECTION_TICKS);
    }

    /// Handles a message and its reply, if it has one.
    fn receive(
        &mut self,
        store: &impl RaftStore,
        now: u64,
        rng: &mut StdRng,
        m: RangeMessage,
        out: &mut Vec<Output>,
    ) -> Result<()> {
        self.answer_if_removed(&m, out);
        let reply = match m.message {
            RpcMessage::RequestVote(args) => {
                self.tell_if_removed((m.range, m.to, m.from), None, out);
                let leader_recent = self.leader_recent(now);
                let reply = self.core.handle_request_vote(&args, leader_recent, store)?;
                if reply.vote_granted {
                    self.restart_election_timer(now, rng);
                }
                Some(RpcMessage::RequestVoteResponse(reply))
            }
            RpcMessage::PreVote(args) => {
                self.tell_if_removed((m.range, m.to, m.from), None, out);
                let reply = self.core.handle_pre_vote(&args, self.leader_recent(now));
                Some(RpcMessage::PreVoteResponse(reply))
            }
            RpcMessage::AppendEntries(args) => {
                self.heard_leader(args.term, now, rng);
                let reply = self.core.handle_append_entries(&args, store)?;
                Some(RpcMessage::AppendEntriesResponse(reply))
            }
            RpcMessage::InstallSnapshot(args) if self.committed_by(&args)?.is_some() => {
                // What the leader could have sent instead: a heartbeat after
                // that entry, which commits it. The snapshot comes again, if
                // it is still needed.
                let (index, term) = self.committed_by(&args)?.expect("checked");
                self.heard_leader(args.term, now, rng);
                let heartbeat = AppendEntriesArgs {
                    term: args.term,
                    leader_id: args.leader_id,
                    prev_log_index: index,
                    prev_log_term: term,
                    entries: vec![],
                    leader_commit: index,
                    leader_address: address(m.from),
                    read_round: args.read_round,
                };
                let reply = self.core.handle_append_entries(&heartbeat, store)?;
                Some(RpcMessage::AppendEntriesResponse(reply))
            }
            RpcMessage::InstallSnapshot(args) => {
                self.heard_leader(args.term, now, rng);
                let (reply, _) = self
                    .core
                    .handle_install_snapshot(&args, self.applied, store)?;
                // The state moved with the log, if it was behind.
                self.applied = self.disk.applied()?;
                Some(RpcMessage::InstallSnapshotResponse(reply))
            }
            RpcMessage::RequestVoteResponse(reply) => {
                self.core.handle_vote_reply(&reply, store);
                None
            }
            RpcMessage::PreVoteResponse(reply) => {
                if let Some(args) = self.core.handle_pre_vote_reply(&reply, store)? {
                    self.restart_election_timer(now, rng);
                    self.ask_all(m.range, RpcMessage::RequestVote(args), out);
                }
                None
            }
            RpcMessage::AppendEntriesResponse(_) if !self.members().contains(&m.from) => None,
            RpcMessage::Removed {
                at,
                splits,
                into,
                answers,
            } => {
                // A split in its log may count on this node for the majority
                // that has the new range: it comes first.
                if let Some((index, _)) = self.last_held(splits) {
                    self.core.commit_index = self.core.commit_index.max(index);
                }
                self.removed_by = self.removed_by.max(Some((at.1, at.0)));
                self.merged_into = into.or(self.merged_into);
                self.confirmed |= answers.is_some() && answers == self.question;
                None
            }
            RpcMessage::AppendEntriesResponse(reply) => {
                let nothing = !reply.success && reply.match_index == 0 && reply.read_round == 0;
                if nothing {
                    self.has_nothing(m.from, now);
                }
                self.core.handle_append_reply(&reply, store);
                self.heard_member(m.from, reply.term, reply.read_round, now);
                let merges = |c: &RangeCommand| matches!(c, RangeCommand::Merge { .. });
                if nothing && self.is_pending(merges) {
                    // Until the merge is applied here a snapshot does not help:
                    // it is not tried again at once.
                    self.in_flight.insert(m.from);
                }
                self.core.advance_commit();
                None
            }
            RpcMessage::InstallSnapshotResponse(reply) => {
                self.core.handle_install_snapshot_reply(&reply, store);
                self.heard_member(m.from, reply.term, reply.read_round, now);
                None
            }
            RpcMessage::TimeoutNow(args) => {
                let (_, vote) = self.core.handle_timeout_now(&args, store);
                if let Some(args) = vote {
                    self.restart_election_timer(now, rng);
                    self.ask_all(m.range, RpcMessage::RequestVote(args), out);
                }
                None
            }
            RpcMessage::TimeoutNowResponse(_) | RpcMessage::AskRemoved { .. } => None,
            RpcMessage::GiveUp { right, freeze } => {
                let descriptor = self.disk.descriptor();
                let ends = |c: &RangeCommand| {
                    matches!(c, RangeCommand::Merge { .. } | RangeCommand::GiveUp { .. })
                };
                if self.core.role == Role::Leader
                    && !descriptor.has_given_up(right, freeze)
                    && !self.is_pending(ends)
                {
                    let version = descriptor.version;
                    let command = RangeCommand::GiveUp {
                        version,
                        right,
                        freeze,
                    };
                    self.core
                        .append_commands(vec![Command::App(command)], store);
                }
                None
            }
        };
        if let Some(message) = reply {
            out.push(Output::Send(RangeMessage {
                range: m.range,
                from: m.to,
                to: m.from,
                message,
            }));
        }
        self.leadership_changed(now, out);
        Ok(())
    }

    /// The last entry of this replica's log, not applied yet, that the
    /// snapshot `args` shows to be committed and that must be applied from the
    /// log: the snapshot's own, or a split before it. Jumping over a split
    /// would drop this node's copy of the keys that moved, which counted for
    /// the majority that committed it (formal/tla/SplitQuorum.tla).
    fn committed_by(&self, args: &InstallSnapshotArgs) -> Result<Option<(usize, u64)>> {
        let mut committed = descriptor_of(&args.data)?.splits;
        committed.push((args.last_included_index, args.last_included_term));
        Ok(self.last_held(committed))
    }

    /// The last one of these entries, by index and term, that is in this
    /// replica's log and not applied yet.
    fn last_held(&self, entries: Vec<(usize, u64)>) -> Option<(usize, u64)> {
        let holds = |&(index, term): &(usize, u64)| {
            index > self.applied
                && index <= self.core.last_log_index()
                && self.core.term_at(index) == term
        };
        entries.into_iter().rev().find(holds)
    }

    fn heard_leader(&mut self, term: u64, now: u64, rng: &mut StdRng) {
        if term >= self.core.current_term {
            self.leader_contact = Some((term, now));
            (self.question, self.confirmed) = (None, false);
            self.restart_election_timer(now, rng);
        }
    }

    /// Whether this replica leads, or heard from the leader of its term within
    /// the shortest election timeout: then it helps no other one to lead.
    fn leader_recent(&self, now: u64) -> bool {
        let heard = |(term, at)| term == self.core.current_term && now < at + ELECTION_TICKS.start;
        self.core.role == Role::Leader || self.leader_contact.is_some_and(heard)
    }

    /// A member answered a message of this leader.
    fn heard_member(&mut self, from: NodeId, term: u64, read_round: u64, now: u64) {
        if !self.core.leads_in(term) {
            return;
        }
        self.heard.insert(from, now);
        self.in_flight.remove(&from);
        for (read, _) in &mut self.reads {
            read.ack(from, term, read_round, &self.core.cluster_config);
        }
    }

    /// Starts or ends what goes with leading, if RaftCore's role changed.
    fn leadership_changed(&mut self, now: u64, out: &mut Vec<Output>) {
        let elected = self.core.take_elected();
        if let Some(hint) = self.core.take_stepped_down() {
            self.hand_to = None;
            for (_, id) in std::mem::take(&mut self.proposals) {
                // In the log, so a later leader may still commit it.
                let result = Err(Refusal::Raft(Rejection::Lost(hint.clone())));
                out.push(Output::Proposed { id, result });
            }
            for (_, id) in self.reads.drain(..) {
                let result = Err(hint.clone());
                out.push(Output::Read { id, result });
            }
        }
        if elected {
            self.leader_since = now;
            self.heard.clear();
            self.next_send.clear();
            self.in_flight.clear();
        }
    }

    fn tick(
        &mut self,
        store: &impl RaftStore,
        range: RangeId,
        now: u64,
        rng: &mut StdRng,
        out: &mut Vec<Output>,
    ) -> Result<()> {
        if self.core.role == Role::Leader {
            let heard: HashSet<NodeId> = self
                .heard
                .iter()
                .filter(|(_, at)| now <= **at + ELECTION_TICKS.end)
                .map(|(id, _)| *id)
                .collect();
            if now > self.leader_since + ELECTION_TICKS.end && self.core.check_quorum(&heard, store)
            {
                self.restart_election_timer(now, rng);
            }
            if self.core.role == Role::Leader {
                let promoted = self.may_change() && self.core.promote_if_caught_up(store)?;
                if !promoted && now > self.adding_since + CATCH_UP_TICKS {
                    self.core.abandon_add();
                }
                self.core.finalize_if_committed(store)?;
            }
        } else if now >= self.election_at && self.core.may_campaign() {
            self.restart_election_timer(now, rng);
            if let Some(args) = self.core.start_pre_vote()? {
                self.ask_all(range, RpcMessage::PreVote(args), out);
            } else if let Some(args) = self.core.start_election(store)? {
                self.ask_all(range, RpcMessage::RequestVote(args), out);
            }
        }
        self.ask_if_removed(range, now, rng, out);
        self.leadership_changed(now, out);
        Ok(())
    }

    fn ask_all(&self, range: RangeId, message: RpcMessage<RangeCommand>, out: &mut Vec<Output>) {
        for to in self.members() {
            out.push(Output::Send(RangeMessage {
                range,
                from: self.core.id,
                to,
                message: message.clone(),
            }));
        }
    }

    /// Whether a command like that is in the log and not applied yet.
    fn is_pending(&self, like: impl Fn(&RangeCommand) -> bool) -> bool {
        let first = self.applied - self.core.last_included_index + 1;
        let mut entries = self.core.log.iter().skip(first);
        entries.any(|e| matches!(&e.command, Command::App(c) if like(c)))
    }

    /// Whether the members may change: not while the range is frozen or merges.
    /// A freeze or a merge in the log counts before it is applied, so that no
    /// change can follow it.
    fn may_change(&self) -> bool {
        let merges = |c: &RangeCommand| {
            matches!(c, RangeCommand::Freeze { .. } | RangeCommand::Merge { .. })
        };
        self.disk.descriptor().frozen.is_none() && !self.is_pending(merges)
    }

    /// Answers who waits, when the replica goes.
    fn abandon(&mut self, out: &mut Vec<Output>) {
        for (_, id) in std::mem::take(&mut self.proposals) {
            let result = Err(Refusal::Raft(Rejection::Lost(None)));
            out.push(Output::Proposed { id, result });
        }
        for (_, id) in self.reads.drain(..) {
            let result = Err(None);
            out.push(Output::Read { id, result });
        }
    }

    /// Takes the next step to the members `wanted`, unless one is under way.
    fn want_members(&mut self, wanted: &[NodeId], now: u64, store: &impl RaftStore) {
        if !self.may_change() {
            return;
        }
        let has = self.core.cluster_config.all_members();
        let missing: HashMap<NodeId, String> = wanted
            .iter()
            .filter(|n| !has.contains_key(n))
            .map(|n| (*n, address(*n)))
            .collect();
        let mut has: Vec<NodeId> = has.into_keys().collect();
        has.sort();
        let (stay, extra): (Vec<NodeId>, Vec<NodeId>) =
            has.into_iter().partition(|n| wanted.contains(n));
        // Those who stay have to elect a leader if this one fails before the
        // change is committed. One without the log, or even a replica, cannot
        // help with that, and gets it from a leader only.
        let peers = self.members();
        let ready = stay.iter().filter(|n| {
            let peer = peers.iter().position(|p| p == *n);
            **n == self.core.id
                || peer.is_some_and(|i| self.core.match_index[i] >= self.core.commit_index)
        });
        let ready = 2 * ready.count() > stay.len();
        // Refused if another change is under way.
        let begun = if !missing.is_empty() {
            // Not for one under way: it could never be given up.
            let begun = self.core.begin_add(missing, now);
            if begun.is_ok() {
                self.adding_since = now;
            }
            begun
        } else if !extra.is_empty() && ready {
            self.core.begin_remove(&extra, store)
        } else {
            return;
        };
        if let Err(e) = begun {
            tracing::debug!("The members of a range stay for now: {e}");
        }
    }

    /// The member `from` says that it has no replica (`meet_unknown`). It can have
    /// acknowledged entries before, as one that was being added, and deleted
    /// them since because it heard nothing more. It needs a snapshot.
    fn has_nothing(&mut self, from: NodeId, now: u64) {
        let Some(i) = self.members().iter().position(|n| *n == from) else {
            return;
        };
        if self.core.role == Role::Leader && self.core.match_index[i] > 0 {
            self.core.match_index[i] = 0;
            self.core.next_index[i] = self.core.last_included_index.max(1);
            if let Some(progress) = self.core.catch_up_progress.get_mut(&from) {
                *progress = CatchUpProgress::new(now);
            }
        }
    }

    /// Lets the one in `hand_to` lead, if the time has come.
    fn hand_over(&mut self, range: RangeId, now: u64, out: &mut Vec<Output>) {
        let Some((to, until)) = self.hand_to else {
            return;
        };
        // A frozen one goes where its neighbour's leader is.
        let frozen = self.disk.descriptor().frozen.is_some();
        if now > until || frozen || self.transfer(range, to, out) {
            self.hand_to = None;
        }
    }

    /// Has `to` campaign, if it has the whole log.
    fn transfer(&self, range: RangeId, to: NodeId, out: &mut Vec<Output>) -> bool {
        let peer = self.members().iter().position(|n| *n == to);
        let ready = peer.is_some_and(|i| self.core.match_index[i] == self.core.last_log_index());
        let now = self.core.role == Role::Leader && ready;
        if now {
            out.push(Output::Send(RangeMessage {
                range,
                from: self.core.id,
                to,
                message: RpcMessage::TimeoutNow(TimeoutNowArgs {
                    term: self.core.current_term,
                    sender_id: self.core.id,
                }),
            }));
        }
        now
    }

    /// A replica that is not a member by the last configuration in its log does
    /// not campaign. If nobody talks to it, it was removed; or it was being
    /// added, and may be a member by an entry that it did not get. Only the
    /// leader knows, and it may be known only to those that were members.
    fn ask_if_removed(
        &mut self,
        range: RangeId,
        now: u64,
        rng: &mut StdRng,
        out: &mut Vec<Output>,
    ) {
        let member = self.core.cluster_config.all_members();
        let heard = self.leader_contact.map_or(0, |(_, at)| at);
        let since = heard.max(self.hosted_at).max(self.asked_at);
        if member.contains_key(&self.core.id) || now <= since + REMOVED_TICKS {
            return;
        }
        self.asked_at = now;
        let question = rng.gen();
        self.question = Some(question);
        let mut members: Vec<NodeId> = member.into_keys().collect();
        members.sort();
        for to in members {
            out.push(Output::Send(RangeMessage {
                range,
                from: self.core.id,
                to,
                message: RpcMessage::AskRemoved {
                    question,
                    passed_on: false,
                },
            }));
        }
    }

    /// Answers `AskRemoved`, or passes it on to the leader.
    fn answer_if_removed(&self, m: &RangeMessage, out: &mut Vec<Output>) {
        let RpcMessage::AskRemoved {
            question,
            passed_on,
        } = m.message
        else {
            return;
        };
        if self.core.role == Role::Leader {
            // With an entry of its own term it has every configuration that is
            // committed, and one that it proposed itself is in its log.
            if self.applied >= self.core.noop_index {
                self.tell_if_removed((m.range, m.to, m.from), Some(question), out);
            }
            return;
        }
        let leader = self.core.current_leader;
        if let Some(leader) = leader.filter(|n| !passed_on && *n != m.to && *n != m.from) {
            out.push(Output::Send(RangeMessage {
                range: m.range,
                from: m.from,
                to: leader,
                message: RpcMessage::AskRemoved {
                    question,
                    passed_on: true,
                },
            }));
        }
    }

    /// Tells a node that is not a member so. Any member can: that a configuration
    /// is committed stays true. The node may know only members that do not lead.
    fn tell_if_removed(
        &self,
        (range, from, to): (RangeId, NodeId, NodeId),
        answers: Option<u64>,
        out: &mut Vec<Output>,
    ) {
        // As of what is applied, like the splits.
        let applied = self.applied;
        if !self.members().contains(&to) && self.core.config_index() <= applied {
            out.push(Output::Send(RangeMessage {
                range,
                from,
                to,
                message: RpcMessage::Removed {
                    at: (applied, self.core.term_at(applied)),
                    splits: self.disk.descriptor().splits,
                    into: None,
                    answers,
                },
            }));
        }
    }

    /// Whether this replica was removed from the range and can be deleted: no
    /// majority counts it, and no leader is adding it.
    ///
    /// - It is a member by its log, and was told of a committed entry as of which
    ///   it is not, and the configuration in its log is no later one. It has not
    ///   been added again since: whoever is added gets the removal first.
    /// - It is not a member by its log. It may be added or have become a member
    ///   since, so the leader has to have said that it is not, after it last
    ///   spoke to it.
    /// - The range has merged into another one, which is final.
    /// - It never got anything.
    fn is_removed(&self, now: u64) -> bool {
        let member = self.core.cluster_config.all_members();
        let heard = self.leader_contact.map_or(0, |(_, at)| at);
        let index = self.core.config_index();
        let told = member.contains_key(&self.core.id)
            && self
                .removed_by
                .is_some_and(|(term, by)| by >= index || term > self.core.term_at(index));
        let empty = self.core.last_log_index() == 0 && member.is_empty();
        let silent = now > heard.max(self.hosted_at) + REMOVED_TICKS;
        self.core.role != Role::Leader
            && (self.confirmed || silent && (told || empty || self.merged_into.is_some()))
    }

    /// The other members, as RaftCore lists them.
    fn members(&self) -> Vec<NodeId> {
        self.core
            .peers
            .iter()
            .map(|a| a.parse().expect("a node's address is its id"))
            .collect()
    }

    /// Sends each member what it lacks, once until it answers or the time to
    /// send again has come, and a heartbeat otherwise.
    fn replicate(
        &mut self,
        store: &impl RaftStore,
        range: RangeId,
        now: u64,
        out: &mut Vec<Output>,
    ) -> Result<()> {
        if self.core.role != Role::Leader {
            return Ok(());
        }
        for (i, to) in self.members().into_iter().enumerate() {
            let due = self.next_send.get(&to).is_none_or(|at| now >= *at);
            let behind = self.core.next_index[i] <= self.core.last_log_index();
            if !due && (!behind || self.in_flight.contains(&to)) {
                continue;
            }
            // From its first entry a log is of no use to a node that has no
            // replica: only a snapshot says what the range is.
            let next = match self.core.replication_for(i) {
                Replication::AppendEntries(args)
                    if args.prev_log_index == 0 && self.applied > 0 =>
                {
                    Replication::Snapshot
                }
                next => next,
            };
            let (message, again) = match next {
                Replication::Nothing => continue,
                Replication::AppendEntries(args) => {
                    (RpcMessage::AppendEntries(args), HEARTBEAT_TICKS)
                }
                Replication::Snapshot => {
                    // Of the state as it is now. One from before a split has
                    // keys of the range that the split made, and a node that
                    // has that one already refuses it every time
                    // (formal/tla/SplitSnapshots.tla).
                    if self.applied > self.core.last_included_index {
                        self.core.compact(self.applied, &[], &*self.disk)?;
                    }
                    let args = self.core.snapshot_args(store)?;
                    (RpcMessage::InstallSnapshot(args), SNAPSHOT_TICKS)
                }
            };
            self.next_send.insert(to, now + again);
            self.in_flight.insert(to);
            out.push(Output::Send(RangeMessage {
                range,
                from: self.core.id,
                to,
                message,
            }));
        }
        Ok(())
    }

    /// Applies what is committed, answers what waited for it, and cuts a long
    /// log. Splits add the range they make, and whether this node leads the
    /// one it was split from, to `made`.
    ///
    /// Stops before a merge, which the caller applies: it returns the range to
    /// take in, and the entry that froze it.
    fn apply(
        &mut self,
        out: &mut Vec<Output>,
        made: &mut Vec<(RangeId, bool)>,
    ) -> Result<Option<(RangeId, (usize, u64))>> {
        while self.applied < self.core.commit_index {
            let index = self.applied + 1;
            let current = self.disk.descriptor();
            let mut result = Ok(());
            let entry = &self.core.log[index - self.core.last_included_index];
            match &entry.command {
                Command::App(RangeCommand::Write { version, batch })
                    if *version == current.version
                        && current.frozen.is_none()
                        && batch
                            .ops
                            .iter()
                            .all(|(key, _)| current.bounds.contains(key)) =>
                {
                    self.disk.apply(index, Some(batch))?
                }
                Command::App(RangeCommand::Split { version, at, right })
                    if *version == current.version
                        && current.frozen.is_none()
                        && *at > current.bounds.start
                        && current.bounds.contains(at)
                        // Not in the middle of a membership change, which only
                        // the old range's leader would finish.
                        && matches!(
                            self.core.config_at(index),
                            ClusterConfiguration::Simple { .. }
                        ) =>
                {
                    let config = self.core.config_at(index);
                    self.disk
                        .apply_split((index, entry.term), at, *right, config)?;
                    made.push((*right, self.core.role == Role::Leader));
                }
                Command::App(RangeCommand::RaiseFloor { version, floor })
                    if *version == current.version && current.frozen.is_none() =>
                {
                    let floor = current.floor.max(*floor);
                    let new = Descriptor { floor, ..current };
                    self.disk.apply_descriptor(index, new)?
                }
                Command::App(RangeCommand::Freeze { version })
                    if *version == current.version
                        && current.frozen.is_none()
                        && matches!(
                            self.core.config_at(index),
                            ClusterConfiguration::Simple { .. }
                        ) =>
                {
                    let frozen = Some((index, entry.term));
                    let new = Descriptor { frozen, ..current };
                    self.disk.apply_descriptor(index, new)?
                }
                Command::App(RangeCommand::Thaw { freeze })
                    if current.frozen.is_some_and(|(at, _)| at == *freeze) =>
                {
                    let frozen = None;
                    let new = Descriptor { frozen, ..current };
                    self.disk.apply_descriptor(index, new)?
                }
                Command::App(RangeCommand::GiveUp {
                    version,
                    right,
                    freeze,
                }) if *version == current.version && current.frozen.is_none() => {
                    let mut new = current;
                    new.give_up(*right, *freeze);
                    self.disk.apply_descriptor(index, new)?
                }
                Command::App(RangeCommand::Merge {
                    version,
                    right,
                    at,
                    freeze,
                    members,
                }) if *version == current.version
                    && current.frozen.is_none()
                    && current.bounds.end.as_ref() == Some(at)
                    && !current.has_given_up(*right, freeze.0)
                    && has_members(&self.core.config_at(index), members) =>
                {
                    return Ok(Some((*right, *freeze)));
                }
                Command::App(_) => {
                    self.disk.apply(index, None)?;
                    result = Err(Refusal::RangeChanged);
                }
                Command::NoOp => self.disk.apply(index, None)?,
                Command::Membership(change) => {
                    let change = change.clone();
                    self.disk.apply(index, None)?;
                    // It may step down, which is a write of its own.
                    self.core.apply_membership(&change, index, &*self.disk);
                }
            }
            self.applied = index;
            if let Some(id) = self.proposals.remove(&index) {
                out.push(Output::Proposed { id, result });
            }
        }
        let (term, applied) = (self.core.current_term, self.applied);
        self.reads.retain(|(read, id)| {
            let ready = read.ready(applied);
            if ready {
                out.push(Output::Read {
                    id: *id,
                    result: Ok(term),
                });
            }
            !ready
        });
        if self.core.log.len() > MAX_LOG && self.applied > self.core.last_included_index {
            self.core.compact(self.applied, &[], &*self.disk)?;
        }
        Ok(None)
    }
}

/// The answer to a leader by a node without a replica that it can go on from:
/// it needs a snapshot.
fn has_nothing(node: NodeId, term: u64) -> AppendEntriesReply {
    AppendEntriesReply {
        term,
        success: false,
        match_index: 0,
        peer_id: node,
        read_round: 0,
    }
}

/// Whether no majority of the configuration is possible without `node`.
fn needs(config: &ClusterConfiguration, node: NodeId) -> bool {
    let without = |members: &HashMap<NodeId, String>| {
        let others = members.keys().filter(|n| **n != node).count();
        2 * others > members.len()
    };
    match config {
        ClusterConfiguration::Simple { members, .. } => !without(members),
        ClusterConfiguration::Joint {
            old_members,
            new_members,
            ..
        } => !without(old_members) || !without(new_members),
    }
}

/// Whether the configuration is a simple one of these members.
fn has_members(config: &ClusterConfiguration, wanted: &[NodeId]) -> bool {
    let simple = matches!(config, ClusterConfiguration::Simple { .. });
    let members = config.all_members();
    simple && members.len() == wanted.len() && wanted.iter().all(|n| members.contains_key(n))
}

pub mod node;

#[cfg(test)]
mod conformance;
#[cfg(test)]
mod simulation;
