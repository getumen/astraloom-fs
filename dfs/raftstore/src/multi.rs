//! The Raft groups of one node (docs/multi_raft.md).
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
    load_raft_state, write_synced, AppendEntriesArgs, AppendEntriesReply, ClusterConfiguration,
    Command, InstallSnapshotArgs, PendingRead, RaftCore, RaftStore, Rejection, Replication, Role,
    RpcMessage,
};
use crate::range_disk::{descriptor_of, ranges_on_disk, Bounds, Descriptor, DiskView, RangeDisk};
use crate::range_store::RangeId;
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

struct Replica {
    disk: Arc<RangeDisk>,
    core: RaftCore<RangeCommand>,
    applied: usize,
    /// When the election timer fires.
    election_at: u64,
    /// Term and time of the last message from a leader.
    leader_contact: Option<(u64, u64)>,
    /// When this leader was elected, and last heard from each member.
    leader_since: u64,
    heard: HashMap<NodeId, u64>,
    /// When to send each peer its next message at the latest, and whether
    /// entries on their way to it are not acknowledged yet.
    next_send: HashMap<NodeId, u64>,
    in_flight: HashSet<NodeId>,
    proposals: HashMap<usize, u64>,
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
    /// whose first members are `members`.
    pub fn open(&mut self, range: RangeId, bounds: Bounds, members: &[NodeId]) -> Result<()> {
        let disk = match RangeDisk::load(&self.db, range)? {
            Some(disk) => disk,
            None => {
                let disk = RangeDisk::new(self.db.clone(), range, bounds);
                disk.create()?;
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
        let replica = Replica {
            applied: disk.applied()?,
            disk: Arc::new(disk),
            core,
            election_at: self.now + self.rng.gen_range(ELECTION_TICKS),
            leader_contact: None,
            leader_since: 0,
            heard: HashMap::new(),
            next_send: HashMap::new(),
            in_flight: HashSet::new(),
            proposals: HashMap::new(),
            reads: vec![],
        };
        self.ranges.insert(range, replica);
        Ok(())
    }

    /// The ranges with a replica here.
    pub fn descriptors(&self) -> Vec<Descriptor> {
        self.ranges.values().map(|r| r.disk.descriptor()).collect()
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
        replica.core.leads_in(term).then(|| replica.disk.view())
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
                Input::Message(m) => {
                    if !self.ranges.contains_key(&m.range) {
                        self.meet_unknown(&m, &mut out)?;
                    }
                    if let Some(replica) = self.ranges.get_mut(&m.range) {
                        touched.insert(m.range);
                        let store = replica.store(&self.db, &round);
                        replica.receive(&store, self.now, &mut self.rng, m, &mut out)?;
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
                Input::Read { id, range } => {
                    touched.insert(range);
                    match self.ranges.get_mut(&range) {
                        Some(r) if r.core.role == Role::Leader => {
                            let read = r.core.register_read();
                            r.reads.push((read, id));
                            // Its round has to be confirmed.
                            r.next_send.clear();
                        }
                        other => out.push(Output::Read {
                            id,
                            result: Err(other.and_then(|r| r.hint())),
                        }),
                    }
                }
            }
        }
        for (range, batches) in proposals {
            touched.insert(range);
            let mut replica = self.ranges.get_mut(&range);
            let (mut ids, mut commands) = (Vec::new(), Vec::new());
            for (id, term, command) in batches {
                // After the round's messages, which may have deposed it.
                match &replica {
                    Some(r) if r.core.leads_in(term) => {
                        ids.push(id);
                        commands.push(Command::App(command));
                    }
                    other => out.push(Output::Proposed {
                        id,
                        result: Err(Refusal::Raft(Rejection::NotLeader(
                            other.as_ref().and_then(|r| r.hint()),
                        ))),
                    }),
                }
            }
            if let Some(replica) = replica.as_mut().filter(|_| !ids.is_empty()) {
                let store = replica.store(&self.db, &round);
                let indices = replica.core.append_commands(commands, &store);
                replica.proposals.extend(indices.into_iter().zip(ids));
            }
        }
        for (range, replica) in self.ranges.iter_mut() {
            if ticks == 0 && !touched.contains(range) {
                continue;
            }
            let store = replica.store(&self.db, &round);
            if ticks > 0 {
                replica.tick(&store, *range, self.now, &mut self.rng, &mut out)?;
            }
            replica.replicate(&store, *range, self.now, &mut out)?;
        }

        // Nothing has left the node yet.
        if let Some(replica) = self.ranges.values().next() {
            replica.store(&self.db, &round).sync()?;
        }

        let mut made = Vec::new();
        for (range, replica) in self.ranges.iter_mut() {
            if ticks > 0 || touched.contains(range) {
                replica.apply(&mut out, &mut made)?;
            }
        }
        for (range, leads) in made {
            self.host_made(range)?;
            if leads {
                // The new range is without a leader, and this node is sure to
                // have its state: it need not wait for a timeout.
                let replica = self.ranges.get_mut(&range).expect("hosted above");
                replica.election_at = self.now;
            }
        }
        Ok(out)
    }

    /// A message for a range that has no replica here. If this node is to
    /// apply a split that makes it, that comes. If its replica of the split
    /// range jumped over the split by a snapshot, it does not: then the new
    /// range's leader has to send a snapshot too, and that makes the replica,
    /// unless a replica here still has some of the keys.
    fn meet_unknown(&mut self, m: &RangeMessage, out: &mut Vec<Output>) -> Result<()> {
        match &m.message {
            RpcMessage::InstallSnapshot(args) => {
                let bounds = descriptor_of(&args.data)?.bounds;
                let taken = |r: &Replica| r.disk.descriptor().bounds.overlaps(&bounds);
                if !self.ranges.values().any(taken) {
                    // Empty, and with no members: it installs the snapshot as
                    // any replica does, which stores its descriptor.
                    let nothing = Bounds {
                        start: bounds.start.clone(),
                        end: Some(bounds.start),
                    };
                    let disk = RangeDisk::new(self.db.clone(), m.range, nothing);
                    self.host(m.range, disk, no_members())?;
                }
            }
            RpcMessage::AppendEntries(args) => {
                // Refused as by a replica with an empty log. It is not part of
                // any read's majority (read_round 0): it promises nothing.
                let reply = AppendEntriesReply {
                    term: args.term,
                    success: false,
                    match_index: 0,
                    peer_id: self.id,
                    read_round: 0,
                };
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

    fn hint(&self) -> Option<String> {
        self.core.current_leader_address.clone()
    }

    fn restart_election_timer(&mut self, now: u64, rng: &mut StdRng) {
        self.election_at = now + rng.gen_range(ELECTION_TICKS);
    }

    /// Handles a message and its reply, if it has one.
    fn receive(
        &mut self,
        store: &RoundStore,
        now: u64,
        rng: &mut StdRng,
        m: RangeMessage,
        out: &mut Vec<Output>,
    ) -> Result<()> {
        let reply = match m.message {
            RpcMessage::RequestVote(args) => {
                let leader_recent = self.core.role == Role::Leader
                    || self.leader_contact.is_some_and(|(term, at)| {
                        term == self.core.current_term && now < at + ELECTION_TICKS.start
                    });
                let reply = self.core.handle_request_vote(&args, leader_recent, store)?;
                if reply.vote_granted {
                    self.restart_election_timer(now, rng);
                }
                Some(RpcMessage::RequestVoteResponse(reply))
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
            RpcMessage::AppendEntriesResponse(reply) => {
                self.core.handle_append_reply(&reply, store);
                self.heard_member(m.from, reply.term, reply.read_round, now);
                self.core.advance_commit();
                None
            }
            RpcMessage::InstallSnapshotResponse(reply) => {
                self.core.handle_install_snapshot_reply(&reply, store);
                self.heard_member(m.from, reply.term, reply.read_round, now);
                None
            }
            RpcMessage::TimeoutNow(_) | RpcMessage::TimeoutNowResponse(_) => None,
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
        let first = self.core.last_included_index;
        let holds = |&(index, term): &(usize, u64)| {
            index > self.applied
                && index <= self.core.last_log_index()
                && self.core.log[index - first].term == term
        };
        let own = (args.last_included_index, args.last_included_term);
        if holds(&own) {
            return Ok(Some(own));
        }
        let splits = descriptor_of(&args.data)?.splits;
        Ok(splits.into_iter().rev().find(holds))
    }

    fn heard_leader(&mut self, term: u64, now: u64, rng: &mut StdRng) {
        if term >= self.core.current_term {
            self.leader_contact = Some((term, now));
            self.restart_election_timer(now, rng);
        }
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
            for (_, id) in self.proposals.drain() {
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
        store: &RoundStore,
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
        } else if now >= self.election_at && self.core.is_voter() {
            self.restart_election_timer(now, rng);
            if let Some(args) = self.core.start_election(store)? {
                for to in self.members() {
                    out.push(Output::Send(RangeMessage {
                        range,
                        from: self.core.id,
                        to,
                        message: RpcMessage::RequestVote(args.clone()),
                    }));
                }
            }
        }
        self.leadership_changed(now, out);
        Ok(())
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
        store: &RoundStore,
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
            let (message, again) = match self.core.replication_for(i) {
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
    fn apply(&mut self, out: &mut Vec<Output>, made: &mut Vec<(RangeId, bool)>) -> Result<()> {
        while self.applied < self.core.commit_index {
            let index = self.applied + 1;
            let current = self.disk.descriptor();
            let mut result = Ok(());
            let entry = &self.core.log[index - self.core.last_included_index];
            match &entry.command {
                Command::App(RangeCommand::Write { version, batch })
                    if *version == current.version
                        && batch
                            .ops
                            .iter()
                            .all(|(key, _)| current.bounds.contains(key)) =>
                {
                    self.disk.apply(index, Some(batch))?
                }
                Command::App(RangeCommand::Split { version, at, right })
                    if *version == current.version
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
                    if *version == current.version =>
                {
                    self.disk.apply_floor(index, *floor)?
                }
                Command::App(_) => {
                    self.disk.apply(index, None)?;
                    result = Err(Refusal::RangeChanged);
                }
                Command::NoOp | Command::Membership(_) => self.disk.apply(index, None)?,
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
        Ok(())
    }
}

pub mod node;

#[cfg(test)]
mod simulation;
