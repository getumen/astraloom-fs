//! Runs four nodes with several ranges, each on three of them, under a simulated clock and
//! network, from a seed: messages are lost, repeated and overtake each other,
//! nodes are cut off, and lose power at any byte of what was not synced
//! (power_failure.rs). The same seed gives the same run.
//!
//! Clients add 1 to a counter, the way `kv::update` does: a read in the range
//! that has the counter's key, an evaluation on `view_in`, and a proposal,
//! under a latch of the node. Ranges are split, their floors raised, their
//! members changed, neighbours merged and their leaders asked to hand over all
//! the while.
//!
//! Checked after every step:
//! - an entry that one replica has committed is the one every replica commits
//!   at that index, for good, over power failures;
//! - a range has at most one leader in a term;
//! - the replicas of a node share no key;
//! - a replica's state and descriptor are what its applied entries make them,
//!   by a model of the ranges in this file;
//! - an answered update is committed, and no two updates got the same number;
//! - a read shows every update answered before it began.
//!
//! In the end, with all nodes up and a network that works, every range
//! elects a leader, answers new updates, and has the same state everywhere,
//! and the ranges cover all keys.

use super::*;
use crate::kv::View;
use crate::power_failure::{copy_cut, open, synced_len, wal_len};
use std::path::PathBuf;

const NODES: usize = 4;

struct Update {
    node: NodeId,
    key: u8,
    range: RangeId,
    /// A split at `key` into this range, not an update.
    split: Option<RangeId>,
    /// A new floor for the range, not an update.
    floor: Option<u64>,
    /// The number it wrote, once proposed.
    value: Option<u32>,
    /// The highest number answered for the key when the update began.
    seen: u32,
}

/// A replica: its node, its state, and the members it knows.
type Found = (NodeId, Descriptor, usize, Vec<NodeId>);

struct Sim {
    root: tempfile::TempDir,
    rng: StdRng,
    /// Ranges at the start; the next id for a new one.
    first: usize,
    next_range: RangeId,
    /// The members that a range is to have, if they were changed.
    wanted: BTreeMap<RangeId, Vec<NodeId>>,
    /// The members of every range, if they are not to change any more.
    fixed: Option<Vec<NodeId>>,
    /// None while a node is off.
    nodes: Vec<Option<MultiRaft>>,
    dirs: Vec<PathBuf>,
    restarts: usize,
    /// Messages on their way, and nodes cut off from the others.
    network: Vec<RangeMessage>,
    cut_off: HashSet<NodeId>,
    loss: f64,
    updates: HashMap<u64, Update>,
    /// Evaluated updates, to be proposed by their node from a step on: most
    /// soon, some only after there was time for two elections.
    evaluated: Vec<(usize, NodeId, Input)>,
    steps: usize,
    latches: HashSet<(NodeId, u8)>,
    next_id: u64,
    /// By range and index: the term and the batch committed there.
    committed: HashMap<(RangeId, usize), (u64, Committed)>,
    /// By range and index: what the entries up to there make of the range.
    states: HashMap<(RangeId, usize), State>,
    leaders: HashMap<(RangeId, u64), NodeId>,
    answered: HashMap<u8, HashSet<u32>>,
    stats: Stats,
}

#[derive(Default, Debug, PartialEq)]
struct Stats {
    answered: usize,
    lost: usize,
    refused: usize,
    failures: usize,
    snapshots: usize,
    elections: usize,
    splits: usize,
    floors: usize,
    moves: usize,
    merges: usize,
    given_up: usize,
    deleted: usize,
    changed: usize,
}

#[derive(Clone, PartialEq, Debug)]
enum Committed {
    Nothing,
    Command(RangeCommand),
    /// A configuration, and whether it is a joint one.
    Members(bool, Vec<NodeId>),
}

#[derive(Clone, PartialEq, Debug)]
struct State {
    /// The members are being changed: the range cannot be split.
    joint: bool,
    members: Vec<NodeId>,
    bounds: Bounds,
    version: u64,
    floor: u64,
    frozen: Option<usize>,
    gave_up: BTreeMap<RangeId, usize>,
    counters: BTreeMap<Vec<u8>, u32>,
}

/// Counters are the keys [0] to [KEYS - 1].
const KEYS: u8 = 12;

/// The bounds of range `r` of the `first` ones, 1 to `first`.
fn first_bounds(r: RangeId, first: usize) -> Bounds {
    let at = |r: usize| vec![(r * KEYS as usize / first) as u8];
    let r = r as usize;
    Bounds {
        start: if r == 1 { vec![] } else { at(r - 1) },
        end: (r < first).then(|| at(r)),
    }
}

fn members_in(config: &ClusterConfiguration) -> (bool, Vec<NodeId>) {
    let mut members: Vec<NodeId> = config.all_members().into_keys().collect();
    members.sort();
    let joint = matches!(config, ClusterConfiguration::Joint { .. });
    (joint, members)
}

/// What the committed command at `index` makes of a range, and the range it
/// splits off. `states` has the states of the others.
fn after(
    mut state: State,
    index: usize,
    entry: Committed,
    states: &HashMap<(RangeId, usize), State>,
) -> (State, Option<(RangeId, State)>) {
    let command = match entry {
        Committed::Command(command) => command,
        Committed::Members(joint, members) => {
            let state = State {
                joint,
                members,
                ..state
            };
            return (state, None);
        }
        Committed::Nothing => return (state, None),
    };
    if state.frozen.is_some() {
        match command {
            RangeCommand::Thaw { freeze } if state.frozen == Some(freeze) => state.frozen = None,
            _ => {}
        }
        return (state, None);
    }
    match command {
        RangeCommand::Freeze { version } if version == state.version && !state.joint => {
            state.frozen = Some(index);
            (state, None)
        }
        RangeCommand::GiveUp {
            version,
            right,
            freeze,
        } if version == state.version => {
            let last = state.gave_up.entry(right).or_default();
            *last = freeze.max(*last);
            (state, None)
        }
        RangeCommand::Merge {
            version,
            right,
            at,
            freeze: (freeze, _),
            members,
        } if version == state.version
            && state.bounds.end.as_ref() == Some(&at)
            && state.gave_up.get(&right).is_none_or(|last| *last < freeze)
            && !state.joint
            && state.members == members =>
        {
            let other = &states[&(right, freeze)];
            assert_eq!(other.frozen, Some(freeze), "{right} was not frozen");
            // One that recovered alone can have frozen it with the others.
            assert!(other.members == state.members || state.members.len() == 1);
            state.bounds.end = other.bounds.end.clone();
            state.version = state.version.max(other.version) + 1;
            state.floor = state.floor.max(other.floor);
            state.counters.extend(other.counters.clone());
            for (range, at) in &other.gave_up {
                let last = state.gave_up.entry(*range).or_default();
                *last = (*last).max(*at);
            }
            state.gave_up.remove(&right);
            (state, None)
        }
        RangeCommand::Write { version, batch } if version == state.version => {
            for (key, value) in batch.ops {
                assert!(state.bounds.contains(&key));
                state.counters.insert(key, number(&value.unwrap()));
            }
            (state, None)
        }
        RangeCommand::Split { version, at, right }
            if version == state.version
                && !state.joint
                && at > state.bounds.start
                && state.bounds.contains(&at) =>
        {
            state.version += 1;
            let new = State {
                joint: false,
                members: state.members.clone(),
                frozen: None,
                gave_up: state.gave_up.clone(),
                bounds: Bounds {
                    start: at.clone(),
                    end: state.bounds.end.replace(at.clone()),
                },
                version: state.version,
                floor: state.floor,
                counters: state.counters.split_off(&at),
            };
            (state, Some((right, new)))
        }
        RangeCommand::RaiseFloor { version, floor } if version == state.version => {
            state.floor = state.floor.max(floor);
            (state, None)
        }
        _ => (state, None),
    }
}

fn number(value: &[u8]) -> u32 {
    u32::from_be_bytes(value.try_into().unwrap())
}

impl Sim {
    fn new(seed: u64, ranges: usize) -> Self {
        let shm = std::path::Path::new("/dev/shm");
        let root = if shm.is_dir() {
            tempfile::tempdir_in(shm).unwrap()
        } else {
            tempfile::tempdir().unwrap()
        };
        let mut sim = Sim {
            dirs: (0..NODES)
                .map(|n| root.path().join(format!("{n}-0")))
                .collect(),
            root,
            rng: StdRng::seed_from_u64(seed),
            first: ranges,
            next_range: ranges as u64 + 1,
            wanted: BTreeMap::new(),
            fixed: None,
            nodes: (0..NODES).map(|_| None).collect(),
            restarts: 0,
            network: vec![],
            cut_off: HashSet::new(),
            loss: 0.1,
            updates: HashMap::new(),
            evaluated: vec![],
            steps: 0,
            latches: HashSet::new(),
            next_id: 0,
            committed: HashMap::new(),
            states: (1..=ranges as u64)
                .map(|r| {
                    let state = State {
                        joint: false,
                        members: vec![1, 2, 3],
                        frozen: None,
                        gave_up: BTreeMap::new(),
                        bounds: first_bounds(r, ranges),
                        version: 0,
                        floor: 0,
                        counters: BTreeMap::new(),
                    };
                    ((r, 0), state)
                })
                .collect(),
            leaders: HashMap::new(),
            answered: HashMap::new(),
            stats: Stats::default(),
        };
        for n in 1..=NODES {
            sim.start(n);
        }
        sim
    }

    fn start(&mut self, n: NodeId) {
        let db = Arc::new(open(&self.dirs[n - 1]));
        let mut node = MultiRaft::new(n, db, self.rng.gen());
        // The last node has nothing at first.
        for range in (1..=self.first as u64).filter(|_| n < NODES) {
            let bounds = first_bounds(range, self.first);
            node.open(range, bounds, &[1, 2, 3]).unwrap();
        }
        node.open_others().unwrap();
        self.nodes[n - 1] = Some(node);
    }

    /// Node `n` loses power: of what it wrote since the last sync, some first
    /// bytes are left. It is off until `start`.
    fn power_failure(&mut self, n: NodeId) {
        let dir = self.dirs[n - 1].clone();
        let end = self.rng.gen_range(synced_len(&dir)..=wal_len(&dir));
        self.restarts += 1;
        let to = self.root.path().join(format!("{n}-{}", self.restarts));
        copy_cut(&dir, &to, end);
        self.nodes[n - 1] = None;
        std::fs::remove_dir_all(&dir).unwrap();
        self.dirs[n - 1] = to;
        self.updates.retain(|_, u| u.node != n);
        self.evaluated.retain(|(_, node, _)| *node != n);
        self.latches.retain(|(node, _)| *node != n);
        self.stats.failures += 1;
    }

    fn step(&mut self, n: NodeId, ticks: u64, inputs: Vec<Input>) {
        let Some(node) = &mut self.nodes[n - 1] else {
            return;
        };
        let before: Vec<RangeId> = node.ranges.keys().copied().collect();
        let outputs = node.step(ticks, inputs).unwrap();
        let gone = before.iter().filter(|r| !node.ranges.contains_key(r));
        self.stats.deleted += gone.count();
        for output in outputs {
            match output {
                Output::Send(m) => {
                    if matches!(m.message, RpcMessage::InstallSnapshot(_)) {
                        self.stats.snapshots += 1;
                    }
                    self.network.push(m);
                }
                Output::Read { id, result } => {
                    let update = self.updates.get_mut(&id).unwrap();
                    let (range, key) = (update.range, vec![update.key]);
                    let node = self.nodes[n - 1].as_ref().unwrap();
                    let view = result.ok().and_then(|t| Some((node.view_in(range, t)?, t)));
                    // The range may have been split since the client chose it.
                    let view = view.filter(|(v, _)| v.descriptor().bounds.contains(&key));
                    let Some((view, term)) = view else {
                        self.stats.refused += 1;
                        self.end(id);
                        continue;
                    };
                    let version = view.descriptor().version;
                    let command = if let Some(right) = update.split {
                        RangeCommand::Split {
                            version,
                            at: key,
                            right,
                        }
                    } else if let Some(floor) = update.floor {
                        RangeCommand::RaiseFloor { version, floor }
                    } else {
                        let now = view.get(&key).unwrap().map_or(0, |v| number(&v));
                        assert!(
                            now >= update.seen,
                            "a read of {key:?} shows {now} after {} was answered",
                            update.seen
                        );
                        update.value = Some(now + 1);
                        let mut batch = WriteBatch::default();
                        batch.put(key, (now + 1).to_be_bytes());
                        RangeCommand::Write { version, batch }
                    };
                    let proposal = Input::Propose {
                        id,
                        range,
                        term,
                        command,
                    };
                    let wait = if self.rng.gen_bool(0.1) {
                        self.rng.gen_range(500..3_000)
                    } else {
                        self.rng.gen_range(0..30)
                    };
                    self.evaluated.push((self.steps + wait, n, proposal));
                }
                Output::Proposed { id, result } => {
                    let update = &self.updates[&id];
                    match result {
                        Ok(()) if update.split.is_some() => self.stats.splits += 1,
                        Ok(()) if update.floor.is_some() => self.stats.floors += 1,
                        Ok(()) => {
                            self.stats.answered += 1;
                            let value = update.value.unwrap();
                            let new = self.answered.entry(update.key).or_default().insert(value);
                            assert!(new, "two updates of {} got {value}", update.key);
                        }
                        Err(Refusal::Raft(Rejection::Lost(_))) => self.stats.lost += 1,
                        Err(Refusal::Raft(Rejection::NotLeader(_))) => self.stats.refused += 1,
                        Err(Refusal::RangeChanged) => self.stats.changed += 1,
                    }
                    self.end(id);
                }
            }
        }
        self.check(n);
    }

    /// Proposes one of the evaluated updates that are due, or, if there is
    /// `no_wait`, any.
    fn propose(&mut self, no_wait: bool) {
        let due = |(at, _, _): &(usize, NodeId, Input)| no_wait || *at <= self.steps;
        if let Some(i) = self.evaluated.iter().position(due) {
            let (_, node, proposal) = self.evaluated.swap_remove(i);
            self.step(node, 0, vec![proposal]);
        }
    }

    fn end(&mut self, id: u64) {
        let update = self.updates.remove(&id).unwrap();
        if update.split.is_none() && update.floor.is_none() {
            self.latches.remove(&(update.node, update.key));
        }
    }

    fn check(&mut self, n: NodeId) {
        let node = self.nodes[n - 1].as_ref().unwrap();
        for (range, replica) in &node.ranges {
            let core = &replica.core;
            if core.role == Role::Leader {
                let leader = self
                    .leaders
                    .entry((*range, core.current_term))
                    .or_insert_with(|| {
                        self.stats.elections += 1;
                        n
                    });
                assert_eq!(
                    *leader, n,
                    "range {range} has two leaders in term {}",
                    core.current_term
                );
            }
            for (i, entry) in core.log.iter().enumerate().skip(1) {
                let index = core.last_included_index + i;
                if index > core.commit_index {
                    break;
                }
                let command = match &entry.command {
                    Command::App(command) => Committed::Command(command.clone()),
                    Command::Membership(change) => {
                        let (joint, members) = members_in(&change.config());
                        Committed::Members(joint, members)
                    }
                    Command::NoOp => Committed::Nothing,
                };
                let entry = (entry.term, command);
                let known = self
                    .committed
                    .entry((*range, index))
                    .or_insert_with(|| entry.clone());
                assert_eq!(*known, entry, "range {range} at {index} on node {n}");
            }
            // What the entries make of the range, as far as it is not known.
            let known = (0..=replica.applied)
                .rev()
                .find(|i| self.states.contains_key(&(*range, *i)))
                .expect("the state the range began with");
            for index in known + 1..=replica.applied {
                let state = self.states[&(*range, index - 1)].clone();
                // One that was committed in the step in which the range merged
                // was not seen. A power failure can take that merge back. It
                // changed nothing, as is checked below.
                let command = match self.committed.get(&(*range, index)) {
                    Some((_, command)) => command.clone(),
                    None if state.frozen.is_some() => Committed::Nothing,
                    None => panic!("range {range} at {index} on node {n} was not committed"),
                };
                let before = state.gave_up.len();
                let merges = matches!(&command, Committed::Command(RangeCommand::Merge { .. }));
                let end = state.bounds.end.clone();
                let (state, right) = after(state, index, command, &self.states);
                self.stats.merges += usize::from(merges && state.bounds.end != end);
                self.stats.given_up += usize::from(state.gave_up.len() > before);
                self.states.insert((*range, index), state);
                if let Some((right, state)) = right {
                    self.states.insert((right, 1), state);
                }
            }
            let view = replica.disk.view();
            let descriptor = view.descriptor();
            let counters = view.scan(b"", None, usize::MAX).unwrap();
            let (joint, members) = members_in(&replica.core.config_at(replica.applied));
            let state = State {
                joint,
                members,
                frozen: descriptor.frozen.map(|(at, _)| at),
                gave_up: descriptor.gave_up.iter().copied().collect(),
                bounds: descriptor.bounds.clone(),
                version: descriptor.version,
                floor: descriptor.floor,
                counters: counters.into_iter().map(|(k, v)| (k, number(&v))).collect(),
            };
            let mut known = self.states[&(*range, replica.applied)].clone();
            if self.fixed.as_ref().is_some_and(|f| f.len() == 1) {
                // `recover_alone` changed the members without an entry.
                (known.joint, known.members) = (state.joint, state.members.clone());
            }
            assert_eq!(
                state, known,
                "state of range {range} on node {n} at {}",
                replica.applied
            );
        }
        let ranges = node.descriptors();
        for (i, a) in ranges.iter().enumerate() {
            for b in &ranges[..i] {
                assert!(
                    !a.bounds.overlaps(&b.bounds),
                    "node {n} has {a:?} and {b:?}"
                );
            }
        }
    }

    /// Node `n` has made itself the only member of its ranges: what it has is
    /// committed by that.
    fn adopt(&mut self, n: NodeId) {
        let node = self.nodes[n - 1].as_ref().unwrap();
        for (range, replica) in &node.ranges {
            let view = replica.disk.view();
            let counters = view.scan(b"", None, usize::MAX).unwrap();
            let descriptor = view.descriptor();
            let state = State {
                joint: false,
                members: vec![n],
                bounds: descriptor.bounds.clone(),
                version: descriptor.version,
                floor: descriptor.floor,
                frozen: descriptor.frozen.map(|(at, _)| at),
                gave_up: descriptor.gave_up.iter().copied().collect(),
                counters: counters.into_iter().map(|(k, v)| (k, number(&v))).collect(),
            };
            // Nothing changes from a freeze on.
            if let Some(freeze) = state.frozen {
                self.states.insert((*range, freeze), state.clone());
            }
            self.states.insert((*range, replica.applied), state);
        }
    }

    /// Lets one message arrive, or not.
    fn deliver(&mut self) {
        if self.network.is_empty() {
            return;
        }
        let i = self.rng.gen_range(0..self.network.len());
        let m = if self.rng.gen_bool(self.loss / 2.0) {
            self.network[i].clone() // it will arrive again
        } else {
            self.network.swap_remove(i)
        };
        if self.cut_off.contains(&m.from)
            || self.cut_off.contains(&m.to)
            || self.rng.gen_bool(self.loss)
        {
            return;
        }
        // Several messages can be one round.
        let mut inputs = vec![Input::Message(m.clone())];
        while self.rng.gen_bool(0.3) {
            let Some(j) = self.network.iter().position(|o| o.to == m.to) else {
                break;
            };
            if self.cut_off.contains(&self.network[j].from) {
                break;
            }
            inputs.push(Input::Message(self.network.swap_remove(j)));
        }
        self.step(m.to, 0, inputs);
    }

    /// What the replicas are doing, for a failure.
    fn describe(&self) -> String {
        let mut lines = vec![format!("wanted {:?}", self.wanted)];
        let ranges: std::collections::BTreeSet<RangeId> = self
            .nodes
            .iter()
            .flatten()
            .flat_map(|n| n.ranges.keys().copied())
            .collect();
        for range in ranges {
            for node in self.nodes.iter().flatten() {
                let Some(r) = node.ranges.get(&range) else {
                    continue;
                };
                let (c, d) = (&r.core, r.disk.descriptor());
                let (joint, members) = members_in(&c.cluster_config);
                lines.push(format!(
                    "range {range} on {}: {:?} in term {}, {:?} to {:?} v{}, members {members:?} joint {joint} by {}, applied {}, committed {}, last {}, cut at {}, peers {:?} have {:?}, frozen {:?}, now {}, heard {:?}, removed {:?} {:?} {}",
                    node.id, c.role, c.current_term, d.bounds.start, d.bounds.end, d.version,
                    c.config_index(), r.applied, c.commit_index, c.last_log_index(),
                    c.last_included_index, c.peers, c.match_index, d.frozen, node.now,
                    r.leader_contact, r.removed_by, r.merged_into, r.confirmed,
                ));
            }
        }
        lines.join("\n")
    }

    /// Until nobody has anything to say, without any time passing. Nodes that
    /// answer each other for ever would keep a real cluster busy, too.
    fn deliver_all(&mut self) {
        for _ in 0..20_000 {
            if self.network.is_empty() {
                return;
            }
            self.deliver();
        }
        panic!("the messages never end: {:#?}", self.network);
    }

    /// Starts an update of a counter, or, rarely, a split or a higher floor.
    fn start_update(&mut self, splits: bool) {
        let key = self.rng.gen_range(0..KEYS);
        // The replicas that have the key, by their nodes' own descriptors.
        let holders: Vec<(NodeId, RangeId, bool)> = self
            .nodes
            .iter()
            .flatten()
            .flat_map(|n| {
                n.ranges
                    .iter()
                    .filter(|(_, r)| r.disk.descriptor().bounds.contains(&[key]))
                    .map(|(id, r)| (n.id, *id, r.core.role == Role::Leader))
            })
            .collect();
        // Mostly one that leads, or believes so.
        let leaders: Vec<_> = holders.iter().filter(|h| h.2).copied().collect();
        let from = if self.rng.gen_bool(0.9) && !leaders.is_empty() {
            leaders
        } else {
            holders
        };
        if from.is_empty() {
            return;
        }
        let (node, range, _) = from[self.rng.gen_range(0..from.len())];
        let split = (splits && self.rng.gen_bool(0.05)).then(|| {
            self.next_range += 1;
            self.next_range - 1
        });
        let raise = splits && split.is_none() && self.rng.gen_bool(0.05);
        let floor = raise.then(|| self.rng.gen_range(1..1_000));
        if split.is_none() && floor.is_none() && !self.latches.insert((node, key)) {
            return;
        }
        self.next_id += 1;
        let id = self.next_id;
        let answered = self.answered.get(&key);
        let update = Update {
            node,
            key,
            range,
            split,
            floor,
            value: None,
            seen: answered.and_then(|a| a.iter().max().copied()).unwrap_or(0),
        };
        self.updates.insert(id, update);
        self.step(node, 0, vec![Input::Read { id, range }]);
    }

    /// Has a range get other members, or repeats what it is to have, or asks a
    /// leader to hand over.
    fn change_members(&mut self) {
        let n = self.rng.gen_range(1..=NODES);
        let Some(node) = &self.nodes[n - 1] else {
            return;
        };
        let ranges: Vec<RangeId> = node.ranges.keys().copied().collect();
        if ranges.is_empty() {
            return;
        }
        let range = ranges[self.rng.gen_range(0..ranges.len())];
        let to = self.rng.gen_range(1..=NODES);
        if self.rng.gen_bool(0.1) {
            self.step(n, 0, vec![Input::Transfer { range, to }]);
        }
        if self.fixed.is_none() && self.rng.gen_bool(0.05) {
            let without = self.rng.gen_range(1..=NODES);
            let members = (1..=NODES).filter(|n| *n != without).collect();
            self.wanted.insert(range, members);
            self.stats.moves += 1;
        }
        // Two neighbours: at times with other members, or that change.
        if self.rng.gen_bool(0.6) {
            let node = self.nodes[n - 1].as_ref().unwrap();
            if let Some(left) = node.left_of(range) {
                if self.rng.gen_bool(0.8) {
                    let same = self.wanted.get(&left).cloned();
                    self.wanted.insert(range, same.unwrap_or(vec![1, 2, 3]));
                    self.wanted.entry(left).or_insert(vec![1, 2, 3]);
                }
                self.step(n, 0, vec![Input::MergeLeft { range }]);
            }
        }
        self.want_members(n);
    }

    /// Every range is to have three members. One that was split off while its
    /// members changed can have four.
    fn want_three(&mut self) {
        let nodes = self.nodes.iter().flatten();
        let ranges: Vec<RangeId> = nodes.flat_map(|n| n.ranges.keys().copied()).collect();
        for range in ranges {
            self.wanted.entry(range).or_insert(vec![1, 2, 3]);
        }
        (1..=NODES).for_each(|n| self.want_members(n));
    }

    /// Tells node `n` which members its ranges are to have.
    fn want_members(&mut self, n: NodeId) {
        if let Some(fixed) = &self.fixed {
            let nodes = self.nodes.iter().flatten();
            let ranges = nodes.flat_map(|n| n.ranges.keys().copied());
            self.wanted = ranges.map(|range| (range, fixed.clone())).collect();
        }
        let wanted = self.wanted.iter();
        let inputs = wanted.map(|(range, members)| Input::Members {
            range: *range,
            members: members.clone(),
        });
        let inputs = inputs.collect();
        self.step(n, 0, inputs);
    }

    fn run(&mut self, steps: usize, faults: bool) {
        for _ in 0..steps {
            self.steps += 1;
            match self.rng.gen_range(0..1000) {
                0..=589 => self.deliver(),
                590..=599 => self.change_members(),
                600..=699 => self.start_update(true),
                700..=759 => self.propose(false),
                760..=969 => {
                    // At times one node's clock runs far ahead.
                    let n = self.rng.gen_range(1..=NODES);
                    let ticks = if self.rng.gen_bool(0.01) { 20 } else { 1 };
                    self.step(n, ticks, vec![]);
                }
                _ if !faults => {}
                970..=972 => {
                    let n = self.rng.gen_range(1..=NODES);
                    self.cut_off.insert(n);
                }
                973..=974 => self.cut_off.clear(),
                975..=976 => {
                    let n = self.rng.gen_range(1..=NODES);
                    if self.nodes[n - 1].is_some() {
                        self.power_failure(n);
                    }
                }
                _ => {
                    if let Some(n) = self.nodes.iter().position(Option::is_none) {
                        self.start(n + 1);
                    }
                }
            }
            self.network.truncate(400);
        }
    }

    /// Everything works again: every range must get somewhere.
    fn settle(&mut self) {
        self.cut_off.clear();
        self.loss = 0.0;
        for n in 1..=NODES {
            if self.nodes[n - 1].is_none() {
                self.start(n);
            }
        }
        let count = |sim: &Sim, key: u8| sim.answered.get(&key).map_or(0, HashSet::len);
        let goal: Vec<usize> = (0..KEYS).map(|k| count(self, k) + 2).collect();
        let done = |sim: &Sim| (0..KEYS).all(|k| count(sim, k) >= goal[k as usize]);
        for _ in 0..3_000 {
            if done(self) {
                break;
            }
            for n in 1..=NODES {
                self.step(n, 1, vec![]);
            }
            self.deliver_all();
            self.want_three();
            self.start_update(false);
            self.propose(true);
        }
        assert!(
            done(self),
            "a counter makes no progress: {}",
            self.describe()
        );
        // No new updates: the replicas become the same.
        while !self.evaluated.is_empty() {
            self.propose(true);
        }
        // A snapshot that came too early for a node is sent again much later,
        // adding a member that did not catch up begins again, and replicas that
        // were removed are deleted.
        for _ in 0..4 * SNAPSHOT_TICKS + 2 * CATCH_UP_TICKS + 2 * REMOVED_TICKS {
            for n in 1..=NODES {
                self.step(n, 1, vec![]);
            }
            self.want_three();
            self.deliver_all();
        }
        // By where they start: each range, and who has a replica of it.
        let mut ranges: BTreeMap<Vec<u8>, Vec<Found>> = BTreeMap::new();
        for node in self.nodes.iter().flatten() {
            for replica in node.ranges.values() {
                let descriptor = replica.disk.descriptor();
                let members = replica.core.cluster_config.all_members();
                let mut members: Vec<NodeId> = members.into_keys().collect();
                members.sort();
                let start = descriptor.bounds.start.clone();
                let found = (node.id, descriptor, replica.applied, members);
                ranges.entry(start).or_default().push(found);
            }
        }
        let mut next = Some(vec![]);
        for (start, replicas) in &ranges {
            let (_, descriptor, applied, members) = &replicas[0];
            let on: Vec<NodeId> = replicas.iter().map(|r| r.0).collect();
            assert_eq!(
                &on, members,
                "replicas are where the members are: {replicas:#?}"
            );
            assert_eq!(members.len(), 3);
            assert_eq!(descriptor.frozen, None, "left frozen: {replicas:#?}");
            let wanted = self.wanted.get(&descriptor.range);
            assert!(
                wanted.is_none_or(|w| w == members),
                "not moved: {replicas:#?}"
            );
            let same = |r: &Found| (&r.1, &r.2, &r.3) == (descriptor, applied, members);
            assert!(
                replicas.iter().all(same),
                "the replicas differ: {replicas:#?}"
            );
            // Their states were checked; together they have every key.
            assert_eq!(Some(start), next.as_ref(), "{ranges:#?}");
            next = descriptor.bounds.end.clone();
        }
        assert_eq!(next, None, "{ranges:#?}");
    }
}

fn simulate(seeds: std::ops::Range<u64>, ranges: usize, steps: usize) {
    let many = seeds.end - seeds.start >= 40;
    let workers = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8) as u64;
    let total = std::sync::Mutex::new(Stats::default());
    let failed = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for w in 0..workers {
            let (total, failed, seeds) = (&total, &failed, seeds.clone());
            scope.spawn(move || {
                for seed in seeds.filter(|s| s % workers == w) {
                    let run = std::panic::AssertUnwindSafe(|| {
                        let mut sim = Sim::new(seed, ranges);
                        sim.run(steps, true);
                        sim.settle();
                        sim.stats
                    });
                    let Ok(stats) = std::panic::catch_unwind(run) else {
                        println!("the run of seed {seed} failed");
                        failed.lock().unwrap().push(seed);
                        continue;
                    };
                    let mut t = total.lock().unwrap();
                    t.answered += stats.answered;
                    t.lost += stats.lost;
                    t.refused += stats.refused;
                    t.failures += stats.failures;
                    t.snapshots += stats.snapshots;
                    t.elections += stats.elections;
                    t.splits += stats.splits;
                    t.floors += stats.floors;
                    t.moves += stats.moves;
                    t.merges += stats.merges;
                    t.given_up += stats.given_up;
                    t.deleted += stats.deleted;
                    t.changed += stats.changed;
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "seeds {failed:?} failed");
    let t = total.into_inner().unwrap();
    println!("{t:?}");
    if !many {
        return;
    }
    // The runs were not idle.
    assert!(t.answered > 0 && t.lost > 0 && t.refused > 0 && t.failures > 0 && t.elections > 0);
    assert!(t.splits > 0 && t.changed > 0 && t.floors > 0);
    assert!(t.moves > 0 && t.deleted > 0 && t.merges > 0);
}

#[test]
fn a_node_knows_the_disks_of_others_after_a_power_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (path, after) = (dir.path().join("a"), dir.path().join("b"));
    {
        let db = Arc::new(open(&path));
        assert!(MultiRaft::meet(&db, 2, 20).unwrap());
        assert!(MultiRaft::meet(&db, 3, 30).unwrap());
        copy_cut(&path, &after, synced_len(&path));
    }
    let db = Arc::new(open(&after));
    assert!(MultiRaft::meet(&db, 2, 20).unwrap(), "the same one");
    assert!(!MultiRaft::meet(&db, 2, 21).unwrap(), "another one");
    assert!(!MultiRaft::meet(&db, 3, 20).unwrap());
    assert!(MultiRaft::is_empty(&db).unwrap(), "it is no replica");
}

/// A leader that has just written hands over to any member that is there, also
/// to the one that got the entry last. Before, it did not, and said nothing: the
/// leader of the range with the records of the nodes writes to it each time
/// before it hands over, and so could not for ever.
#[test]
fn a_leader_hands_over_right_after_a_write() {
    for seed in 0..20 {
        let mut sim = Sim::new(seed, 1);
        sim.loss = 0.0;
        let leader = |sim: &Sim| {
            let leads = |n: &&MultiRaft| {
                let range = n.ranges.get(&1);
                range.is_some_and(|r| r.core.role == Role::Leader)
            };
            sim.nodes.iter().flatten().find(leads).map(|n| n.id)
        };
        let wait = |sim: &mut Sim, ticks: usize| {
            for _ in 0..ticks {
                (1..=NODES).for_each(|n| sim.step(n, 1, vec![]));
                sim.deliver_all();
            }
        };
        wait(&mut sim, 100);
        for to in [1, 2, 3, 1, 3, 2] {
            let from = leader(&sim).expect("nothing is lost");
            if from == to {
                continue;
            }
            let replica = &sim.nodes[from - 1].as_ref().unwrap().ranges[&1];
            let term = replica.core.current_term;
            let version = replica.disk.descriptor().version;
            sim.next_id += 1;
            let (id, floor) = (sim.next_id, sim.next_id);
            let update = Update {
                node: from,
                key: 0,
                range: 1,
                split: None,
                floor: Some(floor),
                value: None,
                seen: 0,
            };
            sim.updates.insert(id, update);
            let write = Input::Propose {
                id,
                range: 1,
                term,
                command: RangeCommand::RaiseFloor { version, floor },
            };
            sim.step(from, 0, vec![write, Input::Transfer { range: 1, to }]);
            sim.deliver_all();
            wait(&mut sim, 2);
            assert_eq!(leader(&sim), Some(to), "seed {seed}, from {from}");
        }
    }
}

/// A member that was cut off, or off, comes back: the leader goes on in its term
/// (formal/tla/PreVote.tla). Before, the member had campaigned all the while, and
/// its higher term ended the leader's. If the leader itself is away, another one
/// is elected.
#[test]
fn a_node_that_was_away_does_not_disturb_the_leader() {
    for seed in 0..20 {
        let mut sim = Sim::new(seed, 1);
        sim.loss = 0.0;
        let wait = |sim: &mut Sim, ticks: u64| {
            for _ in 0..ticks {
                (1..=NODES).for_each(|n| sim.step(n, 1, vec![]));
                sim.deliver_all();
            }
        };
        let term_of = |sim: &Sim, n: NodeId| {
            let node = sim.nodes[n - 1].as_ref().unwrap();
            node.ranges[&1].core.current_term
        };
        let last_leader = |sim: &Sim| {
            let elected = sim.leaders.iter().map(|((_, term), n)| (*term, *n));
            elected.max().expect("nothing is lost")
        };
        wait(&mut sim, 200);
        let (term, leader) = last_leader(&sim);
        for away in (1..NODES).filter(|n| *n != leader) {
            for off in [false, true] {
                if off {
                    sim.power_failure(away);
                } else {
                    sim.cut_off.insert(away);
                }
                wait(&mut sim, 10 * ELECTION_TICKS.end);
                if off {
                    sim.start(away);
                } else {
                    assert_eq!(term_of(&sim, away), term, "seed {seed}: it only asked");
                    // Its questions still arrive, before it hears anything.
                    sim.cut_off.clear();
                    let node = sim.nodes[away - 1].as_mut().unwrap();
                    node.ranges.get_mut(&1).unwrap().election_at = 0;
                    sim.step(away, 1, vec![]);
                    sim.deliver_all();
                }
                wait(&mut sim, 2 * ELECTION_TICKS.end);
                assert_eq!(last_leader(&sim), (term, leader), "seed {seed}");
                assert_eq!(term_of(&sim, away), term, "seed {seed}");
            }
        }
        sim.cut_off.insert(leader);
        wait(&mut sim, 10 * ELECTION_TICKS.end);
        let (next, other) = last_leader(&sim);
        assert!(next > term && other != leader, "seed {seed}");
        sim.cut_off.clear();
        wait(&mut sim, 2 * ELECTION_TICKS.end);
        assert_eq!(last_leader(&sim), (next, other), "seed {seed}");
        assert_eq!(term_of(&sim, leader), next, "seed {seed}");
    }
}

/// Members change while no log was ever cut, as in a cluster that has just been
/// set up: a new member has to get a snapshot although the leader still has
/// every entry.
#[test]
fn a_young_range_moves_to_another_node() {
    for seed in 0..10 {
        let mut sim = Sim::new(seed, 2);
        sim.run(1_000, false);
        for range in 1..=2 {
            sim.wanted.insert(range, vec![1, 3, 4]);
        }
        sim.settle();
    }
}

/// `CONFORMANCE_FULL=1` (formal/check.sh) runs more seeds.
#[test]
fn many_ranges_survive_a_bad_network_and_power_failures_conformance() {
    let full = std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1");
    // "FIRST..END", to run some again.
    let seeds = std::env::var("SEEDS").ok().map(|s| {
        let (first, end) = s.split_once("..").expect("FIRST..END");
        first.parse().unwrap()..end.parse().unwrap()
    });
    simulate(seeds.unwrap_or(0..if full { 2_000 } else { 40 }), 2, 12_000);
}

/// With two members every commit is on both. One is lost for good, the other
/// goes on alone (`recover_alone`) with everything that was answered. The lost
/// one comes back later after all, with its old disk.
#[test]
fn one_of_two_members_goes_on_alone_with_everything() {
    let mut deleted = 0;
    for seed in 0..60 {
        let mut sim = Sim::new(seed, 2);
        sim.run(1_500, true);
        sim.fixed = Some(vec![1, 2]);
        sim.cut_off.clear();
        (1..=NODES)
            .filter(|n| sim.nodes[n - 1].is_none())
            .collect::<Vec<_>>()
            .into_iter()
            .for_each(|n| sim.start(n));
        let there = |sim: &Sim| {
            sim.nodes[2..].iter().flatten().all(|n| n.ranges.is_empty())
                && [1, 2].iter().all(|n| {
                    let node = sim.nodes[n - 1].as_ref().unwrap();
                    node.ranges
                        .keys()
                        .all(|r| node.members_of(*r) == (vec![1, 2], true))
                })
        };
        for _ in 0..3_000 {
            if there(&sim) {
                break;
            }
            sim.run(1, false);
            for n in 1..=NODES {
                sim.step(n, 1, vec![]);
                sim.want_members(n);
            }
            sim.deliver_all();
        }
        assert!(there(&sim), "seed {seed}: not all ranges came to two nodes");
        // Any moment, with messages lost and the nodes failing.
        let steps = sim.rng.gen_range(500..4_000);
        sim.run(steps, true);

        for n in [1, 2] {
            if sim.nodes[n - 1].is_some() {
                sim.power_failure(n);
            }
        }
        sim.network.clear();
        sim.cut_off.clear();
        sim.start(1);
        let node = sim.nodes[0].as_mut().unwrap();
        node.recover_alone()
            .unwrap_or_else(|e| panic!("seed {seed}: {e:#}"));
        sim.fixed = Some(vec![1]);
        // It is on disk when it is done.
        sim.power_failure(1);
        sim.start(1);
        sim.adopt(1);
        for (key, answered) in sim.answered.clone() {
            let node = sim.nodes[0].as_ref().unwrap();
            let range = node.range_of(&[vec![key]]).expect("every key has a range");
            let view = node.ranges[&range].disk.view();
            let has = view.get(&[key]).unwrap().map_or(0, |v| number(&v));
            let last = answered.into_iter().max().unwrap_or(0);
            assert!(
                has >= last,
                "seed {seed}: {key} is {has}, {last} was answered"
            );
        }
        // It works alone; then the other one is back, with what it had.
        let before: usize = sim.answered.values().map(HashSet::len).sum();
        for back in [false, true] {
            if back {
                sim.start(2);
            }
            for _ in 0..400 {
                sim.run(3, false);
                for n in [1, 2] {
                    sim.step(n, 1, vec![]);
                }
                sim.deliver_all();
            }
        }
        let after: usize = sim.answered.values().map(HashSet::len).sum();
        assert!(after > before, "seed {seed}: no progress alone");
        let left = sim.nodes[1].as_ref().unwrap().ranges.len();
        assert_eq!(left, 0, "seed {seed}: the old one keeps {left} replicas");
        deleted += sim.stats.deleted;
    }
    assert!(deleted > 0);
}

/// A node that others could have gone on without is not to go on alone.
#[test]
fn one_of_three_members_is_not_enough() {
    let mut sim = Sim::new(1, 2);
    sim.run(2_000, false);
    let node = sim.nodes[0].as_mut().unwrap();
    let before = node.descriptors();
    let refused = node.recover_alone().unwrap_err().to_string();
    assert!(refused.contains("without this node"), "{refused}");
    assert_eq!(node.descriptors(), before);
}

/// Otherwise the seed of a failure is of no use.
#[test]
fn a_seed_gives_the_same_run() {
    let run = |seed| {
        let mut sim = Sim::new(seed, 2);
        sim.run(12_000, true);
        sim.settle();
        (sim.describe(), sim.stats)
    };
    for seed in 0..4 {
        assert_eq!(run(seed), run(seed), "seed {seed}");
    }
}
