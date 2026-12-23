//! Runs four nodes with several ranges, each on three of them, under a simulated clock and
//! network, from a seed: messages are lost, repeated and overtake each other,
//! nodes are cut off, and lose power at any byte of what was not synced
//! (power_failure.rs). The same seed gives the same run.
//!
//! Clients add 1 to a counter, the way `kv::update` does: a read in the range
//! that has the counter's key, an evaluation on `view_in`, and a proposal,
//! under a latch of the node. Ranges are split, their floors raised, their
//! members changed and their leaders asked to hand over all the while.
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
    wanted: HashMap<RangeId, Vec<NodeId>>,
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

#[derive(Default, Debug)]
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
    deleted: usize,
    changed: usize,
}

#[derive(Clone, PartialEq, Debug)]
enum Committed {
    Nothing,
    Command(RangeCommand),
    /// A configuration, and whether it is a joint one.
    Members(bool),
}

#[derive(Clone, PartialEq, Debug)]
struct State {
    /// The members are being changed: the range cannot be split.
    joint: bool,
    bounds: Bounds,
    version: u64,
    floor: u64,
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

/// What a committed command makes of a range, and the range it splits off.
fn after(mut state: State, entry: Committed) -> (State, Option<(RangeId, State)>) {
    let command = match entry {
        Committed::Command(command) => command,
        Committed::Members(joint) => return (State { joint, ..state }, None),
        Committed::Nothing => return (state, None),
    };
    match command {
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
            wanted: HashMap::new(),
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
                        let joint = matches!(change.config(), ClusterConfiguration::Joint { .. });
                        Committed::Members(joint)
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
                let command = self.committed[&(*range, index)].1.clone();
                let state = self.states[&(*range, index - 1)].clone();
                let (state, right) = after(state, command);
                self.states.insert((*range, index), state);
                if let Some((right, state)) = right {
                    self.states.insert((right, 1), state);
                }
            }
            let view = replica.disk.view();
            let descriptor = view.descriptor();
            let counters = view.scan(b"", None, usize::MAX).unwrap();
            let config = replica.core.config_at(replica.applied);
            let state = State {
                joint: matches!(config, ClusterConfiguration::Joint { .. }),
                bounds: descriptor.bounds.clone(),
                version: descriptor.version,
                floor: descriptor.floor,
                counters: counters.into_iter().map(|(k, v)| (k, number(&v))).collect(),
            };
            assert_eq!(
                state,
                self.states[&(*range, replica.applied)],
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
        if self.rng.gen_bool(0.05) {
            let without = self.rng.gen_range(1..=NODES);
            let members = (1..=NODES).filter(|n| *n != without).collect();
            self.wanted.insert(range, members);
            self.stats.moves += 1;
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
        assert!(done(self), "a counter makes no progress");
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
    // The runs were not idle.
    assert!(t.answered > 0 && t.lost > 0 && t.refused > 0 && t.failures > 0 && t.elections > 0);
    assert!(t.splits > 0 && t.changed > 0 && t.floors > 0);
    assert!(t.moves > 0 && t.deleted > 0);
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

/// 114: a removed node knew only members that did not lead, and was never told.
/// 532: one had an entry that adds it, which was never committed.
/// 862: one deleted its replica with a split in its log, not applied yet, and the
/// new range was left without a majority.
/// The others: a member that was being added deleted its replica again, and the
/// leader went on as if it had it, for ever.
#[test]
fn replicas_end_up_where_the_members_are() {
    for seed in [114, 445, 490, 532, 862] {
        simulate(seed..seed + 1, 2, 12_000);
    }
}
