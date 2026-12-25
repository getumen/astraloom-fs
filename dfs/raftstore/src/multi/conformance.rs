//! The product's driver of a range, `multi::Replica`, under every order of
//! what can happen to three members, against the invariants of
//! formal/tla/Raft.tla and formal/tla/KvPropose.tla.
//!
//! `Raft.tla`'s conformance test (raft/conformance.rs) compares `RaftCore`
//! with the model state by state. The driver around it is not that model: it
//! asks with a PreVote first, a leader ignores other candidates, and a step is
//! a whole round. So no numbers of states are compared here. What is run is
//! the code that `MultiRaft::step` runs for one range: `receive`, `read`,
//! `propose`, `advance` and `apply`. Only the disk is in memory.
//!
//! The steps, in any order: a message arrives, or is lost; an election timer
//! fires; a leader's heartbeat is due; a leader
//! finds that it heard from no majority; a node restarts from its disk. A
//! request reads at the leader, under the latch of the key as `kv::update`
//! holds it, adds one to what it read, and proposes that in the term it read
//! in.
//!
//! Checked in every state: one leader per term; the nodes agree on every
//! committed entry, for good; a leader holds what was committed before its
//! term; no committed update is lost (NoLostUpdate); a read sees all that was
//! committed before it; and an update that was answered is committed.
//!
//! Not here: splits, merges, changes of members and snapshots sent for them
//! (simulation.rs has those), and timers, which fire at any time here.

// `Replica` shares its disk by an `Arc`; this one stays in its thread.
#![allow(clippy::arc_with_non_send_sync)]

use super::*;
use crate::raft::{MembershipCommand, SnapshotMeta};
use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};

const NODES: usize = 3;
const RANGE: RangeId = 1;
const NOW: u64 = 1_000;
const KEY: &[u8] = b"n";
const DELIVERY: u32 = 40;
const CLIENT: u32 = 30;
const HEARTBEAT: u32 = 8;
const LOSS: u32 = 3;
/// Rarely, so that a leader can be deposed, and another one write, between
/// what a request read and what it proposes.
const PROPOSAL: u32 = 2;
const TIMER: u32 = 2;
const FAULT: u32 = 1;

struct Limits {
    max_term: u64,
    requests: usize,
    restarts: usize,
    /// The nodes whose election timers fire.
    campaigners: usize,
    /// Messages on their way. A state with more is not followed.
    in_flight: usize,
}

#[derive(Clone)]
struct State {
    descriptor: Descriptor,
    applied: usize,
    map: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[derive(Clone)]
struct MemDisk {
    raft: RefCell<BTreeMap<Vec<u8>, Vec<u8>>>,
    state: RefCell<State>,
    /// The state as of the entry the log was cut at last.
    snapshot: RefCell<Option<Vec<u8>>>,
}

impl MemDisk {
    fn encode(&self) -> Vec<u8> {
        let state = self.state.borrow();
        let descriptor = serde_json::to_vec(&state.descriptor).unwrap();
        let mut out = (descriptor.len() as u32).to_be_bytes().to_vec();
        out.extend(descriptor);
        out.extend(serde_json::to_vec(&state.map.iter().collect::<Vec<_>>()).unwrap());
        out
    }

    fn set_applied(&self, index: usize) {
        let mut state = self.state.borrow_mut();
        assert_eq!(index, state.applied + 1, "an entry applied out of order");
        state.applied = index;
    }
}

impl RaftStore for MemDisk {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.raft.borrow().get(key).cloned())
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        let mut raft = self.raft.borrow_mut();
        for key in deletes {
            raft.remove(&key);
        }
        raft.extend(pairs);
        Ok(())
    }

    fn save_compaction(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        _data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        let at: SnapshotMeta = serde_json::from_slice(&meta.1)?;
        assert_eq!(at.last_included_index, self.state.borrow().applied);
        *self.snapshot.borrow_mut() = Some(self.encode());
        self.write_batch(vec![meta], replaced)
    }

    fn save_install(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        let at: SnapshotMeta = serde_json::from_slice(&meta.1)?;
        if at.last_included_index >= self.state.borrow().applied {
            let length = u32::from_be_bytes(data[..4].try_into()?) as usize;
            let map: Vec<(Vec<u8>, Vec<u8>)> = serde_json::from_slice(&data[4 + length..])?;
            let mut state = self.state.borrow_mut();
            state.descriptor = descriptor_of(data)?;
            state.applied = at.last_included_index;
            state.map = map.into_iter().collect();
            *self.snapshot.borrow_mut() = Some(data.to_vec());
        }
        self.write_batch(vec![meta], replaced)
    }

    fn read_snapshot(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.snapshot.borrow().clone())
    }
}

impl Disk for MemDisk {
    fn descriptor(&self) -> Descriptor {
        self.state.borrow().descriptor.clone()
    }

    fn applied(&self) -> Result<usize> {
        Ok(self.state.borrow().applied)
    }

    fn apply(&self, index: usize, batch: Option<&WriteBatch>) -> Result<()> {
        self.set_applied(index);
        for (key, value) in batch.iter().flat_map(|b| &b.ops) {
            let mut state = self.state.borrow_mut();
            match value {
                Some(value) => state.map.insert(key.clone(), value.clone()),
                None => state.map.remove(key),
            };
        }
        Ok(())
    }

    fn apply_descriptor(&self, index: usize, descriptor: Descriptor) -> Result<()> {
        self.set_applied(index);
        self.state.borrow_mut().descriptor = descriptor;
        Ok(())
    }

    fn apply_split(
        &self,
        _: (usize, u64),
        _: &[u8],
        _: RangeId,
        _: ClusterConfiguration,
    ) -> Result<()> {
        unreachable!("no splits here")
    }
}

fn members() -> ClusterConfiguration {
    ClusterConfiguration::Simple {
        members: (1..=NODES).map(|n| (n, address(n))).collect(),
        version: 0,
    }
}

/// A replica as `MultiRaft::host` opens it from `disk`.
fn open(id: NodeId, disk: MemDisk) -> Replica<MemDisk> {
    let persisted = load_raft_state(&disk).expect("readable");
    let mut core = RaftCore::new(id, address(id), persisted, members());
    let applied = disk.state.borrow().applied;
    core.resume(applied).expect("resumable");
    if applied > core.last_included_index {
        core.compact(applied, &[], &disk).expect("compacted");
    }
    Replica::new(Arc::new(disk), core, NOW, NOW).expect("opened")
}

/// The copy of a replica, with a disk of its own.
fn copy(r: &Replica<MemDisk>) -> Replica<MemDisk> {
    Replica {
        disk: Arc::new((*r.disk).clone()),
        core: r.core.clone(),
        applied: r.applied,
        election_at: r.election_at,
        hosted_at: r.hosted_at,
        adding_since: r.adding_since,
        asked_at: r.asked_at,
        question: r.question,
        confirmed: r.confirmed,
        removed_by: r.removed_by,
        merged_into: r.merged_into,
        frozen_since: r.frozen_since,
        merge_asked: r.merge_asked,
        hand_to: r.hand_to,
        leader_contact: r.leader_contact,
        leader_since: r.leader_since,
        heard: r.heard.clone(),
        next_send: r.next_send.clone(),
        in_flight: r.in_flight.clone(),
        proposals: r.proposals.clone(),
        reads: r.reads.clone(),
    }
}

/// A request from its read on.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
enum Request {
    /// Waits for its read. What was committed when it began.
    Reading {
        need: usize,
    },
    /// Read in `term`, to write `value`.
    Evaluated {
        term: u64,
        value: u8,
    },
    Proposed {
        value: u8,
    },
}

struct World {
    nodes: Vec<Replica<MemDisk>>,
    network: BTreeMap<String, RangeMessage>,
    /// By node: the request that holds the latch of the key.
    latches: Vec<Option<(usize, Request)>>,
    requests: usize,
    restarts: usize,
    /// (term, leader) of every election.
    elected: BTreeSet<(u64, NodeId)>,
    /// By index: the entry's term and text, and the term it was committed in.
    committed: BTreeMap<usize, (u64, String, u64)>,
}

impl Clone for World {
    fn clone(&self) -> Self {
        World {
            nodes: self.nodes.iter().map(copy).collect(),
            network: self
                .network
                .iter()
                .map(|(k, m)| (k.clone(), m.clone()))
                .collect(),
            latches: self.latches.clone(),
            requests: self.requests,
            restarts: self.restarts,
            elected: self.elected.clone(),
            committed: self.committed.clone(),
        }
    }
}

fn describe(command: &Command<RangeCommand>) -> String {
    match command {
        Command::NoOp => "noop".to_string(),
        Command::App(RangeCommand::Write { batch, .. }) => format!("{:?}", batch.ops),
        Command::App(other) => format!("{other:?}"),
        Command::Membership(MembershipCommand::BeginJointConsensus { .. }) => "joint".to_string(),
        Command::Membership(MembershipCommand::FinalizeConfiguration { .. }) => "final".into(),
    }
}

fn request_key(request: usize) -> Vec<u8> {
    format!("r{request}").into_bytes()
}

fn write(request: usize, value: u8) -> RangeCommand {
    let mut batch = WriteBatch::default();
    batch.put(KEY, vec![value]);
    batch.put(request_key(request), vec![1]);
    RangeCommand::Write { version: 0, batch }
}

/// The value an entry writes, and the request it is of.
fn update_of(command: &Command<RangeCommand>) -> Option<(u8, &[u8])> {
    let Command::App(RangeCommand::Write { batch, .. }) = command else {
        return None;
    };
    Some((batch.ops[0].1.as_ref()?[0], &batch.ops[1].0))
}

#[derive(Default, Debug)]
struct Seen {
    elections_after_the_first: usize,
    reads: usize,
    answered: usize,
    lost: usize,
    refused: usize,
    restarts: usize,
    two_terms_committed: usize,
}

impl World {
    fn new() -> Self {
        let nodes = (1..=NODES)
            .map(|id| {
                let state = State {
                    descriptor: Descriptor {
                        range: RANGE,
                        bounds: Bounds {
                            start: vec![],
                            end: None,
                        },
                        version: 0,
                        splits: vec![],
                        floor: 0,
                        frozen: None,
                        gave_up: vec![],
                        merged: vec![],
                    },
                    applied: 0,
                    map: BTreeMap::new(),
                };
                let disk = MemDisk {
                    raft: Default::default(),
                    state: RefCell::new(state),
                    snapshot: Default::default(),
                };
                open(id, disk)
            })
            .collect();
        World {
            nodes,
            network: BTreeMap::new(),
            latches: vec![None; NODES],
            requests: 0,
            restarts: 0,
            elected: BTreeSet::new(),
            committed: BTreeMap::new(),
        }
    }

    /// A round of node `n` with one input, as `MultiRaft::step` does it.
    fn step(
        &mut self,
        n: usize,
        ticked: bool,
        seen: &mut Seen,
        input: impl FnOnce(&mut Replica<MemDisk>, &MemDisk, &mut Vec<Output>),
    ) {
        let mut out = Vec::new();
        let replica = &mut self.nodes[n];
        let disk = replica.disk.clone();
        let mut rng = StdRng::seed_from_u64(0);
        input(replica, &disk, &mut out);
        replica
            .advance(&*disk, RANGE, ticked, NOW, &mut rng, &mut out)
            .expect("advance");
        let mut made = Vec::new();
        let merge = replica.apply(&mut out, &mut made).expect("apply");
        assert!(merge.is_none() && made.is_empty());
        self.observe(n);
        for output in out {
            self.take(n, output, seen);
        }
    }

    fn observe(&mut self, n: usize) {
        let replica = &self.nodes[n];
        let core = &replica.core;
        if core.role == Role::Leader {
            self.elected.insert((core.current_term, core.id));
        }
        for index in core.last_included_index + 1..=core.commit_index {
            let entry = &core.log[index - core.last_included_index];
            let is = (entry.term, describe(&entry.command));
            let was = self.committed.entry(index).or_insert_with(|| {
                let (term, text) = is.clone();
                (term, text, core.current_term)
            });
            assert_eq!(
                (was.0, &was.1),
                (is.0, &is.1),
                "StateMachineSafety: index {index} at node {}",
                core.id
            );
        }
    }

    fn take(&mut self, n: usize, output: Output, seen: &mut Seen) {
        match output {
            Output::Send(m) => {
                let key = format!("{m:?}");
                self.network.insert(key, m);
            }
            Output::Read { id, result } => {
                let Some((request, Request::Reading { need })) = self.latches[n].clone() else {
                    panic!("an answer to no read");
                };
                assert_eq!(request as u64, id);
                let replica = &self.nodes[n];
                // As `MultiNode::view` and `view_in`.
                let term = match result {
                    Ok(term) if replica.core.leads_in(term) => term,
                    _ => {
                        self.latches[n] = None;
                        return;
                    }
                };
                seen.reads += 1;
                assert!(
                    replica.applied >= need,
                    "ReadFresh: node {} reads at {} and misses {need}",
                    n + 1,
                    replica.applied
                );
                let value = replica.disk.state.borrow().map.get(KEY).map_or(0, |v| v[0]);
                let value = value + 1;
                self.latches[n] = Some((request, Request::Evaluated { term, value }));
            }
            Output::Proposed { id, result } => {
                match &result {
                    Ok(()) => {
                        seen.answered += 1;
                        let key = request_key(id as usize);
                        let core = &self.nodes[n].core;
                        let log = &core.log[1..=core.commit_index - core.last_included_index];
                        let committed = log
                            .iter()
                            .any(|e| update_of(&e.command).is_some_and(|(_, k)| k == key));
                        let cut = self.nodes[n].disk.state.borrow().map.contains_key(&key);
                        assert!(committed || cut, "request {id} is answered and not there");
                    }
                    Err(Refusal::Raft(Rejection::Lost(_))) => seen.lost += 1,
                    Err(_) => seen.refused += 1,
                }
                if self.latches[n]
                    .as_ref()
                    .is_some_and(|(request, _)| *request as u64 == id)
                {
                    self.latches[n] = None;
                }
            }
        }
    }

    fn check(&self) {
        let mut terms = BTreeSet::new();
        for (term, leader) in &self.elected {
            assert!(terms.insert(term), "ElectionSafety: {:?}", self.elected);
            let core = &self.nodes[leader - 1].core;
            if core.role != Role::Leader || core.current_term != *term {
                continue;
            }
            for (index, (entry, text, at)) in &self.committed {
                if at < term && *index > core.last_included_index {
                    let held = core
                        .log
                        .get(index - core.last_included_index)
                        .map(|e| (e.term, describe(&e.command)));
                    assert_eq!(
                        held,
                        Some((*entry, text.clone())),
                        "LeaderCompleteness: leader {leader} of term {term}, index {index}"
                    );
                }
            }
        }
        for replica in &self.nodes {
            let value = |v: Option<&Vec<u8>>| v.map_or(0, |v| v[0]);
            let core = &replica.core;
            let state = replica.disk.state.borrow();
            // NoLostUpdate, on the log and on the state.
            let mut last = None;
            for entry in &core.log[1..=core.commit_index - core.last_included_index] {
                if let Some((value, _)) = update_of(&entry.command) {
                    if let Some(last) = last {
                        assert_eq!(value, last + 1, "NoLostUpdate: {:?}", core.log);
                    }
                    last = Some(value);
                }
            }
            let written = state.map.keys().filter(|k| k.starts_with(b"r")).count();
            assert_eq!(
                usize::from(value(state.map.get(KEY))),
                written,
                "NoLostUpdate: in the state of node {}",
                core.id
            );
        }
    }

    fn fingerprint(&self) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for r in &self.nodes {
            let c = &r.core;
            (c.current_term, c.voted_for, c.role as u8, c.commit_index).hash(&mut h);
            (c.last_included_index, c.last_included_term).hash(&mut h);
            for e in &c.log[1..] {
                (e.term, describe(&e.command)).hash(&mut h);
            }
            let set = |s: &HashSet<usize>| s.iter().copied().collect::<BTreeSet<_>>();
            match c.role {
                Role::Leader => {
                    (&c.next_index, &c.match_index, c.noop_index, c.read_round).hash(&mut h);
                    let sent: BTreeSet<_> = r.next_send.keys().collect();
                    (sent, set(&r.in_flight)).hash(&mut h);
                }
                Role::Candidate => set(&c.voters).hash(&mut h),
                Role::Follower => (set(&c.pre_voters), c.read_round).hash(&mut h),
            }
            r.applied.hash(&mut h);
            (&r.proposals, c.current_leader).hash(&mut h);
            for (read, id) in &r.reads {
                (read.read_index, read.term, read.round, read.confirmed, id).hash(&mut h);
                set(&read.acks).hash(&mut h);
            }
            let state = r.disk.state.borrow();
            state.map.hash(&mut h);
        }
        self.network.keys().for_each(|k| k.hash(&mut h));
        (&self.latches, self.requests, self.restarts).hash(&mut h);
        (&self.committed, &self.elected).hash(&mut h);
        h.finish()
    }

    /// What can happen next, each with how often the random test picks it.
    fn successors(&self, b: &Limits, seen: &mut Seen) -> Vec<(u32, World)> {
        let mut out = Vec::new();
        let mut rng = StdRng::seed_from_u64(0);
        for (key, m) in &self.network {
            let mut lost = self.clone();
            lost.network.remove(key);
            let mut w = lost.clone();
            out.push((LOSS, lost));
            let n = m.to - 1;
            let m = m.clone();
            // A vote is asked for after the shortest election timeout, or
            // before, which is as if the request were lost.
            if matches!(
                m.message,
                RpcMessage::PreVote(_) | RpcMessage::RequestVote(_)
            ) {
                w.nodes[n].leader_contact = None;
            }
            w.step(n, false, seen, |r, disk, out| {
                r.receive(disk, NOW, &mut rng, m, out).expect("receive")
            });
            out.push((DELIVERY, w));
        }
        for n in 0..NODES {
            let r = &self.nodes[n];
            let leads = r.core.role == Role::Leader;
            // The nodes are alike, so two of them campaigning is every case.
            if n < b.campaigners && !leads && r.core.current_term < b.max_term {
                let mut w = self.clone();
                w.nodes[n].election_at = 0;
                w.step(n, true, seen, |_, _, _| {});
                out.push((TIMER, w));
            }
            if leads {
                // Its heartbeat is due.
                let mut w = self.clone();
                w.step(n, false, seen, |r, _, _| r.next_send.clear());
                out.push((HEARTBEAT, w));
                // It heard from no majority for the longest election timeout.
                let mut w = self.clone();
                w.nodes[n].leader_since = 0;
                w.nodes[n].heard.clear();
                w.step(n, true, seen, |_, _, _| {});
                out.push((FAULT, w));
                if self.latches[n].is_none() && self.requests < b.requests {
                    let mut w = self.clone();
                    let id = w.requests;
                    w.requests += 1;
                    let need = w.committed.keys().next_back().copied().unwrap_or(0);
                    w.latches[n] = Some((id, Request::Reading { need }));
                    w.step(n, false, seen, |r, _, out| r.read(id as u64, out));
                    out.push((CLIENT, w));
                }
            }
            if let Some((id, Request::Evaluated { term, value })) = self.latches[n] {
                let mut w = self.clone();
                w.latches[n] = Some((id, Request::Proposed { value }));
                let batch = vec![(id as u64, term, write(id, value))];
                w.step(n, false, seen, |r, disk, out| r.propose(batch, disk, out));
                out.push((PROPOSAL, w));
            }
            if self.restarts < b.restarts {
                let mut w = self.clone();
                w.restarts += 1;
                w.latches[n] = None;
                let disk = (*w.nodes[n].disk).clone();
                w.nodes[n] = open(n + 1, disk);
                seen.restarts += 1;
                out.push((FAULT, w));
            }
        }
        out.retain(|(_, w)| w.network.len() <= b.in_flight);
        out
    }
}

impl World {
    fn note(&self, seen: &mut Seen) {
        let terms: BTreeSet<u64> = self
            .committed
            .values()
            .filter(|(_, text, _)| text != "noop")
            .map(|(term, ..)| *term)
            .collect();
        seen.two_terms_committed += usize::from(terms.len() > 1);
        seen.elections_after_the_first += usize::from(self.elected.len() > 1);
    }
}

fn assert_seen(seen: &Seen) {
    assert!(
        seen.elections_after_the_first > 0 && seen.two_terms_committed > 0,
        "{seen:?}"
    );
    assert!(
        seen.reads > 0 && seen.answered > 0 && seen.lost > 0 && seen.refused > 0,
        "{seen:?}"
    );
}

/// Every order, with limits small enough to see all of them: `CONFORMANCE_FULL=1`
/// (formal/check.sh).
#[test]
fn every_order_of_the_driver_keeps_the_invariants_conformance() {
    if !std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1") {
        return;
    }
    // Restarts and a third term make far too many states: the random orders
    // have those.
    let b = Limits {
        max_term: 2,
        requests: 2,
        restarts: 0,
        campaigners: 2,
        in_flight: 2,
    };
    let mut seen = Seen::default();
    let first = World::new();
    let mut states = HashSet::from([first.fingerprint()]);
    // Breadth first, so that the way to a failure is short.
    let mut queue = std::collections::VecDeque::from([first]);
    while let Some(world) = queue.pop_front() {
        world.check();
        world.note(&mut seen);
        for (_, next) in world.successors(&b, &mut seen) {
            if states.insert(next.fingerprint()) {
                queue.push_back(next);
            }
        }
    }
    println!("{} states, {seen:?}", states.len());
    assert_seen(&seen);
}

/// Orders picked at random, with more of everything than the exhaustive test
/// can have. `CONFORMANCE_FULL=1` runs more of them, `SEEDS=FIRST..END` others.
#[test]
fn random_orders_of_the_driver_keep_the_invariants_conformance() {
    let full = std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1");
    let seeds = std::env::var("SEEDS").ok().map(|s| {
        let (first, end) = s.split_once("..").expect("FIRST..END");
        first.parse().unwrap()..end.parse().unwrap()
    });
    let b = Limits {
        max_term: 8,
        requests: 12,
        restarts: 2,
        campaigners: NODES,
        in_flight: 6,
    };
    let mut seen = Seen::default();
    for seed in seeds.unwrap_or(0..if full { 10_000u64 } else { 1_000 }) {
        let mut pick = StdRng::seed_from_u64(seed);
        let mut world = World::new();
        for step in 0..200 {
            let mut next = world.successors(&b, &mut seen);
            let total: u32 = next.iter().map(|(often, _)| often).sum();
            if total == 0 {
                break;
            }
            let mut at = pick.gen_range(0..total);
            let chosen = next.iter().position(|(often, _)| {
                let here = at < *often;
                at = at.saturating_sub(*often);
                here
            });
            world = next.swap_remove(chosen.expect("one of them")).1;
            let checked = std::panic::AssertUnwindSafe(|| world.check());
            if let Err(e) = std::panic::catch_unwind(checked) {
                eprintln!("seed {seed}, step {step}");
                std::panic::resume_unwind(e);
            }
            world.note(&mut seen);
        }
    }
    println!("{seen:?}");
    assert_seen(&seen);
}
