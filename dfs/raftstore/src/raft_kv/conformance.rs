//! Checks evaluating requests at the leader against formal/tla/KvPropose.tla,
//! on three real `RaftCore`s.
//!
//! Requests are read-modify-writes of one key. The steps are those of
//! `RaftKv` and `RaftNode`, one at a time and in any order: a node
//! campaigns and wins with one other vote; a leader exchanges one
//! AppendEntries with a peer; a node applies one committed entry; a leader
//! registers a read, has a peer confirm it, and, if the read is ready,
//! evaluates a request on `KvState::view_in`; an evaluated request is
//! proposed if `RaftCore::leads_in` its term. A request holds its node's
//! latch as `update` does: until it is applied, refused, or its node steps
//! down. A deposed leader that has not heard of the new one goes on.
//!
//! The model has only the current leader's log, so the numbers of states
//! cannot be compared. The test checks NoLostUpdate on what every node has
//! committed, in every reachable state, and that leader changes, refusals by
//! term and reads that are not ready all occur.

use super::KvState;
use crate::kv::{View, WriteBatch};
use crate::raft::{
    ClusterConfiguration, Command, RaftCore, RaftStore, Replication, Role, StateMachine,
};
use anyhow::Result;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};

const NODES: usize = 3;
const REQUESTS: usize = 2;

/// Terms: 3, as in KvPropose.cfg, when formal/check.sh runs the test
/// (CONFORMANCE_FULL=1; 3,071,677 states, about 3 minutes in a release build).
/// A leader deposed and elected again needs three. `cargo test` uses 2.
fn max_term() -> u64 {
    if std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1") {
        3
    } else {
        2
    }
}

#[derive(Clone, Default)]
struct MemStore(RefCell<BTreeMap<Vec<u8>, Vec<u8>>>);

impl RaftStore for MemStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.borrow().get(key).cloned())
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        let mut map = self.0.borrow_mut();
        for key in deletes {
            map.remove(&key);
        }
        map.extend(pairs);
        Ok(())
    }
}

struct Node {
    core: RaftCore<WriteBatch>,
    store: MemStore,
    state: KvState,
    applied: usize,
    /// The request that holds the latch of the key on this node.
    latch: Option<usize>,
    /// The index of the latch holder's entry, once proposed.
    waiting: Option<usize>,
}

/// An evaluated request: the node and term it was evaluated in.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Pending {
    request: usize,
    node: usize,
    term: u64,
    batch: WriteBatch,
}

#[derive(Clone)]
struct World {
    nodes: Vec<Node>,
    pending: Vec<Pending>,
    done: usize,
}

impl Clone for Node {
    fn clone(&self) -> Self {
        Node {
            core: self.core.clone(),
            store: self.store.clone(),
            state: KvState {
                map: self.state.map.clone(),
                leader_term: self.state.leader_term,
            },
            applied: self.applied,
            latch: self.latch,
            waiting: self.waiting,
        }
    }
}

impl Node {
    /// `RaftNode::after_core`: tells the state machine of leadership, and
    /// fails the requests of a deposed leader.
    fn after_core(&mut self) {
        let elected = self.core.take_elected();
        let stepped_down = self.core.take_stepped_down().is_some();
        if stepped_down && self.waiting.take().is_some() {
            self.latch = None;
        }
        if elected || stepped_down {
            let leads = self.core.role == Role::Leader;
            self.state
                .set_leadership(if leads { self.core.current_term } else { 0 });
        }
    }
}

fn value(batch: &WriteBatch) -> u8 {
    batch.ops[0].1.as_ref().unwrap()[0]
}

impl World {
    fn new() -> Self {
        let url = |id: usize| format!("https://n{id}:1");
        let nodes = (1..=NODES)
            .map(|id| {
                let config = ClusterConfiguration::Simple {
                    members: (1..=NODES).map(|n| (n, url(n))).collect::<HashMap<_, _>>(),
                    version: 0,
                };
                let log = vec![crate::raft::LogEntry {
                    term: 0,
                    command: Command::NoOp,
                }];
                Node {
                    core: RaftCore::new(id, url(id), (0, None, log, 0, 0, None), config),
                    store: MemStore::default(),
                    state: KvState::default(),
                    applied: 0,
                    latch: None,
                    waiting: None,
                }
            })
            .collect();
        World {
            nodes,
            pending: vec![],
            done: 0,
        }
    }

    fn fingerprint(&self) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for n in &self.nodes {
            let c = &n.core;
            let log: Vec<(u64, Option<u8>)> = c
                .log
                .iter()
                .map(|e| match &e.command {
                    Command::App(batch) => (e.term, Some(value(batch))),
                    _ => (e.term, None),
                })
                .collect();
            (
                c.current_term,
                c.voted_for,
                c.role as u8,
                log,
                c.commit_index,
            )
                .hash(&mut h);
            if c.role == Role::Leader {
                (&c.next_index, &c.match_index).hash(&mut h);
            }
            (n.applied, n.latch, n.waiting, n.state.leader_term).hash(&mut h);
            n.state.map.hash(&mut h);
        }
        let mut pending: Vec<_> = self
            .pending
            .iter()
            .map(|p| (p.request, p.node, p.term, value(&p.batch)))
            .collect();
        pending.sort_unstable();
        (pending, self.done).hash(&mut h);
        h.finish()
    }

    /// `leader` sends `peer` an AppendEntries and gets the reply. Returns the
    /// reply's term and read round.
    fn exchange(&mut self, leader: usize, peer: usize) -> Option<(u64, u64)> {
        let l = &mut self.nodes[leader];
        let i = l.core.peer_index(peer + 1)?;
        let Replication::AppendEntries(args) = l.core.replication_for(i) else {
            return None;
        };
        let p = &mut self.nodes[peer];
        let reply = p.core.handle_append_entries(&args, &p.store).unwrap();
        p.after_core();
        let l = &mut self.nodes[leader];
        l.core.handle_append_reply(&reply, &l.store);
        l.after_core();
        if l.core.role == Role::Leader {
            l.core.advance_commit();
        }
        Some((reply.term, reply.read_round))
    }

    fn elect(&self, n: usize, voter: usize) -> Option<World> {
        if self.nodes[n].core.role == Role::Leader || self.nodes[n].core.current_term == max_term()
        {
            return None;
        }
        let mut w = self.clone();
        let c = &mut w.nodes[n];
        let args = c.core.start_election(&c.store).ok()??;
        c.after_core();
        let v = &mut w.nodes[voter];
        let reply = v.core.handle_request_vote(&args, false, &v.store).unwrap();
        v.after_core();
        let c = &mut w.nodes[n];
        c.core.handle_vote_reply(&reply, &c.store);
        c.after_core();
        Some(w)
    }

    fn evaluate(&self, n: usize, confirm: usize, stats: &mut Stats) -> Option<World> {
        let node = &self.nodes[n];
        if self.done == REQUESTS || node.core.role != Role::Leader || node.latch.is_some() {
            return None;
        }
        let mut w = self.clone();
        let term = w.nodes[n].state.leader_term;
        let mut read = w.nodes[n].core.register_read();
        let (reply_term, round) = w.exchange(n, confirm)?;
        let node = &mut w.nodes[n];
        read.ack(confirm + 1, reply_term, round, &node.core.cluster_config);
        if !read.ready(node.applied) {
            stats.not_ready += 1;
            return None;
        }
        let view = node.state.view_in(term)?;
        let now = view.get(b"n").unwrap().map_or(0, |v| v[0]);
        let mut batch = WriteBatch::default();
        batch.put("n", vec![now + 1]);
        node.latch = Some(self.done);
        w.pending.push(Pending {
            request: self.done,
            node: n,
            term,
            batch,
        });
        w.done += 1;
        Some(w)
    }

    fn propose(&self, i: usize, stats: &mut Stats) -> World {
        let mut w = self.clone();
        let p = w.pending.remove(i);
        let node = &mut w.nodes[p.node];
        if node.core.leads_in(p.term) {
            let index = node
                .core
                .append_commands(vec![Command::App(p.batch)], &node.store)[0];
            node.waiting = Some(index);
        } else {
            stats.refused += 1;
            node.latch = None;
        }
        w
    }

    fn apply(&self, n: usize) -> Option<World> {
        let node = &self.nodes[n];
        if node.applied == node.core.commit_index {
            return None;
        }
        let mut w = self.clone();
        let node = &mut w.nodes[n];
        node.applied += 1;
        if let Command::App(batch) = &node.core.log[node.applied].command {
            node.state.apply(batch);
        }
        if node.waiting == Some(node.applied) {
            node.waiting = None;
            node.latch = None;
        }
        Some(w)
    }

    fn successors(&self, stats: &mut Stats) -> Vec<World> {
        let mut out = Vec::new();
        for n in 0..NODES {
            out.extend(self.apply(n));
            for m in (0..NODES).filter(|m| *m != n) {
                out.extend(self.elect(n, m));
                out.extend(self.evaluate(n, m, stats));
                if self.nodes[n].core.role == Role::Leader {
                    let mut w = self.clone();
                    w.exchange(n, m);
                    out.push(w);
                }
            }
        }
        for i in 0..self.pending.len() {
            out.push(self.propose(i, stats));
        }
        out
    }

    /// NoLostUpdate, on what each node knows to be committed.
    fn check(&self) {
        for node in &self.nodes {
            let mut last = 0;
            for entry in &node.core.log[..=node.core.commit_index] {
                if let Command::App(batch) = &entry.command {
                    assert_eq!(
                        value(batch),
                        last + 1,
                        "NoLostUpdate: node {} committed {:?}",
                        node.core.id,
                        node.core.log
                    );
                    last += 1;
                }
            }
        }
    }
}

#[derive(Default, Debug)]
struct Stats {
    not_ready: usize,
    refused: usize,
    both_committed_over_terms: usize,
}

#[test]
fn updates_evaluated_at_the_leader_conform_to_the_model() {
    let mut stats = Stats::default();
    let first = World::new();
    let mut seen = HashSet::from([first.fingerprint()]);
    let mut queue = vec![first];
    while let Some(world) = queue.pop() {
        world.check();
        let node = &world.nodes[0].core;
        let terms: HashSet<u64> = node.log[..=node.commit_index]
            .iter()
            .filter(|e| matches!(e.command, Command::App(_)))
            .map(|e| e.term)
            .collect();
        stats.both_committed_over_terms += usize::from(terms.len() == 2);
        for next in world.successors(&mut stats) {
            if seen.insert(next.fingerprint()) {
                queue.push(next);
            }
        }
    }
    println!("{} states, {:?}", seen.len(), stats);
    assert!(stats.not_ready > 0 && stats.refused > 0);
    assert!(stats.both_committed_over_terms > 0);
}
