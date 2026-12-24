//! Checks the Raft decisions of `RaftCore` (raft.rs) against
//! formal/tla/Raft.tla.
//!
//! Three nodes, each a real `RaftCore` with an in-memory `RaftStore` that
//! keeps what the node persists, as RocksDB does. The test runs the model's
//! actions on them: an election timeout (`start_pre_vote`, and `start_election`
//! once a majority would vote), a refused PreVote (`handle_pre_vote_reply`), a
//! TimeoutNow RPC (`handle_timeout_now`), a client request (`append_commands`), the leader
//! sending a peer its entries or its snapshot (`replication_for`,
//! `snapshot_args`), the delivery of a message to its receiver
//! (`handle_request_vote`, `handle_vote_reply`, `handle_append_entries`,
//! `handle_append_reply` then `advance_commit`, `handle_install_snapshot`,
//! `handle_install_snapshot_reply`, as `RaftNode` runs them), a delivery
//! that leaves the message in flight to be delivered again, a lost message,
//! and a crash and restart (`RaftNode::load_state` from the store, then
//! `RaftCore::new`, which takes the configuration of the log or snapshot). Messages in flight can be delivered in
//! any order. A leader also registers linearizable reads
//! (`register_read`); as `RaftNode` does, a successful AppendEntries or
//! InstallSnapshot reply acks them (`PendingRead::ack`), a node serves those
//! that are `ready` at its applied index, and a leader that steps down or a
//! restart drops them.
//!
//! Membership changes: a leader adds a server (`begin_add`), promotes it
//! once caught up (`promote_if_caught_up`) or abandons it (`abandon_add`),
//! removes a server (`begin_remove`) and appends C-new once C-old,new is
//! committed (`finalize_if_committed`); a node's configuration is that of
//! its log, and every node applies the configuration entries it commits
//! (`apply_membership`, as `RaftNode::apply_logs` does). Snapshots: a node compacts its log up to
//! its applied index (`compact`, with its state machine as the data). The
//! state machine of a node is the set of indexes it applied, stored in a
//! snapshot's data.
//!
//! It explores every reachable state breadth-first, as TLC does, with the
//! same symmetry (states equal up to renaming the initial members are one)
//! and the same bounds, and checks the model's invariants on the real
//! states after every step: ElectionSafety, LogMatching, LeaderCompleteness
//! and StateMachineSafety; ReadFresh, a served read's index is at least
//! every index committed before it was registered; SnapshotCommitted,
//! SnapshotData (a state machine holds exactly the entries applied),
//! PeersCoverConfig, ConfigFromLog (a node's configuration is that of the
//! last configuration entry in its log, or its snapshot's),
//! SnapshotConfigCommitted and LeaderFinishesChange. It also checks Durable,
//! the model's assumption that a restart finds the term, vote, snapshot
//! (with its configuration), log and configuration the node had: booting
//! from the store gives them back in every state. Finally it checks that it reached as many
//! distinct states as TLC reports for the same bounds: the code and the
//! model take the same steps from the same states.

use super::{
    AppendReplyOutcome, ClusterConfiguration, ConfigChangeState, InstallSnapshotArgs,
    InstallSnapshotReply, MembershipCommand, PendingRead, RaftStore, RequestVoteArgs,
    RequestVoteReply, Role, Start, StateMachine, TimeoutNowArgs,
};
use anyhow::Result;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::thread;

/// The state machine of a node: the indexes that it applied. A command is the
/// number of a client's request.
type Applied = BTreeSet<usize>;

impl StateMachine for Applied {
    type Command = usize;

    /// The test applies entries itself, by their index.
    fn apply(&mut self, _: &usize) {
        unreachable!()
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    fn restore(data: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(data)?)
    }
}

type Command = super::Command<usize>;
type LogEntry = super::LogEntry<usize>;
type AppendEntriesArgs = super::AppendEntriesArgs<usize>;
type AppendEntriesReply = super::AppendEntriesReply;
type Replication = super::Replication<usize>;
type RaftCore = super::RaftCore<usize>;
type RaftNode = super::RaftNode<Applied>;

const NODES: [usize; 3] = [1, 2, 3];

/// The model's bounds (the constants of a Raft*.cfg) and the number of
/// distinct states TLC reports for them.
#[derive(Clone)]
struct Bounds {
    name: &'static str,
    max_term: u64,
    max_log_len: usize,
    max_requests: usize,
    max_restarts: usize,
    max_duplicates: usize,
    max_in_flight: usize,
    max_reads: usize,
    /// QuorumStepDown: whether a leader may step down by check-quorum.
    quorum_step_down: bool,
    /// InitMembers: nodes 1 to init_members; the others start to join.
    init_members: usize,
    max_config_changes: usize,
    max_snapshots: usize,
    catch_up_rounds: usize,
    /// PartialAppends: an AppendEntries may carry any prefix of the entries
    /// after prev, none (a heartbeat) included.
    partial_appends: bool,
    tlc_states: usize,
}

const BASE: Bounds = Bounds {
    name: "",
    max_term: 2,
    max_log_len: 1,
    max_requests: 0,
    max_restarts: 0,
    max_duplicates: 0,
    max_in_flight: 2,
    max_reads: 0,
    quorum_step_down: true,
    init_members: 3,
    max_config_changes: 0,
    max_snapshots: 0,
    catch_up_rounds: 1,
    partial_appends: false,
    tlc_states: 0,
};

/// Bounds of the Raft*.cfg files; `cargo test` runs the small ones, and
/// CONFORMANCE_FULL=1 (formal/check.sh, release build) the others.
fn bounds() -> Vec<Bounds> {
    let only = std::env::var("RAFT_CONFORMANCE").ok();
    let all = vec![
        (
            false,
            Bounds {
                name: "RaftSmall",
                partial_appends: true,
                tlc_states: 268_028,
                ..BASE
            },
        ),
        (
            false,
            Bounds {
                name: "RaftReadSmall",
                partial_appends: true,
                max_term: 1,
                max_reads: 1,
                tlc_states: 92_022,
                ..BASE
            },
        ),
        (
            false,
            Bounds {
                name: "RaftMembershipSmall",
                partial_appends: true,
                max_log_len: 3,
                init_members: 2,
                max_config_changes: 1,
                max_in_flight: 1,
                tlc_states: 56_888,
                ..BASE
            },
        ),
        (
            false,
            Bounds {
                name: "RaftSnapshotSmall",
                partial_appends: true,
                max_term: 1,
                max_snapshots: 1,
                tlc_states: 39_758,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "Raft",
                max_term: 3,
                max_restarts: 1,
                tlc_states: 3_586_339,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "RaftRead",
                max_log_len: 2,
                max_reads: 1,
                quorum_step_down: false,
                tlc_states: 4_174_063,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "RaftMembership",
                max_log_len: 4,
                max_restarts: 1,
                init_members: 2,
                max_config_changes: 1,
                max_snapshots: 1,
                max_in_flight: 1,
                tlc_states: 677_208,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "RaftMembershipOneTerm",
                max_term: 1,
                max_log_len: 3,
                init_members: 2,
                max_config_changes: 1,
                tlc_states: 28_828,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "RaftReadMembership",
                partial_appends: true,
                max_log_len: 3,
                init_members: 2,
                max_config_changes: 1,
                max_in_flight: 1,
                max_reads: 1,
                tlc_states: 328_483,
                ..BASE
            },
        ),
        (
            true,
            Bounds {
                name: "RaftSnapshot",
                max_snapshots: 1,
                tlc_states: 463_492,
                ..BASE
            },
        ),
    ];
    all.into_iter()
        .filter(|(full, b)| match &only {
            Some(name) => b.name == name,
            None => *full == std::env::var("CONFORMANCE_FULL").is_ok_and(|v| v == "1"),
        })
        .map(|(_, b)| b)
        .collect()
}

/// What a node persists: RocksDB's keys and values, in memory.
#[derive(Clone, Default)]
pub(super) struct MemStore(RefCell<BTreeMap<Vec<u8>, Vec<u8>>>);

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

fn address(id: usize) -> String {
    format!("http://n{}", id)
}

fn id_of(addr: &str) -> usize {
    addr.strip_prefix("http://n")
        .and_then(|n| n.parse().ok())
        .expect("a node's address")
}

fn members(ids: impl IntoIterator<Item = usize>) -> HashMap<usize, String> {
    ids.into_iter().map(|n| (n, address(n))).collect()
}

/// The configuration node `id` starts with (Raft.tla's InitCfgOf), as
/// RaftNode::new makes it: the initial members, or none for a node started
/// to join them.
fn initial_config(id: usize, b: &Bounds) -> ClusterConfiguration {
    let start = if id > b.init_members {
        Start::Join
    } else {
        Start::Member {
            raft_url: address(id),
            peers: (1..=b.init_members)
                .filter(|&n| n != id)
                .map(|n| (n, address(n)))
                .collect(),
        }
    };
    RaftNode::initial_config(id, &start)
}

/// A node as it starts after a crash: RaftNode::new's loads and
/// RaftCore::new, and the state machine of its snapshot.
fn boot(id: usize, store: &MemStore, b: &Bounds) -> Node {
    let state = Arc::new(Mutex::new(Applied::new()));
    let persisted = RaftNode::load_state(store, &state).expect("readable store");
    let mut core = RaftCore::new(id, address(id), persisted, initial_config(id, b));
    core.catch_up_rounds = b.catch_up_rounds;
    let sm = state.lock().unwrap().clone();
    Node {
        applied: core.last_included_index,
        core,
        store: store.clone(),
        sm,
        reads: Vec::new(),
    }
}

/// The model's entry, with node ids renamed: <<term, value>> (value 0 for
/// a NoOp and n for the n-th client request), C-old,new and C-new.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Entry {
    Value(u64, usize),
    Joint(u64, Vec<usize>, Vec<usize>),
    Final(u64, Vec<usize>),
}

impl Entry {
    fn term(&self) -> u64 {
        match self {
            Entry::Value(t, _) | Entry::Joint(t, _, _) | Entry::Final(t, _) => *t,
        }
    }
}

/// The ids of `m`, renamed by `p` and sorted.
fn ids(m: &HashMap<usize, String>, p: &[usize; 3]) -> Vec<usize> {
    let mut v: Vec<usize> = m.keys().map(|&n| p[n - 1]).collect();
    v.sort_unstable();
    v
}

fn entry(e: &LogEntry, p: &[usize; 3]) -> Entry {
    match &e.command {
        Command::NoOp => Entry::Value(e.term, 0),
        Command::App(n) => Entry::Value(e.term, *n),
        Command::Membership(MembershipCommand::BeginJointConsensus {
            old_members,
            new_members,
            ..
        }) => Entry::Joint(e.term, ids(old_members, p), ids(new_members, p)),
        Command::Membership(MembershipCommand::FinalizeConfiguration { new_members, .. }) => {
            Entry::Final(e.term, ids(new_members, p))
        }
    }
}

/// A configuration as the model sees it: old and new members (equal for a
/// simple one).
type Config = (Vec<usize>, Vec<usize>);

fn config_of(c: &ClusterConfiguration, p: &[usize; 3]) -> Config {
    match c {
        ClusterConfiguration::Simple { members, .. } => (ids(members, p), ids(members, p)),
        ClusterConfiguration::Joint {
            old_members,
            new_members,
            ..
        } => (ids(old_members, p), ids(new_members, p)),
    }
}

/// The configuration of a configuration entry.
fn entry_config(e: &Entry) -> Option<Config> {
    match e {
        Entry::Value(..) => None,
        Entry::Joint(_, old, new) => Some((old.clone(), new.clone())),
        Entry::Final(_, new) => Some((new.clone(), new.clone())),
    }
}

fn request(n: usize) -> Command {
    Command::App(n)
}

/// The model's log of a node: the entries after its snapshot.
fn log_of(core: &RaftCore, p: &[usize; 3]) -> Vec<Entry> {
    core.log[1..].iter().map(|e| entry(e, p)).collect()
}

/// A message in flight, addressed to its first field.
#[derive(Clone, Debug)]
enum Msg {
    Vote(usize, RequestVoteArgs),
    VoteReply(usize, RequestVoteReply),
    Append(usize, AppendEntriesArgs),
    AppendReply(usize, AppendEntriesReply),
    Snapshot(usize, InstallSnapshotArgs),
    SnapshotReply(usize, InstallSnapshotReply),
}

/// The model's message: its fields, with src and dst.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    /// term, src, dst, lastIndex, lastTerm
    RequestVote(u64, usize, usize, usize, u64),
    /// term, src, dst, granted
    RequestVoteReply(u64, usize, usize, bool),
    /// term, src, dst, prevIndex, prevTerm, entries, commit, round
    AppendEntries(u64, usize, usize, usize, u64, Vec<Entry>, usize, u64),
    /// term, src, dst, success, match, round
    AppendEntriesReply(u64, usize, usize, bool, usize, u64),
    /// term, src, dst, index, snapTerm, config, data, round; data is the
    /// index the state machine sent holds every entry up to (and nothing
    /// else), or None
    InstallSnapshot(u64, usize, usize, usize, u64, Config, Option<usize>, u64),
    /// term, src, dst, index, round
    InstallSnapshotReply(u64, usize, usize, usize, u64),
}

/// The index `sm` holds every entry up to, if it holds nothing else.
fn data_index(sm: &BTreeSet<usize>) -> Option<usize> {
    let n = sm.len();
    (sm.iter().copied().eq(1..=n)).then_some(n)
}

impl Msg {
    fn dst(&self) -> usize {
        match self {
            Msg::Vote(to, _)
            | Msg::VoteReply(to, _)
            | Msg::Append(to, _)
            | Msg::AppendReply(to, _)
            | Msg::Snapshot(to, _)
            | Msg::SnapshotReply(to, _) => *to,
        }
    }

    /// The model's message, with node ids renamed by `p`.
    fn key(&self, p: &[usize; 3]) -> Key {
        let r = |n: usize| p[n - 1];
        match self {
            Msg::Vote(to, a) => Key::RequestVote(
                a.term,
                r(a.candidate_id),
                r(*to),
                a.last_log_index,
                a.last_log_term,
            ),
            Msg::VoteReply(to, m) => {
                Key::RequestVoteReply(m.term, r(m.peer_id), r(*to), m.vote_granted)
            }
            Msg::Append(to, a) => Key::AppendEntries(
                a.term,
                r(a.leader_id),
                r(*to),
                a.prev_log_index,
                a.prev_log_term,
                a.entries.iter().map(|e| entry(e, p)).collect(),
                a.leader_commit,
                a.read_round,
            ),
            Msg::AppendReply(to, m) => Key::AppendEntriesReply(
                m.term,
                r(m.peer_id),
                r(*to),
                m.success,
                m.match_index,
                m.read_round,
            ),
            Msg::Snapshot(to, a) => Key::InstallSnapshot(
                a.term,
                r(a.leader_id),
                r(*to),
                a.last_included_index,
                a.last_included_term,
                config_of(&a.config, p),
                data_index(&Applied::restore(&a.data).expect("a snapshot")),
                a.read_round,
            ),
            Msg::SnapshotReply(to, m) => Key::InstallSnapshotReply(
                m.term,
                r(m.peer_id),
                r(*to),
                m.last_included_index,
                m.read_round,
            ),
        }
    }
}

const IDENTITY: [usize; 3] = [1, 2, 3];
const PERMUTATIONS: [[usize; 3]; 6] = [
    [1, 2, 3],
    [1, 3, 2],
    [2, 1, 3],
    [2, 3, 1],
    [3, 1, 2],
    [3, 2, 1],
];

#[derive(Clone)]
struct Node {
    core: RaftCore,
    store: MemStore,
    /// RaftNode's last_applied.
    applied: usize,
    /// The state machine: the indexes applied.
    sm: BTreeSet<usize>,
    /// RaftNode's pending reads, each with the highest index committed
    /// anywhere when it was registered (the model's ghost `need`).
    reads: Vec<(PendingRead, usize)>,
}

impl Node {
    /// RaftNode::apply_logs: applies the committed entries in order; a
    /// configuration entry takes effect.
    fn apply(&mut self) {
        while self.applied < self.core.commit_index {
            self.applied += 1;
            let n = self.applied;
            self.sm.insert(n);
            let e = self.core.log[n - self.core.last_included_index].clone();
            if let Command::Membership(cmd) = &e.command {
                self.core.apply_membership(cmd, n, &self.store);
            }
        }
    }
}

#[derive(Clone)]
struct World {
    nodes: Vec<Node>,
    /// In flight, by the model's message.
    messages: BTreeMap<Key, Msg>,
    requests: usize,
    restarts: usize,
    duplicates: usize,
    reads: usize,
    changes: usize,
    snapshots: usize,
    /// Ghost: <<term, leader>> of every election.
    elected: BTreeSet<(u64, usize)>,
    /// Ghost: <<index, entry, term>> of every commit.
    committed: BTreeSet<(usize, Entry, u64)>,
    /// Ghost: <<index, need>> of every served read.
    served: BTreeSet<(usize, usize)>,
}

/// A step of the model, for counterexamples.
#[derive(Clone, Debug)]
#[allow(dead_code)] // Some fields are only printed.
enum Step {
    Timeout(usize),
    TimeoutNow(usize),
    /// The node, and the term.
    LearnTerm(usize, u64),
    CheckQuorum(usize),
    ClientRequest(usize),
    ReadIndex(usize),
    /// The sender, the receiver and how many entries (None: all, or the
    /// snapshot).
    SendAppendEntries(usize, usize, Option<usize>),
    Restart(usize),
    Snapshot(usize),
    BeginAdd(usize, usize),
    BeginRemove(usize, usize),
    Promote(usize),
    Abandon(usize),
    Finalize(usize),
    Drop(Key),
    Receive(Key),
    Repeat(Key),
}

/// What a step did, for the statistics.
#[derive(Default, Clone, Copy)]
struct Events {
    election: bool,
    commit: bool,
    truncation: bool,
    restart: bool,
    duplicate: bool,
    step_down: bool,
    refusal: bool,
    read_served: bool,
    snapshot_installed: bool,
    config_changed: bool,
}

/// How many of the distinct states each kind of step reached.
#[derive(Default, Debug)]
struct Stats {
    states: usize,
    elections: usize,
    commits: usize,
    truncations: usize,
    restarts: usize,
    duplicates: usize,
    step_downs: usize,
    refusals: usize,
    reads_served: usize,
    snapshots_installed: usize,
    configs_changed: usize,
}

impl Stats {
    fn merge(&mut self, o: &Stats) {
        self.elections += o.elections;
        self.commits += o.commits;
        self.truncations += o.truncations;
        self.restarts += o.restarts;
        self.duplicates += o.duplicates;
        self.step_downs += o.step_downs;
        self.refusals += o.refusals;
        self.reads_served += o.reads_served;
        self.snapshots_installed += o.snapshots_installed;
        self.configs_changed += o.configs_changed;
    }

    fn add(&mut self, e: Events) {
        self.elections += e.election as usize;
        self.commits += e.commit as usize;
        self.truncations += e.truncation as usize;
        self.restarts += e.restart as usize;
        self.duplicates += e.duplicate as usize;
        self.step_downs += e.step_down as usize;
        self.refusals += e.refusal as usize;
        self.reads_served += e.read_served as usize;
        self.snapshots_installed += e.snapshot_installed as usize;
        self.configs_changed += e.config_changed as usize;
    }
}

/// A pending read as the model sees it: term, round, index, need, acks,
/// confirmed.
type ReadState = (u64, u64, usize, usize, Vec<usize>, bool);

/// A membership change in progress as the model sees it: None, Adding
/// server, or Joint index target.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    None,
    Adding(usize),
    Joint(usize, Vec<usize>),
}

/// A node as the model sees it.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct NodeState {
    term: u64,
    vote: Option<usize>,
    role: u8,
    log: Vec<Entry>,
    snap: (usize, u64, Config),
    config: Config,
    sm_ok: bool,
    commit: usize,
    voters: Vec<usize>,
    /// Per peer: id, next and match index.
    progress: Vec<(usize, usize, usize)>,
    non_voting: Vec<usize>,
    change: Change,
    finalized: bool,
    /// Per server being added: id, match index, rounds (up to the bound).
    catch_up: Vec<(usize, usize, usize)>,
    read_round: u64,
    reads: Vec<ReadState>,
}

impl World {
    fn new(b: &Bounds) -> Self {
        World {
            nodes: NODES
                .iter()
                .map(|&id| boot(id, &MemStore::default(), b))
                .collect(),
            messages: BTreeMap::new(),
            requests: 0,
            restarts: 0,
            duplicates: 0,
            reads: 0,
            changes: 0,
            snapshots: 0,
            elected: BTreeSet::new(),
            committed: BTreeSet::new(),
            served: BTreeSet::new(),
        }
    }

    fn node(&mut self, id: usize) -> &mut Node {
        &mut self.nodes[id - 1]
    }

    fn send(&mut self, msg: Msg) {
        self.messages.insert(msg.key(&IDENTITY), msg);
    }

    /// Records the commits of node `id`'s last step from `commit_before` in
    /// `term` (unless `install`: a snapshot moved the commit index), applies
    /// them, records its role changes and serves its reads.
    fn observe(
        &mut self,
        id: usize,
        commit_before: usize,
        term: u64,
        install: bool,
        events: &mut Events,
    ) {
        let node = &mut self.nodes[id - 1];
        if !install {
            let li = node.core.last_included_index;
            for n in commit_before + 1..=node.core.commit_index {
                let e = entry(&node.core.log[n - li], &IDENTITY);
                self.committed.insert((n, e, term));
                events.commit = true;
            }
        }
        node.apply();
        if node.core.take_elected() {
            self.elected.insert((node.core.current_term, id));
            events.election = true;
        }
        if node.core.take_stepped_down().is_some() {
            // RaftNode::on_stepped_down fails the pending reads.
            node.reads.clear();
            events.step_down = true;
        }
        self.serve_reads(id, events);
    }

    /// RaftNode::check_read_indices.
    fn serve_reads(&mut self, id: usize, events: &mut Events) {
        let node = &mut self.nodes[id - 1];
        let applied = node.applied;
        let served = &mut self.served;
        node.reads.retain(|(read, need)| {
            if read.ready(applied) {
                served.insert((read.read_index, *need));
                events.read_served = true;
                false
            } else {
                true
            }
        });
    }

    /// The highest index committed anywhere so far.
    fn max_committed(&self) -> usize {
        self.committed.iter().map(|c| c.0).max().unwrap_or(0)
    }

    fn node_state(&self, node: &Node, p: &[usize; 3], b: &Bounds) -> NodeState {
        let rename = |n: usize| p[n - 1];
        let c = &node.core;
        let mut progress: Vec<(usize, usize, usize)> = c
            .peers
            .iter()
            .enumerate()
            .map(|(i, a)| (rename(id_of(a)), c.next_index[i], c.match_index[i]))
            .collect();
        progress.sort_unstable();
        let mut voters: Vec<usize> = c.voters.iter().map(|&n| rename(n)).collect();
        voters.sort_unstable();
        let role = match c.role {
            Role::Follower => 0,
            Role::Candidate => 1,
            Role::Leader => 2,
        };
        let mut reads: Vec<ReadState> = node
            .reads
            .iter()
            .map(|(r, need)| {
                let mut acks: Vec<usize> = r.acks.iter().map(|&n| rename(n)).collect();
                acks.sort_unstable();
                (r.term, r.round, r.read_index, *need, acks, r.confirmed)
            })
            .collect();
        reads.sort_unstable();
        let change = match &c.config_change_state {
            ConfigChangeState::None => Change::None,
            ConfigChangeState::AddingServers { servers, .. } => {
                assert_eq!(servers.len(), 1, "the model adds one server at a time");
                Change::Adding(rename(*servers.keys().next().expect("a server")))
            }
            ConfigChangeState::InJointConsensus {
                joint_config_index,
                target_config,
            } => Change::Joint(*joint_config_index, ids(target_config, p)),
        };
        let mut catch_up: Vec<(usize, usize, usize)> = c
            .catch_up_progress
            .iter()
            .map(|(&n, pr)| {
                (
                    rename(n),
                    pr.match_index,
                    pr.rounds_caught_up.min(b.catch_up_rounds),
                )
            })
            .collect();
        catch_up.sort_unstable();
        NodeState {
            term: c.current_term,
            vote: c.voted_for.map(rename),
            role,
            log: log_of(c, p),
            snap: (
                c.last_included_index,
                c.last_included_term,
                config_of(&c.snapshot_config, p),
            ),
            config: config_of(&c.cluster_config, p),
            sm_ok: data_index(&node.sm) == Some(node.applied),
            commit: c.commit_index,
            voters,
            progress,
            non_voting: ids(&c.non_voting_members, p),
            change,
            finalized: c.finalize_appended,
            catch_up,
            read_round: c.read_round,
            reads,
        }
    }

    /// The hash of the model's state with node ids renamed by `p`.
    fn hash(&self, p: &[usize; 3], b: &Bounds) -> u64 {
        let rename = |n: usize| p[n - 1];
        let mut nodes: Vec<Option<NodeState>> = vec![None; NODES.len()];
        for node in &self.nodes {
            nodes[rename(node.core.id) - 1] = Some(self.node_state(node, p, b));
        }
        let mut messages: Vec<Key> = self.messages.values().map(|m| m.key(p)).collect();
        messages.sort_unstable();
        let mut elected: Vec<(u64, usize)> =
            self.elected.iter().map(|&(t, n)| (t, rename(n))).collect();
        elected.sort_unstable();
        let mut committed: Vec<(usize, Entry, u64)> = self
            .committed
            .iter()
            .map(|(n, e, t)| (*n, rename_entry(e, p), *t))
            .collect();
        committed.sort_unstable();
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (
            nodes,
            messages,
            (
                self.requests,
                self.restarts,
                self.duplicates,
                self.reads,
                self.changes,
                self.snapshots,
            ),
            elected,
            committed,
            &self.served,
        )
            .hash(&mut h);
        h.finish()
    }

    /// The same for states equal up to renaming the initial members
    /// (Raft.tla's SYMMETRY): the least hash over the renamings of them
    /// that order them by what does not name other nodes (term, role, log
    /// length, commit index).
    fn fingerprint(&self, b: &Bounds) -> u64 {
        let local: Vec<u64> = self
            .nodes
            .iter()
            .map(|n| {
                let c = &n.core;
                let mut h = std::collections::hash_map::DefaultHasher::new();
                let terms: Vec<u64> = c.log.iter().map(|e| e.term).collect();
                (
                    c.current_term,
                    c.role as u8,
                    terms,
                    c.last_included_index,
                    c.commit_index,
                )
                    .hash(&mut h);
                h.finish()
            })
            .collect();
        let movable = |n: usize| n <= b.init_members;
        PERMUTATIONS
            .iter()
            .filter(|p| NODES.iter().all(|&n| movable(n) || p[n - 1] == n))
            .filter(|p| {
                NODES.iter().filter(|&&a| movable(a)).all(|&a| {
                    NODES
                        .iter()
                        .filter(|&&n| movable(n))
                        .all(|&b| p[a - 1] >= p[b - 1] || local[a - 1] <= local[b - 1])
                })
            })
            .map(|p| self.hash(p, b))
            .min()
            .expect("a renaming that orders the nodes")
    }

    /// Raft.tla's Bounded.
    fn within(&self, b: &Bounds) -> bool {
        self.nodes
            .iter()
            .all(|n| n.core.last_log_index() <= b.max_log_len)
            && self.messages.len() <= b.max_in_flight
    }
}

/// `e` with node ids (named by IDENTITY) renamed by `p`.
fn rename_entry(e: &Entry, p: &[usize; 3]) -> Entry {
    let r = |v: &Vec<usize>| {
        let mut v: Vec<usize> = v.iter().map(|&n| p[n - 1]).collect();
        v.sort_unstable();
        v
    };
    match e {
        Entry::Value(t, v) => Entry::Value(*t, *v),
        Entry::Joint(t, old, new) => Entry::Joint(*t, r(old), r(new)),
        Entry::Final(t, new) => Entry::Final(*t, r(new)),
    }
}

impl World {
    /// The model's invariants, and Durable for node `actor` (the others did
    /// not change); Err names the one violated.
    fn check(&self, actor: Option<usize>, b: &Bounds) -> Result<(), String> {
        let mut leaders: HashMap<u64, usize> = HashMap::new();
        for &(t, n) in &self.elected {
            if let Some(other) = leaders.insert(t, n) {
                return Err(format!(
                    "ElectionSafety: nodes {} and {} both elected in term {}",
                    other, n, t
                ));
            }
        }
        // Each node's entries by index.
        let logs: Vec<BTreeMap<usize, Entry>> = self
            .nodes
            .iter()
            .map(|n| {
                let li = n.core.last_included_index;
                log_of(&n.core, &IDENTITY)
                    .into_iter()
                    .enumerate()
                    .map(|(k, e)| (li + 1 + k, e))
                    .collect()
            })
            .collect();
        for a in &logs {
            for b in &logs {
                for (n, e) in a {
                    if b.get(n).is_some_and(|f| f.term() == e.term())
                        && a.range(..=n).any(|(k, x)| b.get(k).is_some_and(|y| x != y))
                    {
                        return Err(format!("LogMatching: {:?} and {:?}", a, b));
                    }
                }
            }
        }
        let mut at: HashMap<usize, &Entry> = HashMap::new();
        for (n, e, _) in &self.committed {
            if let Some(other) = at.insert(*n, e).filter(|&other| other != e) {
                return Err(format!(
                    "StateMachineSafety: {:?} and {:?} both committed at index {}",
                    other, e, n
                ));
            }
        }
        for (node, log) in self.nodes.iter().zip(&logs) {
            let c = &node.core;
            if c.role != Role::Leader {
                continue;
            }
            for (n, e, t) in &self.committed {
                if c.current_term >= *t && *n > c.last_included_index && log.get(n) != Some(e) {
                    return Err(format!(
                        "LeaderCompleteness: leader {} of term {} lacks {:?} at {}, \
                         committed in term {}: log {:?}",
                        c.id, c.current_term, e, n, t, log
                    ));
                }
            }
        }
        if let Some(&(index, need)) = self.served.iter().find(|(index, need)| index < need) {
            return Err(format!(
                "ReadFresh: a read served at index {} misses index {}, committed before it \
                 was registered",
                index, need
            ));
        }
        for node in &self.nodes {
            let c = &node.core;
            let snap = c.last_included_index;
            if snap > 0
                && !self
                    .committed
                    .iter()
                    .any(|(n, e, _)| *n == snap && e.term() == c.last_included_term)
            {
                return Err(format!(
                    "SnapshotCommitted: node {} has a snapshot at {} of term {}, never committed",
                    c.id, snap, c.last_included_term
                ));
            }
            if data_index(&node.sm) != Some(node.applied) {
                return Err(format!(
                    "SnapshotData: node {} applied up to {} but its state machine holds {:?}",
                    c.id, node.applied, node.sm
                ));
            }
            let config = c.cluster_config.all_members();
            if let Some(missing) = config
                .values()
                .find(|a| id_of(a) != c.id && !c.peers.contains(a))
            {
                return Err(format!(
                    "PeersCoverConfig: node {} does not replicate to member {}",
                    c.id, missing
                ));
            }
            let own = config_of(&c.cluster_config, &IDENTITY);
            let in_log = log_of(c, &IDENTITY)
                .iter()
                .rev()
                .find_map(entry_config)
                .unwrap_or_else(|| config_of(&c.snapshot_config, &IDENTITY));
            if own != in_log {
                return Err(format!(
                    "ConfigFromLog: node {} has configuration {:?}, its log {:?}",
                    c.id, own, in_log
                ));
            }
            if snap > 0 {
                let expected = self
                    .committed
                    .iter()
                    .filter(|(n, e, _)| *n <= snap && entry_config(e).is_some())
                    .max_by_key(|(n, _, _)| *n)
                    .and_then(|(_, e, _)| entry_config(e));
                let initial = [
                    config_of(&initial_config(c.id, b), &IDENTITY),
                    config_of(&initial_config(1, b), &IDENTITY),
                ];
                let snap_config = config_of(&c.snapshot_config, &IDENTITY);
                let right = match &expected {
                    Some(e) => *e == snap_config,
                    None => initial.contains(&snap_config),
                };
                if !right {
                    return Err(format!(
                        "SnapshotConfigCommitted: node {} has a snapshot at {} of \
                         configuration {:?}, committed {:?}",
                        c.id, snap, snap_config, expected
                    ));
                }
            }
            if c.role == Role::Leader
                && own.0 != own.1
                && !matches!(
                    c.config_change_state,
                    ConfigChangeState::InJointConsensus { .. }
                )
            {
                return Err(format!(
                    "LeaderFinishesChange: leader {} in a joint configuration without a change",
                    c.id
                ));
            }
        }
        if let Some(id) = actor {
            let node = &self.nodes[id - 1];
            let c = &node.core;
            let restarted = boot(c.id, &node.store, b).core;
            let persisted = |c: &RaftCore| {
                (
                    c.current_term,
                    c.voted_for,
                    c.last_included_index,
                    c.last_included_term,
                    log_of(c, &IDENTITY),
                    config_of(&c.snapshot_config, &IDENTITY),
                    config_of(&c.cluster_config, &IDENTITY),
                )
            };
            if persisted(&restarted) != persisted(c) {
                return Err(format!(
                    "Durable: node {} has (term, vote, snapshot, log, snapshot \
                     configuration, configuration) {:?} but persisted {:?}",
                    c.id,
                    persisted(c),
                    persisted(&restarted)
                ));
            }
        }
        Ok(())
    }
}

impl Step {
    /// The node whose state the step changes, if any.
    fn actor(&self, w: &World) -> Option<usize> {
        match self {
            Step::Timeout(i)
            | Step::TimeoutNow(i)
            | Step::LearnTerm(i, _)
            | Step::CheckQuorum(i)
            | Step::ClientRequest(i)
            | Step::ReadIndex(i)
            | Step::SendAppendEntries(i, _, _)
            | Step::Restart(i)
            | Step::Snapshot(i)
            | Step::BeginAdd(i, _)
            | Step::BeginRemove(i, _)
            | Step::Promote(i)
            | Step::Abandon(i)
            | Step::Finalize(i) => Some(*i),
            Step::Drop(_) => None,
            Step::Receive(key) | Step::Repeat(key) => Some(w.messages[key].dst()),
        }
    }
}

/// The election timer of a node fires and all the others would vote for it: it
/// takes the next term then, and not before. Returns the RequestVote to send.
fn ask_and_campaign(node: &mut Node) -> Option<RequestVoteArgs> {
    let term = node.core.current_term;
    let Some(asked) = node.core.start_pre_vote().expect("a voter") else {
        return node.core.start_election(&node.store).expect("store");
    };
    let mut vote = None;
    for addr in node.core.peers.clone() {
        assert_eq!(node.core.current_term, term, "it only asks");
        let reply = RequestVoteReply {
            term: asked.term,
            vote_granted: true,
            peer_id: id_of(&addr),
        };
        vote = node
            .core
            .handle_pre_vote_reply(&reply, &node.store)
            .expect("store");
        if vote.is_some() {
            break;
        }
    }
    assert!(vote.is_some(), "all would vote for it");
    vote
}

/// Every step the model allows from `w`.
fn successors(w: &World, b: &Bounds) -> Vec<(Step, World, Events)> {
    let mut out = Vec::new();
    for &i in &NODES {
        let core = &w.nodes[i - 1].core;
        let term = core.current_term;
        let commit = core.commit_index;
        let leader = core.role == Role::Leader;
        // Timeout: tick (a member), with a majority that would vote for it.
        if matches!(core.role, Role::Follower | Role::Candidate)
            && core.may_campaign()
            && term < b.max_term
        {
            let mut v = w.clone();
            let node = v.node(i);
            if let Some(args) = ask_and_campaign(node) {
                for addr in node.core.peers.clone() {
                    v.send(Msg::Vote(id_of(&addr), args.clone()));
                }
            }
            let mut events = Events::default();
            v.observe(i, commit, term + 1, false, &mut events);
            out.push((Step::Timeout(i), v, events));
        }
        if !core.may_campaign() {
            // A node that is not a voter does not campaign.
            let mut v = w.clone();
            let node = v.node(i);
            assert!(node.core.start_pre_vote().is_err());
            assert!(node.core.start_election(&node.store).is_err());
        }
        // LearnTerm: a PreVote refused by a node of a higher term, now or
        // before.
        let highest = w.nodes.iter().map(|n| n.core.current_term).max();
        for learnt in term + 1..=highest.expect("nodes") {
            let mut v = w.clone();
            let node = v.node(i);
            let refusal = RequestVoteReply {
                term: learnt,
                vote_granted: false,
                peer_id: i % NODES.len() + 1,
            };
            let vote = node.core.handle_pre_vote_reply(&refusal, &node.store);
            assert!(vote.expect("store").is_none());
            let mut events = Events::default();
            v.observe(i, commit, term, false, &mut events);
            out.push((Step::LearnTerm(i, learnt), v, events));
        }
        // TimeoutNow of the receiver's term, from another voter of its
        // configuration (the leader of the term, in the code).
        if term < b.max_term {
            let sender = core
                .cluster_config
                .all_members()
                .into_keys()
                // The model's guard: another voter of the receiver's
                // configuration, in the receiver's term or a later one.
                .filter(|&n| n != i && w.nodes[n - 1].core.current_term >= term)
                .min();
            let allowed = !leader && core.is_voter() && sender.is_some();
            let mut v = w.clone();
            let node = v.node(i);
            let args = TimeoutNowArgs {
                term,
                sender_id: sender.unwrap_or(i),
            };
            let (reply, vote) = node.core.handle_timeout_now(&args, &node.store);
            assert_eq!(reply.success, allowed, "TimeoutNow to node {}", i);
            if let Some(vote) = vote {
                assert!(vote.transfer);
                for addr in node.core.peers.clone() {
                    v.send(Msg::Vote(id_of(&addr), vote.clone()));
                }
                let mut events = Events::default();
                v.observe(i, commit, term + 1, false, &mut events);
                out.push((Step::TimeoutNow(i), v, events));
            } else {
                assert_eq!(v.nodes[i - 1].core.current_term, term, "refused");
            }
        }
        // CheckQuorum: check_quorum having heard from nobody.
        if b.quorum_step_down {
            let alone = core.cluster_config.has_joint_majority(&HashSet::from([i]));
            let mut v = w.clone();
            let node = v.node(i);
            let stepped_down = node.core.check_quorum(&HashSet::new(), &node.store);
            assert_eq!(stepped_down, leader && !alone, "check_quorum of node {}", i);
            if stepped_down {
                let mut events = Events::default();
                v.observe(i, commit, term, false, &mut events);
                out.push((Step::CheckQuorum(i), v, events));
            }
        }
        if leader {
            // ClientRequest: append_commands.
            if w.requests < b.max_requests {
                let mut v = w.clone();
                v.requests += 1;
                let n = v.requests;
                let node = v.node(i);
                node.core.append_commands(vec![request(n)], &node.store);
                let mut events = Events::default();
                v.observe(i, commit, term, false, &mut events);
                out.push((Step::ClientRequest(i), v, events));
            }
            // ReadIndex: register_read.
            if w.reads < b.max_reads {
                let mut v = w.clone();
                v.reads += 1;
                let need = v.max_committed();
                let read = v.node(i).core.register_read();
                v.node(i).reads.push((read, need));
                let mut events = Events::default();
                v.serve_reads(i, &mut events);
                out.push((Step::ReadIndex(i), v, events));
            }
            // SendAppendEntries: replication_for, or the snapshot. With
            // partial appends, also every shorter prefix of the entries, as
            // RaftNode's heartbeat (none) and a request built earlier.
            for (k, addr) in core.peers.iter().enumerate() {
                let j = id_of(addr);
                let mut v = w.clone();
                let node = v.node(i);
                match node.core.replication_for(k) {
                    Replication::AppendEntries(args) => {
                        if b.partial_appends {
                            for n in 0..args.entries.len() {
                                let mut u = v.clone();
                                let mut prefix = args.clone();
                                prefix.entries.truncate(n);
                                u.send(Msg::Append(j, prefix));
                                out.push((
                                    Step::SendAppendEntries(i, j, Some(n)),
                                    u,
                                    Events::default(),
                                ));
                            }
                        }
                        v.send(Msg::Append(j, args))
                    }
                    Replication::Nothing => {}
                    Replication::Snapshot => {
                        let args = node.core.snapshot_args(&node.store).expect("a snapshot");
                        v.send(Msg::Snapshot(j, args));
                    }
                }
                out.push((Step::SendAppendEntries(i, j, None), v, Events::default()));
            }
            if w.changes < b.max_config_changes {
                for &j in &NODES {
                    // BeginAdd: begin_add.
                    let mut v = w.clone();
                    if v.node(i).core.begin_add(members([j]), 0).is_ok() {
                        v.changes += 1;
                        out.push((Step::BeginAdd(i, j), v, Events::default()));
                    }
                    // BeginRemove: begin_remove.
                    let mut v = w.clone();
                    let node = v.node(i);
                    if node.core.begin_remove(&[j], &node.store).is_ok() {
                        v.changes += 1;
                        let mut events = Events::default();
                        v.observe(i, commit, term, false, &mut events);
                        out.push((Step::BeginRemove(i, j), v, events));
                    }
                }
            }
            // Promote: promote_if_caught_up.
            let mut v = w.clone();
            let node = v.node(i);
            if node.core.promote_if_caught_up(&node.store).unwrap_or(false) {
                let mut events = Events::default();
                v.observe(i, commit, term, false, &mut events);
                out.push((Step::Promote(i), v, events));
            }
            // Abandon: abandon_add.
            if matches!(
                core.config_change_state,
                ConfigChangeState::AddingServers { .. }
            ) {
                let mut v = w.clone();
                v.node(i).core.abandon_add();
                out.push((Step::Abandon(i), v, Events::default()));
            }
            // Finalize: finalize_if_committed.
            let mut v = w.clone();
            let node = v.node(i);
            let last = node.core.last_log_index();
            node.core.finalize_if_committed(&node.store).expect("store");
            if node.core.last_log_index() > last {
                let mut events = Events::default();
                v.observe(i, commit, term, false, &mut events);
                out.push((Step::Finalize(i), v, events));
            }
        }
        // Snapshot: compact up to the applied index.
        if w.snapshots < b.max_snapshots && commit > core.last_included_index {
            let mut v = w.clone();
            v.snapshots += 1;
            let node = v.node(i);
            let data = node.sm.snapshot().expect("a snapshot");
            node.core
                .compact(node.applied, &data, &node.store)
                .expect("store");
            out.push((Step::Snapshot(i), v, Events::default()));
        }
        // Restart.
        if w.restarts < b.max_restarts {
            let mut v = w.clone();
            v.restarts += 1;
            let store = v.nodes[i - 1].store.clone();
            *v.node(i) = boot(i, &store, b);
            let events = Events {
                restart: true,
                ..Events::default()
            };
            out.push((Step::Restart(i), v, events));
        }
    }
    for (key, msg) in &w.messages {
        // Drop.
        let mut v = w.clone();
        v.messages.remove(key);
        out.push((Step::Drop(key.clone()), v, Events::default()));
        // Receive, or receive and keep it in flight.
        for repeat in [false, true] {
            if repeat && w.duplicates >= b.max_duplicates {
                continue;
            }
            let mut v = w.clone();
            let mut events = Events {
                duplicate: repeat,
                ..Events::default()
            };
            if repeat {
                v.duplicates += 1;
            } else {
                v.messages.remove(key);
            }
            let to = msg.dst();
            let node = v.node(to);
            let commit = node.core.commit_index;
            let mut term = node.core.current_term;
            let mut install = false;
            let log_before = log_of(&node.core, &IDENTITY);
            match msg {
                Msg::Vote(_, args) => {
                    // A node that heard from a leader recently ignores a
                    // RequestVote of a higher term that is not a transfer:
                    // the model's lost message, and a reply of a lower term
                    // that changes nothing at the candidate.
                    if !args.transfer && args.term > node.core.current_term {
                        let mut ignoring = node.core.clone();
                        let store = node.store.clone();
                        let before = store.0.borrow().clone();
                        let reply = ignoring
                            .handle_request_vote(args, true, &store)
                            .expect("store");
                        assert!(!reply.vote_granted && reply.term < args.term);
                        assert_eq!(
                            (ignoring.current_term, ignoring.voted_for, ignoring.role),
                            (node.core.current_term, node.core.voted_for, node.core.role),
                            "an ignored RequestVote changes nothing"
                        );
                        assert!(*store.0.borrow() == before, "nor writes anything");
                    }
                    let reply = node
                        .core
                        .handle_request_vote(args, false, &node.store)
                        .expect("store");
                    v.send(Msg::VoteReply(args.candidate_id, reply));
                }
                Msg::VoteReply(_, reply) => node.core.handle_vote_reply(reply, &node.store),
                Msg::Append(_, args) => {
                    let reply = node
                        .core
                        .handle_append_entries(args, &node.store)
                        .expect("store");
                    term = node.core.current_term;
                    events.refusal = reply.term > args.term;
                    let after = log_of(&node.core, &IDENTITY);
                    events.truncation = after.len() < log_before.len()
                        || after.iter().zip(&log_before).any(|(a, b)| a != b);
                    v.send(Msg::AppendReply(args.leader_id, reply));
                }
                Msg::AppendReply(_, reply) => {
                    if let AppendReplyOutcome::Recorded { acked } =
                        node.core.handle_append_reply(reply, &node.store)
                    {
                        if acked {
                            for (read, _) in node.reads.iter_mut() {
                                read.ack(
                                    reply.peer_id,
                                    reply.term,
                                    reply.read_round,
                                    &node.core.cluster_config,
                                );
                            }
                        }
                        node.core.advance_commit();
                    }
                }
                Msg::Snapshot(_, args) => {
                    let (reply, restore) = node
                        .core
                        .handle_install_snapshot(args, node.applied, &node.store)
                        .expect("store");
                    if restore {
                        node.sm = Applied::restore(&args.data).expect("a snapshot");
                        node.applied = args.last_included_index;
                        events.snapshot_installed = true;
                    }
                    install = true;
                    v.send(Msg::SnapshotReply(args.leader_id, reply));
                }
                Msg::SnapshotReply(_, reply) => {
                    if node.core.handle_install_snapshot_reply(reply, &node.store) {
                        for (read, _) in node.reads.iter_mut() {
                            read.ack(
                                reply.peer_id,
                                reply.term,
                                reply.read_round,
                                &node.core.cluster_config,
                            );
                        }
                    }
                }
            }
            v.observe(to, commit, term, install, &mut events);
            let step = if repeat {
                Step::Repeat(key.clone())
            } else {
                Step::Receive(key.clone())
            };
            out.push((step, v, events));
        }
    }
    for (_, v, events) in &mut out {
        events.config_changed = v
            .nodes
            .iter()
            .zip(&w.nodes)
            .any(|(a, b)| a.core.cluster_config != b.core.cluster_config);
    }
    out
}

/// The steps that reached a state, last first.
#[derive(Clone, Default)]
struct Trace(Option<Arc<(Step, Trace)>>);

impl Trace {
    fn then(&self, step: Step) -> Trace {
        Trace(Some(Arc::new((step, self.clone()))))
    }

    fn steps(&self) -> Vec<String> {
        let mut steps = Vec::new();
        let mut at = self;
        while let Some(link) = &at.0 {
            steps.push(format!("{:?}", link.0));
            at = &link.1;
        }
        steps.reverse();
        steps
    }
}

#[test]
fn test_raft_core_conforms_to_raft_model() {
    for b in bounds() {
        explore(&b);
    }
}

/// Breadth-first, a level at a time, the level split among threads. The
/// distinct states found so far are shared, in shards by fingerprint.
fn explore(b: &Bounds) {
    const SHARDS: usize = 64;
    let threads = thread::available_parallelism().map_or(1, |n| n.get());
    let seen: Vec<Mutex<HashSet<u64>>> = (0..SHARDS).map(|_| Mutex::default()).collect();
    let visit = |fp: u64| {
        seen[(fp % SHARDS as u64) as usize]
            .lock()
            .expect("seen shard")
            .insert(fp)
    };
    let start = World::new(b);
    visit(start.fingerprint(b));
    let mut stats = Stats::default();
    let mut level: Vec<(World, Trace)> = vec![(start, Trace::default())];
    while !level.is_empty() {
        let size = level.len().div_ceil(threads);
        let mut parts: Vec<Vec<(World, Trace)>> = Vec::new();
        let mut rest = level.into_iter();
        loop {
            let part: Vec<_> = rest.by_ref().take(size).collect();
            if part.is_empty() {
                break;
            }
            parts.push(part);
        }
        let results: Vec<(Vec<(World, Trace)>, Stats)> = thread::scope(|scope| {
            let workers: Vec<_> = parts
                .into_iter()
                .map(|part| {
                    let visit = &visit;
                    scope.spawn(move || {
                        let mut found = Vec::new();
                        let mut stats = Stats::default();
                        for (w, trace) in part {
                            for (step, next, events) in successors(&w, b) {
                                // Like TLC, only states within the bounds are
                                // counted and checked.
                                if !next.within(b) || !visit(next.fingerprint(b)) {
                                    continue;
                                }
                                stats.add(events);
                                let actor = step.actor(&w);
                                let trace = trace.then(step);
                                if let Err(violation) = next.check(actor, b) {
                                    let steps = trace.steps();
                                    panic!(
                                        "{}: {}\nafter {} steps:\n  {}",
                                        b.name,
                                        violation,
                                        steps.len(),
                                        steps.join("\n  ")
                                    );
                                }
                                found.push((next, trace));
                            }
                        }
                        (found, stats)
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|w| w.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
                .collect()
        });
        level = Vec::new();
        for (found, part) in results {
            level.extend(found);
            stats.merge(&part);
        }
    }
    stats.states = seen
        .iter()
        .map(|shard| shard.lock().expect("seen shard").len())
        .sum();
    eprintln!("raft conformance {}: {:?}", b.name, stats);
    // The bounds reach what the invariants are about.
    assert!(stats.elections > 0 && stats.commits > 0);
    assert!(b.max_term < 2 || stats.step_downs > 0);
    assert!(b.max_term < 2 || b.max_in_flight < 2 || stats.truncations > 0);
    assert!(stats.refusals > 0 || b.max_term < 2);
    assert!(b.max_restarts == 0 || stats.restarts > 0);
    assert!(b.max_duplicates == 0 || stats.duplicates > 0);
    assert!(b.max_reads == 0 || stats.reads_served > 0);
    assert!(b.max_snapshots == 0 || stats.snapshots_installed > 0);
    assert!(b.max_config_changes == 0 || stats.configs_changed > 0);
    assert_eq!(
        stats.states, b.tlc_states,
        "{}: TLC reaches a different number of distinct states with these bounds",
        b.name
    );
}
