//! # Raft
//!
//! The decisions of a Raft node, for any log entry ([`Entry`]): this crate
//! knows nothing of files or shards, and must not depend on the crates that
//! do.
//!
//! [`RaftCore`] follows the Raft paper (Ongaro & Ousterhout, 2014): elections
//! with PreVote, log replication, commitment, ReadIndex, snapshots and
//! membership changes with joint consensus. It does no networking and reads no
//! clock. It writes through a [`RaftStore`] before it returns, and is driven by
//! `MultiRaft` (multi.rs), which has the timers, the messages and the state.

use anyhow::{Context, Result};
use rocksdb::DB;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// What a log entry can carry.
pub trait Entry: Clone + std::fmt::Debug + Serialize + DeserializeOwned + Send + 'static {}
impl<T: Clone + std::fmt::Debug + Serialize + DeserializeOwned + Send + 'static> Entry for T {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry<C> {
    pub term: u64,
    pub command: Command<C>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command<C> {
    /// A command of the state machine.
    App(C),
    Membership(MembershipCommand),
    NoOp,
}

/// Commands for Raft cluster membership changes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MembershipCommand {
    /// Internal: Transition from C-old to C-old,new (joint consensus)
    BeginJointConsensus {
        old_members: HashMap<usize, String>,
        new_members: HashMap<usize, String>,
        version: u64,
    },
    /// Internal: Transition from C-old,new to C-new (finalize)
    FinalizeConfiguration {
        new_members: HashMap<usize, String>,
        version: u64,
    },
}

/// Represents the state of a cluster configuration
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ClusterConfiguration {
    /// Simple configuration with a single member list
    Simple {
        /// All voting members (server_id -> address)
        members: HashMap<usize, String>,
        /// Configuration version (monotonically increasing)
        version: u64,
    },
    /// Joint configuration during membership transition
    Joint {
        /// Old configuration members
        old_members: HashMap<usize, String>,
        /// New configuration members
        new_members: HashMap<usize, String>,
        /// Configuration version
        version: u64,
    },
}

impl MembershipCommand {
    /// The configuration this entry makes current.
    pub fn config(&self) -> ClusterConfiguration {
        match self {
            MembershipCommand::BeginJointConsensus {
                old_members,
                new_members,
                version,
            } => ClusterConfiguration::Joint {
                old_members: old_members.clone(),
                new_members: new_members.clone(),
                version: *version,
            },
            MembershipCommand::FinalizeConfiguration {
                new_members,
                version,
            } => ClusterConfiguration::Simple {
                members: new_members.clone(),
                version: *version,
            },
        }
    }
}

impl ClusterConfiguration {
    /// Get all voting members (union of old and new in joint config)
    pub fn all_members(&self) -> HashMap<usize, String> {
        match self {
            ClusterConfiguration::Simple { members, .. } => members.clone(),
            ClusterConfiguration::Joint {
                old_members,
                new_members,
                ..
            } => {
                let mut all = old_members.clone();
                all.extend(new_members.clone());
                all
            }
        }
    }

    /// Check if a majority is achieved in both configurations (for joint consensus)
    pub fn has_joint_majority(&self, acks: &HashSet<usize>) -> bool {
        match self {
            ClusterConfiguration::Simple { members, .. } => {
                let member_count = members.len();
                let ack_count = acks.iter().filter(|id| members.contains_key(id)).count();
                ack_count > member_count / 2
            }
            ClusterConfiguration::Joint {
                old_members,
                new_members,
                ..
            } => {
                let old_count = old_members.len();
                let new_count = new_members.len();
                let old_acks = acks
                    .iter()
                    .filter(|id| old_members.contains_key(id))
                    .count();
                let new_acks = acks
                    .iter()
                    .filter(|id| new_members.contains_key(id))
                    .count();
                old_acks > old_count / 2 && new_acks > new_count / 2
            }
        }
    }

    /// Get configuration version
    pub fn version(&self) -> u64 {
        match self {
            ClusterConfiguration::Simple { version, .. } => *version,
            ClusterConfiguration::Joint { version, .. } => *version,
        }
    }
}

/// Successful replication rounds a server being added needs before it is
/// promoted to a voting member.
pub const CATCH_UP_ROUNDS: usize = 10;

/// Tracks the state of an ongoing configuration change
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigChangeState {
    /// No configuration change in progress
    None,
    /// Adding new servers (in catch-up phase)
    AddingServers {
        /// Servers being added (server_id -> (address, catch_up_progress))
        servers: HashMap<usize, (String, CatchUpProgress)>,
        /// When the change started
        started_at: u64,
    },
    /// In joint consensus (C-old,new)
    InJointConsensus {
        /// The joint configuration log index
        joint_config_index: usize,
        /// Target configuration after joint phase
        target_config: HashMap<usize, String>,
    },
}

/// Tracks catch-up progress for a non-voting member
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatchUpProgress {
    /// Match index for this server
    pub match_index: usize,
    /// Number of successful replication rounds
    pub rounds_caught_up: usize,
    /// When this server was added
    pub added_at: u64,
}

impl CatchUpProgress {
    pub fn new(current_time: u64) -> Self {
        Self {
            match_index: 0,
            rounds_caught_up: 0,
            added_at: current_time,
        }
    }

    /// Check if server is caught up (needs CATCH_UP_ROUNDS rounds of
    /// successful replication)
    pub fn is_caught_up(&self, leader_commit_index: usize) -> bool {
        self.is_caught_up_after(leader_commit_index, CATCH_UP_ROUNDS)
    }

    /// Whether the server holds everything committed and has had `rounds`
    /// successful rounds.
    pub fn is_caught_up_after(&self, leader_commit_index: usize, rounds: usize) -> bool {
        self.match_index >= leader_commit_index && self.rounds_caught_up >= rounds
    }

    /// Update progress after successful replication
    /// Record a successful AppendEntries round. Rounds are counted even when the
    /// match index does not move, so an idle leader can still promote a server.
    pub fn update(&mut self, new_match_index: usize) {
        self.match_index = self.match_index.max(new_match_index);
        self.rounds_caught_up += 1;
    }
}

/// What a stored snapshot covers: the entries up to last_included_index,
/// and the configuration they leave (stored under `snapshot_meta`; the
/// state machine is under `snapshot_data`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub last_included_index: usize,
    pub last_included_term: u64,
    pub config: ClusterConfiguration,
}

/// RPC to trigger immediate leader transfer
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutNowArgs {
    pub term: u64,
    pub sender_id: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutNowReply {
    pub term: u64,
    pub success: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcMessage<C> {
    RequestVote(RequestVoteArgs),
    RequestVoteResponse(RequestVoteReply),
    /// Of `MultiRaft` only: whether the receiver would give its vote
    /// (`RaftCore::start_pre_vote`).
    PreVote(RequestVoteArgs),
    PreVoteResponse(RequestVoteReply),
    AppendEntries(AppendEntriesArgs<C>),
    AppendEntriesResponse(AppendEntriesReply),
    InstallSnapshot(InstallSnapshotArgs),
    InstallSnapshotResponse(InstallSnapshotReply),
    TimeoutNow(TimeoutNowArgs),
    TimeoutNowResponse(TimeoutNowReply),
    /// Of `MultiRaft` only: the receiver is not a member of the configuration as
    /// of the entry `at` (index and term), which is committed and after `splits`
    /// of the range.
    Removed {
        at: (usize, u64),
        splits: Vec<(usize, u64)>,
        /// The range has merged into this one.
        into: Option<u64>,
        /// From the leader, for this `AskRemoved`.
        answers: Option<u64>,
    },
    /// Of `MultiRaft` only: a replica that may have been removed, or be on its way
    /// to become a member, asks the leader. `question` is a random number; who
    /// does not lead passes it on, once.
    AskRemoved {
        question: u64,
        passed_on: bool,
    },
    /// Of `MultiRaft` only: the leader is to give up merging its right
    /// neighbour `right`, as of the entry `freeze` of that one.
    GiveUp {
        right: u64,
        freeze: usize,
    },
}

/// Of a RequestVote, or a PreVote, whose `term` is the one that the sender
/// would campaign in, not its own.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteArgs {
    pub term: u64,
    pub candidate_id: usize,
    pub last_log_index: usize,
    pub last_log_term: u64,
    /// The candidate campaigns on the leader's TimeoutNow (a leadership
    /// transfer), so servers that heard from the leader recently still
    /// answer it.
    pub transfer: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteReply {
    /// The receiver's term; of a PreVote that it grants, the term asked for.
    pub term: u64,
    pub vote_granted: bool,
    pub peer_id: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesArgs<C> {
    pub term: u64,
    pub leader_id: usize,
    pub prev_log_index: usize,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry<C>>,
    pub leader_commit: usize,
    pub leader_address: String,
    /// The leader's read round when it built the request (see PendingRead).
    pub read_round: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesReply {
    pub term: u64,
    pub success: bool,
    /// On success the last index the request covered; on a refusal the
    /// follower's commit index, which the leader's log holds too.
    pub match_index: usize,
    pub peer_id: usize,
    /// The request's read_round.
    pub read_round: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallSnapshotArgs {
    pub term: u64,
    pub leader_id: usize,
    pub last_included_index: usize,
    pub last_included_term: u64,
    /// The configuration of the snapshot's last entry.
    pub config: ClusterConfiguration,
    pub data: Vec<u8>,
    /// The leader's read round when it built the request (see PendingRead).
    pub read_round: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallSnapshotReply {
    pub term: u64,
    pub last_included_index: usize,
    pub peer_id: usize,
    /// The request's read_round.
    pub read_round: u64,
}

/// A linearizable read (ReadIndex) registered by a leader. It may be served
/// once a majority has confirmed that the node was still leader after the
/// read was registered, and the node has applied up to `read_index`.
#[derive(Debug, Clone)]
pub struct PendingRead {
    /// Everything committed when the read was registered is at or below it.
    pub read_index: usize,
    /// The leader's term when the read was registered.
    pub term: u64,
    /// Only replies to requests the leader built in this round or later
    /// confirm the read: a request built before it proves nothing about
    /// leadership after it.
    pub round: u64,
    /// The nodes that confirmed, the leader included.
    pub acks: HashSet<usize>,
    pub confirmed: bool,
}

impl PendingRead {
    /// A reply of `term` from `peer` to a request of round `round` that
    /// accepted the leader's term.
    pub fn ack(&mut self, peer: usize, term: u64, round: u64, config: &ClusterConfiguration) {
        if term == self.term && round >= self.round {
            self.acks.insert(peer);
            if config.has_joint_majority(&self.acks) {
                self.confirmed = true;
            }
        }
    }

    /// Whether the read can be served by a node that applied up to
    /// `last_applied`.
    pub fn ready(&self, last_applied: usize) -> bool {
        self.confirmed && last_applied >= self.read_index
    }
}

/// Why a proposed entry got no answer, with the leader's address if known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// This node is not the leader: the entry was not appended.
    NotLeader(Option<String>),
    /// The leader appended the entry and stepped down before it was
    /// applied: it may still commit under the next leader.
    Lost(Option<String>),
}

/// Where a node persists its Raft term, vote and log: RocksDB in production.
/// Keys: `term`, `vote`, `log:<index>`, and the snapshot's.
pub trait RaftStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    /// Deletes all keys, then writes all pairs, in one atomic batch that is
    /// durable when this returns: a node replies, votes, sends RequestVote
    /// and counts its own entries only after the write, so the model's
    /// assumption that a crash keeps them must hold across a power failure.
    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()>;

    /// The log is cut at the entry that `meta` (a key and its value) names,
    /// whose state machine is `data`: writes both and deletes `replaced`, as
    /// one write_batch. A store that keeps the state machine itself ignores
    /// `data`, and must have applied exactly up to that entry.
    fn save_compaction(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        self.write_batch(
            vec![meta, (SNAPSHOT_DATA.to_vec(), data.to_vec())],
            replaced,
        )
    }

    /// The same for a leader's snapshot. A store that keeps the state machine
    /// itself replaces it by `data`, in the same write.
    fn save_install(
        &self,
        meta: (Vec<u8>, Vec<u8>),
        data: &[u8],
        replaced: Vec<Vec<u8>>,
    ) -> Result<()> {
        self.save_compaction(meta, data, replaced)
    }

    /// The state machine as of the entry the log was cut at last.
    fn read_snapshot(&self) -> Result<Option<Vec<u8>>> {
        self.get(SNAPSHOT_DATA)
    }
}

const SNAPSHOT_DATA: &[u8] = b"snapshot_data";

/// The options of every Raft write: synced, so the WAL reaches the disk
/// before the write returns. A leader's batch of entries is one write, so
/// one sync covers it.
fn durable_write_options() -> rocksdb::WriteOptions {
    let mut options = rocksdb::WriteOptions::default();
    options.set_sync(true);
    options
}

/// Writes a batch that is durable when this returns.
pub(crate) fn write_synced(db: &DB, batch: rocksdb::WriteBatch) -> Result<()> {
    db.write_opt(batch, &durable_write_options())?;
    #[cfg(test)]
    crate::power_failure::synced(db);
    Ok(())
}

impl RaftStore for DB {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(DB::get(self, key)?)
    }

    fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        for key in deletes {
            batch.delete(key);
        }
        for (key, value) in pairs {
            batch.put(key, value);
        }
        write_synced(self, batch)
    }
}

/// Writes one batch. Raft has changed its memory when it persists, and
/// acts on the change once this returns: a node that cannot store its state
/// must not go on, so a failed write aborts the process.
fn persist<S: RaftStore + ?Sized>(
    store: &S,
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    deletes: Vec<Vec<u8>>,
    what: &str,
) {
    if let Err(e) = store.write_batch(pairs, deletes) {
        tracing::error!("Failed to persist {}: {:#}; aborting", what, e);
        std::process::abort();
    }
}

/// Stores the term and the vote in one write: a crash between two writes
/// would leave the new term with the vote of the old one.
fn save_term_and_vote<S: RaftStore + ?Sized>(store: &S, term: u64, vote: Option<usize>) {
    let term = (b"term".to_vec(), term.to_be_bytes().to_vec());
    match vote {
        Some(vote) => persist(
            store,
            vec![term, (b"vote".to_vec(), vote.to_be_bytes().to_vec())],
            vec![],
            "the term and the vote",
        ),
        None => persist(store, vec![term], vec![b"vote".to_vec()], "the term"),
    }
}

/// Stores a vote in the current term, whose value is already stored.
fn save_vote<S: RaftStore + ?Sized>(store: &S, vote: usize) {
    persist(
        store,
        vec![(b"vote".to_vec(), vote.to_be_bytes().to_vec())],
        vec![],
        "the vote",
    );
}

fn log_key(index: usize) -> Vec<u8> {
    format!("log:{}", index).into_bytes()
}

/// Serializes what Raft persists. The core has changed its memory when it
/// persists, so a value that cannot be serialized aborts the process, as a
/// failed write does.
fn serialize<T: Serialize>(value: &T, what: &str) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_else(|e| {
        tracing::error!("Failed to serialize {}: {}; aborting", what, e);
        std::process::abort()
    })
}

/// Deletes the entries in `truncated` and writes `entries`, in one write.
fn save_log_entries<C: Entry, S: RaftStore + ?Sized>(
    store: &S,
    entries: &[(usize, &LogEntry<C>)],
    truncated: std::ops::Range<usize>,
) {
    if entries.is_empty() && truncated.is_empty() {
        return;
    }
    let pairs = entries
        .iter()
        .map(|(index, entry)| (log_key(*index), serialize(entry, "a log entry")))
        .collect();
    persist(
        store,
        pairs,
        truncated.map(log_key).collect(),
        "log entries",
    );
}

/// Stores a snapshot, its metadata (with its configuration) and its state
/// machine, and deletes the log entries in `replaced`, in one atomic batch
/// (`save`): a crash in between would leave a state machine that does not
/// match its index, or entries that do not follow the snapshot.
fn save_snapshot(
    meta: &SnapshotMeta,
    replaced: std::ops::RangeInclusive<usize>,
    save: impl FnOnce((Vec<u8>, Vec<u8>), Vec<Vec<u8>>) -> Result<()>,
) {
    let meta = (
        b"snapshot_meta".to_vec(),
        serialize(meta, "the snapshot metadata"),
    );
    if let Err(e) = save(meta, replaced.map(log_key).collect()) {
        tracing::error!("Failed to persist the snapshot: {:#}; aborting", e);
        std::process::abort();
    }
}

fn load_snapshot_meta<S: RaftStore + ?Sized>(store: &S) -> Result<Option<SnapshotMeta>> {
    store
        .get(b"snapshot_meta")
        .context("Failed to read snapshot metadata")?
        .map(|val| serde_json::from_slice(&val))
        .transpose()
        .context("Corrupted snapshot metadata")
}

/// What a leader sends a peer to replicate its log.
#[derive(Debug)]
pub enum Replication<C> {
    /// The peer needs entries the leader has compacted: send the snapshot.
    Snapshot,
    AppendEntries(AppendEntriesArgs<C>),
    /// Nothing this round (the peer's progress was out of range and reset).
    Nothing,
}

/// How a leader took an AppendEntries reply.
#[derive(Debug, PartialEq, Eq)]
pub enum AppendReplyOutcome {
    /// A reply of the leader's term, recorded in next_index and match_index:
    /// the leader then advances its commit index (`advance_commit`).
    /// `acked` is set when a known peer accepted the entries.
    Recorded { acked: bool },
    /// A reply of another term, or to a node that is no longer leader.
    Ignored,
}

/// The Raft protocol state of a node and its decisions: elections, votes,
/// log replication and commitment. Every change of the persisted term, vote
/// and log goes to the `RaftStore` given, before the decision's reply is
/// returned. `MultiRaft` calls these and sends the messages; the
/// conformance test (raft_conformance.rs) runs them against
/// formal/tla/Raft.tla.
#[derive(Debug, Clone)]
pub struct RaftCore<C> {
    /// Unique identifier for this node in the cluster.
    pub id: usize,
    /// Address advertised to clients for redirection hints.
    pub client_address: String,
    /// HTTP addresses of the other nodes, voting and non-voting.
    pub peers: Vec<String>,
    /// Current role in the Raft cluster.
    pub role: Role,
    /// Latest term this server has seen (persisted).
    pub current_term: u64,
    /// Candidate that received our vote in the current term (persisted).
    pub voted_for: Option<usize>,
    /// Log entries; the first entry is a dummy at last_included_index.
    pub log: Vec<LogEntry<C>>,
    /// Index of highest log entry known to be committed.
    pub commit_index: usize,
    /// For each peer: index of the next log entry to send (leader only).
    pub next_index: Vec<usize>,
    /// For each peer: index of highest log entry known to be replicated (leader only).
    pub match_index: Vec<usize>,
    /// ID of the current leader (if known).
    pub current_leader: Option<usize>,
    /// Address of the current leader (for client redirection).
    pub current_leader_address: Option<String>,
    /// Index of the last log entry included in the most recent snapshot.
    pub last_included_index: usize,
    /// Term of the last log entry included in the most recent snapshot.
    pub last_included_term: u64,
    /// Number of votes received in the current election (candidate only).
    pub votes_received: usize,
    /// IDs of servers that voted for us in the current election.
    pub voters: HashSet<usize>,
    /// Who would vote for this node in the next term, itself included, while
    /// it asks (`start_pre_vote`); empty otherwise. Not persisted: it
    /// promises nothing.
    pub pre_voters: HashSet<usize>,
    /// The configuration of the last configuration entry in the log,
    /// committed or not, or `snapshot_config` if the log has none: a server
    /// uses a configuration as soon as it stores its entry, and falls back
    /// to the previous one if the entry is cut (`refresh_config`).
    pub cluster_config: ClusterConfiguration,
    /// The configuration as of last_included_index: the snapshot's, or the
    /// initial members if there is no snapshot.
    pub snapshot_config: ClusterConfiguration,
    /// Non-voting members being added (for catch-up).
    pub non_voting_members: HashMap<usize, String>,
    /// The membership change this leader is running (leader only).
    pub config_change_state: ConfigChangeState,
    /// True once this leader has appended C-new for the current joint
    /// configuration, so it is not appended again on every tick.
    pub finalize_appended: bool,
    /// Catch-up progress of the servers being added (leader only).
    pub catch_up_progress: HashMap<usize, CatchUpProgress>,
    /// Successful rounds a server being added needs to be promoted.
    pub catch_up_rounds: usize,
    /// The index of the NoOp this node appended when it last became leader.
    pub noop_index: usize,
    /// Incremented by every read registered; requests carry it.
    pub read_round: u64,
    /// Set when this node became leader; the driver takes it.
    elected: bool,
    /// Set when this node stopped being leader in step_down, with the leader
    /// hint; the driver takes it and fails the requests it was serving.
    stepped_down: Option<Option<String>>,
}

impl<C: Entry> RaftCore<C> {
    /// A node starting, or restarting after a crash, from its persisted
    /// state: a follower with nothing committed beyond its snapshot. Its
    /// configuration is that of its last configuration entry, or its
    /// snapshot's, or `initial_config` (its command-line members) if it has
    /// neither; its peers are the other members.
    pub fn new(
        id: usize,
        client_address: String,
        persisted: PersistedState<C>,
        initial_config: ClusterConfiguration,
    ) -> Self {
        let (
            current_term,
            voted_for,
            log,
            last_included_index,
            last_included_term,
            snapshot_config,
        ) = persisted;
        let snapshot_config = snapshot_config.unwrap_or(initial_config);
        let mut core = RaftCore {
            id,
            client_address,
            next_index: vec![],
            match_index: vec![],
            peers: vec![],
            role: Role::Follower,
            current_term,
            voted_for,
            log,
            commit_index: last_included_index,
            current_leader: None,
            current_leader_address: None,
            last_included_index,
            last_included_term,
            votes_received: 0,
            voters: HashSet::new(),
            pre_voters: HashSet::new(),
            cluster_config: snapshot_config.clone(),
            snapshot_config,
            non_voting_members: HashMap::new(),
            config_change_state: ConfigChangeState::None,
            finalize_appended: false,
            catch_up_progress: HashMap::new(),
            catch_up_rounds: CATCH_UP_ROUNDS,
            noop_index: 0,
            read_round: 0,
            elected: false,
            stepped_down: None,
        };
        core.cluster_config = core.config_at(core.last_log_index());
        core.update_peer_tracking();
        core
    }

    /// The index of the last configuration entry in the log, or the
    /// snapshot's last index if the log has none.
    pub fn config_index(&self) -> usize {
        (1..self.log.len())
            .rev()
            .find(|&i| matches!(self.log[i].command, Command::Membership(_)))
            .map_or(self.last_included_index, |i| i + self.last_included_index)
    }

    /// The term of the entry at `index` (last_included_index <= index <=
    /// last_log_index).
    pub fn term_at(&self, index: usize) -> u64 {
        self.log[index - self.last_included_index].term
    }

    /// The configuration as of `index` (last_included_index <= index <=
    /// last_log_index): that of the last configuration entry up to it, or
    /// the snapshot's.
    pub fn config_at(&self, index: usize) -> ClusterConfiguration {
        (1..=index - self.last_included_index)
            .rev()
            .find_map(|i| match &self.log[i].command {
                Command::Membership(cmd) => Some(cmd.config()),
                _ => None,
            })
            .unwrap_or_else(|| self.snapshot_config.clone())
    }

    /// Takes the configuration of the log as it now is, after entries were
    /// appended or cut, or a snapshot installed.
    fn refresh_config(&mut self) {
        let config = self.config_at(self.last_log_index());
        if config != self.cluster_config {
            self.cluster_config = config;
            self.update_peer_tracking();
        }
    }

    pub fn last_log_index(&self) -> usize {
        self.log.len() - 1 + self.last_included_index
    }

    /// Whether this node is a voter of its configuration: only a voter
    /// campaigns. A node started to join is not until a configuration
    /// entry names it; in a joint configuration the servers being added
    /// and those being removed both are, and a removed server stays one
    /// until it stores C-new.
    pub fn is_voter(&self) -> bool {
        self.cluster_config.all_members().contains_key(&self.id)
    }

    /// Whether this node campaigns: also if the last configuration in its log
    /// does not have it, but that is not known to be committed, and the one
    /// before does (dissertation, 4.2.2). It may be the only one that has the
    /// entry; then it gives nobody its vote. Its own does not count.
    pub fn may_campaign(&self) -> bool {
        let known = || self.config_at(self.commit_index).all_members();
        self.is_voter() || known().contains_key(&self.id)
    }

    /// Takes the flag set when this node became leader.
    pub fn take_elected(&mut self) -> bool {
        std::mem::take(&mut self.elected)
    }

    /// Takes the leader hint recorded when this node stopped being leader.
    pub fn take_stepped_down(&mut self) -> Option<Option<String>> {
        self.stepped_down.take()
    }

    /// Becomes a follower; a higher term also clears the vote. Both are
    /// persisted.
    pub fn step_down<S: RaftStore + ?Sized>(
        &mut self,
        store: &S,
        term: u64,
        leader_hint: Option<String>,
    ) {
        let was_leader = self.role == Role::Leader;
        self.role = Role::Follower;
        self.pre_voters.clear();
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
            save_term_and_vote(store, self.current_term, self.voted_for);
        }
        if let Some(hint) = &leader_hint {
            self.current_leader_address = Some(hint.clone());
        }
        if was_leader {
            // Membership change bookkeeping is leader-only. Servers still
            // catching up are dropped; a joint configuration in the log is
            // finished by the next leader.
            self.config_change_state = ConfigChangeState::None;
            self.finalize_appended = false;
            if !self.non_voting_members.is_empty() {
                self.non_voting_members.clear();
                self.catch_up_progress.clear();
                self.update_peer_tracking();
            }
            self.stepped_down = Some(leader_hint);
        }
    }

    /// The election timer fired: asks the others whether they would vote for
    /// this node in the next term, before it takes that term (PreVote, Raft
    /// dissertation 9.6). A node that was away would otherwise come back with
    /// a higher term, and depose a leader that works. Returns the PreVote to
    /// send to every peer, or None if nobody else is needed: then
    /// `start_election` is next. A leadership transfer does without.
    pub fn start_pre_vote(&mut self) -> Result<Option<RequestVoteArgs>> {
        anyhow::ensure!(
            self.may_campaign() && self.role != Role::Leader,
            "Node {} is not to campaign",
            self.id
        );
        self.pre_voters = HashSet::from([self.id]);
        if self.cluster_config.has_joint_majority(&self.pre_voters) {
            return Ok(None);
        }
        tracing::info!(
            "Node {} asks for votes in term {}",
            self.id,
            self.current_term + 1
        );
        Ok(Some(RequestVoteArgs {
            term: self.current_term + 1,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.term_at(self.last_log_index()),
            transfer: false,
        }))
    }

    /// PreVote: whether this node would vote as `args` asks, which changes
    /// nothing here. It would not if it heard from a leader recently
    /// (`leader_recent`, as in `handle_request_vote`). A refusal has this
    /// node's term, so that one behind it can catch up.
    pub fn handle_pre_vote(&self, args: &RequestVoteArgs, leader_recent: bool) -> RequestVoteReply {
        let free = args.term > self.current_term
            || args.term == self.current_term
                && self.voted_for.is_none_or(|id| id == args.candidate_id);
        let vote_granted = !leader_recent && free && self.is_up_to_date(args);
        RequestVoteReply {
            term: if vote_granted {
                args.term
            } else {
                self.current_term
            },
            vote_granted,
            peer_id: self.id,
        }
    }

    /// A reply to this node's PreVote. With a majority it campaigns: returns
    /// the RequestVote to send to every peer. Replies to an earlier question
    /// for the same term count, too: whether there is a vote is decided by
    /// the RequestVote.
    pub fn handle_pre_vote_reply<S: RaftStore + ?Sized>(
        &mut self,
        reply: &RequestVoteReply,
        store: &S,
    ) -> Result<Option<RequestVoteArgs>> {
        if !reply.vote_granted {
            if reply.term > self.current_term {
                self.step_down(store, reply.term, None);
                self.current_leader = None;
                self.current_leader_address = None;
            }
            return Ok(None);
        }
        if self.pre_voters.is_empty() || reply.term != self.current_term + 1 {
            return Ok(None);
        }
        self.pre_voters.insert(reply.peer_id);
        if !self.cluster_config.has_joint_majority(&self.pre_voters) {
            return Ok(None);
        }
        self.start_election(store)
    }

    /// The Raft election restriction: whether the log of who sent `args` is at
    /// least as up to date as this node's.
    fn is_up_to_date(&self, args: &RequestVoteArgs) -> bool {
        let last = self.last_log_index();
        (args.last_log_term, args.last_log_index) >= (self.term_at(last), last)
    }

    /// The election starts: becomes a candidate of the next term and
    /// votes for itself. Returns the RequestVote to send to every peer, or
    /// None if this node is the only member and became leader at once.
    pub fn start_election<S: RaftStore + ?Sized>(
        &mut self,
        store: &S,
    ) -> Result<Option<RequestVoteArgs>> {
        anyhow::ensure!(
            self.may_campaign(),
            "Node {} is not a voter of its configuration",
            self.id
        );
        let args = self.campaign(store, false);
        // Check if this is a single-node cluster
        if self.cluster_config.all_members().len() == 1 && self.is_voter() {
            self.become_leader(store);
            return Ok(None);
        }
        Ok(Some(args))
    }

    /// Becomes a candidate of the next term voting for itself (both
    /// persisted); returns the RequestVote to send.
    fn campaign<S: RaftStore + ?Sized>(&mut self, store: &S, transfer: bool) -> RequestVoteArgs {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        save_term_and_vote(store, self.current_term, self.voted_for);

        self.pre_voters.clear();
        self.votes_received = 1;
        self.voters = HashSet::new();
        self.voters.insert(self.id); // Vote for self

        tracing::info!(
            "Node {} starting election for term {}{}",
            self.id,
            self.current_term,
            if transfer {
                " (leadership transfer)"
            } else {
                ""
            }
        );

        RequestVoteArgs {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.log[self.log.len() - 1].term,
            transfer,
        }
    }

    fn become_leader<S: RaftStore + ?Sized>(&mut self, store: &S) {
        tracing::info!(
            "Node {} became Leader for term {}",
            self.id,
            self.current_term
        );
        self.role = Role::Leader;
        self.pre_voters.clear();
        self.current_leader = Some(self.id);
        self.current_leader_address = Some(self.client_address.clone());
        self.elected = true;

        // A previous leader may have died between C-old,new and C-new:
        // finish its change, appending C-new once C-old,new is committed.
        self.finalize_appended = false;
        self.config_change_state = match &self.cluster_config {
            ClusterConfiguration::Joint { new_members, .. } => {
                ConfigChangeState::InJointConsensus {
                    joint_config_index: self.config_index(),
                    target_config: new_members.clone(),
                }
            }
            ClusterConfiguration::Simple { .. } => ConfigChangeState::None,
        };

        // For multi-node cluster, we append a NoOp entry to commit entries from previous terms.
        // This is required for ReadIndex safety.
        let entry = LogEntry {
            term: self.current_term,
            command: Command::NoOp,
        };
        self.log.push(entry.clone());
        let absolute_index = self.last_log_index();
        self.noop_index = absolute_index;
        save_log_entries(store, &[(absolute_index, &entry)], 0..0);

        // Initialize next_index and match_index AFTER appending the NoOp entry
        // so that next_index points to the entry after the NoOp. A new
        // leader knows nothing a peer holds: match_index starts at 0, not
        // at the leader's snapshot, or a refusal could never take
        // next_index down to the snapshot of a peer behind it.
        self.next_index = vec![self.log.len() + self.last_included_index; self.peers.len()];
        self.match_index = vec![0; self.peers.len()];

        tracing::info!(
            "Node {} (L) initialized next_index={:?}, match_index={:?}, log.len()={}, last_included_index={}",
            self.id, self.next_index, self.match_index, self.log.len(), self.last_included_index
        );

        // The only voter commits its NoOp at once, whether or not it has
        // non-voting peers.
        self.advance_commit();
    }

    /// RequestVote. The vote is persisted before the reply is returned.
    ///
    /// `leader_recent`: this node heard from a current leader within the
    /// minimum election timeout, or is the leader (the driver decides by its
    /// timers). Such a node ignores a RequestVote of a higher term that is
    /// not a leadership transfer: it neither takes the term nor votes
    /// (Raft dissertation 4.2.3), so a server removed from the
    /// configuration, which never learns of C-new and keeps campaigning,
    /// does not depose a working leader. The reply, of this node's lower
    /// term, changes nothing at the candidate: it is a lost message.
    pub fn handle_request_vote<S: RaftStore + ?Sized>(
        &mut self,
        args: &RequestVoteArgs,
        leader_recent: bool,
        store: &S,
    ) -> Result<RequestVoteReply> {
        tracing::info!(
            "Node {} received RequestVote from Node {} for term {}",
            self.id,
            args.candidate_id,
            args.term
        );
        if leader_recent && !args.transfer && args.term > self.current_term {
            tracing::info!(
                "Node {} ignoring RequestVote from Node {} for term {}: it heard from a leader recently",
                self.id,
                args.candidate_id,
                args.term
            );
            return Ok(RequestVoteReply {
                term: self.current_term,
                vote_granted: false,
                peer_id: self.id,
            });
        }
        let mut vote_granted = false;
        if args.term >= self.current_term {
            if args.term > self.current_term {
                tracing::info!(
                    "Node {} updating term to {} (was {})",
                    self.id,
                    args.term,
                    self.current_term
                );
                self.step_down(store, args.term, None);
                self.current_leader = None;
                self.current_leader_address = None;
            }

            let log_is_up_to_date = self.is_up_to_date(args);

            if (self.voted_for.is_none() || self.voted_for == Some(args.candidate_id))
                && log_is_up_to_date
            {
                tracing::info!(
                    "Node {} granting vote to Node {} for term {}",
                    self.id,
                    args.candidate_id,
                    args.term
                );
                self.voted_for = Some(args.candidate_id);
                // It would compete with the one it votes for.
                self.pre_voters.clear();
                save_vote(store, args.candidate_id);
                vote_granted = true;
            } else {
                tracing::info!(
                    "Node {} denying vote to Node {} (voted_for: {:?}, log_is_up_to_date: {})",
                    self.id,
                    args.candidate_id,
                    self.voted_for,
                    log_is_up_to_date
                );
            }
        } else {
            tracing::info!(
                "Node {} denying vote to Node {} (candidate term {} < current term {})",
                self.id,
                args.candidate_id,
                args.term,
                self.current_term
            );
        }
        Ok(RequestVoteReply {
            term: self.current_term,
            vote_granted,
            peer_id: self.id,
        })
    }

    /// A reply to this node's RequestVote: a candidate with votes of a
    /// majority becomes leader.
    pub fn handle_vote_reply<S: RaftStore + ?Sized>(
        &mut self,
        reply: &RequestVoteReply,
        store: &S,
    ) {
        if self.role == Role::Candidate && self.current_term == reply.term && reply.vote_granted {
            tracing::info!("Node {} received vote from {}", self.id, reply.peer_id);
            self.votes_received += 1;
            self.voters.insert(reply.peer_id);

            let has_majority = self.cluster_config.has_joint_majority(&self.voters);
            tracing::info!(
                "Node {} vote check: votes_received={}, voters={:?}, has_majority={}, cluster_members={:?}",
                self.id, self.votes_received, self.voters, has_majority,
                self.cluster_config.all_members().keys().collect::<Vec<_>>()
            );

            if has_majority {
                self.become_leader(store);
            }
        } else if reply.term > self.current_term {
            tracing::info!(
                "Node {} received higher term {} in RequestVoteResponse",
                self.id,
                reply.term
            );
            self.step_down(store, reply.term, None);
            self.current_leader = None;
            self.current_leader_address = None;
        }
    }

    /// The leader appends client commands to its log and persists them in
    /// one batch. Returns their indices.
    pub fn append_commands<S: RaftStore + ?Sized>(
        &mut self,
        commands: Vec<Command<C>>,
        store: &S,
    ) -> Vec<usize> {
        let mut batch_entries = Vec::new();
        for command in commands {
            let entry = LogEntry {
                term: self.current_term,
                command,
            };
            self.log.push(entry.clone());
            batch_entries.push((self.last_log_index(), entry));
        }

        let entries_ref: Vec<(usize, &LogEntry<C>)> = batch_entries
            .iter()
            .map(|(idx, entry)| (*idx, entry))
            .collect();
        save_log_entries(store, &entries_ref, 0..0);

        // The only voter commits at once.
        self.advance_commit();
        batch_entries.into_iter().map(|(idx, _)| idx).collect()
    }

    /// What the leader sends the peer at position `i` of `peers`: the
    /// entries from its next index on, or the snapshot.
    pub fn replication_for(&mut self, i: usize) -> Replication<C> {
        if i >= self.next_index.len() {
            tracing::warn!(
                "Node {} (L) skipping peer at index {} (>= next_index.len()={})",
                self.id,
                i,
                self.next_index.len()
            );
            return Replication::Nothing; // Safety check
        }
        // Check if follower needs a snapshot
        if self.next_index[i] <= self.last_included_index {
            tracing::debug!(
                "Node {} (L) sending snapshot to peer {} (next_index={} <= last_included_index={})",
                self.id,
                i,
                self.next_index[i],
                self.last_included_index
            );
            return Replication::Snapshot;
        }

        // Calculate relative index into the log array
        // The log array is indexed from 0, representing entries starting at last_included_index + 1
        let absolute_prev_index = self.next_index[i] - 1;

        // Safety check: absolute_prev_index should be >= last_included_index
        if absolute_prev_index < self.last_included_index {
            tracing::warn!(
                "Node {} (L) peer {} has next_index={} which results in absolute_prev_index={} < last_included_index={}. Sending snapshot instead.",
                self.id, i, self.next_index[i], absolute_prev_index, self.last_included_index
            );
            // Reset next_index to trigger snapshot on next iteration
            self.next_index[i] = self.last_included_index;
            return Replication::Nothing;
        }

        let prev_log_index = absolute_prev_index - self.last_included_index;

        // Bounds check for log array access
        if prev_log_index >= self.log.len() {
            tracing::error!(
                "Node {} (L) prev_log_index={} >= log.len()={} for peer {}. This should not happen. Resetting next_index.",
                self.id, prev_log_index, self.log.len(), i
            );
            self.next_index[i] = self.log.len() + self.last_included_index;
            return Replication::Nothing;
        }

        let prev_log_term = self.log[prev_log_index].term;

        let next_log_index = self.next_index[i] - self.last_included_index;
        let entries = if next_log_index < self.log.len() {
            self.log[next_log_index..].to_vec()
        } else {
            vec![]
        };

        tracing::debug!(
            "Node {} (L) sending AppendEntries to peer {}: prev_log_index={}, prev_log_term={}, entries.len()={}, leader_commit={}",
            self.id, i, absolute_prev_index, prev_log_term, entries.len(), self.commit_index
        );

        Replication::AppendEntries(AppendEntriesArgs {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index: absolute_prev_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
            leader_address: self.client_address.clone(),
            read_round: self.read_round,
        })
    }

    /// The position in `peers` (and the tracking arrays) of the member or
    /// non-voting member with id `peer_id`.
    pub fn peer_index(&self, peer_id: usize) -> Option<usize> {
        let addr = self
            .cluster_config
            .all_members()
            .remove(&peer_id)
            .or_else(|| self.non_voting_members.get(&peer_id).cloned())?;
        self.peers.iter().position(|p| *p == addr)
    }

    /// After a restart: the state machine kept itself, up to entry `applied`,
    /// which is therefore committed.
    pub(crate) fn resume(&mut self, applied: usize) -> Result<()> {
        anyhow::ensure!(
            (self.last_included_index..=self.last_log_index()).contains(&applied),
            "the state is at entry {}, but the log holds {} to {}",
            applied,
            self.last_included_index,
            self.last_log_index()
        );
        self.commit_index = self.commit_index.max(applied);
        Ok(())
    }

    /// Whether this node is the leader of `term`, now.
    pub fn leads_in(&self, term: u64) -> bool {
        self.role == Role::Leader && self.current_term == term
    }

    /// Registers a linearizable read on this leader. Its index is at least
    /// the leader's NoOp: until an entry of its own term is committed, the
    /// leader's commit index can lag behind entries a previous leader
    /// committed. It starts a new read round, so only replies to requests
    /// built from now on confirm it.
    pub fn register_read(&mut self) -> PendingRead {
        self.read_round += 1;
        let acks = HashSet::from([self.id]);
        PendingRead {
            read_index: self.commit_index.max(self.noop_index),
            term: self.current_term,
            round: self.read_round,
            confirmed: self.cluster_config.has_joint_majority(&acks),
            acks,
        }
    }

    /// AppendEntries. New entries are persisted before the reply is
    /// returned; the caller applies what became committed.
    pub fn handle_append_entries<S: RaftStore + ?Sized>(
        &mut self,
        args: &AppendEntriesArgs<C>,
        store: &S,
    ) -> Result<AppendEntriesReply> {
        let mut success = false;
        let mut match_index = 0;

        if args.term >= self.current_term {
            if args.term > self.current_term {
                tracing::info!(
                    "Node {} updating term to {} from AppendEntries RPC",
                    self.id,
                    args.term
                );
            }
            self.step_down(store, args.term, Some(args.leader_address.clone()));
            self.current_leader = Some(args.leader_id);

            // Check if prev_log_index is in snapshot
            if args.prev_log_index < self.last_included_index {
                // The entries up to the snapshot are committed, so the
                // leader holds them: the refusal's commit index (below)
                // moves its nextIndex past them.
                tracing::info!(
                    "Node {} (F) prev_log_index {} < last_included_index {}: refused with the commit index.",
                    self.id, args.prev_log_index, self.last_included_index
                );
                success = false;
            } else if args.prev_log_index == self.last_included_index {
                // Prev log is the snapshot point
                success = args.prev_log_term == self.last_included_term;
                if success {
                    // Entries from `truncated_from` to `stored_last` are
                    // deleted in the write that appends the new ones.
                    let stored_last = self.last_log_index();
                    let mut truncated_from = stored_last + 1;
                    // Delete any conflicting entries starting from after snapshot
                    let log_start_index = 0; // Relative index in self.log
                    if self.log.len() > log_start_index {
                        // If there are entries after snapshot, check for conflicts
                        if self.log[log_start_index].term != args.prev_log_term {
                            tracing::info!(
                                "Node {} (F) conflicting entry at snapshot point. Truncating log.",
                                self.id
                            );
                            self.log.truncate(log_start_index);
                            truncated_from = self.last_included_index + 1;
                        }
                    }

                    // Append all entries
                    let mut batch_entries: Vec<(usize, &LogEntry<C>)> = Vec::new();
                    for (i, entry) in args.entries.iter().enumerate() {
                        let absolute_index = args.prev_log_index + 1 + i;
                        let log_index = absolute_index - self.last_included_index;

                        if log_index < self.log.len() {
                            if self.log[log_index].term != entry.term {
                                tracing::info!(
                                    "Node {} (F) conflicting entry at index {}. Truncating log.",
                                    self.id,
                                    absolute_index
                                );
                                self.log.truncate(log_index);
                                truncated_from = truncated_from.min(absolute_index);

                                self.log.push(entry.clone());
                                batch_entries.push((absolute_index, entry));
                            }
                        } else {
                            self.log.push(entry.clone());
                            batch_entries.push((absolute_index, entry));
                        }
                    }
                    save_log_entries(store, &batch_entries, truncated_from..stored_last + 1);
                    match_index = args.prev_log_index + args.entries.len();
                } else {
                    tracing::info!(
                        "Node {} (F) prev_log_term mismatch at snapshot point. Expected {}, got {}.",
                        self.id,
                        self.last_included_term,
                        args.prev_log_term
                    );
                }
            } else {
                // Normal case: prev_log_index is after snapshot
                let prev_log_index_local = args.prev_log_index - self.last_included_index;
                if prev_log_index_local < self.log.len()
                    && self.log[prev_log_index_local].term == args.prev_log_term
                {
                    success = true;
                    let stored_last = self.last_log_index();
                    let mut truncated_from = stored_last + 1;

                    // Delete any conflicting entries
                    for (i, entry) in args.entries.iter().enumerate() {
                        let absolute_index = args.prev_log_index + 1 + i;
                        let log_index = absolute_index - self.last_included_index;

                        if log_index < self.log.len() {
                            if self.log[log_index].term != entry.term {
                                tracing::info!(
                                    "Node {} (F) conflicting entry at index {}. Truncating log.",
                                    self.id,
                                    absolute_index
                                );
                                self.log.truncate(log_index);
                                truncated_from = absolute_index;
                                break; // Stop checking, start appending from here
                            }
                        } else {
                            break; // No more local entries to check for conflict
                        }
                    }

                    // Append new entries (or re-append from conflict point)
                    let mut batch_entries: Vec<(usize, &LogEntry<C>)> = Vec::new();
                    for (i, entry) in args.entries.iter().enumerate() {
                        let absolute_index = args.prev_log_index + 1 + i;
                        let log_index = absolute_index - self.last_included_index;

                        if log_index >= self.log.len() {
                            self.log.push(entry.clone());
                            batch_entries.push((absolute_index, entry));
                        }
                    }
                    save_log_entries(store, &batch_entries, truncated_from..stored_last + 1);

                    match_index = args.prev_log_index + args.entries.len();
                } else {
                    tracing::info!(
                        "Node {} (F) log mismatch: prev_log_index_local {} (log len {}), term mismatch (expected {}, got {}).",
                        self.id, prev_log_index_local, self.log.len(),
                        self.log.get(prev_log_index_local).map(|e| e.term).unwrap_or(0),
                        args.prev_log_term
                    );
                    success = false;
                }
            }

            if success {
                self.refresh_config();
            } else {
                // A refusal tells the leader the follower's commit index:
                // its entries up to there are committed, so the leader's
                // match them (leader completeness). Without it a leader
                // whose nextIndex fell below the follower's snapshot (two
                // refusals of one prev, crossed) would retry entries the
                // follower refuses for ever.
                match_index = self.commit_index;
            }
            // Only the entries this request covers are known to match the
            // leader's: an entry after them may be a deposed leader's that
            // the next request replaces (a heartbeat covers none).
            if success && args.leader_commit.min(match_index) > self.commit_index {
                self.commit_index = args.leader_commit.min(match_index);
            }
        } else {
            tracing::info!(
                "Node {} (F) rejecting AppendEntries from leader {} (term {} < current term {})",
                self.id,
                args.leader_id,
                args.term,
                self.current_term
            );
        }
        Ok(AppendEntriesReply {
            term: self.current_term,
            success,
            match_index,
            peer_id: self.id,
            read_round: args.read_round,
        })
    }

    /// A reply to this leader's AppendEntries: records the peer's progress.
    /// A reply of a higher term makes this node a follower.
    pub fn handle_append_reply<S: RaftStore + ?Sized>(
        &mut self,
        reply: &AppendEntriesReply,
        store: &S,
    ) -> AppendReplyOutcome {
        if self.role == Role::Leader && reply.term == self.current_term {
            // Find the peer_id's address in cluster config
            let all_members = self.cluster_config.all_members();
            let peer_addr = all_members
                .get(&reply.peer_id)
                .or_else(|| self.non_voting_members.get(&reply.peer_id));

            // Find the peer index by matching the address in self.peers
            let peer_idx_opt = if let Some(addr) = peer_addr {
                self.peers.iter().position(|p| p == addr)
            } else {
                None
            };

            let mut acked = false;
            if let Some(peer_idx) = peer_idx_opt {
                if reply.success {
                    // Replies may cross (a heartbeat's and an AppendEntries'):
                    // an older one must not take the peer's progress back.
                    self.next_index[peer_idx] =
                        self.next_index[peer_idx].max(reply.match_index + 1);
                    self.match_index[peer_idx] = self.match_index[peer_idx].max(reply.match_index);
                    acked = true;
                    if let Some(progress) = self.catch_up_progress.get_mut(&reply.peer_id) {
                        progress.update(reply.match_index);
                    }
                    tracing::debug!(
                        "Node {} (L) updated peer {} next_index to {}, match_index to {}",
                        self.id,
                        reply.peer_id,
                        self.next_index[peer_idx],
                        self.match_index[peer_idx]
                    );
                } else {
                    // The peer holds the leader's entries up to its commit
                    // index (the refusal's match_index).
                    self.match_index[peer_idx] = self.match_index[peer_idx].max(reply.match_index);
                    // Decrement next_index and retry. Below the first entry
                    // after the snapshot the peer needs the snapshot:
                    // next_index at the snapshot's last index sends it
                    // (replication_for).
                    if self.next_index[peer_idx] > self.last_included_index + 1 {
                        self.next_index[peer_idx] -= 1;
                        tracing::info!(
                            "Node {} (L) decremented peer {} next_index to {} due to AppendEntries failure",
                            self.id, reply.peer_id, self.next_index[peer_idx]
                        );
                    } else if self.last_included_index > 0 {
                        self.next_index[peer_idx] = self.last_included_index;
                        tracing::info!(
                            "Node {} (L) peer {} lacks the entry at the snapshot point {}: sending the snapshot",
                            self.id, reply.peer_id, self.last_included_index
                        );
                    }
                    // Never below what the peer is known to hold.
                    self.next_index[peer_idx] =
                        self.next_index[peer_idx].max(self.match_index[peer_idx] + 1);
                }
            } else {
                tracing::warn!(
                    "Node {} (L) received AppendEntriesResponse from unknown peer {}",
                    self.id,
                    reply.peer_id
                );
            }
            AppendReplyOutcome::Recorded { acked }
        } else {
            if reply.term > self.current_term {
                tracing::info!(
                    "Node {} (L) received higher term {} in AppendEntriesResponse",
                    self.id,
                    reply.term
                );
                self.step_down(store, reply.term, None);
                self.current_leader = None;
                self.current_leader_address = None;
            }
            AppendReplyOutcome::Ignored
        }
    }

    /// Check-quorum: a leader that heard no reply of its term, successful
    /// or not, from a majority of its configuration (of both halves of a
    /// joint one) within an election timeout steps down. Followers that
    /// still get its AppendEntries but whose replies are lost would
    /// otherwise ignore every other candidate (handle_request_vote's
    /// recent leader) while it commits nothing. `heard`: the members it
    /// heard from in that time (the driver keeps the times). Returns whether
    /// it stepped down.
    pub fn check_quorum<S: RaftStore + ?Sized>(
        &mut self,
        heard: &HashSet<usize>,
        store: &S,
    ) -> bool {
        if self.role != Role::Leader {
            return false;
        }
        let mut acks = heard.clone();
        acks.insert(self.id);
        if self.cluster_config.has_joint_majority(&acks) {
            return false;
        }
        tracing::warn!(
            "Node {} (L) heard from {:?} only, not a majority: stepping down in term {}",
            self.id,
            heard,
            self.current_term
        );
        self.step_down(store, self.current_term, None);
        self.current_leader = None;
        self.current_leader_address = None;
        true
    }

    /// The leader commits the highest index stored on a majority (of both
    /// configurations during joint consensus) if its entry is of the
    /// current term. Returns whether the commit index moved.
    pub fn advance_commit(&mut self) -> bool {
        // Build a map of server_id -> match_index
        let mut server_match_indices = HashMap::new();
        server_match_indices.insert(self.id, self.last_log_index());

        let all_members = self.cluster_config.all_members();
        // Build the correct mapping from server_id to match_index
        for (server_id, addr) in all_members.iter() {
            if *server_id != self.id {
                // Find this server's index in self.peers
                if let Some(peer_idx) = self.peers.iter().position(|p| p == addr) {
                    if peer_idx < self.match_index.len() {
                        server_match_indices.insert(*server_id, self.match_index[peer_idx]);
                    }
                }
            }
        }

        // Find the highest index that has a joint majority
        let mut candidate_indices: Vec<usize> = server_match_indices.values().copied().collect();
        candidate_indices.sort_unstable();
        candidate_indices.reverse();

        let mut majority_match_index = self.commit_index;
        for &candidate_index in &candidate_indices {
            let mut acks = HashSet::new();
            for (server_id, match_idx) in &server_match_indices {
                if *match_idx >= candidate_index {
                    acks.insert(*server_id);
                }
            }
            if self.cluster_config.has_joint_majority(&acks) {
                majority_match_index = candidate_index;
                break;
            }
        }

        if majority_match_index > self.commit_index {
            // Only commit if the entry is from the current term
            let log_index_relative = majority_match_index - self.last_included_index;
            if log_index_relative < self.log.len()
                && self.log[log_index_relative].term == self.current_term
            {
                tracing::info!(
                    "Node {} (L) advancing commit_index to {}",
                    self.id,
                    majority_match_index
                );
                self.commit_index = majority_match_index;
                return true;
            }
        }
        false
    }

    /// TimeoutNow from the leader of this node's term (a leadership
    /// transfer): becomes a candidate of the next term at once, and returns
    /// the RequestVote to send, marked as a transfer. Refused, changing
    /// nothing, unless the sender is another voter of this node's
    /// configuration, the term is this node's, this node is a voter, and it
    /// is not the leader.
    pub fn handle_timeout_now<S: RaftStore + ?Sized>(
        &mut self,
        args: &TimeoutNowArgs,
        store: &S,
    ) -> (TimeoutNowReply, Option<RequestVoteArgs>) {
        tracing::info!(
            "Node {} received TimeoutNow from {} in term {}",
            self.id,
            args.sender_id,
            args.term
        );
        let from_voter = args.sender_id != self.id
            && self
                .cluster_config
                .all_members()
                .contains_key(&args.sender_id);
        if !from_voter
            || args.term != self.current_term
            || !self.is_voter()
            || self.role == Role::Leader
        {
            tracing::warn!(
                "Node {} refusing TimeoutNow from {} in term {} (term {}, role {:?})",
                self.id,
                args.sender_id,
                args.term,
                self.current_term,
                self.role
            );
            let reply = TimeoutNowReply {
                term: self.current_term,
                success: false,
            };
            return (reply, None);
        }
        let vote = self.campaign(store, true);
        let reply = TimeoutNowReply {
            term: self.current_term,
            success: true,
        };
        (reply, Some(vote))
    }

    /// Rebuilds the peers (the other members and the non-voting members)
    /// after the configuration or the non-voting members changed. A peer
    /// keeps its replication progress; a new one starts after the last entry.
    pub fn update_peer_tracking(&mut self) {
        let mut members: Vec<(usize, String)> = self
            .cluster_config
            .all_members()
            .into_iter()
            .chain(self.non_voting_members.clone())
            .filter(|(id, _)| *id != self.id)
            .collect();
        members.sort();
        members.dedup_by(|a, b| a.1 == b.1);

        // The tracking arrays are indexed by peer position.
        let old: HashMap<String, (usize, usize)> = self
            .peers
            .iter()
            .enumerate()
            .filter(|(i, _)| *i < self.next_index.len() && *i < self.match_index.len())
            .map(|(i, addr)| (addr.clone(), (self.next_index[i], self.match_index[i])))
            .collect();
        // A new peer starts after the last entry and is known to hold
        // nothing, so its refusals can take next_index down to the
        // snapshot.
        let default_next = self.last_log_index() + 1;
        self.peers = members.into_iter().map(|(_, addr)| addr).collect();
        self.next_index = self
            .peers
            .iter()
            .map(|a| old.get(a).map_or(default_next, |v| v.0))
            .collect();
        self.match_index = self
            .peers
            .iter()
            .map(|a| old.get(a).map_or(0, |v| v.1))
            .collect();

        tracing::info!(
            "Updated peer tracking: {} peers, config version {}",
            self.peers.len(),
            self.cluster_config.version()
        );
    }

    /// Appends a configuration entry of this leader's term; returns its
    /// index. The only voter of the new configuration commits it at once.
    fn append_membership<S: RaftStore + ?Sized>(
        &mut self,
        cmd: MembershipCommand,
        store: &S,
    ) -> usize {
        let entry = LogEntry {
            term: self.current_term,
            command: Command::Membership(cmd),
        };
        self.log.push(entry);
        let index = self.last_log_index();
        save_log_entries(store, &[(index, &self.log[self.log.len() - 1])], 0..0);
        self.refresh_config();
        self.advance_commit();
        index
    }

    /// A membership change starts only once the last one is committed: two
    /// configurations in a row that are both uncommitted need not share a
    /// majority with the one before.
    fn check_config_committed(&self) -> Result<(), String> {
        if self.config_index() > self.commit_index {
            return Err("The last configuration change is not committed yet".to_string());
        }
        Ok(())
    }

    /// A leader starts adding servers: they join as non-voting members and
    /// are promoted once caught up (`promote_if_caught_up`).
    pub fn begin_add(&mut self, servers: HashMap<usize, String>, now: u64) -> Result<(), String> {
        if self.role != Role::Leader {
            return Err("Not the leader".to_string());
        }
        if !matches!(self.config_change_state, ConfigChangeState::None) {
            return Err("Configuration change already in progress".to_string());
        }
        if servers.is_empty() {
            return Err("No servers to add".to_string());
        }
        self.check_config_committed()?;
        let current_members = self.cluster_config.all_members();
        if let Some(id) = servers.keys().find(|id| current_members.contains_key(id)) {
            return Err(format!("Server {} already exists", id));
        }

        tracing::info!("Starting add servers: {:?}", servers);
        self.config_change_state = ConfigChangeState::AddingServers {
            servers: servers
                .iter()
                .map(|(id, addr)| (*id, (addr.clone(), CatchUpProgress::new(now))))
                .collect(),
            started_at: now,
        };
        for server_id in servers.keys() {
            self.catch_up_progress
                .insert(*server_id, CatchUpProgress::new(now));
        }
        self.non_voting_members.extend(servers);
        self.update_peer_tracking();
        Ok(())
    }

    /// The servers being added did not catch up in time: drops them, so that
    /// other membership changes are not blocked forever. Returns their ids.
    pub fn abandon_add(&mut self) -> Vec<usize> {
        if !matches!(
            self.config_change_state,
            ConfigChangeState::AddingServers { .. }
        ) {
            return vec![];
        }
        let ids: Vec<usize> = self.non_voting_members.keys().copied().collect();
        tracing::warn!("Abandoning add of {:?}: not caught up in time", ids);
        self.non_voting_members.clear();
        self.catch_up_progress.clear();
        self.config_change_state = ConfigChangeState::None;
        self.update_peer_tracking();
        ids
    }

    /// Once every server being added has caught up, appends C-old,new with
    /// them as members. Returns whether it did.
    pub fn promote_if_caught_up<S: RaftStore + ?Sized>(&mut self, store: &S) -> Result<bool> {
        let ConfigChangeState::AddingServers { servers, .. } = &self.config_change_state else {
            return Ok(false);
        };
        let caught_up = servers.keys().all(|id| {
            self.catch_up_progress
                .get(id)
                .is_some_and(|p| p.is_caught_up_after(self.commit_index, self.catch_up_rounds))
        });
        if !caught_up {
            return Ok(false);
        }
        let servers_to_promote: HashMap<usize, String> = servers
            .iter()
            .map(|(id, (addr, _))| (*id, addr.clone()))
            .collect();
        let old_members = match &self.cluster_config {
            ClusterConfiguration::Simple { members, .. } => members.clone(),
            _ => {
                return Err(anyhow::anyhow!(
                    "Cannot promote: already in joint consensus"
                ))
            }
        };
        let mut new_members = old_members.clone();
        new_members.extend(servers_to_promote);
        let new_members_ids: HashSet<usize> = new_members.keys().copied().collect();
        let version = self.cluster_config.version() + 1;
        let joint_index = self.append_membership(
            MembershipCommand::BeginJointConsensus {
                old_members,
                new_members: new_members.clone(),
                version,
            },
            store,
        );
        self.config_change_state = ConfigChangeState::InJointConsensus {
            joint_config_index: joint_index,
            target_config: new_members,
        };
        // They are members now.
        self.catch_up_progress.clear();
        self.non_voting_members
            .retain(|id, _| !new_members_ids.contains(id));
        tracing::info!(
            "Promoted non-voting members, entered joint consensus at index {}",
            joint_index
        );
        Ok(true)
    }

    /// A leader starts removing servers: appends C-old,new without them.
    pub fn begin_remove<S: RaftStore + ?Sized>(
        &mut self,
        server_ids: &[usize],
        store: &S,
    ) -> Result<(), String> {
        if self.role != Role::Leader {
            return Err("Not the leader".to_string());
        }
        if !matches!(self.config_change_state, ConfigChangeState::None) {
            return Err("Configuration change already in progress".to_string());
        }
        if server_ids.is_empty() {
            return Err("No servers to remove".to_string());
        }
        self.check_config_committed()?;
        let old_members = match &self.cluster_config {
            ClusterConfiguration::Simple { members, .. } => members.clone(),
            ClusterConfiguration::Joint { .. } => {
                return Err("Cannot remove servers during joint consensus".to_string());
            }
        };
        if let Some(unknown) = server_ids.iter().find(|id| !old_members.contains_key(id)) {
            return Err(format!("Server {} is not a member", unknown));
        }
        if old_members.len() <= server_ids.len() {
            return Err("Cannot remove all servers".to_string());
        }

        // Removing the leader itself needs no transfer: it runs the joint
        // consensus and steps down once C-new is applied (apply_membership),
        // after which the remaining servers elect a leader.
        let mut new_members = old_members.clone();
        for server_id in server_ids {
            new_members.remove(server_id);
        }
        let version = self.cluster_config.version() + 1;
        let joint_index = self.append_membership(
            MembershipCommand::BeginJointConsensus {
                old_members,
                new_members: new_members.clone(),
                version,
            },
            store,
        );
        self.config_change_state = ConfigChangeState::InJointConsensus {
            joint_config_index: joint_index,
            target_config: new_members,
        };
        tracing::info!(
            "Appended C-old,new at index {}, version {}",
            joint_index,
            version
        );
        Ok(())
    }

    /// Once C-old,new is committed, a leader appends C-new (once).
    pub fn finalize_if_committed<S: RaftStore + ?Sized>(&mut self, store: &S) -> Result<()> {
        let ConfigChangeState::InJointConsensus {
            joint_config_index,
            target_config,
        } = &self.config_change_state
        else {
            return Ok(());
        };
        if self.finalize_appended || self.commit_index < *joint_config_index {
            return Ok(());
        }
        tracing::info!(
            "C-old,new committed at index {}, finalizing to C-new",
            joint_config_index
        );
        let cmd = MembershipCommand::FinalizeConfiguration {
            new_members: target_config.clone(),
            version: self.cluster_config.version() + 1,
        };
        let index = self.append_membership(cmd, store);
        self.finalize_appended = true;
        tracing::info!("Appended C-new at index {}", index);
        Ok(())
    }

    /// Applies the committed configuration entry at `index`. The
    /// configuration took effect when the entry was stored; the C-new of
    /// this leader's change ends the change, and a leader that is not in it
    /// steps down (Raft dissertation 4.2.2): the remaining servers elect a
    /// new leader. An earlier C-new, applied after its commit let a new
    /// change start, does not end that change.
    pub fn apply_membership<S: RaftStore + ?Sized>(
        &mut self,
        cmd: &MembershipCommand,
        index: usize,
        store: &S,
    ) {
        let MembershipCommand::FinalizeConfiguration { new_members, .. } = cmd else {
            return;
        };
        tracing::info!("Configuration {:?} committed", new_members);
        if let ConfigChangeState::InJointConsensus {
            joint_config_index, ..
        } = self.config_change_state
        {
            if index > joint_config_index {
                self.config_change_state = ConfigChangeState::None;
                self.finalize_appended = false;
            }
        }
        if !new_members.contains_key(&self.id) && self.role == Role::Leader {
            tracing::info!("Node {} removed from the cluster, stepping down", self.id);
            self.step_down(store, self.current_term, None);
            self.current_leader = None;
            self.current_leader_address = None;
        }
    }

    /// Compacts the log up to `index` (applied) into a snapshot whose state
    /// machine is `data`.
    pub fn compact<S: RaftStore + ?Sized>(
        &mut self,
        index: usize,
        data: &[u8],
        store: &S,
    ) -> Result<()> {
        if index <= self.last_included_index || index > self.last_log_index() {
            return Err(anyhow::anyhow!(
                "Cannot compact to {}: the log holds {} to {}",
                index,
                self.last_included_index,
                self.last_log_index()
            ));
        }
        let term = self.log[index - self.last_included_index].term;
        // The configuration as of `index`, which entries after it do not
        // change.
        let config = self.config_at(index);
        let meta = SnapshotMeta {
            last_included_index: index,
            last_included_term: term,
            config: config.clone(),
        };
        let replaced = (self.last_included_index + 1)..=index;
        save_snapshot(&meta, replaced, |meta, replaced| {
            store.save_compaction(meta, data, replaced)
        });

        let new_log_start = index - self.last_included_index + 1;
        let rest = self.log[new_log_start..].to_vec();
        self.last_included_term = term;
        self.log = vec![LogEntry {
            term,
            command: Command::NoOp,
        }];
        self.log.extend(rest);
        self.last_included_index = index;
        self.snapshot_config = config;
        tracing::info!(
            "Node {} created snapshot at index {}",
            self.id,
            self.last_included_index
        );
        Ok(())
    }

    /// The InstallSnapshot a leader sends a peer whose next entry it has
    /// compacted (`Replication::Snapshot`): its stored snapshot, the state
    /// machine as of last_included_index. The live state machine would not
    /// do: it holds the entries applied since, which the peer would then
    /// apply a second time.
    pub fn snapshot_args<S: RaftStore + ?Sized>(&self, store: &S) -> Result<InstallSnapshotArgs> {
        let meta =
            load_snapshot_meta(store)?.ok_or_else(|| anyhow::anyhow!("No snapshot stored"))?;
        let data = store
            .read_snapshot()
            .context("Failed to read the snapshot")?
            .ok_or_else(|| anyhow::anyhow!("No snapshot stored"))?;
        Ok(InstallSnapshotArgs {
            term: self.current_term,
            leader_id: self.id,
            last_included_index: meta.last_included_index,
            last_included_term: meta.last_included_term,
            config: meta.config,
            data,
            read_round: self.read_round,
        })
    }

    /// InstallSnapshot: a request of a term not below this node's makes it a
    /// follower of the term, and a snapshot newer than its own replaces the
    /// entries it covers. If this node holds the snapshot's last entry, the
    /// entries after it are kept (they may be committed: the leader can
    /// send a snapshot to a peer that has acknowledged more, after a stale
    /// refusal lowered its next_index); otherwise the log is discarded. Its
    /// configuration is then that of the entries kept, or the snapshot's.
    /// `applied` is this node's applied index. Returns the reply, and
    /// whether the node's state machine must be replaced by the snapshot's
    /// (the driver restores it, and its applied index is then the
    /// snapshot's last index); a node that applied past the snapshot keeps
    /// its state machine and only compacts its log.
    pub fn handle_install_snapshot<S: RaftStore + ?Sized>(
        &mut self,
        args: &InstallSnapshotArgs,
        applied: usize,
        store: &S,
    ) -> Result<(InstallSnapshotReply, bool)> {
        let mut restore = false;
        if args.term >= self.current_term {
            self.step_down(store, args.term, None);
            self.current_leader = Some(args.leader_id);
            if args.last_included_index > self.last_included_index {
                let index = args.last_included_index;
                tracing::info!(
                    "Node {} (F) installing snapshot from leader {} at index {}",
                    self.id,
                    args.leader_id,
                    index
                );
                let holds = index <= self.last_log_index()
                    && self.log[index - self.last_included_index].term == args.last_included_term;
                let meta = SnapshotMeta {
                    last_included_index: index,
                    last_included_term: args.last_included_term,
                    config: args.config.clone(),
                };
                let (replaced, rest) = if holds {
                    (
                        (self.last_included_index + 1)..=index,
                        self.log[(index - self.last_included_index + 1)..].to_vec(),
                    )
                } else {
                    (
                        (self.last_included_index + 1)..=self.last_log_index(),
                        vec![],
                    )
                };
                save_snapshot(&meta, replaced, |meta, replaced| {
                    store.save_install(meta, &args.data, replaced)
                });
                self.last_included_index = index;
                self.last_included_term = args.last_included_term;
                self.log = vec![LogEntry {
                    term: self.last_included_term,
                    command: Command::NoOp,
                }];
                self.log.extend(rest);
                self.snapshot_config = args.config.clone();
                self.refresh_config();
                if !(holds && applied >= index) {
                    restore = true;
                    self.commit_index = self.commit_index.max(index);
                }
            } else {
                tracing::info!(
                    "Node {} (F) rejecting snapshot from leader {} at index {} (current snapshot index {} is newer or same)",
                    self.id, args.leader_id, args.last_included_index, self.last_included_index
                );
            }
        } else {
            tracing::info!(
                "Node {} (F) rejecting InstallSnapshot from leader {} (term {} < current term {})",
                self.id,
                args.leader_id,
                args.term,
                self.current_term
            );
        }
        Ok((
            InstallSnapshotReply {
                term: self.current_term,
                last_included_index: self.last_included_index,
                peer_id: self.id,
                read_round: args.read_round,
            },
            restore,
        ))
    }

    /// A reply to this leader's InstallSnapshot: the peer holds everything
    /// up to the snapshot. Returns whether it was recorded (the peer is
    /// known and the reply of this leader's term), which acks reads.
    pub fn handle_install_snapshot_reply<S: RaftStore + ?Sized>(
        &mut self,
        reply: &InstallSnapshotReply,
        store: &S,
    ) -> bool {
        if self.role == Role::Leader && reply.term == self.current_term {
            if let Some(peer_idx) = self.peer_index(reply.peer_id) {
                // As in handle_append_reply: a crossed reply does not take
                // the peer back.
                self.next_index[peer_idx] =
                    self.next_index[peer_idx].max(reply.last_included_index + 1);
                self.match_index[peer_idx] =
                    self.match_index[peer_idx].max(reply.last_included_index);
                tracing::info!(
                    "Node {} (L) peer {} successfully installed snapshot at index {}",
                    self.id,
                    reply.peer_id,
                    reply.last_included_index
                );
                return true;
            }
        } else if reply.term > self.current_term {
            tracing::info!(
                "Node {} (L) received higher term {} in InstallSnapshotResponse",
                self.id,
                reply.term
            );
            self.step_down(store, reply.term, None);
            self.current_leader = None;
            self.current_leader_address = None;
        }
        false
    }
}

/// The term, vote, log, snapshot index and term, and the snapshot's
/// configuration (None without a snapshot) a node persists.
pub type PersistedState<C> = (
    u64,
    Option<usize>,
    Vec<LogEntry<C>>,
    usize,
    u64,
    Option<ClusterConfiguration>,
);

/// Loads the persisted term, vote, log and the start of the log. Any unreadable
/// entry is an error: defaulting a term or vote would break Raft safety (a node
/// could vote twice in a term), and dropping a log entry would lose committed
/// state.
pub fn load_raft_state<C: Entry, S: RaftStore + ?Sized>(db: &S) -> Result<PersistedState<C>> {
    let term = match db.get(b"term").context("Failed to read term")? {
        Some(val) => u64::from_be_bytes(
            val.as_slice()
                .try_into()
                .map_err(|_| anyhow::anyhow!("Corrupted term ({} bytes)", val.len()))?,
        ),
        None => 0,
    };
    let voted_for = match db.get(b"vote").context("Failed to read vote")? {
        Some(val) => {
            Some(usize::from_be_bytes(val.as_slice().try_into().map_err(
                |_| anyhow::anyhow!("Corrupted vote ({} bytes)", val.len()),
            )?))
        }
        None => None,
    };

    let (last_included_index, last_included_term, snapshot_config) = match load_snapshot_meta(db)? {
        Some(meta) => (
            meta.last_included_index,
            meta.last_included_term,
            Some(meta.config),
        ),
        None => (0, 0, None),
    };

    let mut log = vec![LogEntry {
        term: last_included_term,
        command: Command::NoOp,
    }];
    let mut index = last_included_index + 1;
    while let Some(val) = db
        .get(format!("log:{}", index).as_bytes())
        .with_context(|| format!("Failed to read log entry {}", index))?
    {
        log.push(
            serde_json::from_slice::<LogEntry<C>>(&val)
                .with_context(|| format!("Corrupted log entry {}", index))?,
        );
        index += 1;
    }

    Ok((
        term,
        voted_for,
        log,
        last_included_index,
        last_included_term,
        snapshot_config,
    ))
}

#[cfg(test)]
mod conformance;
#[cfg(test)]
mod pre_vote_conformance;
#[cfg(test)]
mod tests {
    use super::*;

    // The groups of these tests replicate a state machine of numbers.
    type Command = super::Command<u64>;
    type LogEntry = super::LogEntry<u64>;
    type AppendEntriesArgs = super::AppendEntriesArgs<u64>;
    type Replication = super::Replication<u64>;
    type RaftCore = super::RaftCore<u64>;

    #[test]
    fn test_load_state_rejects_unreadable_state() {
        let load = |key: &[u8], val: &[u8]| {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open_default(dir.path()).unwrap();
            db.put(b"term", 3u64.to_be_bytes()).unwrap();
            let entry = LogEntry {
                term: 3,
                command: Command::NoOp,
            };
            db.put(b"log:1", serde_json::to_vec(&entry).unwrap())
                .unwrap();
            db.put(key, val).unwrap();
            load_raft_state::<u64, _>(&db).map(|(term, _, log, _, _, _)| (term, log.len()))
        };
        assert_eq!(load(b"unrelated", b"x").unwrap(), (3, 2));
        assert!(load(b"term", b"bad").is_err(), "corrupt term");
        assert!(load(b"vote", b"bad").is_err(), "corrupt vote");
        assert!(load(b"log:2", b"{").is_err(), "corrupt log entry");
        assert!(
            load(b"snapshot_meta", b"[1,1]").is_err(),
            "snapshot without data"
        );
    }

    #[test]
    fn test_peer_index_finds_the_peer_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let persisted = load_raft_state::<u64, _>(&db).unwrap();
        // Node 1's id is a substring of node 12's address, which comes first.
        let members = HashMap::from([
            (3, "http://m3:1".to_string()),
            (12, "http://m12:1".to_string()),
            (1, "http://m1:1".to_string()),
        ]);
        let mut core = RaftCore::new(
            3,
            "http://m3:1".to_string(),
            persisted,
            ClusterConfiguration::Simple {
                members,
                version: 0,
            },
        );
        core.peers = vec!["http://m12:1".to_string(), "http://m1:1".to_string()];
        assert_eq!(core.peer_index(1), Some(1));
        assert_eq!(core.peer_index(12), Some(0));
        assert_eq!(core.peer_index(7), None);
        core.non_voting_members.insert(7, "http://m7:1".to_string());
        core.peers.push("http://m7:1".to_string());
        assert_eq!(core.peer_index(7), Some(2));
    }

    fn member(id: usize) -> (usize, String) {
        (id, format!("http://n{}", id))
    }

    /// Node 1 of nodes 1, 2 and 3, leader of term 1 with `entries` entries of
    /// the term, all committed and stored.
    fn leader_with_entries(db: &DB, entries: usize) -> RaftCore {
        let mut log = vec![LogEntry {
            term: 0,
            command: Command::NoOp,
        }];
        for index in 1..=entries {
            let entry = LogEntry {
                term: 1,
                command: Command::NoOp,
            };
            save_log_entries(db, &[(index, &entry)], 0..0);
            log.push(entry);
        }
        let mut core = RaftCore::new(
            1,
            member(1).1,
            (1, Some(1), log, 0, 0, None),
            ClusterConfiguration::Simple {
                members: HashMap::from([member(1), member(2), member(3)]),
                version: 0,
            },
        );
        core.role = Role::Leader;
        core.commit_index = entries;
        core
    }

    #[test]
    fn test_snapshot_sent_is_the_stored_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = leader_with_entries(&db, 3);
        core.compact(2, b"state at 2", &db).unwrap();
        let args = core.snapshot_args(&db).unwrap();
        assert_eq!(
            (args.last_included_index, args.data),
            (2, b"state at 2".to_vec())
        );
    }

    #[test]
    fn test_a_restarted_node_replicates_to_its_configuration() {
        // Node 4 was added: node 1 restarts with C-new in its log, and its
        // command-line members are the initial ones.
        let entry = |command| LogEntry { term: 1, command };
        let log = vec![
            entry(Command::NoOp),
            entry(Command::Membership(
                MembershipCommand::FinalizeConfiguration {
                    new_members: HashMap::from([member(1), member(2), member(3), member(4)]),
                    version: 2,
                },
            )),
        ];
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let core = RaftCore::new(1, member(1).1, (1, None, log, 0, 0, None), initial);
        assert_eq!(core.peers, vec![member(2).1, member(3).1, member(4).1]);
        assert_eq!(core.next_index, vec![2; 3]);
    }

    #[test]
    fn test_a_peer_behind_the_snapshot_gets_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = leader_with_entries(&db, 3);
        core.compact(3, b"state at 3", &db).unwrap();
        // A peer elected leader in a later term starts every peer after its
        // last entry; peer 2 has nothing.
        core.next_index = vec![4, 4];
        let refuse = AppendEntriesReply {
            term: 1,
            success: false,
            match_index: 0,
            peer_id: 2,
            read_round: 0,
        };
        core.handle_append_reply(&refuse, &db);
        assert!(matches!(core.replication_for(0), Replication::Snapshot));
    }

    /// A node with a snapshot at 3 is elected; peer 2 holds nothing. Its
    /// refusals take next_index down to the snapshot, which is sent. With
    /// match_index starting at the leader's snapshot, next_index stayed
    /// above it and the peer was refused for ever.
    #[test]
    fn test_a_new_leader_sends_its_snapshot_to_a_peer_behind_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = leader_with_entries(&db, 3);
        core.compact(3, b"state at 3", &db).unwrap();
        core.role = Role::Candidate;
        core.current_term = 2;
        core.become_leader(&db);
        let to_2 = core.peer_index(2).unwrap();
        assert_eq!(core.match_index[to_2], 0);
        let refuse = AppendEntriesReply {
            term: 2,
            success: false,
            match_index: 0,
            peer_id: 2,
            read_round: 0,
        };
        for _ in 0..3 {
            core.handle_append_reply(&refuse, &db);
        }
        assert!(
            matches!(core.replication_for(to_2), Replication::Snapshot),
            "next_index {} never reaches the snapshot at 3",
            core.next_index[to_2]
        );
    }

    /// A server added to a leader with a snapshot at 3 holds nothing: its
    /// refusals take next_index down to the snapshot, which is sent. With
    /// a new peer's match_index at the snapshot it was refused for ever.
    #[test]
    fn test_a_server_added_after_a_snapshot_gets_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = leader_with_entries(&db, 3);
        core.compact(3, b"state at 3", &db).unwrap();
        core.non_voting_members.insert(4, member(4).1);
        core.update_peer_tracking();
        let to_4 = core.peer_index(4).unwrap();
        assert_eq!(core.match_index[to_4], 0);
        let refuse = AppendEntriesReply {
            term: 1,
            success: false,
            match_index: 0,
            peer_id: 4,
            read_round: 0,
        };
        for _ in 0..3 {
            core.handle_append_reply(&refuse, &db);
        }
        assert!(
            matches!(core.replication_for(to_4), Replication::Snapshot),
            "next_index {} never reaches the snapshot at 3",
            core.next_index[to_4]
        );
    }

    /// An InstallSnapshot of leader 2 in term 2 at `index` of `term`, of the
    /// configuration of nodes 1 and 2.
    fn snapshot_of_two(index: usize, term: u64) -> InstallSnapshotArgs {
        InstallSnapshotArgs {
            term: 2,
            leader_id: 2,
            last_included_index: index,
            last_included_term: term,
            config: ClusterConfiguration::Simple {
                members: HashMap::from([member(1), member(2)]),
                version: 2,
            },
            data: vec![],
            read_round: 0,
        }
    }

    #[test]
    fn test_installed_snapshot_brings_its_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = leader_with_entries(&db, 1);
        let (_, restore) = core
            .handle_install_snapshot(&snapshot_of_two(3, 2), 1, &db)
            .unwrap();
        assert!(restore);
        assert_eq!(core.cluster_config.all_members().len(), 2);
        assert_eq!(core.peers, vec![member(2).1]);
        // Stored with the snapshot: a restart takes it, not the initial members.
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let restarted = boot_core(1, &db, &initial);
        assert_eq!(restarted.cluster_config.all_members().len(), 2, "stored");
    }

    #[test]
    fn test_snapshot_keeps_the_entries_after_its_last_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        // Node 1 holds entries 1 to 3 of term 1 and applied them; a stale
        // refusal made the leader send it a snapshot at 2.
        let mut core = leader_with_entries(&db, 3);
        let (_, restore) = core
            .handle_install_snapshot(&snapshot_of_two(2, 1), 3, &db)
            .unwrap();
        assert!(!restore, "the state machine is ahead of the snapshot");
        assert_eq!((core.last_log_index(), core.commit_index), (3, 3));
        let (_, _, log, snapshot_index, _, _) = load_raft_state::<u64, _>(&db).unwrap();
        assert_eq!((snapshot_index, log.len()), (2, 2), "entry 3 stored");
    }

    /// The review's case: a deposed leader of term 1 left entries 5 to 7
    /// on this follower only; the leader of term 2 committed other entries
    /// 5 and 6. Its heartbeat (prev 4, no entries, commit 6) arrives before
    /// the AppendEntries that replaces 5 to 7: it covers entries up to 4
    /// only, so the follower must not commit its own 5 and 6.
    #[test]
    fn test_a_heartbeat_commits_only_the_entries_it_covers() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut follower = leader_with_entries(&db, 7);
        follower.role = Role::Follower;
        follower.commit_index = 4;
        let heartbeat = AppendEntriesArgs {
            term: 2,
            leader_id: 2,
            prev_log_index: 4,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 6,
            leader_address: member(2).1,
            read_round: 0,
        };
        let reply = follower.handle_append_entries(&heartbeat, &db).unwrap();
        assert!(reply.success);
        assert_eq!(
            follower.commit_index, 4,
            "committed a deposed leader's entries"
        );
        // A request that covers entries the follower already has, but
        // fewer than it committed, leaves the commit index.
        follower.commit_index = 4;
        let older = AppendEntriesArgs {
            prev_log_index: 2,
            ..heartbeat
        };
        follower.handle_append_entries(&older, &db).unwrap();
        assert_eq!(follower.commit_index, 4, "the commit index went back");
    }

    /// The audit's case: a follower with a snapshot at 3 refuses two
    /// requests of one prev (a heartbeat and an AppendEntries, crossed),
    /// and the leader, which has no snapshot, takes nextIndex down to 1.
    /// Its refusals carry its commit index, and nextIndex never goes below
    /// it again; on the code before it stayed at 1, refused for ever.
    #[test]
    fn test_a_refusal_keeps_next_index_above_the_followers_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut follower = leader_with_entries(&db, 5);
        follower.role = Role::Follower;
        follower.commit_index = 3;
        follower.last_included_index = 3;
        follower.last_included_term = 1;
        follower.log.drain(1..4);
        let refused = follower
            .handle_append_entries(
                &AppendEntriesArgs {
                    term: 1,
                    leader_id: 2,
                    prev_log_index: 1,
                    prev_log_term: 1,
                    entries: vec![],
                    leader_commit: 3,
                    leader_address: member(2).1,
                    read_round: 0,
                },
                &db,
            )
            .unwrap();
        assert!(!refused.success);
        assert_eq!(refused.match_index, 3, "the follower's commit index");

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut leader = leader_with_entries(&db, 5);
        let to_2 = leader.peer_index(2).unwrap();
        leader.next_index[to_2] = 2;
        leader.match_index[to_2] = 0;
        let reply = AppendEntriesReply {
            term: 1,
            success: false,
            match_index: 3,
            peer_id: 2,
            read_round: 0,
        };
        leader.handle_append_reply(&reply, &db);
        leader.handle_append_reply(&reply, &db);
        assert_eq!(leader.match_index[to_2], 3);
        assert_eq!(
            leader.next_index[to_2], 4,
            "stuck below the follower's snapshot"
        );
    }

    /// A heartbeat's reply (match 2) that arrives after the reply to the
    /// AppendEntries sent before it (match 5) does not take the peer back.
    #[test]
    fn test_a_crossed_reply_does_not_lower_a_peers_progress() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut leader = leader_with_entries(&db, 5);
        leader.next_index = vec![6; leader.peers.len()];
        leader.match_index = vec![0; leader.peers.len()];
        let to_2 = leader.peer_index(2).unwrap();
        let reply = |match_index| AppendEntriesReply {
            term: 1,
            success: true,
            match_index,
            peer_id: 2,
            read_round: 0,
        };
        leader.handle_append_reply(&reply(5), &db);
        leader.handle_append_reply(&reply(2), &db);
        assert_eq!(leader.match_index[to_2], 5);
        assert_eq!(leader.next_index[to_2], 6);
    }

    /// Likewise for an InstallSnapshot reply that crossed a later
    /// AppendEntries reply.
    #[test]
    fn test_a_crossed_snapshot_reply_does_not_lower_a_peers_progress() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut leader = leader_with_entries(&db, 5);
        leader.next_index = vec![6; leader.peers.len()];
        leader.match_index = vec![0; leader.peers.len()];
        let to_2 = leader.peer_index(2).unwrap();
        leader.handle_append_reply(
            &AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 5,
                peer_id: 2,
                read_round: 0,
            },
            &db,
        );
        leader.handle_install_snapshot_reply(
            &InstallSnapshotReply {
                term: 1,
                last_included_index: 2,
                peer_id: 2,
                read_round: 0,
            },
            &db,
        );
        assert_eq!(leader.match_index[to_2], 5);
        assert_eq!(leader.next_index[to_2], 6);
    }

    #[test]
    fn test_snapshot_discards_every_stored_entry_it_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        // Entries 1 to 3 of term 1; the snapshot's entry 2 is of term 2.
        let mut core = leader_with_entries(&db, 3);
        core.handle_install_snapshot(&snapshot_of_two(2, 2), 0, &db)
            .unwrap();
        assert_eq!(core.last_log_index(), 2);
        let (_, _, log, snapshot_index, _, _) = load_raft_state::<u64, _>(&db).unwrap();
        assert_eq!((snapshot_index, log.len()), (2, 1), "entry 3 deleted");
    }

    /// A node of a cluster the test drives by hand: a driver's steps on a
    /// RaftCore, with messages delivered at once.
    struct Peer {
        core: RaftCore,
        db: DB,
        _dir: tempfile::TempDir,
        applied: usize,
        initial: ClusterConfiguration,
    }

    impl Peer {
        /// Node `id` starting with `initial` (its command-line members).
        fn new(id: usize, initial: &[usize]) -> std::cell::RefCell<Peer> {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open_default(dir.path()).unwrap();
            let initial = ClusterConfiguration::Simple {
                members: initial.iter().map(|&n| member(n)).collect(),
                version: 0,
            };
            let mut peer = Peer {
                core: boot_core(id, &db, &initial),
                db,
                _dir: dir,
                applied: 0,
                initial,
            };
            peer.core.catch_up_rounds = 1;
            std::cell::RefCell::new(peer)
        }

        /// A crash and restart from what the node stored.
        fn restart(&mut self) {
            self.core = boot_core(self.core.id, &self.db, &self.initial);
            self.core.catch_up_rounds = 1;
            self.applied = self.core.last_included_index;
        }

        /// Applies the configuration entries.
        fn apply(&mut self) {
            while self.applied < self.core.commit_index {
                self.applied += 1;
                let e = self.core.log[self.applied - self.core.last_included_index].clone();
                if let Command::Membership(cmd) = &e.command {
                    self.core.apply_membership(cmd, self.applied, &self.db);
                }
            }
        }

        fn remove(&mut self, id: usize) -> Result<(), String> {
            self.core.begin_remove(&[id], &self.db)
        }

        fn request(&mut self) {
            self.core.append_commands(vec![Command::NoOp], &self.db);
        }

        /// The leader's tick: promotes or finalizes a membership change.
        fn tick(&mut self) {
            self.core.promote_if_caught_up(&self.db).unwrap();
            self.core.finalize_if_committed(&self.db).unwrap();
        }
    }

    /// `candidate` times out and asks the nodes `asked` among its peers for
    /// their votes; returns whether it became leader.
    fn campaign(candidate: &std::cell::RefCell<Peer>, asked: &[&std::cell::RefCell<Peer>]) -> bool {
        let mut c = candidate.borrow_mut();
        let c = &mut *c;
        let args = c.core.start_election(&c.db).unwrap().unwrap();
        for v in asked {
            let mut v = v.borrow_mut();
            let v = &mut *v;
            if c.core.peer_index(v.core.id).is_none() {
                continue;
            }
            let reply = v.core.handle_request_vote(&args, false, &v.db).unwrap();
            c.core.handle_vote_reply(&reply, &c.db);
        }
        c.core.take_elected()
    }

    /// The leader sends `to` its entries until `to` accepts them, if `to` is
    /// one of its peers.
    fn replicate(leader: &std::cell::RefCell<Peer>, to: &std::cell::RefCell<Peer>) {
        let mut l = leader.borrow_mut();
        let l = &mut *l;
        let mut f = to.borrow_mut();
        let f = &mut *f;
        let Some(i) = l.core.peer_index(f.core.id) else {
            return; // not a peer of the leader
        };
        loop {
            let Replication::AppendEntries(args) = l.core.replication_for(i) else {
                panic!("entries to send")
            };
            let reply = f.core.handle_append_entries(&args, &f.db).unwrap();
            f.apply();
            l.core.handle_append_reply(&reply, &l.db);
            l.core.advance_commit();
            l.apply();
            if reply.success {
                break;
            }
        }
    }

    #[test]
    fn test_a_server_takes_the_configuration_in_its_log() {
        // Nodes 1, 2 and 3; node 2 leads term 1, adds node 4, then removes
        // node 1. Node 3 is cut off throughout.
        let n1 = Peer::new(1, &[1, 2, 3]);
        let n2 = Peer::new(2, &[1, 2, 3]);
        let n3 = Peer::new(3, &[1, 2, 3]);
        let n4 = Peer::new(4, &[1, 2, 3, 4]);
        assert!(campaign(&n2, &[&n1]));
        replicate(&n2, &n1);
        n2.borrow_mut()
            .core
            .begin_add(HashMap::from([member(4)]), 0)
            .unwrap();
        replicate(&n2, &n4);
        for _ in 0..2 {
            // C-old,new then C-new, each committed by nodes 1, 2 and 4.
            n2.borrow_mut().tick();
            replicate(&n2, &n1);
            replicate(&n2, &n4);
        }
        n2.borrow_mut().remove(1).unwrap();
        for _ in 0..2 {
            n2.borrow_mut().tick();
            replicate(&n2, &n1);
            replicate(&n2, &n4);
        }
        assert_eq!(n2.borrow().core.commit_index, 5);
        assert_eq!(n2.borrow().core.cluster_config.all_members().len(), 3);

        // Node 2 restarts (its commit index starts over at 0) and wins term
        // 2 with node 4. Before it commits anything, it gives node 3 its log:
        // node 3 stores every configuration entry and commits none.
        n2.borrow_mut().restart();
        assert!(campaign(&n2, &[&n4]));
        replicate(&n2, &n3);
        assert_eq!(n3.borrow().core.commit_index, 0);
        // Node 2 then commits a request with node 4 (nodes 2, 3 and 4 are
        // the members).
        n2.borrow_mut().request();
        replicate(&n2, &n4);
        assert_eq!(n2.borrow().core.commit_index, 7);

        // Node 3 counts the members of the last configuration entry it
        // stores, not of the one it applied: nodes 2, 3 and 4, two of which
        // hold entry 7. Node 1, removed, would have voted for it.
        let won = campaign(&n3, &[&n1, &n2, &n4]);
        assert!(
            !won,
            "node 3 leads term 3 without entry 7, committed in term 2"
        );
    }

    #[test]
    fn test_a_new_leader_finishes_the_change_in_its_log_first() {
        // Node 1, leader of term 1, appends C-old,new removing node 3 and
        // gives it to node 2 only; node 2 wins term 2.
        let n1 = Peer::new(1, &[1, 2, 3]);
        let n2 = Peer::new(2, &[1, 2, 3]);
        let n3 = Peer::new(3, &[1, 2, 3]);
        assert!(campaign(&n1, &[&n2]));
        replicate(&n1, &n2);
        n1.borrow_mut().remove(3).unwrap();
        replicate(&n1, &n2);
        n2.borrow_mut().core.commit_index = 1;
        n2.borrow_mut().applied = 1;
        assert!(campaign(&n2, &[&n3, &n1]));
        // The change in its log is not done: another one would drop it.
        assert!(n2.borrow_mut().remove(1).is_err());
        // It appends C-new only once C-old,new is committed, with a version
        // after C-old,new's.
        n2.borrow_mut().tick();
        assert_eq!(
            n2.borrow().core.last_log_index(),
            3,
            "only the NoOp appended"
        );
        replicate(&n2, &n1);
        n2.borrow_mut().tick();
        let c = &n2.borrow().core;
        let Command::Membership(MembershipCommand::FinalizeConfiguration {
            new_members,
            version,
        }) = &c.log.last().unwrap().command
        else {
            panic!("C-new appended")
        };
        assert_eq!((new_members.len(), *version), (2, 2));
    }

    #[test]
    fn test_the_only_voter_commits_while_a_server_catches_up() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1)]),
            version: 0,
        };
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = boot_core(1, &db, &initial);
        assert!(core.start_election(&db).unwrap().is_none());
        assert_eq!(core.commit_index, 1, "the NoOp");
        core.begin_add(HashMap::from([member(2)]), 0).unwrap();
        assert!(!core.peers.is_empty(), "the server being added is a peer");
        let indices = core.append_commands(vec![Command::NoOp], &db);
        assert_eq!(core.commit_index, indices[0], "committed by the only voter");
    }

    #[test]
    fn test_a_change_waits_for_the_last_one_to_commit() {
        // Node 1 leads with C-new (nodes 1 and 2) appended and not committed.
        let entry = |command| LogEntry { term: 1, command };
        let log = vec![
            entry(Command::NoOp),
            entry(Command::NoOp),
            entry(Command::Membership(
                MembershipCommand::BeginJointConsensus {
                    old_members: HashMap::from([member(1), member(2), member(3)]),
                    new_members: HashMap::from([member(1), member(2)]),
                    version: 1,
                },
            )),
            entry(Command::Membership(
                MembershipCommand::FinalizeConfiguration {
                    new_members: HashMap::from([member(1), member(2)]),
                    version: 2,
                },
            )),
        ];
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = RaftCore::new(1, member(1).1, (1, Some(1), log, 0, 0, None), initial);
        core.role = Role::Leader;
        core.commit_index = 2;
        assert_eq!(core.cluster_config.version(), 2, "C-new counts at once");
        assert!(core.begin_remove(&[2], &db).is_err());
        assert!(core.begin_add(HashMap::from([member(4)]), 0).is_err());
        core.commit_index = 3;
        assert!(core.begin_add(HashMap::from([member(4)]), 0).is_ok());
    }

    #[test]
    fn test_a_late_c_new_does_not_end_the_next_change() {
        let entry = |command| LogEntry { term: 1, command };
        let three = HashMap::from([member(1), member(2), member(3)]);
        let two = HashMap::from([member(1), member(2)]);
        let c_new = MembershipCommand::FinalizeConfiguration {
            new_members: two.clone(),
            version: 2,
        };
        let log = vec![
            entry(Command::NoOp),
            entry(Command::Membership(
                MembershipCommand::BeginJointConsensus {
                    old_members: three.clone(),
                    new_members: two,
                    version: 1,
                },
            )),
            entry(Command::Membership(c_new.clone())),
        ];
        let initial = ClusterConfiguration::Simple {
            members: three,
            version: 0,
        };
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = RaftCore::new(1, member(1).1, (1, Some(1), log, 0, 0, None), initial);
        core.role = Role::Leader;
        // C-new is committed, so the next change may start, but the driver
        // has not applied it yet.
        core.commit_index = 2;
        core.begin_remove(&[2], &db).unwrap();
        core.apply_membership(&c_new, 2, &db);
        assert!(
            matches!(
                core.config_change_state,
                ConfigChangeState::InJointConsensus { .. }
            ),
            "the C-new of the last change ended the new one"
        );
    }

    #[test]
    fn test_a_server_to_be_added_does_not_campaign() {
        // As a node that is started to join a cluster.
        let initial = ClusterConfiguration::Simple {
            members: HashMap::new(),
            version: 0,
        };
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = boot_core(4, &db, &initial);
        assert!(!core.is_voter(), "not a voter before it is added");
        assert!(core.start_election(&db).is_err());

        // It stores the cluster's log, which has no configuration entry
        // naming it (the add was abandoned, or the leader changed).
        let reply = core
            .handle_append_entries(
                &AppendEntriesArgs {
                    term: 1,
                    leader_id: 1,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![LogEntry {
                        term: 1,
                        command: Command::NoOp,
                    }],
                    leader_commit: 1,
                    leader_address: member(1).1,
                    read_round: 0,
                },
                &db,
            )
            .unwrap();
        assert!(reply.success);
        assert!(!core.is_voter());
        assert!(core.start_election(&db).is_err());
        assert_eq!(core.current_term, 1, "it did not campaign");
    }

    #[test]
    fn test_timeout_now_comes_from_a_voter_of_the_term() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let log = vec![LogEntry {
            term: 0,
            command: Command::NoOp,
        }];
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = RaftCore::new(1, member(1).1, (2, None, log, 0, 0, None), initial);
        let refused = |core: &mut RaftCore, term, sender_id, why| {
            let (reply, vote) = core.handle_timeout_now(&TimeoutNowArgs { term, sender_id }, &db);
            assert!(!reply.success && vote.is_none(), "{}", why);
            assert_eq!(
                (core.current_term, core.role),
                (2, Role::Follower),
                "{}",
                why
            );
        };
        refused(&mut core, 2, 9, "a sender that is not a member");
        refused(&mut core, 2, 1, "the receiver itself");
        refused(&mut core, 1, 2, "an older term");
        refused(&mut core, 3, 2, "a newer term");
        core.role = Role::Leader;
        let (reply, _) = core.handle_timeout_now(
            &TimeoutNowArgs {
                term: 2,
                sender_id: 2,
            },
            &db,
        );
        assert!(!reply.success, "the leader");
        core.role = Role::Follower;

        let (reply, vote) = core.handle_timeout_now(
            &TimeoutNowArgs {
                term: 2,
                sender_id: 2,
            },
            &db,
        );
        assert!(reply.success);
        let vote = vote.expect("a RequestVote to send");
        assert!(vote.transfer);
        assert_eq!((vote.term, core.role), (3, Role::Candidate));
    }

    #[test]
    fn test_a_server_that_heard_from_a_leader_ignores_other_candidates() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let log = vec![LogEntry {
            term: 0,
            command: Command::NoOp,
        }];
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open_default(dir.path()).unwrap();
        let mut core = RaftCore::new(1, member(1).1, (2, None, log, 0, 0, None), initial);
        // A server removed from the configuration, which still counts
        // itself, campaigns in term 3 with an up-to-date log.
        let vote = |term, transfer| RequestVoteArgs {
            term,
            candidate_id: 4,
            last_log_index: 0,
            last_log_term: 0,
            transfer,
        };
        let reply = core
            .handle_request_vote(&vote(3, false), true, &db)
            .unwrap();
        assert!(!reply.vote_granted);
        assert_eq!(
            (reply.term, core.current_term, core.voted_for),
            (2, 2, None),
            "ignored: neither the term nor a vote"
        );

        let reply = core.handle_request_vote(&vote(3, true), true, &db).unwrap();
        assert!(reply.vote_granted, "a leadership transfer is answered");
        assert_eq!(core.current_term, 3);

        let reply = core
            .handle_request_vote(&vote(4, false), false, &db)
            .unwrap();
        assert!(reply.vote_granted, "without a recent leader, as before");
        assert_eq!(core.current_term, 4);
    }

    /// An asymmetric partition of nodes 1 (the leader), 2 and 3: 1 and 2 hear
    /// nothing from each other, and 1 hears nothing from 3, while 3 still gets
    /// 1's AppendEntries. 3 keeps hearing from a leader, so it ignores 2's
    /// RequestVote, and 1 commits nothing: only check-quorum, 1 stepping down
    /// for want of replies, lets 2 and 3 elect a leader.
    #[test]
    fn test_check_quorum_ends_an_asymmetric_partition() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let dbs: Vec<DB> = dirs
            .iter()
            .map(|d| DB::open_default(d.path()).unwrap())
            .collect();
        let mut nodes: Vec<RaftCore> = (1..=3)
            .map(|id| boot_core(id, &dbs[id - 1], &initial))
            .collect();
        // In milliseconds: the longest and shortest election timeouts.
        let (window, lease) = (3000, 1500);

        // 1 is elected with 3's vote.
        let vote = nodes[0].start_election(&dbs[0]).unwrap().unwrap();
        let reply = nodes[2].handle_request_vote(&vote, false, &dbs[2]).unwrap();
        nodes[0].handle_vote_reply(&reply, &dbs[0]);
        assert_eq!(nodes[0].role, Role::Leader);

        // For a while 1's AppendEntries reach 3 (3's replies are lost), so 3
        // heard from a leader recently and ignores 2.
        let mut last_contact = 0;
        let mut now = 0;
        let mut stepped_down = false;
        while now < 2 * window && !stepped_down {
            now += 100;
            let to_3 = nodes[0].peer_index(3).unwrap();
            if let Replication::AppendEntries(args) = nodes[0].replication_for(to_3) {
                nodes[2].handle_append_entries(&args, &dbs[2]).unwrap();
                last_contact = now;
            }
            let vote = nodes[1].start_election(&dbs[1]).unwrap().unwrap();
            let recent =
                now - last_contact < lease && nodes[2].current_term == nodes[0].current_term;
            let reply = nodes[2]
                .handle_request_vote(&vote, recent, &dbs[2])
                .unwrap();
            nodes[1].handle_vote_reply(&reply, &dbs[1]);
            assert_ne!(
                nodes[1].role,
                Role::Leader,
                "3 ignores 2 while 1 reaches it"
            );
            // No reply reaches 1.
            if now > window {
                stepped_down = nodes[0].check_quorum(&HashSet::new(), &dbs[0]);
            }
        }
        assert!(stepped_down, "1 heard from no majority: it steps down");

        // 1 sends nothing more. 3, whose log is the more up to date, times
        // out and 2, which hears from no leader, votes for it (once 3 has
        // learned 2's term from a first refusal).
        for _ in 0..2 {
            let vote = nodes[2].start_election(&dbs[2]).unwrap().unwrap();
            let reply = nodes[1].handle_request_vote(&vote, false, &dbs[1]).unwrap();
            nodes[2].handle_vote_reply(&reply, &dbs[2]);
        }
        assert_eq!(nodes[2].role, Role::Leader);
    }

    #[test]
    fn test_raft_writes_are_synced() {
        use rocksdb::statistics::Ticker;
        let dir = tempfile::tempdir().unwrap();
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        options.enable_statistics();
        let db = DB::open(&options, dir.path()).unwrap();
        let synced = || options.get_ticker_count(Ticker::WalFileSynced);
        let before = synced();
        save_term_and_vote(&db, 2, Some(1));
        assert_eq!(
            synced(),
            before + 1,
            "the WAL is synced before the write returns"
        );
        // A truncation deletes a key its appends write again.
        db.write_batch(
            vec![(b"log:2".to_vec(), b"x".to_vec())],
            vec![b"log:2".to_vec()],
        )
        .unwrap();
        assert!(db.get(b"log:2").unwrap().is_some(), "deletes come first");
    }

    /// A store that keeps every write apart, to check what each one holds.
    #[derive(Default)]
    struct WriteLog {
        keys: std::cell::RefCell<std::collections::BTreeMap<Vec<u8>, Vec<u8>>>,
        /// Per write: the keys it puts, then the keys it deletes.
        writes: std::cell::RefCell<Vec<(Vec<String>, Vec<String>)>>,
    }

    impl RaftStore for WriteLog {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            Ok(self.keys.borrow().get(key).cloned())
        }

        fn write_batch(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>, deletes: Vec<Vec<u8>>) -> Result<()> {
            let name = |k: &Vec<u8>| String::from_utf8(k.clone()).unwrap();
            self.writes.borrow_mut().push((
                pairs.iter().map(|(k, _)| name(k)).collect(),
                deletes.iter().map(name).collect(),
            ));
            let mut keys = self.keys.borrow_mut();
            for key in deletes {
                keys.remove(&key);
            }
            keys.extend(pairs);
            Ok(())
        }
    }

    impl WriteLog {
        fn take(&self) -> Vec<(Vec<String>, Vec<String>)> {
            std::mem::take(&mut *self.writes.borrow_mut())
        }
    }

    #[test]
    fn test_the_term_and_the_vote_are_one_write() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let log = vec![LogEntry {
            term: 0,
            command: Command::NoOp,
        }];
        let store = WriteLog::default();
        let mut core = RaftCore::new(1, member(1).1, (1, None, log, 0, 0, None), initial);
        let both = || vec![(vec!["term".to_string(), "vote".to_string()], vec![])];

        core.start_election(&store).unwrap();
        assert_eq!(store.take(), both(), "start_election");

        core.step_down(&store, 5, None);
        assert_eq!(
            store.take(),
            vec![(vec!["term".to_string()], vec!["vote".to_string()])],
            "step_down"
        );

        core.handle_timeout_now(
            &TimeoutNowArgs {
                term: 5,
                sender_id: 2,
            },
            &store,
        );
        assert_eq!(store.take(), both(), "handle_timeout_now");
    }

    #[test]
    fn test_a_truncation_and_its_appends_are_one_write() {
        let initial = ClusterConfiguration::Simple {
            members: HashMap::from([member(1), member(2), member(3)]),
            version: 0,
        };
        let entry = |term| LogEntry {
            term,
            command: Command::NoOp,
        };
        let log = vec![entry(0), entry(1), entry(1), entry(1)];
        let store = WriteLog::default();
        let mut core = RaftCore::new(1, member(1).1, (2, None, log, 0, 0, None), initial);
        let reply = core
            .handle_append_entries(
                &AppendEntriesArgs {
                    term: 2,
                    leader_id: 2,
                    prev_log_index: 1,
                    prev_log_term: 1,
                    entries: vec![entry(2)],
                    leader_commit: 0,
                    leader_address: member(2).1,
                    read_round: 0,
                },
                &store,
            )
            .unwrap();
        assert!(reply.success);
        assert_eq!(
            store.take(),
            vec![(
                vec!["log:2".to_string()],
                vec!["log:2".to_string(), "log:3".to_string()]
            )]
        );
        assert!(
            store.get(b"log:2").unwrap().is_some(),
            "deleted, then written"
        );
    }

    /// The start of node `id` from its store.
    fn boot_core(id: usize, db: &DB, initial: &ClusterConfiguration) -> RaftCore {
        let persisted = load_raft_state(db).unwrap();
        RaftCore::new(id, member(id).1, persisted, initial.clone())
    }
}
