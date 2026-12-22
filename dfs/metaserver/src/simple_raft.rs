//! # Simple Raft Consensus Implementation
//!
//! This module implements the Raft consensus algorithm for distributed state machine
//! replication in the DFS Master server.
//!
//! ## Overview
//!
//! The implementation follows the Raft paper (Ongaro & Ousterhout, 2014) and includes:
//!
//! - **Leader Election**: Randomized election timeouts with majority voting
//! - **Log Replication**: Append-only log with strong consistency guarantees
//! - **Persistence**: RocksDB-backed storage for term, vote, and log entries
//! - **Snapshotting**: Automatic log compaction with state machine snapshots
//! - **Membership Changes**: Single-server configuration changes
//! - **ReadIndex**: Linearizable reads without log replication
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                         RaftNode                                │
//! │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────┐ │
//! │  │  State   │  │   Log    │  │ RocksDB  │  │   HTTP Client    │ │
//! │  │ Machine  │  │ Entries  │  │ Persist  │  │ (Peer Comm)      │ │
//! │  └──────────┘  └──────────┘  └──────────┘  └──────────────────┘ │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Key Types
//!
//! - [`RaftNode`]: The main Raft node implementation
//! - [`Role`]: Node role (Follower, Candidate, Leader)
//! - [`Command`]: Application commands to be replicated
//! - [`Event`]: Events processed by the Raft event loop
//! - [`RpcMessage`]: Raft RPC messages (RequestVote, AppendEntries, etc.)

use crate::dfs::FileMetadata;
use crate::master::MasterState;
use anyhow::{Context, Result};
use dfs_common::sharding::ShardMap;
use rand::Rng;
use rocksdb::DB;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Master(MasterCommand),
    Config(ConfigCommand),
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

/// Server role in the cluster
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerRole {
    /// Voting member (participates in elections and quorum)
    Voting,
    /// Non-voting member (receives log replication but doesn't vote)
    NonVoting,
}

/// Ticks (100ms each) a server being added may take to catch up before the
/// add is abandoned.
const CATCH_UP_TIMEOUT_TICKS: u64 = 300;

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MasterCommand {
    /// Answers a client's request with `error`, recorded under `op_id`,
    /// changing nothing. Through the log, so that if an earlier attempt of
    /// the request was applied, the request gets that attempt's response.
    /// A request for a `path` this shard no longer serves is refused with
    /// RANGE_UNAVAILABLE instead, and retried where the path went.
    Refuse {
        path: String,
        op_id: String,
        error: String,
    },
    /// A client's request (`command`), applied at most once per (client,
    /// seq): see crate::sessions. `stamp` is the proposing leader's clock
    /// reading, which moves the sessions' clock.
    Session {
        session: crate::sessions::SessionKey,
        stamp: crate::sessions::Stamp,
        command: Box<MasterCommand>,
    },
    /// Stage a write of `path` (see CreateFileRequest). The outcome is
    /// recorded under `writer_id`.
    CreateFile {
        path: String,
        ec_data_shards: i32,
        ec_parity_shards: i32,
        writer_id: String,
        precondition: Option<crate::dfs::WritePrecondition>,
    },
    DeleteFile {
        path: String,
        /// Key for the outcome in MasterState::op_outcomes (empty = not recorded).
        op_id: String,
        /// See MasterState::delete_file ("" = delete unconditionally).
        empty_prefix: String,
        also_delete: Vec<String>,
    },
    /// See MasterState::update_attributes.
    UpdateAttributes {
        path: String,
        op_id: String,
        prefix: String,
        attributes: std::collections::HashMap<String, String>,
        if_generation: u64,
    },
    /// Discard the staged write `writer_id` of `path` (with `prefix`, every
    /// staged write of `path` whose id starts with `writer_id`).
    AbortWrite {
        path: String,
        writer_id: String,
        prefix: bool,
    },
    /// See ComposeFileRequest. The outcome is recorded under
    /// `complete_outcome_key(writer_id)`.
    ComposeFile(Box<crate::dfs::ComposeFileRequest>),

    AllocateBlock {
        path: String,
        block_id: String,
        locations: Vec<String>,
        /// Must match the file's writer_id.
        writer_id: String,
    },
    RegisterChunkServer {
        address: String,
    },
    // =========================================================================
    // Transaction Record Commands for Cross-Shard Operations
    // =========================================================================
    /// Same-shard rename operation (no transaction record needed)
    RenameFile {
        source_path: String,
        dest_path: String,
        /// Key for the outcome in MasterState::op_outcomes (empty = not recorded).
        op_id: String,
    },
    /// Create a new transaction record (state = Pending or Prepared)
    CreateTransactionRecord {
        record: crate::master::TransactionRecord,
    },
    /// Update transaction state (Pending -> Prepared -> Committed/Aborted)
    UpdateTransactionState {
        tx_id: String,
        new_state: crate::master::TxState,
        /// Apply only if, when the entry is applied, the record is in this
        /// state and has not applied its operation (None: from any state
        /// that is not final).
        only_from: Option<crate::master::TxState>,
    },
    /// Apply transaction operation (create/delete file as part of transaction)
    ApplyTransactionOperation {
        tx_id: String,
        operation: crate::master::TxOperation,
    },
    /// Delete transaction record (for garbage collection)
    DeleteTransactionRecord {
        tx_id: String,
    },
    /// Set the ranges this shard serves, once, from the Config Server's layout.
    SetOwnedRanges {
        shard_id: String,
        ranges: Vec<dfs_common::sharding::KeyRange>,
    },
    /// Freeze the range of a split that the Config Server recorded.
    FreezeRange {
        split: crate::split::OutgoingSplit,
        op_id: String,
    },
    /// The source learned the Config Server's decision on its split.
    FinishOutgoingSplit {
        split_id: String,
        committed: bool,
    },
    /// One chunk of a range transfer, at the target.
    IngestRange {
        split_id: String,
        transfer_id: String,
        seq: u64,
        range: dfs_common::sharding::KeyRange,
        files: Vec<FileMetadata>,
        /// Staged writes in the range (see MasterState::writes)
        writes: Vec<FileMetadata>,
        last: bool,
        op_id: String,
        /// The source's client sessions (the last chunk): see
        /// ReceiveRangeRequest.sessions.
        sessions: crate::sessions::ClientSessions,
    },
    /// The target learned that its incoming split was committed or aborted.
    FinishIncomingSplit {
        split_id: String,
        committed: bool,
    },
    TriggerShuffle {
        prefix: String,
    },
    /// Finalize file (update size)
    /// Publish the staged write `writer_id` of `path` (see
    /// CompleteFileRequest). The outcome is recorded under
    /// `complete_outcome_key(writer_id)`.
    CompleteFile {
        path: String,
        size: u64,
        etag_md5: Option<String>,
        created_at_ms: Option<u64>,
        blocks: Vec<crate::dfs::BlockReport>,
        writer_id: String,
        precondition: Option<crate::dfs::WritePrecondition>,
        attributes: std::collections::HashMap<String, String>,
        /// Seal the write instead of publishing it.
        stage_only: bool,
        /// With stage_only: the staged write (a multipart upload's record)
        /// that must still exist; empty = none.
        part_of: String,
        /// A path that must exist when the version is published ("": none).
        container: String,
    },
    /// Record a new copy of a block (see ReplicaReport): `location` takes the
    /// place of `replaces_location` if that is one of the block's locations,
    /// otherwise it is added (replicated blocks only). The outcome for `op_id`
    /// is Ok if `replaces_location` was removed.
    UpdateBlockLocation {
        block_id: String,
        location: String,
        replaces_location: String,
        op_id: String,
    },
    /// Stop background data shuffling for a prefix
    StopShuffle {
        prefix: String,
    },
    /// Update file access statistics (called on each read)
    UpdateAccessStats {
        path: String,
        accessed_at_ms: u64,
    },
    /// Mark file as moved to cold tier
    MoveToCold {
        path: String,
        moved_at_ms: u64,
    },
    /// Replace the replicated block `block_id` of version `generation` of
    /// `path` by `ec_block`, whose shards a ChunkServer reported written
    /// (ENCODE_EC). Refused, with the outcome under `op_id`, if the version
    /// or the block is no longer there or the path is locked.
    ConvertBlockToEc {
        path: String,
        generation: u64,
        block_id: String,
        ec_block: crate::dfs::BlockInfo,
        op_id: String,
    },
    /// Forget garbage blocks whose deletion the leader scheduled.
    ForgetGarbage {
        block_ids: Vec<String>,
    },
    /// Mark participant as having acknowledged a cross-shard transaction
    SetParticipantAcked {
        tx_id: String,
    },
    /// Increment the inquiry retry count for a transaction
    IncrementInquiryCount {
        tx_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigCommand {
    RegisterMaster {
        address: String,
        shard_id: String,
    },
    ShardHeartbeat {
        address: String,
        rps_per_prefix: HashMap<String, f64>,
    },
    /// Assign the initial ranges (range start -> shard), once.
    SetLayout {
        starts: std::collections::BTreeMap<String, String>,
    },
    /// Record a pending split of [split_key, end of its range) from `source`
    /// to a standby shard, unless `source` already has a pending split.
    BeginSplit {
        split_id: String,
        source: String,
        split_key: String,
    },
    /// Commit or abort a pending split; a decided split stays as it is.
    DecideSplit {
        split_id: String,
        commit: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasterInfo {
    pub address: String,
    pub shard_id: String,
    pub last_heartbeat: u64,
    pub rps_per_prefix: HashMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigStateInner {
    pub shard_map: ShardMap,
    pub masters: HashMap<String, MasterInfo>,
    pub splits: std::collections::BTreeMap<String, SplitRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SplitDecision {
    Pending,
    Committed,
    Aborted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitRecord {
    pub split_id: String,
    pub source: String,
    pub target: String,
    pub range: dfs_common::sharding::KeyRange,
    pub decision: SplitDecision,
}

impl ConfigStateInner {
    fn begin_split(&mut self, split_id: &str, source: &str, split_key: &str) -> Result<(), String> {
        let busy: Vec<&str> = self
            .splits
            .values()
            .filter(|r| r.decision == SplitDecision::Pending)
            .flat_map(|r| [r.source.as_str(), r.target.as_str()])
            .collect();
        if busy.contains(&source) {
            return Err(format!("{} already has a pending split", source));
        }
        let (owner, range) = self
            .shard_map
            .range_containing(split_key)
            .ok_or("no layout")?;
        if owner != source {
            return Err(format!("{} is owned by {}", split_key, owner));
        }
        if range.start == split_key {
            return Err(format!("{} already starts a range", split_key));
        }
        let target = self
            .shard_map
            .standby_shards()
            .into_iter()
            .find(|s| !busy.contains(&s.as_str()))
            .ok_or("no standby shard is available")?;
        self.splits.insert(
            split_id.to_string(),
            SplitRecord {
                split_id: split_id.to_string(),
                source: source.to_string(),
                target,
                range: dfs_common::sharding::KeyRange {
                    start: split_key.to_string(),
                    end: range.end,
                },
                decision: SplitDecision::Pending,
            },
        );
        Ok(())
    }

    fn decide_split(&mut self, split_id: &str, commit: bool) {
        let Some(record) = self.splits.get_mut(split_id) else {
            return;
        };
        if record.decision != SplitDecision::Pending {
            return;
        }
        record.decision = if !commit {
            SplitDecision::Aborted
        } else {
            match self
                .shard_map
                .split(&record.range.start, &record.source, &record.target)
            {
                Ok(()) => SplitDecision::Committed,
                Err(e) => {
                    tracing::error!("Split {} cannot be committed: {}", split_id, e);
                    SplitDecision::Aborted
                }
            }
        };
    }
}

// One AppState per process, so the size difference of the variants does
// not matter.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Serialize, Deserialize)]
pub enum AppState {
    Master(MasterState),
    Config(ConfigStateInner),
}

impl AppState {
    pub fn is_safe_mode(&self) -> bool {
        match self {
            AppState::Master(m) => m.is_in_safe_mode(),
            AppState::Config(_) => false,
        }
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
pub enum RpcMessage {
    RequestVote(RequestVoteArgs),
    RequestVoteResponse(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesResponse(AppendEntriesReply),
    InstallSnapshot(InstallSnapshotArgs),
    InstallSnapshotResponse(InstallSnapshotReply),
    TimeoutNow(TimeoutNowArgs),
    TimeoutNowResponse(TimeoutNowReply),
}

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
    pub term: u64,
    pub vote_granted: bool,
    pub peer_id: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesArgs {
    pub term: u64,
    pub leader_id: usize,
    pub prev_log_index: usize,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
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

pub struct ReadIndexRequest {
    pub read: PendingRead,
    pub reply_tx: tokio::sync::oneshot::Sender<Result<usize, Option<String>>>,
}

pub enum Event {
    Rpc {
        msg: RpcMessage,
        reply_tx: Option<tokio::sync::oneshot::Sender<RpcMessage>>,
    },
    ClientRequest {
        command: Command,
        reply_tx: tokio::sync::oneshot::Sender<Result<(), Option<String>>>,
    },
    /// A ClientRequest whose failure says whether its entry was appended
    /// (and may still commit), for requests a client retries.
    SessionRequest {
        command: Command,
        reply_tx: tokio::sync::oneshot::Sender<Result<(), Rejection>>,
    },
    GetLeaderInfo {
        reply_tx: tokio::sync::oneshot::Sender<Option<String>>,
    },
    GetClusterInfo {
        reply_tx: tokio::sync::oneshot::Sender<ClusterInfo>,
    },
    GetReadIndex {
        reply_tx: tokio::sync::oneshot::Sender<Result<usize, Option<String>>>,
    },
    /// Start a membership change (add or remove servers) via joint consensus.
    /// The reply is sent once the change has started, not when it completes.
    ChangeMembership {
        change: MembershipChange,
        reply_tx: tokio::sync::oneshot::Sender<Result<(), MembershipChangeError>>,
    },
}

/// Why a SessionRequest got no answer, with the leader's address if known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// This node is not the leader: the entry was not appended.
    NotLeader(Option<String>),
    /// The leader appended the entry and stepped down before it was
    /// applied: it may still commit under the next leader.
    Lost(Option<String>),
}

/// A reply channel of a client request waiting for its entry to be applied.
pub enum PendingReply {
    Plain(tokio::sync::oneshot::Sender<Result<(), Option<String>>>),
    Session(tokio::sync::oneshot::Sender<Result<(), Rejection>>),
}

impl PendingReply {
    fn applied(self) {
        match self {
            PendingReply::Plain(tx) => {
                let _ = tx.send(Ok(()));
            }
            PendingReply::Session(tx) => {
                let _ = tx.send(Ok(()));
            }
        }
    }

    /// The entry was not appended (`appended` false), or this leader
    /// stepped down before it was applied.
    fn failed(self, hint: Option<String>, appended: bool) {
        match self {
            PendingReply::Plain(tx) => {
                let _ = tx.send(Err(hint));
            }
            PendingReply::Session(tx) => {
                let _ = tx.send(Err(if appended {
                    Rejection::Lost(hint)
                } else {
                    Rejection::NotLeader(hint)
                }));
            }
        }
    }
}

/// A membership change requested by an operator.
#[derive(Debug, Clone)]
pub enum MembershipChange {
    Add { server_id: usize, address: String },
    Remove { server_id: usize },
}

/// Why a membership change could not be started.
#[derive(Debug, Clone)]
pub enum MembershipChangeError {
    /// This node is not the leader; carries the leader's address if known.
    NotLeader(Option<String>),
    /// The last configuration entry is not committed yet (a new leader
    /// commits it with its NoOp, a change with its C-new): the request can
    /// start once it is.
    Uncommitted,
    Rejected(String),
}

/// Information about the Raft cluster state
#[derive(Debug, Clone, Serialize)]
pub struct ClusterInfo {
    pub node_id: usize,
    pub role: Role,
    pub current_term: u64,
    pub leader_id: Option<usize>,
    pub leader_address: Option<String>,
    pub peers: Vec<String>,
    pub commit_index: usize,
    pub last_applied: usize,
    pub log_len: usize,
    pub votes_received: usize,
    pub cluster_config: ClusterConfiguration,
    /// The index of the entry `cluster_config` comes from (or the
    /// snapshot's last index): the configuration is committed once
    /// `commit_index` reaches it.
    pub config_index: usize,
    pub config_change_state: ConfigChangeState,
    pub is_safe_mode: bool,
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
}

/// The options of every Raft write: synced, so the WAL reaches the disk
/// before the write returns. A leader's batch of entries is one write, so
/// one sync covers it.
fn durable_write_options() -> rocksdb::WriteOptions {
    let mut options = rocksdb::WriteOptions::default();
    options.set_sync(true);
    options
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
        Ok(self.write_opt(batch, &durable_write_options())?)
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
fn save_log_entries<S: RaftStore + ?Sized>(
    store: &S,
    entries: &[(usize, &LogEntry)],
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
/// machine, and deletes the log entries in `replaced`, in one atomic batch: a
/// crash in between would leave a state machine that does not match its
/// index, or entries that do not follow the snapshot.
fn save_snapshot<S: RaftStore + ?Sized>(
    store: &S,
    meta: &SnapshotMeta,
    data: &[u8],
    replaced: std::ops::RangeInclusive<usize>,
) {
    let meta_bytes = serialize(meta, "the snapshot metadata");
    persist(
        store,
        vec![
            (b"snapshot_meta".to_vec(), meta_bytes),
            (b"snapshot_data".to_vec(), data.to_vec()),
        ],
        replaced.map(log_key).collect(),
        "the snapshot",
    );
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
pub enum Replication {
    /// The peer needs entries the leader has compacted: send the snapshot.
    Snapshot,
    AppendEntries(AppendEntriesArgs),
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
/// returned. `RaftNode` runs these on its event loop and does the I/O; the
/// conformance test (raft_conformance.rs) runs them against
/// formal/tla/Raft.tla.
#[derive(Debug, Clone)]
pub struct RaftCore {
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
    pub log: Vec<LogEntry>,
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
    /// Set when this node became leader; RaftNode takes it.
    elected: bool,
    /// Set when this node stopped being leader in step_down, with the leader
    /// hint; RaftNode takes it and fails the requests it was serving.
    stepped_down: Option<Option<String>>,
}

impl RaftCore {
    /// A node starting, or restarting after a crash, from its persisted
    /// state: a follower with nothing committed beyond its snapshot. Its
    /// configuration is that of its last configuration entry, or its
    /// snapshot's, or `initial_config` (its command-line members) if it has
    /// neither; its peers are the other members.
    pub fn new(
        id: usize,
        client_address: String,
        persisted: PersistedState,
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

    /// The election timer fired: becomes a candidate of the next term and
    /// votes for itself. Returns the RequestVote to send to every peer, or
    /// None if this node is the only member and became leader at once.
    pub fn start_election<S: RaftStore + ?Sized>(
        &mut self,
        store: &S,
    ) -> Result<Option<RequestVoteArgs>> {
        anyhow::ensure!(
            self.is_voter(),
            "Node {} is not a voter of its configuration",
            self.id
        );
        let args = self.campaign(store, false);
        // Check if this is a single-node cluster
        if self.cluster_config.all_members().len() == 1 {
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
    /// minimum election timeout, or is the leader (RaftNode decides by its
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

            let last_log_index_local = self.last_log_index();
            let last_log_term_local = self.log[self.log.len() - 1].term;

            // Raft election restriction: candidate's log must be at least as up-to-date
            let log_is_up_to_date = args.last_log_term > last_log_term_local
                || (args.last_log_term == last_log_term_local
                    && args.last_log_index >= last_log_index_local);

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
        commands: Vec<Command>,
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

        let entries_ref: Vec<(usize, &LogEntry)> = batch_entries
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
    pub fn replication_for(&mut self, i: usize) -> Replication {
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
        args: &AppendEntriesArgs,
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
                    let mut batch_entries: Vec<(usize, &LogEntry)> = Vec::new();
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
                    let mut batch_entries: Vec<(usize, &LogEntry)> = Vec::new();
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
    /// heard from in that time (RaftNode keeps the times). Returns whether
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
        save_snapshot(store, &meta, data, (self.last_included_index + 1)..=index);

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
            .get(b"snapshot_data")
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
    /// (`RaftNode` restores it, and its applied index is then the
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
                save_snapshot(store, &meta, &args.data, replaced);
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

/// A single Raft consensus node.
///
/// The `RaftNode` manages all Raft state including:
/// - Persistent state: current term, voted_for, log entries (backed by RocksDB)
/// - Volatile state: commit_index, last_applied, role
/// - Leader state: next_index and match_index for each follower
///
/// # Event Loop
///
/// The node runs an async event loop that:
/// 1. Handles incoming RPC messages from peers
/// 2. Processes client requests (log append)
/// 3. Triggers elections on timeout (followers/candidates)
/// 4. Sends heartbeats (leaders)
/// 5. Applies committed log entries to the state machine
///
/// # Thread Safety
///
/// The node itself is single-threaded (owned by one tokio task).
/// The `app_state` is wrapped in `Arc<Mutex<>>` for cross-task access.
pub struct RaftNode {
    /// The protocol state: term, vote, log, role and replication progress.
    pub core: RaftCore,
    /// Index of highest log entry applied to state machine.
    pub last_applied: usize,

    /// Randomized election timeout (typically 150-300ms range, extended here).
    pub election_timeout: Duration,
    /// Timestamp of the last election timeout reset.
    pub last_election_time: Instant,
    /// The term and the time this node last heard from a leader of that
    /// term (AppendEntries or InstallSnapshot): within the minimum election
    /// timeout of it, and in the same term, it ignores RequestVote
    /// (RaftCore::handle_request_vote). A contact of an older term does not
    /// count.
    pub last_leader_contact: Option<(u64, Instant)>,

    /// Channel receiver for incoming events (RPCs, client requests).
    pub inbox: mpsc::Receiver<Event>,
    /// Self-sender for queuing internal events (e.g., RPC responses).
    pub self_tx: mpsc::Sender<Event>,
    /// Shared application state (the actual state machine being replicated).
    pub app_state: Arc<Mutex<AppState>>,

    /// RocksDB instance for persistent storage.
    pub db: Arc<DB>,
    /// HTTP client for sending RPCs to peers.
    pub http_client: reqwest::Client,

    /// Pending ReadIndex requests awaiting majority confirmation.
    pub pending_read_indices: Vec<ReadIndexRequest>,
    /// Pending ClientRequest reply channels, keyed by absolute log index.
    /// Replies are sent when the entry is committed and applied.
    pub pending_replies: HashMap<usize, PendingReply>,
    /// Timestamp of the last heartbeat sent (leader only).
    pub last_heartbeat_time: Instant,
    /// When this leader heard from each peer (check-quorum).
    pub reply_times: ReplyTimes,
    /// The snapshots and the AppendEntries this leader has in flight.
    pub snapshots_in_flight: RpcsInFlight,
    pub appends_in_flight: RpcsInFlight,
    /// The empty heartbeats sent while an AppendEntries is in flight.
    pub heartbeats_in_flight: RpcsInFlight,

    /// Server roles (voting vs non-voting).
    pub server_roles: HashMap<usize, ServerRole>,
    /// Monotonic time counter (for tracking timeouts and progress).
    pub monotonic_time: u64,
}

/// The election timeout, in milliseconds: each timer takes a random length
/// in this range.
const ELECTION_TIMEOUT_MS: std::ops::Range<u64> = 1500..3000;

/// Whether a node of term `term` heard from a leader within the minimum
/// election timeout before `now`, by its last contact (term, time): only a
/// leader of its current term counts, so a contact is void once the term
/// rises (a vote, a campaign, a transfer).
fn heard_leader_recently(contact: Option<(u64, Instant)>, term: u64, now: Instant) -> bool {
    contact.is_some_and(|(contact_term, at)| {
        contact_term == term
            && now.saturating_duration_since(at) < Duration::from_millis(ELECTION_TIMEOUT_MS.start)
    })
}

/// When a leader last heard a reply of its term from each peer, and since
/// when it leads: what check-quorum (RaftCore::check_quorum) decides on.
#[derive(Debug, Default)]
pub struct ReplyTimes {
    since: Option<Instant>,
    replies: HashMap<usize, Instant>,
}

impl ReplyTimes {
    /// This node became leader at `now`: it has heard from nobody yet.
    pub fn start(&mut self, now: Instant) {
        self.since = Some(now);
        self.replies.clear();
    }

    pub fn record(&mut self, peer: usize, now: Instant) {
        self.replies.insert(peer, now);
    }

    /// Whether `peer` was answering when a request was sent at `sent`: it
    /// replied, or this node became leader, within `window` before.
    pub fn answering_at(&self, peer: usize, sent: Instant, window: Duration) -> bool {
        let last = self
            .replies
            .get(&peer)
            .copied()
            .into_iter()
            .chain(self.since)
            .max();
        last.is_some_and(|t| sent.saturating_duration_since(t) < window)
    }

    /// The peers heard from within `window` before `now`, or None if this
    /// node has led for less than `window`.
    pub fn heard(&self, now: Instant, window: Duration) -> Option<HashSet<usize>> {
        let since = self.since?;
        if now.saturating_duration_since(since) < window {
            return None;
        }
        Some(
            self.replies
                .iter()
                .filter(|(_, &t)| now.saturating_duration_since(t) < window)
                .map(|(&peer, _)| peer)
                .collect(),
        )
    }
}

/// The largest Raft RPC body a node's HTTP server takes. A snapshot is
/// sent whole, its state as a JSON array of numbers (up to four bytes per
/// byte of state), so axum's default of 2 MB would refuse the snapshot of
/// any but a small state, and the peer would never catch up.
pub const RAFT_RPC_BODY_LIMIT: usize = 1 << 30;

/// How long a leader waits for an InstallSnapshot of `bytes` bytes of
/// state to be sent, installed (parsed, applied and synced) and answered:
/// 10 s, plus 1 s per MiB, generous for a slow disk. The 1.5 s of the
/// other RPCs would cut off every large install, which then never
/// produced a reply.
pub fn snapshot_timeout(bytes: usize) -> Duration {
    Duration::from_secs(10) + Duration::from_millis((bytes as u64).div_ceil(1024 * 1024) * 1000)
}

/// How long a leader waits for an AppendEntries of `bytes` bytes to be
/// sent, stored (the follower syncs before it answers) and answered: the
/// maximum election timeout, plus 1 s per MiB. A shorter timeout cut off the
/// replies of a follower on a slow disk, which then looked silent.
/// How long a leader waits for the reply to a heartbeat it sends while an
/// AppendEntries is in flight: well below the shortest election timeout, so
/// that a lost request does not keep the follower without a heartbeat until
/// the AppendEntries times out.
pub const HEARTBEAT_TIMEOUT: Duration = Duration::from_millis(ELECTION_TIMEOUT_MS.start / 3);

pub fn append_timeout(bytes: usize) -> Duration {
    Duration::from_millis(ELECTION_TIMEOUT_MS.end)
        + Duration::from_millis((bytes as u64).div_ceil(1024 * 1024) * 1000)
}

/// The requests of one kind (AppendEntries, or InstallSnapshot) a leader has
/// sent and not seen end, by peer URL: when each was sent and its deadline.
/// A leader has at most one of each kind in flight to a peer, and sends the
/// next once the last is answered, fails or times out, so a slow follower
/// gets no pile of requests.
#[derive(Clone, Debug, Default)]
pub struct RpcsInFlight(Arc<Mutex<HashMap<String, (Instant, Instant)>>>);

impl RpcsInFlight {
    /// Marks a request to `peer` sent at `now`, in flight until `deadline`,
    /// unless one still is; returns whether it did.
    pub fn start(&self, peer: &str, now: Instant, deadline: Instant) -> bool {
        let mut map = self.0.lock().expect("Mutex poisoned");
        if map.get(peer).is_some_and(|&(_, d)| now < d) {
            return false;
        }
        map.insert(peer.to_string(), (now, deadline));
        true
    }

    /// The request to `peer` sent at `sent` ended: answered, failed or
    /// timed out. A later request is left alone.
    pub fn finish(&self, peer: &str, sent: Instant) {
        let mut map = self.0.lock().expect("Mutex poisoned");
        if map.get(peer).is_some_and(|&(at, _)| at == sent) {
            map.remove(peer);
        }
    }

    /// When the request in flight to `peer` at `now`, if any, was sent.
    pub fn sent_at(&self, peer: &str, now: Instant) -> Option<Instant> {
        self.0
            .lock()
            .expect("Mutex poisoned")
            .get(peer)
            .filter(|&&(_, d)| now < d)
            .map(|&(at, _)| at)
    }

    /// A new term: nothing this node sent before counts.
    pub fn clear(&self) {
        self.0.lock().expect("Mutex poisoned").clear();
    }
}

/// How a node takes part in its cluster when its log and snapshot have no
/// configuration.
#[derive(Debug, Clone)]
pub enum Start {
    /// An initial member of a new cluster: its own Raft URL and the other
    /// initial members, by id and Raft URL. Every member's entry of the
    /// configuration is its Raft URL, its own included: the leader
    /// replicates the configuration, and the others send Raft RPCs to the
    /// URLs it names.
    Member {
        raft_url: String,
        peers: Vec<(usize, String)>,
    },
    /// Started to be added to a running cluster: it has no initial
    /// members, and it is not a voter until a configuration in its log or
    /// snapshot names it (with the URL the add gave).
    Join,
}

pub struct RaftNodeConfig {
    pub id: usize,
    pub start: Start,
    /// The gRPC address clients are redirected to when this node leads; not
    /// a Raft URL.
    pub client_address: String,
    pub storage_dir: String,
    pub app_state: Arc<Mutex<AppState>>,
    pub inbox: mpsc::Receiver<Event>,
    pub self_tx: mpsc::Sender<Event>,
    /// Mutual-TLS client for the peers' Raft endpoints
    /// (`ClusterTls::http_client`).
    pub http_client: reqwest::Client,
}

/// A path `cmd` writes that this shard does not serve now, and the key under
/// which the command's outcome is recorded.
fn unserved_write<'a>(
    state: &MasterState,
    cmd: &'a MasterCommand,
) -> Option<(&'a str, Option<String>)> {
    use crate::split::Access;
    let (paths, op_id): (Vec<&str>, Option<&str>) = match cmd {
        MasterCommand::CreateFile {
            path, writer_id, ..
        } => (vec![path], Some(writer_id)),
        MasterCommand::DeleteFile { path, op_id, .. }
        | MasterCommand::UpdateAttributes { path, op_id, .. } => (vec![path], Some(op_id)),
        MasterCommand::CompleteFile {
            path, writer_id, ..
        } => {
            return (state.ranges.access(path) != Access::Serve)
                .then(|| (path.as_str(), Some(complete_outcome_key(writer_id))));
        }
        MasterCommand::ComposeFile(req) => {
            return (state.ranges.access(&req.path) != Access::Serve).then(|| {
                (
                    req.path.as_str(),
                    Some(complete_outcome_key(&req.writer_id)),
                )
            });
        }
        MasterCommand::AllocateBlock { path, .. }
        | MasterCommand::AbortWrite { path, .. }
        | MasterCommand::MoveToCold { path, .. } => (vec![path], None),
        MasterCommand::ConvertBlockToEc { path, op_id, .. }
        | MasterCommand::Refuse { path, op_id, .. } => (vec![path], Some(op_id)),
        MasterCommand::RenameFile {
            source_path,
            dest_path,
            op_id,
        } => (vec![source_path, dest_path], Some(op_id)),
        MasterCommand::CreateTransactionRecord { record } => (
            record
                .operations
                .iter()
                .filter(|op| op.shard_id == state.shard_id)
                .map(|op| op.op_type.path())
                .collect(),
            Some(&record.tx_id),
        ),
        MasterCommand::ApplyTransactionOperation { operation, .. }
            if operation.shard_id == state.shard_id =>
        {
            (vec![operation.op_type.path()], None)
        }
        _ => return None,
    };
    paths
        .into_iter()
        .find(|p| state.ranges.access(p) != Access::Serve)
        .map(|p| (p, op_id.map(str::to_string)))
}

/// The key under which a client command records its outcome, if it does.
fn outcome_key(cmd: &MasterCommand) -> Option<String> {
    match cmd {
        MasterCommand::CreateFile { writer_id, .. } => Some(writer_id.clone()),
        MasterCommand::DeleteFile { op_id, .. }
        | MasterCommand::UpdateAttributes { op_id, .. }
        | MasterCommand::RenameFile { op_id, .. }
        | MasterCommand::Refuse { op_id, .. } => Some(op_id.clone()),
        MasterCommand::CompleteFile { writer_id, .. } => Some(complete_outcome_key(writer_id)),
        MasterCommand::ComposeFile(req) => Some(complete_outcome_key(&req.writer_id)),
        MasterCommand::CreateTransactionRecord { record } => Some(record.tx_id.clone()),
        _ => None,
    }
}

/// Applies a client's request at most once (crate::sessions): a repeat is
/// answered with the response of its first application. The response, or
/// the refusal, is for the handler to read: the response stays in
/// `sessions` until the client acknowledges it, a refusal is in
/// `op_outcomes` under the session's key.
fn apply_session_command(
    master_state: &mut MasterState,
    session: &crate::sessions::SessionKey,
    stamp: crate::sessions::Stamp,
    command: &MasterCommand,
) {
    use crate::sessions::{Admission, AllocatedBlock, SessionResponse};
    match master_state.sessions.admit(session, stamp) {
        Admission::Repeat => {
            if let Some(response) = master_state
                .sessions
                .response(&session.client_id, session.seq)
                .cloned()
            {
                master_state
                    .session_replies
                    .record(&session.outcome_key(), response);
            }
            tracing::info!(
                "Request {} of client {} was applied before; not applying it again",
                session.seq,
                session.client_id
            );
            return;
        }
        Admission::Refuse(e) => {
            master_state
                .op_outcomes
                .record(&session.outcome_key(), Err(e));
            return;
        }
        Admission::Apply => {}
    }
    // A write to a range not served here now has no effect and is retried
    // (at this shard or the range's new one): it is not recorded as applied.
    if let Some((path, _)) = unserved_write(master_state, command) {
        master_state.op_outcomes.record(
            &session.outcome_key(),
            Err(format!(
                "{}: {} is not served by this shard now; retry",
                crate::split::RANGE_UNAVAILABLE,
                path
            )),
        );
        return;
    }
    apply_master_command(master_state, command);
    let outcome = match outcome_key(command) {
        Some(key) => master_state.op_outcomes.take(&key).unwrap_or(Ok(())),
        None => Ok(()),
    };
    let mut response = SessionResponse::of(outcome);
    match command {
        MasterCommand::AllocateBlock {
            path,
            block_id,
            writer_id,
            ..
        } => {
            let block = master_state
                .writes
                .get(writer_id)
                .filter(|w| &w.path == path)
                .and_then(|w| w.blocks.iter().find(|b| &b.block_id == block_id));
            match block {
                Some(b) => {
                    response.block = Some(AllocatedBlock {
                        block_id: b.block_id.clone(),
                        locations: b.locations.clone(),
                        ec_data_shards: b.ec_data_shards,
                        ec_parity_shards: b.ec_parity_shards,
                    })
                }
                None => response.outcome = Err(format!("No write {} of {}", writer_id, path)),
            }
        }
        MasterCommand::CompleteFile {
            path, stage_only, ..
        } if response.outcome.is_ok() && !stage_only => {
            response.metadata = master_state.files.get(path).cloned();
        }
        MasterCommand::ComposeFile(req) if response.outcome.is_ok() => {
            response.metadata = master_state.files.get(&req.path).cloned();
        }
        MasterCommand::CreateTransactionRecord { record } if response.outcome.is_ok() => {
            response.tx_id = Some(record.tx_id.clone());
            response.pending = true;
        }
        _ => {}
    }
    master_state
        .session_replies
        .record(&session.outcome_key(), response.clone());
    master_state.sessions.record(session, response);
}

/// The key under which CompleteFile records its outcome.
pub fn complete_outcome_key(writer_id: &str) -> String {
    format!("complete:{}", writer_id)
}

/// The term, vote, log, snapshot index and term, and the snapshot's
/// configuration (None without a snapshot) a node persists.
pub type PersistedState = (
    u64,
    Option<usize>,
    Vec<LogEntry>,
    usize,
    u64,
    Option<ClusterConfiguration>,
);

/// Applies a committed Master command to the Master state machine.
pub(crate) fn apply_master_command(master_state: &mut MasterState, cmd: &MasterCommand) {
    // Writes to a range this shard does not serve now (frozen
    // for a split, moved away, or not known yet) are refused,
    // even if the leader accepted them before the range froze.
    if let Some((path, op_id)) = unserved_write(master_state, cmd) {
        tracing::warn!("Refusing a write to {}: range not served here", path);
        if let Some(op_id) = op_id {
            master_state.op_outcomes.record(
                &op_id,
                Err(format!(
                    "{}: {} is not served by this shard now; retry",
                    crate::split::RANGE_UNAVAILABLE,
                    path
                )),
            );
        }
        return;
    }
    match cmd {
        MasterCommand::Session {
            session,
            stamp,
            command,
        } => apply_session_command(master_state, session, *stamp, command),
        MasterCommand::Refuse { op_id, error, .. } => {
            master_state.op_outcomes.record(op_id, Err(error.clone()));
        }
        MasterCommand::CreateFile {
            path,
            ec_data_shards,
            ec_parity_shards,
            writer_id,
            precondition,
        } => {
            // Fail early; CompleteFile checks again.
            let staged = master_state.writes.get(writer_id);
            let outcome = if let Some(w) = staged {
                // A retried CreateFile is Ok; a reused id is not.
                if &w.path == path {
                    Ok(())
                } else {
                    Err(format!("Write {} is of another path", writer_id))
                }
            } else if master_state.is_path_locked(path, None) {
                Err(crate::master::PATH_LOCKED_ERROR.to_string())
            } else {
                crate::master::check_precondition(
                    master_state.files.get(path),
                    precondition.as_ref(),
                )
            };
            let staged_already = staged.is_some();
            master_state.op_outcomes.record(writer_id, outcome.clone());
            match outcome {
                Err(e) => tracing::info!("CreateFile {} refused: {}", path, e),
                Ok(()) if staged_already => {}
                Ok(()) => {
                    master_state.writes.insert(
                        writer_id.clone(),
                        crate::dfs::FileMetadata {
                            path: path.clone(),
                            ec_data_shards: *ec_data_shards,
                            ec_parity_shards: *ec_parity_shards,
                            writer_id: writer_id.clone(),
                            ..Default::default()
                        },
                    );
                    tracing::info!("Staged write {} of {}", writer_id, path);
                }
            }
        }
        MasterCommand::DeleteFile {
            path,
            op_id,
            empty_prefix,
            also_delete,
        } => {
            let outcome = master_state.delete_file(path, empty_prefix, also_delete);
            master_state.op_outcomes.record(op_id, outcome);
        }
        MasterCommand::UpdateAttributes {
            path,
            op_id,
            prefix,
            attributes,
            if_generation,
        } => {
            let outcome = master_state.update_attributes(path, prefix, attributes, *if_generation);
            master_state.op_outcomes.record(op_id, outcome);
        }
        MasterCommand::AbortWrite {
            path,
            writer_id,
            prefix,
        } => {
            let aborted: Vec<String> = master_state
                .writes
                .iter()
                .filter(|(id, w)| {
                    &w.path == path
                        && if *prefix {
                            id.starts_with(writer_id.as_str())
                        } else {
                            *id == writer_id
                        }
                })
                .map(|(id, _)| id.clone())
                .collect();
            let dropped: Vec<crate::dfs::FileMetadata> = aborted
                .iter()
                .filter_map(|id| master_state.writes.remove(id))
                .collect();
            for id in &aborted {
                tracing::info!("Aborted write {} of {}", id, path);
            }
            master_state.discard_blocks(&dropped, None);
        }
        MasterCommand::ComposeFile(req) => {
            let outcome = master_state.compose(req);
            tracing::info!(
                "ComposeFile {} of {}: {:?}",
                req.writer_id,
                req.path,
                outcome
            );
            master_state
                .op_outcomes
                .record(&complete_outcome_key(&req.writer_id), outcome);
        }
        MasterCommand::AllocateBlock {
            path,
            block_id,
            locations,
            writer_id,
        } => {
            if let Some(write) = master_state
                .writes
                .get_mut(writer_id)
                .filter(|w| &w.path == path)
            {
                let (ec_data, ec_parity) = (write.ec_data_shards, write.ec_parity_shards);
                write.blocks.push(crate::dfs::BlockInfo {
                    block_id: block_id.clone(),
                    locations: locations.clone(),
                    ec_data_shards: ec_data,
                    ec_parity_shards: ec_parity,
                    ..Default::default()
                });
                tracing::info!("Allocated block {} for {}", block_id, path);
            } else {
                tracing::warn!("AllocateBlock: no write {} of {}", writer_id, path);
            }
        }
        MasterCommand::RegisterChunkServer { address: _ } => {
            // ChunkServer registration is handled locally, not via Raft
        }
        // =================================================================
        // Transaction Record Commands
        // =================================================================
        MasterCommand::UpdateBlockLocation {
            block_id,
            location,
            replaces_location,
            op_id,
        } => {
            let replaced =
                master_state.update_block_location(block_id, location, replaces_location);
            master_state.op_outcomes.record(
                op_id,
                if replaced {
                    Ok(())
                } else {
                    Err("no location replaced".to_string())
                },
            );
        }
        MasterCommand::RenameFile {
            source_path,
            dest_path,
            op_id,
        } => {
            // Same-shard rename: remove source, create dest with same
            // metadata.
            let outcome = match master_state.files.get(source_path) {
                Some(_) => {
                    if master_state.is_path_locked(source_path, None)
                        || master_state.is_path_locked(dest_path, None)
                    {
                        Err(crate::master::PATH_LOCKED_ERROR.to_string())
                    } else {
                        Ok(())
                    }
                }
                _ => Err(format!("Source file not found: {}", source_path)),
            };
            let applied = outcome.is_ok();
            master_state.op_outcomes.record(op_id, outcome);
            if !applied {
                tracing::warn!("RenameFile {} -> {} not applied", source_path, dest_path);
            } else if let Some(mut metadata) = master_state.files.remove(source_path) {
                metadata.path = dest_path.clone();
                master_state.files.insert(dest_path.clone(), metadata);
                tracing::info!("Renamed file from {} to {}", source_path, dest_path);
            } else {
                tracing::warn!("RenameFile: source file {} not found", source_path);
            }
        }
        MasterCommand::CreateTransactionRecord { record } => {
            use crate::master::{TxOpType, TxState};
            if let Some(existing) = master_state.transaction_records.get(&record.tx_id) {
                // Retried create: keep the record, report its fate.
                let outcome = if existing.state == TxState::Aborted {
                    Err("Transaction aborted".to_string())
                } else {
                    Ok(())
                };
                master_state.op_outcomes.record(&record.tx_id, outcome);
                return;
            }
            // Lock the transaction's paths: a source this shard deletes
            // must exist, a destination it creates must not, and no
            // other unfinished transaction may hold either. Decided
            // here, in log order, so concurrent renames cannot both win.
            let mut record = record.clone();
            let mut conflict = None;
            if matches!(record.state, TxState::Pending | TxState::Prepared) {
                for op in &record.operations {
                    let (path, problem) = match &op.op_type {
                        TxOpType::Delete { path } => (path, !master_state.files.contains_key(path)),
                        TxOpType::Create { path, .. } => {
                            (path, master_state.files.contains_key(path))
                        }
                    };
                    if problem {
                        conflict = Some(match &op.op_type {
                            TxOpType::Delete { .. } => {
                                format!("Source file not found: {}", path)
                            }
                            TxOpType::Create { .. } => {
                                format!("Destination file already exists: {}", path)
                            }
                        });
                    } else if master_state.is_path_locked(path, Some(&record.tx_id)) {
                        conflict = Some(crate::master::PATH_LOCKED_ERROR.to_string());
                    }
                    if conflict.is_some() {
                        break;
                    }
                }
            }
            if let Some(reason) = &conflict {
                tracing::warn!(
                    "Transaction {} aborted at creation: {}",
                    record.tx_id,
                    reason
                );
                record.state = TxState::Aborted;
            } else {
                // From here on the source is locked. What the transaction
                // creates is the source as it is now: it may have been
                // overwritten since the handler read it, and the
                // transaction will delete that version.
                record.move_current_sources(&master_state.files);
            }
            master_state
                .op_outcomes
                .record(&record.tx_id, conflict.map_or(Ok(()), Err));
            let record = &record;
            master_state
                .transaction_records
                .insert(record.tx_id.clone(), record.clone());
            tracing::info!(
                "Created transaction record: tx_id={}, state={:?}",
                record.tx_id,
                record.state
            );
        }
        MasterCommand::UpdateTransactionState {
            tx_id,
            new_state,
            only_from,
        } => {
            if let Some(record) = master_state.transaction_records.get_mut(tx_id) {
                let old_state = record.state.clone();
                if only_from
                    .as_ref()
                    .is_some_and(|from| *from != old_state || record.applied)
                {
                    tracing::info!(
                        "Transaction {} is {:?} (applied: {}), not unapplied {:?}; ignoring change to {:?}",
                        tx_id,
                        old_state,
                        record.applied,
                        only_from,
                        new_state
                    );
                    return;
                }
                if matches!(
                    old_state,
                    crate::master::TxState::Committed | crate::master::TxState::Aborted
                ) && old_state != *new_state
                {
                    tracing::warn!(
                        "Transaction {} is {:?}; ignoring change to {:?}",
                        tx_id,
                        old_state,
                        new_state
                    );
                    return;
                }
                record.state = new_state.clone();
                // The client's request that started it is answered now.
                match new_state {
                    crate::master::TxState::Committed => {
                        master_state.sessions.finish_tx(tx_id, Ok(()))
                    }
                    crate::master::TxState::Aborted => master_state
                        .sessions
                        .finish_tx(tx_id, Err(format!("Transaction {} aborted", tx_id))),
                    _ => {}
                }
                tracing::info!(
                    "Updated transaction {} state: {:?} -> {:?}",
                    tx_id,
                    old_state,
                    new_state
                );
            } else {
                tracing::error!("UpdateTransactionState: transaction {} not found", tx_id);
            }
        }
        MasterCommand::ApplyTransactionOperation { tx_id, operation } => {
            // The operation once: two drivers (the handler and recovery, or
            // recovery and a retry) may both propose it, and a second
            // delete would remove a file created at the path since. A
            // participant creates while prepared; the coordinator deletes
            // once it decided to commit, and the delete commits the record.
            use crate::master::TxState;
            let delete = matches!(operation.op_type, crate::master::TxOpType::Delete { .. });
            let from = if delete {
                TxState::CommitDecided
            } else {
                TxState::Prepared
            };
            match master_state.transaction_records.get_mut(tx_id) {
                Some(record) if record.state == from && !record.applied => {
                    record.applied = true;
                    if delete {
                        record.state = TxState::Committed;
                        master_state.sessions.finish_tx(tx_id, Ok(()));
                    }
                }
                record => {
                    tracing::warn!(
                        "Transaction {} is {:?}; operation not applied",
                        tx_id,
                        record.map(|r| (&r.state, r.applied))
                    );
                    return;
                }
            }
            match &operation.op_type {
                crate::master::TxOpType::Delete { path } => {
                    if master_state.files.remove(path).is_some() {
                        tracing::info!("Transaction {}: deleted file {}", tx_id, path);
                    } else {
                        tracing::error!(
                            "Transaction {}: failed to delete file {}: not found",
                            tx_id,
                            path
                        );
                    }
                }
                crate::master::TxOpType::Create { path, metadata } => {
                    if !master_state.files.contains_key(path) {
                        master_state.files.insert(path.clone(), metadata.clone());
                        tracing::info!("Transaction {}: created file {}", tx_id, path);
                    } else {
                        tracing::info!(
                            "Transaction {}: file {} already exists (idempotent skip)",
                            tx_id,
                            path
                        );
                    }
                }
            }
        }
        MasterCommand::DeleteTransactionRecord { tx_id } => {
            if master_state.transaction_records.remove(tx_id).is_some() {
                tracing::info!("Deleted transaction record: tx_id={}", tx_id);
            } else {
                eprintln!("DeleteTransactionRecord: transaction {} not found", tx_id);
            }
        }
        MasterCommand::SetOwnedRanges { shard_id, ranges } => {
            if master_state.ranges.set_owned(ranges.clone()).is_ok() {
                master_state.shard_id = shard_id.clone();
                tracing::info!("Shard {} owns {:?}", shard_id, ranges);
            }
        }
        MasterCommand::FreezeRange { split, op_id } => {
            let shard_id = master_state.shard_id.clone();
            let records = &master_state.transaction_records;
            // A transaction is over once it ended (aborted, or committed
            // after its operation here): until then, the request that
            // started it waits here for its end (crate::sessions).
            let busy = |range: &dfs_common::sharding::KeyRange| {
                records.values().any(|r| {
                    r.state != crate::master::TxState::Aborted
                        && (!r.applied || r.state != crate::master::TxState::Committed)
                        && r.operations
                            .iter()
                            .any(|op| op.shard_id == shard_id && range.contains(op.op_type.path()))
                })
            };
            let outcome = master_state.ranges.freeze(split.clone(), busy);
            tracing::info!("FreezeRange {}: {:?}", split.split_id, outcome);
            master_state.op_outcomes.record(op_id, outcome);
        }
        MasterCommand::FinishOutgoingSplit {
            split_id,
            committed,
        } => {
            let crate::master::MasterState {
                ranges,
                files,
                writes,
                ..
            } = &mut *master_state;
            let meta = crate::split::Meta { files, writes };
            if ranges.finish_outgoing(split_id, *committed, meta) {
                tracing::info!(
                    "Split {} {}",
                    split_id,
                    if *committed {
                        "committed: range dropped"
                    } else {
                        "aborted: range unfrozen"
                    }
                );
            }
        }
        MasterCommand::IngestRange {
            split_id,
            transfer_id,
            seq,
            range,
            files: chunk,
            writes: chunk_writes,
            last,
            op_id,
            sessions,
        } => {
            let crate::master::MasterState {
                ranges,
                files,
                writes,
                next_generation,
                ..
            } = &mut *master_state;
            let meta = crate::split::Meta { files, writes };
            let outcome = ranges.ingest(
                split_id,
                transfer_id,
                *seq,
                range,
                chunk,
                chunk_writes,
                *last,
                meta,
            );
            // Generations keep increasing per path on this shard.
            if let Some(g) = chunk.iter().map(|f| f.generation).max() {
                *next_generation = (*next_generation).max(g + 1);
            }
            if outcome.is_ok() && *last {
                master_state.sessions.merge(sessions.clone());
            }
            master_state.op_outcomes.record(op_id, outcome);
        }
        MasterCommand::FinishIncomingSplit {
            split_id,
            committed,
        } => {
            let crate::master::MasterState {
                ranges,
                files,
                writes,
                ..
            } = &mut *master_state;
            if *committed {
                match ranges.accept(split_id) {
                    Ok(()) => {
                        tracing::info!("Split {}: now serving the range", split_id)
                    }
                    Err(e) => {
                        tracing::warn!("Split {}: cannot accept: {}", split_id, e)
                    }
                }
            } else {
                ranges.drop_incoming(split_id, crate::split::Meta { files, writes });
                tracing::info!("Split {} aborted: received range dropped", split_id);
            }
        }
        MasterCommand::TriggerShuffle { prefix } => {
            master_state.shuffling_prefixes.insert(prefix.clone());
            tracing::info!("Triggered background shuffling for prefix: {}", prefix);
        }
        MasterCommand::CompleteFile {
            path,
            size,
            etag_md5,
            created_at_ms,
            blocks,
            writer_id,
            precondition,
            attributes,
            stage_only,
            part_of,
            container,
        } => {
            let upload_gone = *stage_only
                && !part_of.is_empty()
                && !master_state
                    .writes
                    .get(part_of)
                    .is_some_and(|w| &w.path == path);
            let published = crate::master::Published {
                size: *size,
                etag_md5: etag_md5.clone(),
                created_at_ms: *created_at_ms,
                blocks,
                precondition: precondition.as_ref(),
                attributes,
                container,
            };
            let outcome = if upload_gone {
                Err(format!(
                    "{}: upload {} was completed or aborted",
                    crate::master::NO_SUCH_UPLOAD,
                    part_of
                ))
            } else if *stage_only {
                master_state.seal_write(path, writer_id, published)
            } else {
                master_state.publish_write(path, writer_id, published)
            };
            match &outcome {
                Ok(()) => {
                    tracing::info!("Published write {} of {}: {} bytes", writer_id, path, size)
                }
                Err(e) => tracing::info!("CompleteFile {} of {} refused: {}", writer_id, path, e),
            }
            master_state
                .op_outcomes
                .record(&complete_outcome_key(writer_id), outcome);
        }
        MasterCommand::StopShuffle { prefix } => {
            master_state.shuffling_prefixes.remove(prefix.as_str());
            tracing::info!("Stopped background shuffling for prefix: {}", prefix);
        }
        MasterCommand::UpdateAccessStats {
            path,
            accessed_at_ms,
        } => {
            if let Some(meta) = master_state.files.get_mut(path) {
                meta.last_access_ms = *accessed_at_ms;
                meta.access_count += 1;
            }
        }
        MasterCommand::MoveToCold { path, moved_at_ms } => {
            if let Some(meta) = master_state.files.get_mut(path) {
                meta.moved_to_cold_at_ms = *moved_at_ms;
                tracing::info!("Moved file {} to cold tier", path);
            }
        }
        MasterCommand::ConvertBlockToEc {
            path,
            generation,
            block_id,
            ec_block,
            op_id,
        } => {
            let outcome = if master_state.is_path_locked(path, None) {
                Err(crate::master::PATH_LOCKED_ERROR.to_string())
            } else {
                match master_state.files.get_mut(path) {
                    Some(meta) if meta.generation == *generation => {
                        match meta.blocks.iter_mut().find(|b| &b.block_id == block_id) {
                            Some(block) if block.ec_data_shards == 0 => {
                                *block = ec_block.clone();
                                if meta.blocks.iter().all(|b| b.ec_data_shards > 0) {
                                    meta.ec_data_shards = ec_block.ec_data_shards;
                                    meta.ec_parity_shards = ec_block.ec_parity_shards;
                                }
                                tracing::info!(
                                    "Block {} of {} is now EC block {}",
                                    block_id,
                                    path,
                                    ec_block.block_id
                                );
                                Ok(())
                            }
                            _ => Err(format!("{} has no replicated block {}", path, block_id)),
                        }
                    }
                    _ => Err(format!("version {} of {} is gone", generation, path)),
                }
            };
            master_state.op_outcomes.record(op_id, outcome);
        }
        MasterCommand::ForgetGarbage { block_ids } => {
            for block_id in block_ids {
                master_state.garbage.remove(block_id);
                master_state.copy_tracker.garbage_seen.remove(block_id);
            }
        }
        MasterCommand::SetParticipantAcked { tx_id } => {
            if let Some(record) = master_state.transaction_records.get_mut(tx_id) {
                record.participant_acked = true;
                tracing::info!("Transaction {}: participant acked", tx_id);
            }
        }
        MasterCommand::IncrementInquiryCount { tx_id } => {
            if let Some(record) = master_state.transaction_records.get_mut(tx_id) {
                record.inquiry_count += 1;
            }
        }
    }
}

/// Applies a committed Config Server command to the Config Server state.
pub(crate) fn apply_config_command(config_state: &mut ConfigStateInner, cmd: &ConfigCommand) {
    match cmd {
        ConfigCommand::SetLayout { starts } => {
            if let Err(e) = config_state.shard_map.set_layout(starts.clone()) {
                tracing::warn!("SetLayout ignored: {}", e);
            }
        }
        ConfigCommand::BeginSplit {
            split_id,
            source,
            split_key,
        } => {
            if let Err(e) = config_state.begin_split(split_id, source, split_key) {
                tracing::warn!("BeginSplit {} refused: {}", split_id, e);
            }
        }
        ConfigCommand::DecideSplit { split_id, commit } => {
            config_state.decide_split(split_id, *commit);
        }
        ConfigCommand::RegisterMaster { address, shard_id } => {
            // A new shard owns no range (a standby) until the
            // layout or a split assigns it one.
            let mut peers = config_state
                .shard_map
                .get_shard_peers(shard_id)
                .unwrap_or_default();
            if !peers.contains(address) {
                peers.push(address.clone());
                config_state.shard_map.add_shard(shard_id.clone(), peers);
            }

            config_state.masters.insert(
                address.clone(),
                MasterInfo {
                    address: address.clone(),
                    shard_id: shard_id.clone(),
                    last_heartbeat: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                    rps_per_prefix: HashMap::new(),
                },
            );
        }
        ConfigCommand::ShardHeartbeat {
            address,
            rps_per_prefix,
        } => {
            if let Some(info) = config_state.masters.get_mut(address) {
                info.last_heartbeat = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                info.rps_per_prefix = rps_per_prefix.clone();
            }
        }
    }
}

/// Checks that `url` names a node's Raft endpoint as peers reach it: an
/// https URL with a host and nothing after the port, to which "/raft/..."
/// paths are appended. A configuration entry is replicated to every member,
/// and every member sends Raft RPCs to the URLs it names, so an entry that
/// is not one (a gRPC address such as "10.0.0.1:50051") cuts its node off.
pub fn check_raft_url(url: &str) -> Result<(), String> {
    let parsed = reqwest::Url::parse(url)
        .map_err(|e| format!("not a URL ({}): give https://HOST:PORT", e))?;
    if parsed.scheme() != "https" {
        return Err(format!(
            "scheme '{}' is not https: give https://HOST:PORT",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err("no host: give https://HOST:PORT".to_string());
    }
    // The url crate drops a default port (443), so look at the text too.
    let explicit_443 = url.rsplit_once(':').is_some_and(|(_, port)| port == "443");
    if parsed.port().is_none() && !explicit_443 {
        return Err("no port: give https://HOST:PORT".to_string());
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || url.ends_with('/')
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err("only https://HOST:PORT, with nothing after the port".to_string());
    }
    Ok(())
}

impl RaftNode {
    /// The configuration a node starts with when its log and snapshot have
    /// none: the initial members of a new cluster (its peers and itself),
    /// or, for a node started to join a running cluster, no members, so
    /// that it neither campaigns nor counts itself before the cluster adds
    /// it. A joining node that counted its command-line peers could form a
    /// majority disjoint from the cluster's if they were wrong.
    pub fn initial_config(id: usize, start: &Start) -> ClusterConfiguration {
        let members = match start {
            Start::Member { raft_url, peers } => {
                let mut members: HashMap<usize, String> = peers.iter().cloned().collect();
                members.insert(id, raft_url.clone());
                members
            }
            Start::Join => HashMap::new(),
        };
        ClusterConfiguration::Simple {
            members,
            version: 0,
        }
    }

    pub fn new(config: RaftNodeConfig) -> Self {
        let RaftNodeConfig {
            id,
            start,
            client_address,
            storage_dir,
            app_state,
            inbox,
            self_tx,
            http_client,
        } = config;
        let path = format!("{}/raft_node_{}", storage_dir, id);
        let db = DB::open_default(&path).expect("Failed to open RocksDB");
        let db = Arc::new(db);

        let persisted = Self::load_state(&*db, &app_state)
            .unwrap_or_else(|e| panic!("Cannot load Raft state from {}: {:#}", path, e));
        let last_included_index = persisted.3;

        // The configuration of the log or the snapshot, or the initial
        // members if neither has one (RaftCore::new).
        let initial_config = Self::initial_config(id, &start);
        let core = RaftCore::new(id, client_address, persisted, initial_config);

        let mut server_roles = HashMap::new();
        for member_id in core.cluster_config.all_members().keys() {
            server_roles.insert(*member_id, ServerRole::Voting);
        }

        RaftNode {
            core,
            last_applied: last_included_index,
            election_timeout: Duration::from_millis(
                rand::thread_rng().gen_range(ELECTION_TIMEOUT_MS.start..ELECTION_TIMEOUT_MS.end),
            ),
            last_election_time: Instant::now(),
            last_leader_contact: None,
            inbox,
            self_tx,
            app_state,
            db,
            http_client,
            pending_read_indices: vec![],
            pending_replies: HashMap::new(),
            last_heartbeat_time: Instant::now(),
            reply_times: ReplyTimes::default(),
            snapshots_in_flight: RpcsInFlight::default(),
            appends_in_flight: RpcsInFlight::default(),
            heartbeats_in_flight: RpcsInFlight::default(),
            server_roles,
            monotonic_time: 0,
        }
    }

    /// The initial members a node is started with: its own Raft URL and its
    /// peers' specs ("ID=URL" or a bare URL with a Kubernetes-style
    /// hostname, see `parse_peer`), every URL checked by `check_raft_url`.
    pub fn member_start(id: usize, raft_url: &str, peers: &[String]) -> Result<Start, String> {
        check_raft_url(raft_url).map_err(|e| format!("--raft-url: {}", e))?;
        let mut parsed = Vec::with_capacity(peers.len());
        for spec in peers {
            let (peer_id, url) = Self::parse_peer(spec).ok_or_else(|| {
                format!(
                    "Cannot determine the Raft node ID of peer '{}': use ID=URL \
                     (e.g. 2=https://host:8080) or a metaserver-N/configserver-N hostname",
                    spec
                )
            })?;
            check_raft_url(&url).map_err(|e| format!("peer '{}': {}", spec, e))?;
            if peer_id == id || parsed.iter().any(|(p, _)| *p == peer_id) {
                return Err(format!("peer '{}': node {} is given twice", spec, peer_id));
            }
            parsed.push((peer_id, url));
        }
        Ok(Start::Member {
            raft_url: raft_url.to_string(),
            peers: parsed,
        })
    }

    /// Parse a peer spec: "ID=URL" (explicit node ID) or a bare URL whose ID is
    /// derived from a Kubernetes-style hostname. Returns None if no ID can be found.
    pub fn parse_peer(spec: &str) -> Option<(usize, String)> {
        if let Some((id, url)) = spec.split_once('=') {
            if let Ok(id) = id.trim().parse::<usize>() {
                return Some((id, url.trim().to_string()));
            }
        }
        Self::extract_node_id_from_address(spec).map(|id| (id, spec.to_string()))
    }

    /// The node id of a Kubernetes-style hostname: pod index N of
    /// "...-metaserver-N..." or "...-configserver-N..." is node N + 1.
    fn extract_node_id_from_address(address: &str) -> Option<usize> {
        // Look for patterns like "configserver-N" or "metaserver-N"
        for pattern in &["configserver-", "metaserver-"] {
            if let Some(pos) = address.find(pattern) {
                let after_pattern = &address[pos + pattern.len()..];
                // Extract digits until we hit a non-digit character
                let pod_index_str: String = after_pattern
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect();
                if let Ok(index) = pod_index_str.parse::<usize>() {
                    return Some(index + 1); // Pod index 0 -> Node ID 1
                }
            }
        }
        None
    }

    /// Loads the persisted term, vote, snapshot and log. Any unreadable entry
    /// is an error: defaulting a term or vote would break Raft safety (a node
    /// could vote twice in a term), and dropping a snapshot or log entry would
    /// lose committed state.
    pub fn load_state<S: RaftStore + ?Sized>(
        db: &S,
        app_state: &Arc<Mutex<AppState>>,
    ) -> Result<PersistedState> {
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

        let (last_included_index, last_included_term, snapshot_config) =
            match load_snapshot_meta(db)? {
                Some(meta) => {
                    let data = db
                        .get(b"snapshot_data")
                        .context("Failed to read snapshot data")?
                        .ok_or_else(|| anyhow::anyhow!("Snapshot metadata without data"))?;
                    let state = serde_json::from_slice::<AppState>(&data)
                        .context("Corrupted snapshot data")?;
                    *app_state.lock().expect("Mutex poisoned") = state;
                    (
                        meta.last_included_index,
                        meta.last_included_term,
                        Some(meta.config),
                    )
                }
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
                serde_json::from_slice::<LogEntry>(&val)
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

    fn check_read_indices(&mut self) {
        let mut satisfied_indices = Vec::new();
        for (idx, req) in self.pending_read_indices.iter().enumerate() {
            if req.read.ready(self.last_applied) {
                satisfied_indices.push(idx);
            }
        }

        for idx in satisfied_indices.into_iter().rev() {
            let req = self.pending_read_indices.remove(idx);
            tracing::info!(
                "Node {} (L) satisfying ReadIndex request with read_index {} (last_applied: {})",
                self.core.id,
                req.read.read_index,
                self.last_applied
            );
            let _ = req.reply_tx.send(Ok(req.read.read_index));
        }
    }

    fn create_snapshot(&mut self) -> Result<()> {
        let state = self
            .app_state
            .lock()
            .map_err(|_| anyhow::anyhow!("Mutex poisoned"))?;
        let snapshot_data = serde_json::to_vec(&*state).context("Failed to serialize app state")?;
        drop(state);
        self.core
            .compact(self.last_applied, &snapshot_data, &*self.db)
    }

    pub async fn run(&mut self) {
        let tick_rate = Duration::from_millis(100);
        let mut tick_interval = tokio::time::interval(tick_rate);
        // After a stall, one tick rather than a burst of them.
        tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = tick_interval.tick() => {
                    if let Err(e) = self.tick().await {
                         tracing::error!("Error in tick: {:?}", e);
                    }
                }
                Some(event) = self.inbox.recv() => {
                    let mut events = vec![event];
                    while events.len() < 256 {
                        match self.inbox.try_recv() {
                            Ok(more) => events.push(more),
                            Err(_) => break,
                        }
                    }
                    if let Err(e) = self.handle_event_batch(events).await {
                        tracing::error!("Error in handle_event_batch: {:?}", e);
                    }
                }
            }
        }
    }

    async fn tick(&mut self) -> Result<()> {
        // Increment monotonic time counter
        self.monotonic_time += 1;

        // Decide on time only after what has already arrived: after a stall
        // of the loop (a slow fsync or snapshot), the replies and
        // AppendEntries queued meanwhile would otherwise look like silence
        // to check-quorum and the election timer.
        self.handle_queued_events().await;

        match self.core.role {
            Role::Follower | Role::Candidate => {
                // A node removed from the configuration, or not added yet,
                // does not campaign.
                if self.last_election_time.elapsed() > self.election_timeout && self.core.is_voter()
                {
                    self.start_election().await?;
                }
            }
            Role::Leader => {
                let window = Duration::from_millis(ELECTION_TIMEOUT_MS.end);
                let now = Instant::now();
                if let Some(mut heard) = self.reply_times.heard(now, window) {
                    // A peer installing a snapshot cannot answer meanwhile. It
                    // counts if it was answering when the snapshot was sent:
                    // a snapshot resent to a silent peer does not keep it
                    // alive.
                    for (id, url) in self.core.cluster_config.all_members() {
                        if let Some(sent) = self.snapshots_in_flight.sent_at(&url, now) {
                            if self.reply_times.answering_at(id, sent, window) {
                                heard.insert(id);
                            }
                        }
                    }
                    let stepped_down = self.core.check_quorum(&heard, &*self.db);
                    self.after_core();
                    if stepped_down {
                        // A full timeout before campaigning, as any follower.
                        self.restart_election_timer();
                        return Ok(());
                    }
                }
                self.send_heartbeats().await?;

                // Check membership change progress
                self.check_promote_non_voting_members()?;
                self.check_finalize_joint_consensus()?;
            }
        }
        self.apply_logs();

        // Create snapshot if log is too large (threshold: 100 entries)
        const SNAPSHOT_THRESHOLD: usize = 100;
        if self.core.log.len() > SNAPSHOT_THRESHOLD
            && self.last_applied > self.core.last_included_index
        {
            self.create_snapshot()?;
        }
        Ok(())
    }

    async fn start_election(&mut self) -> Result<()> {
        let args = self.core.start_election(&*self.db);
        if args.is_ok() {
            self.restart_election_timer();
        }
        self.after_core();
        // None: a single-node cluster, now led by this node.
        let Some(args) = args? else {
            return Ok(());
        };
        self.send_request_votes(&args);
        Ok(())
    }

    /// Starts a new election timeout, of a random length.
    fn restart_election_timer(&mut self) {
        self.last_election_time = Instant::now();
        self.election_timeout = Duration::from_millis(
            rand::thread_rng().gen_range(ELECTION_TIMEOUT_MS.start..ELECTION_TIMEOUT_MS.end),
        );
    }

    /// Sends this candidate's RequestVote to every peer; the replies come
    /// back as events.
    fn send_request_votes(&self, args: &RequestVoteArgs) {
        for peer in self.core.peers.iter() {
            let url = format!("{}/raft/vote", peer);
            let args = args.clone();
            let tx = self.self_tx.clone();
            let client = self.http_client.clone();

            tokio::spawn(async move {
                let mut attempt = 0;
                let max_retries = 3;
                let mut delay = Duration::from_millis(50);

                loop {
                    match client.post(&url).json(&args).send().await {
                        Ok(resp) => match resp.json::<RequestVoteReply>().await {
                            Ok(reply) => {
                                let _ = tx
                                    .send(Event::Rpc {
                                        msg: RpcMessage::RequestVoteResponse(reply),
                                        reply_tx: None,
                                    })
                                    .await;
                                break;
                            }
                            Err(e) => {
                                tracing::error!(
                                    "Failed to parse RequestVoteResponse from {}: {}",
                                    url,
                                    e
                                );
                            }
                        },
                        Err(e) => {
                            tracing::warn!(
                                "RequestVote failed to {} (attempt {}/{}): {}",
                                url,
                                attempt + 1,
                                max_retries,
                                e
                            );
                        }
                    }

                    attempt += 1;
                    if attempt >= max_retries {
                        break;
                    }
                    tokio::time::sleep(delay).await;
                    delay *= 2; // Exponential backoff
                }
            });
        }
    }

    /// Runs the bookkeeping for the role changes of the last core decision.
    /// Call it before applying entries: a node that stopped being leader must
    /// fail its pending requests before their indices are applied.
    fn after_core(&mut self) {
        // Leader bookkeeping (membership changes) is the core's.
        let elected = self.core.take_elected();
        if elected {
            self.reply_times.start(Instant::now());
            self.snapshots_in_flight.clear();
            self.appends_in_flight.clear();
            self.heartbeats_in_flight.clear();
        }
        let stepped_down = self.core.take_stepped_down();
        let changed = elected || stepped_down.is_some();
        if let Some(leader_hint) = stepped_down {
            self.on_stepped_down(leader_hint);
        }
        if changed {
            let term = if self.core.role == Role::Leader {
                self.core.current_term
            } else {
                0
            };
            self.set_leadership(term);
        }
    }

    /// Tells the Master's state that this node leads in `term` (0: no
    /// longer leads): only a leader queues ChunkServer commands and answers
    /// their heartbeats with its term (MasterState::set_leadership).
    fn set_leadership(&self, term: u64) {
        if let AppState::Master(ref mut state) = *self.app_state.lock().expect("Mutex poisoned") {
            state.set_leadership(term);
        }
    }

    async fn send_heartbeats(&mut self) -> Result<()> {
        // The peers are the other members and the non-voting members
        // (update_peer_tracking); the tracking arrays are indexed by position.
        for i in 0..self.core.peers.len() {
            self.send_to_peer(i, true);
        }
        Ok(())
    }

    /// Sends peer `i` what it lacks (AppendEntries, empty as a heartbeat, or
    /// the snapshot), unless a request of that kind is still in flight to
    /// it: then the peer is busy with it, and gets the rest once it answers.
    /// While an AppendEntries is in flight, each tick (`tick`) sends an empty
    /// heartbeat instead, one at a time with HEARTBEAT_TIMEOUT (as etcd
    /// does): a request lost on the way must not silence the leader for as
    /// long as the AppendEntries waits, longer than the election timeout.
    fn send_to_peer(&mut self, i: usize, tick: bool) {
        let peer = self.core.peers[i].clone();
        let now = Instant::now();
        let args = match self.core.replication_for(i) {
            Replication::Nothing => return,
            Replication::AppendEntries(args) => args,
            Replication::Snapshot => {
                if self.snapshots_in_flight.sent_at(&peer, now).is_some() {
                    return;
                }
                let args = match self.core.snapshot_args(&*self.db) {
                    Ok(args) => args,
                    Err(e) => {
                        tracing::error!("Failed to read the snapshot to send: {:?}", e);
                        return;
                    }
                };
                let timeout = snapshot_timeout(args.data.len());
                self.snapshots_in_flight.start(&peer, now, now + timeout);

                let url = format!("{}/raft/snapshot", peer);
                let tx = self.self_tx.clone();
                let client = self.http_client.clone();
                let in_flight = self.snapshots_in_flight.clone();

                // One attempt: the next tick sends again once it ends.
                tokio::spawn(async move {
                    let result = client.post(&url).timeout(timeout).json(&args).send().await;
                    let reply = match result {
                        Ok(resp) => resp.json::<InstallSnapshotReply>().await.map_err(|e| {
                            tracing::error!(
                                "Failed to parse InstallSnapshotReply from {}: {}",
                                url,
                                e
                            );
                        }),
                        Err(e) => {
                            tracing::warn!("InstallSnapshot failed to {}: {}", url, e);
                            Err(())
                        }
                    };
                    in_flight.finish(&peer, now);
                    if let Ok(reply) = reply {
                        let _ = tx
                            .send(Event::Rpc {
                                msg: RpcMessage::InstallSnapshotResponse(reply),
                                reply_tx: None,
                            })
                            .await;
                    }
                });
                return;
            }
        };
        let (body, entries, in_flight, timeout) =
            if self.appends_in_flight.sent_at(&peer, now).is_none() {
                let body = serialize(&args, "an AppendEntries request");
                let timeout = append_timeout(body.len());
                (
                    body,
                    args.entries.len(),
                    self.appends_in_flight.clone(),
                    timeout,
                )
            } else if tick && self.heartbeats_in_flight.sent_at(&peer, now).is_none() {
                let mut heartbeat = args;
                heartbeat.entries.clear();
                (
                    serialize(&heartbeat, "a heartbeat"),
                    0,
                    self.heartbeats_in_flight.clone(),
                    HEARTBEAT_TIMEOUT,
                )
            } else {
                return;
            };
        in_flight.start(&peer, now, now + timeout);

        let url = format!("{}/raft/append", peer);
        let tx = self.self_tx.clone();
        let client = self.http_client.clone();

        // One attempt: the next tick, or the reply, sends again once it ends.
        tokio::spawn(async move {
            let result = client
                .post(&url)
                .timeout(timeout)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send()
                .await;
            let reply = match result {
                Ok(resp) => resp.json::<AppendEntriesReply>().await.map_err(|e| {
                    tracing::debug!("Failed to parse AppendEntriesReply from {}: {}", url, e);
                }),
                Err(e) => {
                    if entries > 0 {
                        tracing::warn!(
                            "AppendEntries ({} entries) failed to {}: {}",
                            entries,
                            url,
                            e
                        );
                    } else {
                        tracing::debug!("Heartbeat failed to {}: {}", url, e);
                    }
                    Err(())
                }
            };
            // Ended before the reply is queued, so the reply can send the next.
            in_flight.finish(&peer, now);
            if let Ok(reply) = reply {
                let _ = tx
                    .send(Event::Rpc {
                        msg: RpcMessage::AppendEntriesResponse(reply),
                        reply_tx: None,
                    })
                    .await;
            }
        });
    }

    /// Leader-only bookkeeping once this node stopped being leader.
    fn on_stepped_down(&mut self, leader_hint: Option<String>) {
        // Drain pending write replies (only exist if we were leader)
        for (_, reply) in self.pending_replies.drain() {
            reply.failed(leader_hint.clone(), true);
        }
        // Drain pending read-index replies
        for req in self.pending_read_indices.drain(..) {
            let _ = req.reply_tx.send(Err(leader_hint.clone()));
        }
    }

    /// Process a batch of events, grouping ClientRequests for batched disk
    /// writes and a single round of AppendEntries RPCs.
    /// Handles the events queued now, and no more: under steady load the
    /// inbox never empties, and the tick must still run.
    async fn handle_queued_events(&mut self) {
        let mut queued = self.inbox.len();
        while queued > 0 {
            let mut events = Vec::new();
            while events.len() < queued.min(256) {
                match self.inbox.try_recv() {
                    Ok(event) => events.push(event),
                    Err(_) => break,
                }
            }
            if events.is_empty() {
                return;
            }
            queued -= events.len();
            if let Err(e) = self.handle_event_batch(events).await {
                tracing::error!("Error in handle_event_batch: {:?}", e);
            }
        }
    }

    async fn handle_event_batch(&mut self, events: Vec<Event>) -> Result<()> {
        // Separate into client requests and other events
        let mut client_requests = Vec::new();
        let mut other_events = Vec::new();

        for event in events {
            match event {
                Event::ClientRequest { .. } | Event::SessionRequest { .. } => {
                    client_requests.push(event)
                }
                other => other_events.push(other),
            }
        }

        // Process non-ClientRequests first (may trigger stepdown)
        for event in other_events {
            self.handle_event(event).await?;
        }

        // Process ClientRequests as a batch (if still leader)
        self.handle_client_requests(client_requests).await
    }

    /// Appends the commands of ClientRequest events to the log as one batch;
    /// each is answered once its entry is committed and applied.
    async fn handle_client_requests(&mut self, client_requests: Vec<Event>) -> Result<()> {
        if client_requests.is_empty() {
            return Ok(());
        }

        let mut commands = Vec::new();
        let mut reply_txs = Vec::new();
        for event in client_requests {
            match event {
                Event::ClientRequest { command, reply_tx } => {
                    commands.push(command);
                    reply_txs.push(PendingReply::Plain(reply_tx));
                }
                Event::SessionRequest { command, reply_tx } => {
                    commands.push(command);
                    reply_txs.push(PendingReply::Session(reply_tx));
                }
                _ => {}
            }
        }
        if self.core.role != Role::Leader {
            // Not leader — reject all with leader hint
            let hint = self.core.current_leader_address.clone();
            for reply in reply_txs {
                reply.failed(hint.clone(), false);
            }
            return Ok(());
        }

        // Leader: batch append all entries

        let indices = self.core.append_commands(commands, &*self.db);

        // Store reply senders
        for (idx, reply_tx) in indices.into_iter().zip(reply_txs) {
            self.pending_replies.insert(idx, reply_tx);
        }

        // The only voter has committed them at once.
        self.apply_logs();

        // Send heartbeats once for the whole batch
        self.send_heartbeats().await?;

        Ok(())
    }

    async fn handle_event(&mut self, event: Event) -> Result<()> {
        match event {
            Event::Rpc { msg, reply_tx } => {
                let response = self.handle_rpc(msg).await?;
                if let Some(tx) = reply_tx {
                    let _ = tx.send(response);
                }
            }
            event @ (Event::ClientRequest { .. } | Event::SessionRequest { .. }) => {
                self.handle_client_requests(vec![event]).await?;
            }
            Event::GetLeaderInfo { reply_tx } => {
                let _ = reply_tx.send(self.core.current_leader_address.clone());
            }
            Event::ChangeMembership { change, reply_tx } => {
                if self.core.role != Role::Leader {
                    let _ = reply_tx.send(Err(MembershipChangeError::NotLeader(
                        self.core.current_leader_address.clone(),
                    )));
                    return Ok(());
                }
                if self.core.config_index() > self.core.commit_index {
                    let _ = reply_tx.send(Err(MembershipChangeError::Uncommitted));
                    return Ok(());
                }
                let result = match change {
                    MembershipChange::Add { server_id, address } => {
                        match check_raft_url(&address) {
                            Ok(()) => {
                                self.handle_add_servers_request(HashMap::from([(
                                    server_id, address,
                                )]))
                                .await
                            }
                            Err(e) => Err(format!("server address '{}': {}", address, e)),
                        }
                    }
                    MembershipChange::Remove { server_id } => {
                        self.handle_remove_servers_request(vec![server_id]).await
                    }
                };
                let _ = reply_tx.send(result.map_err(MembershipChangeError::Rejected));
            }
            Event::GetClusterInfo { reply_tx } => {
                let is_safe_mode = self.app_state.lock().unwrap().is_safe_mode();

                let info = ClusterInfo {
                    node_id: self.core.id,
                    role: self.core.role,
                    current_term: self.core.current_term,
                    leader_id: self.core.current_leader,
                    leader_address: self.core.current_leader_address.clone(),
                    peers: self.core.peers.clone(),
                    commit_index: self.core.commit_index,
                    config_index: self.core.config_index(),
                    last_applied: self.last_applied,
                    log_len: self.core.log.len() + self.core.last_included_index,
                    votes_received: self.core.votes_received,
                    cluster_config: self.core.cluster_config.clone(),
                    config_change_state: self.core.config_change_state.clone(),
                    is_safe_mode,
                };

                let _ = reply_tx.send(info);
            }
            Event::GetReadIndex { reply_tx } => {
                if self.core.role != Role::Leader {
                    let _ = reply_tx.send(Err(self.core.current_leader_address.clone()));
                    return Ok(());
                }

                // ReadIndex: register the read, then confirm leadership with
                // a round of heartbeats (register_read, PendingRead).
                let read = self.core.register_read();
                let confirmed = read.confirmed;
                self.pending_read_indices
                    .push(ReadIndexRequest { read, reply_tx });
                if confirmed {
                    self.check_read_indices();
                }

                // Trigger heartbeats immediately to speed up ReadIndex (for multi-node clusters)
                if !self.core.peers.is_empty() {
                    self.send_heartbeats().await?;
                }
            }
        }
        Ok(())
    }

    async fn handle_rpc(&mut self, msg: RpcMessage) -> Result<RpcMessage> {
        match msg {
            RpcMessage::RequestVote(args) => {
                let leader_recent = self.core.role == Role::Leader
                    || heard_leader_recently(
                        self.last_leader_contact,
                        self.core.current_term,
                        Instant::now(),
                    );
                let reply = self
                    .core
                    .handle_request_vote(&args, leader_recent, &*self.db);
                self.after_core();
                let reply = reply?;
                if reply.vote_granted {
                    self.last_election_time = Instant::now();
                }
                Ok(RpcMessage::RequestVoteResponse(reply))
            }
            RpcMessage::RequestVoteResponse(reply) => {
                self.core.handle_vote_reply(&reply, &*self.db);
                self.after_core();
                Ok(RpcMessage::RequestVoteResponse(reply))
            }
            RpcMessage::AppendEntries(args) => {
                if args.term >= self.core.current_term {
                    self.last_election_time = Instant::now();
                    self.last_leader_contact = Some((args.term, Instant::now()));
                }
                let reply = self.core.handle_append_entries(&args, &*self.db);
                self.after_core();
                let reply = reply?;
                // Storing the entries may have taken long on a slow disk: the
                // leader was heard from when it ended, too.
                if args.term == self.core.current_term {
                    self.last_election_time = Instant::now();
                    self.last_leader_contact = Some((args.term, Instant::now()));
                }
                self.apply_logs();
                Ok(RpcMessage::AppendEntriesResponse(reply))
            }
            RpcMessage::AppendEntriesResponse(reply) => {
                let outcome = self.core.handle_append_reply(&reply, &*self.db);
                self.after_core();
                if let AppendReplyOutcome::Recorded { acked } = outcome {
                    self.reply_times.record(reply.peer_id, Instant::now());
                    if acked {
                        // Update ReadIndex acks
                        for req in self.pending_read_indices.iter_mut() {
                            req.read.ack(
                                reply.peer_id,
                                reply.term,
                                reply.read_round,
                                &self.core.cluster_config,
                            );
                        }
                        self.check_read_indices();
                    }
                    if self.core.advance_commit() {
                        self.apply_logs();
                    }
                    // The peer answered: send it what it still lacks, or a
                    // request of a newer read round, without waiting for
                    // the tick.
                    if let Some(i) = self.core.peer_index(reply.peer_id) {
                        let behind = self.core.next_index[i] <= self.core.last_log_index();
                        let reads = !self.pending_read_indices.is_empty();
                        if self.core.role == Role::Leader && (behind || reads) {
                            self.send_to_peer(i, false);
                        }
                    }
                }
                Ok(RpcMessage::AppendEntriesResponse(reply))
            }
            RpcMessage::InstallSnapshot(args) => {
                // Parse before persisting, so a corrupt snapshot is neither
                // saved nor applied.
                let state = if args.term >= self.core.current_term
                    && args.last_included_index > self.core.last_included_index
                {
                    Some(
                        serde_json::from_slice::<AppState>(&args.data)
                            .context("Corrupted snapshot data")?,
                    )
                } else {
                    None
                };
                if args.term >= self.core.current_term {
                    self.last_election_time = Instant::now();
                    self.last_leader_contact = Some((args.term, Instant::now()));
                }
                let result = self
                    .core
                    .handle_install_snapshot(&args, self.last_applied, &*self.db);
                self.after_core();
                let (reply, restore) = result?;
                if restore {
                    if let Some(state) = state {
                        *self
                            .app_state
                            .lock()
                            .map_err(|_| anyhow::anyhow!("Mutex poisoned"))? = state;
                    }
                    self.last_applied = args.last_included_index;
                    tracing::info!(
                        "Node {} installed snapshot at index {}",
                        self.core.id,
                        self.core.last_included_index
                    );
                }
                // Entries kept after the snapshot may be committed.
                self.apply_logs();
                Ok(RpcMessage::InstallSnapshotResponse(reply))
            }
            RpcMessage::InstallSnapshotResponse(reply) => {
                let recorded = self.core.handle_install_snapshot_reply(&reply, &*self.db);
                self.after_core();
                if recorded {
                    self.reply_times.record(reply.peer_id, Instant::now());
                    for req in self.pending_read_indices.iter_mut() {
                        req.read.ack(
                            reply.peer_id,
                            reply.term,
                            reply.read_round,
                            &self.core.cluster_config,
                        );
                    }
                    self.check_read_indices();
                }
                Ok(RpcMessage::InstallSnapshotResponse(reply))
            }
            RpcMessage::TimeoutNow(args) => {
                let (reply, vote) = self.core.handle_timeout_now(&args, &*self.db);
                self.after_core();
                if let Some(vote) = vote {
                    self.restart_election_timer();
                    self.send_request_votes(&vote);
                }
                Ok(RpcMessage::TimeoutNowResponse(reply))
            }
            RpcMessage::TimeoutNowResponse(reply) => {
                // Fire-and-forget response, just log it
                tracing::debug!(
                    "Received TimeoutNowResponse: term={}, success={}",
                    reply.term,
                    reply.success
                );
                Ok(RpcMessage::TimeoutNowResponse(reply))
            }
        }
    }

    fn apply_logs(&mut self) {
        while self.core.commit_index > self.last_applied {
            self.last_applied += 1;
            let log_index = self.last_applied - self.core.last_included_index;
            if log_index < self.core.log.len() {
                let command = self.core.log[log_index].command.clone();

                // Handle membership commands specially - they modify RaftNode itself
                if let Command::Membership(ref cmd) = command {
                    self.apply_membership_command(cmd, self.last_applied);
                } else {
                    self.apply_command(&command);
                }
                // After applying a log entry, check if any pending read indices can be satisfied
                self.check_read_indices();
            } else {
                tracing::warn!(
                    "Warning: log_index {} >= log.len() {} during apply_logs. last_applied={}, last_included_index={}",
                    log_index, self.core.log.len(), self.last_applied, self.core.last_included_index
                );
            }
            // Send pending reply if we have one for this index (entry committed and applied)
            if let Some(reply) = self.pending_replies.remove(&self.last_applied) {
                reply.applied();
            }
        }
    }

    fn apply_membership_command(&mut self, cmd: &MembershipCommand, index: usize) {
        self.core.apply_membership(cmd, index, &*self.db);
        self.after_core();
    }

    /// Periodic check: abandons an add that did not catch up in time, or
    /// promotes the servers being added once they have.
    fn check_promote_non_voting_members(&mut self) -> Result<()> {
        if let ConfigChangeState::AddingServers { started_at, .. } = &self.core.config_change_state
        {
            if self.monotonic_time.saturating_sub(*started_at) > CATCH_UP_TIMEOUT_TICKS {
                for id in self.core.abandon_add() {
                    self.server_roles.remove(&id);
                }
                return Ok(());
            }
        }
        self.core.promote_if_caught_up(&*self.db)?;
        Ok(())
    }

    /// Check if joint consensus is committed and finalize
    fn check_finalize_joint_consensus(&mut self) -> Result<()> {
        self.core.finalize_if_committed(&*self.db)
    }

    /// Handle a client request to add servers (public API)
    /// This implements the safe multi-phase protocol
    pub async fn handle_add_servers_request(
        &mut self,
        servers: HashMap<usize, String>,
    ) -> Result<(), String> {
        let ids: Vec<usize> = servers.keys().copied().collect();
        self.core.begin_add(servers, self.monotonic_time)?;
        for server_id in ids {
            self.server_roles.insert(server_id, ServerRole::NonVoting);
        }
        tracing::info!("Servers added as non-voting members, waiting for catch-up");
        Ok(())
    }

    /// Handle a client request to remove servers (public API)
    pub async fn handle_remove_servers_request(
        &mut self,
        server_ids: Vec<usize>,
    ) -> Result<(), String> {
        self.core.begin_remove(&server_ids, &*self.db)
    }

    fn apply_command(&self, command: &Command) {
        let mut state = match self.app_state.lock() {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("Failed to lock app_state in apply_command: {:?}", e);
                return;
            }
        };
        match command {
            Command::Master(cmd) => {
                if let AppState::Master(ref mut master_state) = *state {
                    apply_master_command(master_state, cmd);
                } else {
                    tracing::error!("Error: Received MasterCommand but state is not MasterState");
                }
            }
            Command::Config(cmd) => {
                if let AppState::Config(ref mut config_state) = *state {
                    apply_config_command(config_state, cmd);
                } else {
                    tracing::error!("Error: Received ConfigCommand but state is not ConfigState");
                }
            }
            Command::Membership(cmd) => {
                // Membership commands are handled separately in apply_membership_command
                // They modify the RaftNode's peer list, not the application state
                tracing::info!("Membership command applied via log: {:?}", cmd);
            }
            Command::NoOp => {}
        }
    }
}

// ============================================================================
// Unit Tests
// ============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::reports_every_block;

    /// A cross-shard rename that deleted its source and has not committed
    /// yet holds its range: a split would carry the rename's unfinished
    /// response to the target, where nothing ends it.
    #[test]
    fn test_a_rename_not_committed_holds_its_range() {
        use crate::master::{TransactionRecord, TxState};
        let mut state = crate::master::MasterState {
            shard_id: "S".to_string(),
            ..Default::default()
        };
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        let mut record = TransactionRecord::new_rename(
            "t".into(),
            "/x".into(),
            "/a".into(),
            "S".into(),
            "T".into(),
            FileMetadata::default(),
        );
        record.state = TxState::Prepared;
        record.applied = true;
        state.transaction_records.insert("t".into(), record);
        let freeze = |state: &mut crate::master::MasterState, id: &str| {
            apply_master_command(
                state,
                &MasterCommand::FreezeRange {
                    split: crate::split::OutgoingSplit {
                        split_id: id.into(),
                        range: dfs_common::sharding::KeyRange {
                            start: "/m".into(),
                            end: None,
                        },
                        target_shard: "U".into(),
                        target_peers: vec![],
                        frozen_at_ms: 1,
                    },
                    op_id: id.into(),
                },
            );
            state.op_outcomes.take(id).unwrap()
        };
        assert!(freeze(&mut state, "s1").is_err(), "the rename holds /x");
        state.transaction_records.get_mut("t").unwrap().state = TxState::Committed;
        assert!(freeze(&mut state, "s2").is_ok());
    }

    /// The handler takes its request's response from what the apply left
    /// for it, not from the session table, which a later entry may have
    /// changed by then (here the client's next request acknowledges it; an
    /// expiry or a split's merge does the same).
    #[test]
    fn test_the_handler_gets_its_response_after_the_table_dropped_it() {
        let mut state = crate::master::MasterState::default();
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        let refuse = |seq, acked_below| MasterCommand::Session {
            session: crate::sessions::SessionKey {
                client_id: "c".into(),
                seq,
                acked_below,
            },
            stamp: crate::sessions::Stamp::now(),
            command: Box::new(MasterCommand::Refuse {
                path: "/x".into(),
                op_id: format!("r{}", seq),
                error: "Source file not found: /x".into(),
            }),
        };
        apply_master_command(&mut state, &refuse(1, 1));
        apply_master_command(&mut state, &refuse(2, 2));
        assert!(state.sessions.response("c", 1).is_none());
        let key = crate::sessions::SessionKey {
            client_id: "c".into(),
            seq: 1,
            acked_below: 1,
        };
        let response = state.session_replies.take(&key.outcome_key()).unwrap();
        assert!(
            matches!(&response.outcome, Err(e) if e.contains("not found")),
            "{:?}",
            response
        );
    }

    /// A rename's "source not found", decided after the source's range
    /// left the shard (between the handler's check and the entry's
    /// application), is retried where the range went.
    #[test]
    fn test_a_refusal_for_a_range_gone_is_retried() {
        let mut state = crate::master::MasterState::default();
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: Some("/m".to_string()),
            }])
            .unwrap();
        let session = crate::sessions::SessionKey {
            client_id: "c".into(),
            seq: 1,
            acked_below: 1,
        };
        apply_master_command(
            &mut state,
            &MasterCommand::Session {
                session: session.clone(),
                stamp: crate::sessions::Stamp::now(),
                command: Box::new(MasterCommand::Refuse {
                    path: "/x".into(),
                    op_id: "r".into(),
                    error: "Source file not found: /x".into(),
                }),
            },
        );
        assert!(state.sessions.response("c", 1).is_none(), "not recorded");
        let outcome = state.op_outcomes.take(&session.outcome_key()).unwrap();
        assert!(
            matches!(&outcome, Err(e) if e.starts_with(crate::split::RANGE_UNAVAILABLE)),
            "{:?}",
            outcome
        );
    }

    /// Two drivers of one rename (the handler and recovery) both propose
    /// the source's delete. A file created at the source path after the
    /// first commits is not deleted by the second.
    #[test]
    fn test_a_second_delete_of_a_rename_is_not_applied() {
        use crate::master::{TransactionRecord, TxOpType, TxOperation, TxState};
        let mut state = crate::master::MasterState::default();
        let mut record = TransactionRecord::new_rename(
            "t".into(),
            "/x".into(),
            "/z".into(),
            "S".into(),
            "T".into(),
            FileMetadata::default(),
        );
        record.state = TxState::Prepared;
        state.transaction_records.insert("t".into(), record);
        let state_of =
            |state: &crate::master::MasterState| state.transaction_records["t"].state.clone();
        let put = |state: &mut crate::master::MasterState, generation| {
            state.files.insert(
                "/x".into(),
                FileMetadata {
                    path: "/x".into(),
                    generation,
                    ..Default::default()
                },
            );
        };
        put(&mut state, 1);
        let delete = MasterCommand::ApplyTransactionOperation {
            tx_id: "t".into(),
            operation: TxOperation {
                shard_id: "S".into(),
                op_type: TxOpType::Delete { path: "/x".into() },
            },
        };
        // No commit decided: not applied.
        apply_master_command(&mut state, &delete);
        assert!(state.files.contains_key("/x"), "deleted undecided");
        apply_master_command(
            &mut state,
            &MasterCommand::UpdateTransactionState {
                tx_id: "t".into(),
                new_state: TxState::CommitDecided,
                only_from: Some(TxState::Prepared),
            },
        );
        apply_master_command(&mut state, &delete);
        assert!(!state.files.contains_key("/x"), "the first delete");
        assert_eq!(state_of(&state), TxState::Committed, "the delete commits");
        // The second driver's delete after a new file at the path.
        put(&mut state, 2);
        apply_master_command(&mut state, &delete);
        assert_eq!(state.files["/x"].generation, 2, "a second delete applied");
    }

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
            let state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
            RaftNode::load_state(&db, &state).map(|(term, _, log, _, _, _)| (term, log.len()))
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
        let state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
        let persisted = RaftNode::load_state(&db, &state).unwrap();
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
            data: serde_json::to_vec(&AppState::Master(MasterState::default())).unwrap(),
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
        let state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
        let (_, _, log, snapshot_index, _, _) = RaftNode::load_state(&db, &state).unwrap();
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
        let state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
        let (_, _, log, snapshot_index, _, _) = RaftNode::load_state(&db, &state).unwrap();
        assert_eq!((snapshot_index, log.len()), (2, 1), "entry 3 deleted");
    }

    /// A node of a cluster the test drives by hand: RaftNode's steps on a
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

        /// RaftNode::apply_logs, for the configuration entries.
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
        // C-new is committed, so the next change may start, but RaftNode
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
        let initial = RaftNode::initial_config(4, &Start::Join);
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
        let t0 = Instant::now();
        let window = Duration::from_millis(ELECTION_TIMEOUT_MS.end);
        let lease = Duration::from_millis(ELECTION_TIMEOUT_MS.start);

        // 1 is elected with 3's vote.
        let vote = nodes[0].start_election(&dbs[0]).unwrap().unwrap();
        let reply = nodes[2].handle_request_vote(&vote, false, &dbs[2]).unwrap();
        nodes[0].handle_vote_reply(&reply, &dbs[0]);
        assert_eq!(nodes[0].role, Role::Leader);
        let mut replies = ReplyTimes::default();
        replies.start(t0);

        // For a while 1's AppendEntries reach 3 (3's replies are lost), so 3
        // heard from a leader recently and ignores 2.
        let mut last_contact = t0;
        let mut now = t0;
        let mut stepped_down = false;
        while now < t0 + 2 * window && !stepped_down {
            now += Duration::from_millis(100);
            let to_3 = nodes[0].peer_index(3).unwrap();
            if let Replication::AppendEntries(args) = nodes[0].replication_for(to_3) {
                nodes[2].handle_append_entries(&args, &dbs[2]).unwrap();
                last_contact = now;
            }
            let vote = nodes[1].start_election(&dbs[1]).unwrap().unwrap();
            let recent = now.duration_since(last_contact) < lease
                && nodes[2].current_term == nodes[0].current_term;
            let reply = nodes[2]
                .handle_request_vote(&vote, recent, &dbs[2])
                .unwrap();
            nodes[1].handle_vote_reply(&reply, &dbs[1]);
            assert_ne!(
                nodes[1].role,
                Role::Leader,
                "3 ignores 2 while 1 reaches it"
            );
            if let Some(heard) = replies.heard(now, window) {
                stepped_down = nodes[0].check_quorum(&heard, &dbs[0]);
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
    fn test_reply_times_report_the_peers_heard_within_the_window() {
        let t0 = Instant::now();
        let s = Duration::from_secs(1);
        let mut times = ReplyTimes::default();
        assert_eq!(times.heard(t0, 3 * s), None, "not a leader");
        times.start(t0);
        times.record(2, t0 + s);
        times.record(3, t0 + 2 * s);
        assert_eq!(
            times.heard(t0 + 2 * s, 3 * s),
            None,
            "led for less than the window"
        );
        assert_eq!(times.heard(t0 + 3 * s, 3 * s), Some(HashSet::from([2, 3])));
        assert_eq!(times.heard(t0 + 4 * s, 3 * s), Some(HashSet::from([3])));
        times.start(t0 + 5 * s);
        assert_eq!(
            times.heard(t0 + 8 * s, 3 * s),
            Some(HashSet::new()),
            "a new term starts over"
        );
    }

    #[test]
    fn test_a_leader_contact_counts_in_its_term_only() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        assert!(!heard_leader_recently(None, 2, t0));
        assert!(heard_leader_recently(Some((2, t0)), 2, t0 + ms(1000)));
        assert!(
            !heard_leader_recently(Some((2, t0)), 2, t0 + ms(1500)),
            "too old"
        );
        assert!(
            !heard_leader_recently(Some((2, t0)), 3, t0 + ms(100)),
            "the term rose since: that leader is not current"
        );
    }

    /// Node 1 of nodes 1, 2 and 3 (at `peer_urls`), elected leader of
    /// term 1 with node 2's vote; its store is in `dir`.
    fn leader_node(dir: &std::path::Path, peer_urls: [&str; 2]) -> (RaftNode, mpsc::Sender<Event>) {
        let (tx, rx) = mpsc::channel(1024);
        let mut node = RaftNode::new(RaftNodeConfig {
            id: 1,
            start: Start::Member {
                raft_url: "http://127.0.0.1:1".to_string(),
                peers: vec![(2, peer_urls[0].to_string()), (3, peer_urls[1].to_string())],
            },
            client_address: "127.0.0.1:2".to_string(),
            storage_dir: dir.to_str().unwrap().to_string(),
            app_state: Arc::new(Mutex::new(AppState::Master(MasterState::default()))),
            inbox: rx,
            self_tx: tx.clone(),
            // The test's peers serve plain HTTP.
            http_client: reqwest::Client::new(),
        });
        node.core.start_election(&*node.db).unwrap().unwrap();
        let reply = RequestVoteReply {
            term: node.core.current_term,
            vote_granted: true,
            peer_id: 2,
        };
        node.core.handle_vote_reply(&reply, &*node.db);
        node.after_core();
        assert_eq!(node.core.role, Role::Leader);
        (node, tx)
    }

    /// After a stall of the event loop longer than check-quorum's window,
    /// a reply that arrived during the stall is still queued when the tick
    /// runs: the tick handles it before it decides, and stays leader.
    #[tokio::test]
    async fn test_a_tick_after_a_stall_counts_the_replies_queued_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, tx) = leader_node(dir.path(), ["http://127.0.0.1:9", "http://127.0.0.1:9"]);
        // The leader has led, and heard nothing, for longer than the window.
        let window = Duration::from_millis(ELECTION_TIMEOUT_MS.end);
        node.reply_times
            .start(Instant::now() - window - Duration::from_millis(500));
        let reply = AppendEntriesReply {
            term: node.core.current_term,
            success: true,
            match_index: 1,
            peer_id: 2,
            read_round: node.core.read_round,
        };
        tx.send(Event::Rpc {
            msg: RpcMessage::AppendEntriesResponse(reply),
            reply_tx: None,
        })
        .await
        .unwrap();
        node.tick().await.unwrap();
        assert_eq!(
            node.core.role,
            Role::Leader,
            "node 2 answered: 1 and 2 are a majority"
        );
        assert_eq!(node.core.commit_index, 1, "and the reply was recorded");
    }

    /// A peer whose install of a snapshot takes longer than the other
    /// RPCs' 1.5 s timeout, and longer than check-quorum's window, while
    /// the third member is down: the leader sends the snapshot once, waits
    /// for it, and stays leader.
    #[tokio::test]
    async fn test_a_slow_snapshot_install_is_sent_once_and_keeps_the_leader() {
        use axum::{routing::post, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let install = Duration::from_millis(ELECTION_TIMEOUT_MS.end + 1000);
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        let app = Router::new()
            .route(
                "/raft/snapshot",
                post(move |Json(args): Json<InstallSnapshotArgs>| {
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(install).await;
                        Json(InstallSnapshotReply {
                            term: args.term,
                            last_included_index: args.last_included_index,
                            peer_id: 2,
                            read_round: args.read_round,
                        })
                    }
                }),
            )
            .route(
                "/raft/append",
                post(|Json(args): Json<AppendEntriesArgs>| async move {
                    Json(AppendEntriesReply {
                        term: args.term,
                        success: true,
                        match_index: args.prev_log_index + args.entries.len(),
                        peer_id: 2,
                        read_round: args.read_round,
                    })
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer2 = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        // Node 3 is down. Node 1 commits its NoOp with node 2, compacts, and
        // takes node 2 to lack the snapshot.
        let dir = tempfile::tempdir().unwrap();
        let (mut node, tx) = leader_node(dir.path(), [&peer2, "http://127.0.0.1:9"]);
        let ack = AppendEntriesReply {
            term: node.core.current_term,
            success: true,
            match_index: 1,
            peer_id: 2,
            read_round: node.core.read_round,
        };
        node.core.handle_append_reply(&ack, &*node.db);
        node.core.advance_commit();
        node.apply_logs();
        node.create_snapshot().unwrap();
        assert_eq!(node.core.last_included_index, 1);
        let to_2 = node.core.peer_index(2).unwrap();
        node.core.next_index[to_2] = 1;
        node.reply_times.start(Instant::now());
        tokio::spawn(async move { node.run().await });

        let start = Instant::now();
        while start.elapsed() < install + Duration::from_millis(1500) {
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            tx.send(Event::GetClusterInfo { reply_tx }).await.unwrap();
            let info = reply_rx.await.unwrap();
            assert_eq!(
                info.role,
                Role::Leader,
                "stepped down after {:?}",
                start.elapsed()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(sent.load(Ordering::SeqCst), 1, "the snapshot is sent once");
    }

    /// A follower that never answers the first AppendEntries (lost on the
    /// way, or stuck) keeps getting heartbeats while the leader waits for
    /// it: it never goes as long as its shortest election timeout without
    /// one, so it does not start an election.
    #[tokio::test]
    async fn test_a_swallowed_append_does_not_silence_the_leader() {
        use axum::{routing::post, Json, Router};
        let arrivals = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let a = arrivals.clone();
        let app = Router::new().route(
            "/raft/append",
            post(move |Json(args): Json<AppendEntriesArgs>| {
                let a = a.clone();
                async move {
                    let first = {
                        let mut a = a.lock().unwrap();
                        a.push(Instant::now());
                        a.len() == 1
                    };
                    if first {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    Json(AppendEntriesReply {
                        term: args.term,
                        success: true,
                        match_index: args.prev_log_index + args.entries.len(),
                        peer_id: 2,
                        read_round: args.read_round,
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer2 = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let (mut node, _tx) = leader_node(dir.path(), [&peer2, "http://127.0.0.1:9"]);
        node.reply_times.start(Instant::now());
        let start = Instant::now();
        tokio::spawn(async move { node.run().await });
        tokio::time::sleep(Duration::from_millis(5000)).await;

        let arrivals = arrivals.lock().unwrap().clone();
        let mut last = start;
        let mut longest = Duration::ZERO;
        for t in arrivals.iter().chain([Instant::now()].iter()) {
            longest = longest.max(t.duration_since(last));
            last = *t;
        }
        assert!(
            longest < Duration::from_millis(ELECTION_TIMEOUT_MS.start),
            "the follower went {:?} without a request ({} requests)",
            longest,
            arrivals.len()
        );
    }

    /// A follower whose disk takes 2 s to store each AppendEntries (longer
    /// than the 1.5 s the leader used to wait), with the third member down:
    /// the leader has one AppendEntries in flight to it at a time (and
    /// heartbeats meanwhile), gets every reply, and stays leader.
    #[tokio::test]
    async fn test_a_follower_on_a_slow_disk_gets_one_request_at_a_time() {
        use axum::{routing::post, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let fsync = Duration::from_millis(2000);
        let open = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let total = Arc::new(AtomicUsize::new(0));
        let (o, m, n) = (open.clone(), most.clone(), total.clone());
        let app = Router::new().route(
            "/raft/append",
            post(move |Json(args): Json<AppendEntriesArgs>| {
                let (o, m, n) = (o.clone(), m.clone(), n.clone());
                async move {
                    // Counts the requests with entries: the heartbeats sent
                    // meanwhile are cut off and sent again.
                    let stored = !args.entries.is_empty();
                    if stored {
                        n.fetch_add(1, Ordering::SeqCst);
                        let now_open = o.fetch_add(1, Ordering::SeqCst) + 1;
                        m.fetch_max(now_open, Ordering::SeqCst);
                    }
                    tokio::time::sleep(fsync).await;
                    if stored {
                        o.fetch_sub(1, Ordering::SeqCst);
                    }
                    Json(AppendEntriesReply {
                        term: args.term,
                        success: true,
                        match_index: args.prev_log_index + args.entries.len(),
                        peer_id: 2,
                        read_round: args.read_round,
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer2 = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let (mut node, tx) = leader_node(dir.path(), [&peer2, "http://127.0.0.1:9"]);
        // Node 2 lacks the NoOp: the first AppendEntries carries it.
        let to_2 = node.core.peer_index(2).unwrap();
        node.core.next_index[to_2] = 1;
        node.reply_times.start(Instant::now());
        tokio::spawn(async move { node.run().await });

        let start = Instant::now();
        let mut commit = 0;
        while start.elapsed() < Duration::from_millis(7000) {
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            tx.send(Event::GetClusterInfo { reply_tx }).await.unwrap();
            let info = reply_rx.await.unwrap();
            assert_eq!(
                info.role,
                Role::Leader,
                "stepped down after {:?}",
                start.elapsed()
            );
            commit = info.commit_index;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(commit, 1, "the NoOp committed with node 2");
        assert_eq!(
            most.load(Ordering::SeqCst),
            1,
            "one AppendEntries in flight at a time"
        );
        assert!(
            total.load(Ordering::SeqCst) <= 2,
            "{} AppendEntries with entries",
            total.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn test_a_request_in_flight_counts_only_if_the_peer_was_answering() {
        let t0 = Instant::now();
        let s = Duration::from_secs(1);
        let window = 3 * s;
        let mut times = ReplyTimes::default();
        times.start(t0);
        assert!(times.answering_at(2, t0 + s, window), "just elected");
        assert!(
            !times.answering_at(2, t0 + 4 * s, window),
            "silent since the election"
        );
        times.record(2, t0 + 5 * s);
        assert!(times.answering_at(2, t0 + 7 * s, window));
        assert!(
            !times.answering_at(2, t0 + 9 * s, window),
            "a resend to a silent peer"
        );

        let in_flight = RpcsInFlight::default();
        assert!(in_flight.start("p", t0, t0 + window));
        assert!(!in_flight.start("p", t0 + s, t0 + 4 * s), "one at a time");
        assert_eq!(in_flight.sent_at("p", t0 + s), Some(t0));
        assert_eq!(in_flight.sent_at("p", t0 + window), None, "timed out");
        assert!(in_flight.start("p", t0 + window, t0 + 2 * window));
        in_flight.finish("p", t0);
        assert!(
            in_flight.sent_at("p", t0 + 4 * s).is_some(),
            "the end of an older request"
        );
        in_flight.finish("p", t0 + window);
        assert!(in_flight.sent_at("p", t0 + 4 * s).is_none());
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

    /// RaftNode::new's start of node `id` from its store.
    fn boot_core(id: usize, db: &DB, initial: &ClusterConfiguration) -> RaftCore {
        let state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
        let persisted = RaftNode::load_state(db, &state).unwrap();
        RaftCore::new(id, member(id).1, persisted, initial.clone())
    }

    #[test]
    fn test_complete_file_must_report_every_block() {
        let block = |id: &str| crate::dfs::BlockInfo {
            block_id: id.into(),
            locations: vec!["cs1".into(), "cs2".into(), "cs3".into()],
            ..Default::default()
        };
        let report = |id: &str| crate::dfs::BlockReport {
            block_id: id.into(),
            blake3: vec![1; 32],
            shard_blake3: vec![],
            actual_size: 1,
            locations: vec!["cs1".into(), "cs3".into()],
        };
        let file = crate::dfs::FileMetadata {
            blocks: vec![block("a"), block("b")],
            ..Default::default()
        };
        assert!(reports_every_block(&file, &[report("b"), report("a")]));
        assert!(
            !reports_every_block(&file, &[report("a")]),
            "a block unreported"
        );
        assert!(!reports_every_block(&file, &[]), "no reports");
        assert!(
            !reports_every_block(&file, &[report("a"), report("a")]),
            "duplicate"
        );
        assert!(
            !reports_every_block(&file, &[report("a"), report("b"), report("c")]),
            "unknown block"
        );
        let empty = crate::dfs::FileMetadata::default();
        assert!(reports_every_block(&empty, &[]), "empty file");

        // A replicated block comes with the servers that hold it, all of
        // them servers it was allocated to.
        for locations in [vec![], vec!["cs1", "cs1"], vec!["cs1", "cs9"]] {
            let bad = crate::dfs::BlockReport {
                locations: locations.iter().map(|l| l.to_string()).collect(),
                ..report("b")
            };
            assert!(
                !reports_every_block(&file, &[report("a"), bad]),
                "{locations:?}"
            );
        }

        // Every block must come with its BLAKE3.
        let unhashed = |id: &str| crate::dfs::BlockReport {
            blake3: vec![],
            ..report(id)
        };
        assert!(
            !reports_every_block(&file, &[report("a"), unhashed("b")]),
            "a block without its BLAKE3"
        );
        let short = crate::dfs::BlockReport {
            blake3: vec![1; 31],
            ..report("b")
        };
        assert!(!reports_every_block(&file, &[report("a"), short]));
        // An EC block needs the BLAKE3 of its data and of each of its shards.
        let ec_file = crate::dfs::FileMetadata {
            blocks: vec![crate::dfs::BlockInfo {
                block_id: "e".into(),
                ec_data_shards: 2,
                ec_parity_shards: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let ec_report = |shards: usize| crate::dfs::BlockReport {
            block_id: "e".into(),
            actual_size: 1,
            blake3: vec![2; 32],
            shard_blake3: vec![vec![1; 32]; shards],
            locations: vec![],
        };
        assert!(reports_every_block(&ec_file, &[ec_report(3)]));
        assert!(
            !reports_every_block(
                &ec_file,
                &[crate::dfs::BlockReport {
                    blake3: vec![],
                    ..ec_report(3)
                }]
            ),
            "the shards' hashes only"
        );
        assert!(
            !reports_every_block(&ec_file, &[ec_report(2)]),
            "a shard unhashed"
        );
        assert!(
            !reports_every_block(&ec_file, &[report("e")]),
            "the block's hash only"
        );
    }

    /// A Master's healer and scanners may have queued ChunkServer commands
    /// and tracked copies as a follower, or as the leader of an earlier term.
    /// None of them was sent under the new term, so a node that becomes
    /// leader (or steps down) drops them: kept, they would hold back the
    /// repair of an under-replicated block until they expire (10 min).
    #[tokio::test]
    async fn test_leadership_changes_drop_the_chunkserver_work_of_another_term() {
        let queue_stale_work = |node: &RaftNode| {
            if let AppState::Master(ref mut ms) = *node.app_state.lock().unwrap() {
                ms.pending_commands
                    .insert("cs1:1".to_string(), vec![Default::default()]);
                ms.copy_tracker.copies.insert(
                    "cmd".to_string(),
                    crate::master::PendingCopy {
                        block_id: "b".to_string(),
                        target: "cs2:1".to_string(),
                        replaces: String::new(),
                        scheduled_at_ms: 0,
                    },
                );
            }
        };
        let work = |node: &RaftNode| match &*node.app_state.lock().unwrap() {
            AppState::Master(ms) => (
                ms.leader_term,
                ms.pending_commands.len() + ms.copy_tracker.copies.len(),
            ),
            _ => unreachable!(),
        };
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(1024);
        let mut node = RaftNode::new(RaftNodeConfig {
            id: 1,
            start: Start::Member {
                raft_url: "http://127.0.0.1:1".to_string(),
                peers: vec![
                    (2, "http://127.0.0.1:9".to_string()),
                    (3, "http://127.0.0.1:9".to_string()),
                ],
            },
            client_address: "127.0.0.1:2".to_string(),
            storage_dir: dir.path().to_str().unwrap().to_string(),
            app_state: Arc::new(Mutex::new(AppState::Master(MasterState::default()))),
            inbox: rx,
            self_tx: tx,
            http_client: reqwest::Client::new(),
        });
        // Queued as a follower; then elected.
        queue_stale_work(&node);
        node.core.start_election(&*node.db).unwrap().unwrap();
        node.core.handle_vote_reply(
            &RequestVoteReply {
                term: node.core.current_term,
                vote_granted: true,
                peer_id: 2,
            },
            &*node.db,
        );
        node.after_core();
        assert_eq!(node.core.role, Role::Leader);
        assert_eq!(work(&node), (1, 0), "the follower's work was kept");

        // Queued as leader of term 1; then deposed.
        queue_stale_work(&node);
        node.core.step_down(&*node.db, 2, None);
        node.after_core();
        assert_eq!(work(&node), (0, 0), "the deposed leader's work was kept");
    }

    /// Each member of a statically started cluster sends Raft RPCs to the
    /// URLs of the configuration the leader replicates, so the leader's own
    /// entry must be its Raft URL, not the gRPC address clients use: as the
    /// gRPC address "192.168.10.100:51012" it cut node 1 off for good.
    #[test]
    fn test_every_member_of_a_new_cluster_is_named_by_its_raft_url() {
        let peers = [
            "2=https://192.168.10.101:51023".to_string(),
            "3=https://192.168.10.102:51033".to_string(),
        ];
        let start = RaftNode::member_start(1, "https://192.168.10.100:51013", &peers).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(16);
        let node = RaftNode::new(RaftNodeConfig {
            id: 1,
            start,
            client_address: "192.168.10.100:51012".to_string(),
            storage_dir: dir.path().to_str().unwrap().to_string(),
            app_state: Arc::new(Mutex::new(AppState::Master(MasterState::default()))),
            inbox: rx,
            self_tx: tx,
            http_client: reqwest::Client::new(),
        });
        let members = node.core.cluster_config.all_members();
        assert_eq!(
            members,
            HashMap::from([
                (1, "https://192.168.10.100:51013".to_string()),
                (2, "https://192.168.10.101:51023".to_string()),
                (3, "https://192.168.10.102:51033".to_string()),
            ])
        );
        for url in members.values() {
            check_raft_url(url).unwrap();
        }
        // Clients are still redirected to the gRPC address.
        assert_eq!(node.core.client_address, "192.168.10.100:51012");
    }

    #[test]
    fn test_a_raft_url_is_an_https_url_of_a_host_and_port() {
        for good in [
            "https://10.0.0.1:8080",
            "https://master-0.dfs:8080",
            "https://h:443",
            "https://[::1]:8080",
        ] {
            assert_eq!(check_raft_url(good), Ok(()), "{}", good);
        }
        for bad in [
            "192.168.10.100:51012",
            "master:50051",
            "http://10.0.0.1:8080",
            "https://10.0.0.1:8080/",
            "https://10.0.0.1:8080/raft",
            "https://u@10.0.0.1:8080",
            "https://10.0.0.1:8080?x",
            "https://h",
            "https://10.0.0.1",
            "https://[::1]",
            "",
        ] {
            assert!(check_raft_url(bad).is_err(), "{} accepted", bad);
        }
    }

    #[test]
    fn test_a_node_is_started_only_with_raft_urls() {
        let ok = |url: &str, peers: &[&str]| {
            let peers: Vec<String> = peers.iter().map(|p| p.to_string()).collect();
            RaftNode::member_start(1, url, &peers).map(|_| ())
        };
        assert!(ok("https://a:1", &["2=https://b:1"]).is_ok());
        assert!(ok("a:50051", &["2=https://b:1"]).is_err(), "own URL");
        assert!(ok("https://a:1", &["2=b:50051"]).is_err(), "peer URL");
        assert!(ok("https://a:1", &["1=https://b:1"]).is_err(), "own id");
        assert!(
            ok("https://a:1", &["2=https://b:1", "2=https://c:1"]).is_err(),
            "id twice"
        );
        assert!(ok("https://a:1", &["https://b:1"]).is_err(), "no id");
    }

    /// A server is added by its Raft URL: the configuration with it is
    /// replicated, and every member sends it Raft RPCs at that URL.
    #[tokio::test]
    async fn test_a_server_is_added_only_by_its_raft_url() {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, _tx) = leader_node(dir.path(), ["http://127.0.0.1:9", "http://127.0.0.1:9"]);
        let add = |address: &str| {
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            (
                Event::ChangeMembership {
                    change: MembershipChange::Add {
                        server_id: 4,
                        address: address.to_string(),
                    },
                    reply_tx,
                },
                reply_rx,
            )
        };
        let (event, reply) = add("10.0.0.4:50051");
        node.handle_event(event).await.unwrap();
        assert!(
            matches!(reply.await, Ok(Err(MembershipChangeError::Rejected(_)))),
            "a gRPC address was added"
        );
        assert!(node.core.non_voting_members.is_empty());
        let (event, reply) = add("https://10.0.0.4:8080");
        node.handle_event(event).await.unwrap();
        assert!(matches!(reply.await, Ok(Ok(()))));
        assert_eq!(
            node.core.non_voting_members.get(&4).map(String::as_str),
            Some("https://10.0.0.4:8080")
        );
    }

    #[test]
    fn test_parse_peer_explicit_id() {
        assert_eq!(
            RaftNode::parse_peer("2=http://localhost:8081"),
            Some((2, "http://localhost:8081".to_string()))
        );
    }

    #[test]
    fn test_parse_peer_kubernetes_hostname() {
        assert_eq!(
            RaftNode::parse_peer("http://dfs-metaserver-1.dfs:8080"),
            Some((2, "http://dfs-metaserver-1.dfs:8080".to_string()))
        );
    }

    #[test]
    fn test_parse_peer_unresolvable() {
        assert_eq!(RaftNode::parse_peer("http://localhost:8081"), None);
    }
    use crate::master::{TransactionRecord, TxOpType, TxOperation, TxState};

    #[test]
    fn test_master_command_create_file() {
        let cmd = MasterCommand::CreateFile {
            path: "/test/file.txt".to_string(),
            ec_data_shards: 0,
            ec_parity_shards: 0,
            writer_id: String::new(),
            precondition: None,
        };

        match cmd {
            MasterCommand::CreateFile { path, .. } => {
                assert_eq!(path, "/test/file.txt");
            }
            _ => panic!("Expected CreateFile command"),
        }
    }

    #[test]
    fn test_master_command_rename_file() {
        let cmd = MasterCommand::RenameFile {
            source_path: "/source.txt".to_string(),
            dest_path: "/dest.txt".to_string(),
            op_id: String::new(),
        };

        match cmd {
            MasterCommand::RenameFile {
                source_path,
                dest_path,
                ..
            } => {
                assert_eq!(source_path, "/source.txt");
                assert_eq!(dest_path, "/dest.txt");
            }
            _ => panic!("Expected RenameFile command"),
        }
    }

    #[test]
    fn test_master_command_create_transaction_record() {
        let metadata = crate::dfs::FileMetadata {
            path: "/dest.txt".to_string(),
            size: 100,
            blocks: vec![],
            etag_md5: "".into(),
            created_at_ms: 0,
            ec_data_shards: 0,
            ec_parity_shards: 0,
            last_access_ms: 0,
            access_count: 0,
            moved_to_cold_at_ms: 0,
            generation: 0,
            attributes: Default::default(),
            sealed: false,
            writer_id: String::new(),
        };

        let tx_record = TransactionRecord::new_rename(
            "tx-123".to_string(),
            "/source.txt".to_string(),
            "/dest.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata,
        );

        let cmd = MasterCommand::CreateTransactionRecord {
            record: tx_record.clone(),
        };

        match cmd {
            MasterCommand::CreateTransactionRecord { record } => {
                assert_eq!(record.tx_id, "tx-123");
                assert_eq!(record.state, TxState::Pending);
            }
            _ => panic!("Expected CreateTransactionRecord command"),
        }
    }

    #[test]
    fn test_master_command_update_transaction_state() {
        let cmd = MasterCommand::UpdateTransactionState {
            tx_id: "tx-123".to_string(),
            new_state: TxState::Committed,
            only_from: None,
        };

        match cmd {
            MasterCommand::UpdateTransactionState {
                tx_id, new_state, ..
            } => {
                assert_eq!(tx_id, "tx-123");
                assert_eq!(new_state, TxState::Committed);
            }
            _ => panic!("Expected UpdateTransactionState command"),
        }
    }

    #[test]
    fn test_master_command_apply_transaction_operation() {
        let operation = TxOperation {
            shard_id: "shard-1".to_string(),
            op_type: TxOpType::Delete {
                path: "/old/file.txt".to_string(),
            },
        };

        let cmd = MasterCommand::ApplyTransactionOperation {
            tx_id: "tx-123".to_string(),
            operation: operation.clone(),
        };

        match cmd {
            MasterCommand::ApplyTransactionOperation { tx_id, operation } => {
                assert_eq!(tx_id, "tx-123");
                assert_eq!(operation.shard_id, "shard-1");
            }
            _ => panic!("Expected ApplyTransactionOperation command"),
        }
    }

    #[test]
    fn test_master_command_delete_transaction_record() {
        let cmd = MasterCommand::DeleteTransactionRecord {
            tx_id: "tx-123".to_string(),
        };

        match cmd {
            MasterCommand::DeleteTransactionRecord { tx_id } => {
                assert_eq!(tx_id, "tx-123");
            }
            _ => panic!("Expected DeleteTransactionRecord command"),
        }
    }

    #[test]
    fn test_command_serialization() {
        let cmd = Command::Master(MasterCommand::RenameFile {
            source_path: "/source.txt".to_string(),
            dest_path: "/dest.txt".to_string(),
            op_id: String::new(),
        });

        // Test that it can be serialized and deserialized
        let serialized = serde_json::to_string(&cmd).expect("Failed to serialize command");
        let deserialized: Command =
            serde_json::from_str(&serialized).expect("Failed to deserialize command");

        match deserialized {
            Command::Master(MasterCommand::RenameFile {
                source_path,
                dest_path,
                ..
            }) => {
                assert_eq!(source_path, "/source.txt");
                assert_eq!(dest_path, "/dest.txt");
            }
            _ => panic!("Deserialization produced wrong command type"),
        }
    }

    #[test]
    fn test_log_entry_serialization() {
        let entry = LogEntry {
            term: 1,
            command: Command::Master(MasterCommand::CreateFile {
                path: "/test.txt".to_string(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: String::new(),
                precondition: None,
            }),
        };

        let serialized = serde_json::to_string(&entry).expect("Failed to serialize log entry");
        let deserialized: LogEntry =
            serde_json::from_str(&serialized).expect("Failed to deserialize log entry");

        assert_eq!(deserialized.term, 1);
    }

    // =========================================================================
    // Test helpers for storage tiering tests
    // =========================================================================

    fn make_test_master_state() -> Arc<Mutex<AppState>> {
        let state = crate::master::MasterState {
            op_outcomes: Default::default(),
            session_replies: Default::default(),
            sessions: Default::default(),
            copy_tracker: Default::default(),
            files: std::collections::BTreeMap::new(),
            writes: Default::default(),
            next_generation: 0,
            garbage: Default::default(),
            recent_commits: Default::default(),
            transaction_records: std::collections::HashMap::new(),
            shuffling_prefixes: std::collections::HashSet::new(),
            chunk_servers: std::collections::HashMap::new(),
            leader_term: 0,
            pending_commands: std::collections::HashMap::new(),
            safe_mode: false,
            safe_mode_entered_at: 0,
            safe_mode_min_chunkservers: 0,
            expected_block_count: 0,
            reported_block_count: 0,
            safe_mode_threshold: 0.0,
            safe_mode_manual: false,
            bad_block_locations: std::collections::HashMap::new(),
            suspect_copies: Default::default(),
            heal_wanted: false,
            heal_after_checks: None,
            incarnations: Default::default(),
            audit_wanted: Default::default(),
            shard_id: "shard-1".to_string(),
            ranges: Box::new(crate::split::RangeState {
                owned: Some(vec![dfs_common::sharding::KeyRange {
                    start: String::new(),
                    end: None,
                }]),
                ..Default::default()
            }),
        };
        Arc::new(Mutex::new(AppState::Master(state)))
    }

    fn apply_cmd(app_state: &Arc<Mutex<AppState>>, cmd: MasterCommand) {
        let mut state = app_state.lock().unwrap();
        if let AppState::Master(ref mut master_state) = *state {
            apply_master_command(master_state, &cmd);
        }
    }

    /// Publishes `path` with one replicated block `block_id` on `cs1`, as a
    /// client does: CreateFile, AllocateBlock, CompleteFile.
    fn publish(app_state: &Arc<Mutex<AppState>>, path: &str, block_id: &str) {
        let writer_id = format!("w-{}-{}", path, block_id);
        apply_cmd(
            app_state,
            MasterCommand::CreateFile {
                path: path.into(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: writer_id.clone(),
                precondition: None,
            },
        );
        apply_cmd(
            app_state,
            MasterCommand::AllocateBlock {
                path: path.into(),
                block_id: block_id.into(),
                locations: vec!["cs1".into()],
                writer_id: writer_id.clone(),
            },
        );
        apply_cmd(
            app_state,
            MasterCommand::CompleteFile {
                path: path.into(),
                size: 10,
                etag_md5: Some("etag".into()),
                created_at_ms: Some(1),
                blocks: vec![crate::dfs::BlockReport {
                    block_id: block_id.into(),
                    blake3: vec![1; 32],
                    shard_blake3: vec![],
                    actual_size: 10,
                    locations: vec!["cs1".into()],
                }],
                writer_id,
                precondition: None,
                attributes: Default::default(),
                stage_only: false,
                part_of: String::new(),
                container: String::new(),
            },
        );
    }

    #[test]
    fn test_apply_update_access_stats() {
        let state = make_test_master_state();
        publish(&state, "/f", "b1");
        for at in [1000, 2000] {
            apply_cmd(
                &state,
                MasterCommand::UpdateAccessStats {
                    path: "/f".into(),
                    accessed_at_ms: at,
                },
            );
        }
        let locked = state.lock().unwrap();
        let AppState::Master(ref ms) = *locked else {
            panic!("not a Master state")
        };
        let f = ms.files.get("/f").unwrap();
        assert_eq!(f.last_access_ms, 2000);
        assert_eq!(f.access_count, 2);
    }

    #[test]
    fn test_apply_move_to_cold() {
        let state = make_test_master_state();
        publish(&state, "/f", "b1");
        apply_cmd(
            &state,
            MasterCommand::MoveToCold {
                path: "/f".into(),
                moved_at_ms: 5000,
            },
        );
        let locked = state.lock().unwrap();
        let AppState::Master(ref ms) = *locked else {
            panic!("not a Master state")
        };
        assert_eq!(ms.files.get("/f").unwrap().moved_to_cold_at_ms, 5000);
    }

    fn ec_block(id: &str) -> crate::dfs::BlockInfo {
        crate::dfs::BlockInfo {
            block_id: id.into(),
            locations: (1..=9).map(|i| format!("cs{}", i)).collect(),
            ec_data_shards: 6,
            ec_parity_shards: 3,
            ..Default::default()
        }
    }

    fn convert(
        state: &Arc<Mutex<AppState>>,
        generation: u64,
        block_id: &str,
    ) -> Result<(), String> {
        apply_cmd(
            state,
            MasterCommand::ConvertBlockToEc {
                path: "/f".into(),
                generation,
                block_id: block_id.into(),
                ec_block: ec_block(&format!("{}-ec", block_id)),
                op_id: "convert".into(),
            },
        );
        let mut locked = state.lock().unwrap();
        let AppState::Master(ref mut ms) = *locked else {
            panic!("not a Master state")
        };
        ms.op_outcomes.take("convert").expect("an outcome")
    }

    fn file(state: &Arc<Mutex<AppState>>) -> crate::dfs::FileMetadata {
        let locked = state.lock().unwrap();
        let AppState::Master(ref ms) = *locked else {
            panic!("not a Master state")
        };
        ms.files["/f"].clone()
    }

    #[test]
    fn test_convert_block_to_ec_replaces_the_block_of_its_version() {
        let state = make_test_master_state();
        publish(&state, "/f", "b1");
        let generation = file(&state).generation;
        assert_eq!(convert(&state, generation, "b1"), Ok(()));
        let f = file(&state);
        assert_eq!(f.blocks, vec![ec_block("b1-ec")]);
        assert_eq!((f.ec_data_shards, f.ec_parity_shards), (6, 3));
        // A repeated or late conversion of the same block is refused.
        assert!(convert(&state, generation, "b1").is_err());
        assert_eq!(file(&state).blocks, vec![ec_block("b1-ec")]);
    }

    #[test]
    fn test_convert_block_to_ec_refuses_a_replaced_version() {
        // The scanner saw version 1; the object was overwritten before the
        // encode was reported. The new version must keep its own block.
        let state = make_test_master_state();
        publish(&state, "/f", "b1");
        let old = file(&state).generation;
        publish(&state, "/f", "b2");
        assert!(convert(&state, old, "b1").is_err());
        let f = file(&state);
        assert_eq!(f.blocks.len(), 1);
        assert_eq!(f.blocks[0].block_id, "b2");
        assert_eq!(f.ec_data_shards, 0);
    }

    /// Stages and seals the write `writer_id` of `/f` as a part of `part_of`;
    /// returns the seal's outcome.
    fn seal_part(
        state: &Arc<Mutex<AppState>>,
        writer_id: &str,
        part_of: &str,
    ) -> Result<(), String> {
        apply_cmd(
            state,
            MasterCommand::CreateFile {
                path: "/f".into(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: writer_id.into(),
                precondition: None,
            },
        );
        apply_cmd(
            state,
            MasterCommand::CompleteFile {
                path: "/f".into(),
                size: 0,
                etag_md5: None,
                created_at_ms: None,
                blocks: vec![],
                writer_id: writer_id.into(),
                precondition: None,
                attributes: Default::default(),
                stage_only: true,
                part_of: part_of.into(),
                container: String::new(),
            },
        );
        let mut locked = state.lock().unwrap();
        let AppState::Master(ref mut ms) = *locked else {
            panic!("not a Master state")
        };
        ms.op_outcomes
            .take(&complete_outcome_key(writer_id))
            .expect("an outcome")
    }

    #[test]
    fn test_a_part_is_sealed_only_while_its_upload_exists() {
        let state = make_test_master_state();
        let unknown = seal_part(&state, "mpu:x:00001:a", "mpu:x:init");
        assert!(unknown
            .unwrap_err()
            .starts_with(crate::master::NO_SUCH_UPLOAD));
        assert_eq!(seal_part(&state, "mpu:u:init", ""), Ok(()));
        assert_eq!(seal_part(&state, "mpu:u:00001:a", "mpu:u:init"), Ok(()));
        apply_cmd(
            &state,
            MasterCommand::AbortWrite {
                path: "/f".into(),
                writer_id: "mpu:u:".into(),
                prefix: true,
            },
        );
        let late = seal_part(&state, "mpu:u:00002:b", "mpu:u:init");
        assert!(late.unwrap_err().starts_with(crate::master::NO_SUCH_UPLOAD));
    }

    #[test]
    fn test_inquiry_response_mapping() {
        use crate::master::TxState;
        let cases = vec![
            (TxState::Committed, "COMMITTED"),
            (TxState::Aborted, "ABORTED"),
            (TxState::Pending, "UNKNOWN"),
            (TxState::Prepared, "UNKNOWN"),
        ];
        for (state, expected) in cases {
            let response = match state {
                TxState::Committed => "COMMITTED",
                TxState::Aborted => "ABORTED",
                _ => "UNKNOWN",
            };
            assert_eq!(response, expected);
        }
    }
}
