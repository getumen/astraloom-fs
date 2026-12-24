use crate::dfs::master_service_server::MasterService;
use crate::dfs::{
    AbortTransactionRequest, AbortTransactionResponse, AddRaftServerRequest, AddRaftServerResponse,
    AllocateBlockRequest, AllocateBlockResponse, BlockInfo, ChunkServerCommand, ClusterMember,
    CommitTransactionRequest, CommitTransactionResponse, CompleteFileRequest, CompleteFileResponse,
    CreateFileRequest, CreateFileResponse, DeleteFileRequest, DeleteFileResponse, FileMetadata,
    GetBlockLocationsRequest, GetBlockLocationsResponse, GetClusterInfoRequest,
    GetClusterInfoResponse, GetFileInfoRequest, GetFileInfoResponse, GetSafeModeStatusRequest,
    GetSafeModeStatusResponse, HeartbeatRequest, HeartbeatResponse, InitiateShuffleRequest,
    InitiateShuffleResponse, InquireTransactionRequest, InquireTransactionResponse,
    ListFilesRequest, ListFilesResponse, ListPageRequest, ListPageResponse,
    ListStagedWritesRequest, ListStagedWritesResponse, PrepareTransactionRequest,
    PrepareTransactionResponse, RegisterChunkServerRequest, RegisterChunkServerResponse,
    RemoveRaftServerRequest, RemoveRaftServerResponse, RenameRequest, RenameResponse,
    SetSafeModeRequest, SetSafeModeResponse, StagedWrite, UpdateAttributesRequest,
    UpdateAttributesResponse,
};
use crate::sessions::{SessionKey, SessionResponse};
use crate::simple_raft::{
    AppCommand, AppState, Command, Event, MasterCommand, MembershipChange, MembershipChangeError,
    Rejection, Role,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use tracing::Instrument;
use uuid::Uuid;

const DEFAULT_REPLICATION_FACTOR: usize = 3;

// ============================================================================
// Transaction Record Types for Cross-Shard Operations
// ============================================================================

/// Transaction state for cross-shard operations (Google Spanner style)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxState {
    /// Transaction started but not yet prepared
    Pending,
    /// All participants have validated and are ready to commit
    Prepared,
    /// The coordinator decided to commit (only from Prepared), before it
    /// sends any CommitTransaction: from here the transaction commits,
    /// unless the participant refuses (it aborted), and its inquiries are
    /// answered COMMITTED. The source's delete commits the record.
    CommitDecided,
    /// Transaction has been committed successfully
    Committed,
    /// Transaction has been aborted
    Aborted,
}

/// Type of cross-shard transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TransactionType {
    /// Rename operation (cross-shard file move)
    Rename {
        source_path: String,
        dest_path: String,
    },
}

/// Individual operation within a transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxOperation {
    /// Target shard ID for this operation
    pub shard_id: String,
    /// Operation type
    pub op_type: TxOpType,
}

/// Type of operation
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum TxOpType {
    /// Delete a file
    Delete { path: String },
    /// Create a file with metadata
    Create {
        path: String,
        metadata: FileMetadata,
    },
}

/// Transaction Record for tracking cross-shard operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionRecord {
    /// Unique transaction ID (UUID)
    pub tx_id: String,
    /// Type of transaction
    pub tx_type: TransactionType,
    /// Current state of the transaction
    pub state: TxState,
    /// Timestamp when transaction started (millis since epoch)
    pub timestamp: u64,
    /// List of participating shard IDs
    pub participants: Vec<String>,
    /// Operations to be performed on each shard
    pub operations: Vec<TxOperation>,
    /// Which shard is the coordinator for this transaction
    pub coordinator_shard: String,
    /// Whether the participant has acknowledged the commit
    pub participant_acked: bool,
    /// Number of inquiry retries performed
    pub inquiry_count: u32,
    /// Whether this shard applied its operation of the transaction
    pub applied: bool,
}

impl TxOpType {
    pub fn path(&self) -> &str {
        match self {
            TxOpType::Delete { path } | TxOpType::Create { path, .. } => path,
        }
    }
}

impl TransactionRecord {
    /// Paths this transaction holds while unfinished.
    pub fn locked_paths(&self) -> impl Iterator<Item = &str> {
        self.operations
            .iter()
            .map(|op| match &op.op_type {
                TxOpType::Delete { path } | TxOpType::Create { path, .. } => path.as_str(),
            })
            .filter(|p| !p.is_empty())
    }

    /// Makes a rename create its destination with the metadata its source has
    /// in `files`. Nothing changes on a shard without the source.
    pub fn move_current_sources(&mut self, files: &BTreeMap<String, FileMetadata>) {
        let TransactionType::Rename {
            source_path,
            dest_path,
        } = &self.tx_type;
        let deletes_source = self
            .operations
            .iter()
            .any(|op| matches!(&op.op_type, TxOpType::Delete { path } if path == source_path));
        let Some(source) = files.get(source_path).filter(|_| deletes_source) else {
            return;
        };
        for op in &mut self.operations {
            if let TxOpType::Create { metadata, .. } = &mut op.op_type {
                *metadata = FileMetadata {
                    path: dest_path.clone(),
                    ..source.clone()
                };
            }
        }
    }

    /// Create a new transaction record for a rename operation
    pub fn new_rename(
        tx_id: String,
        source_path: String,
        dest_path: String,
        source_shard: String,
        dest_shard: String,
        source_metadata: FileMetadata,
    ) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis() as u64;

        TransactionRecord {
            tx_id,
            tx_type: TransactionType::Rename {
                source_path: source_path.clone(),
                dest_path: dest_path.clone(),
            },
            state: TxState::Pending,
            timestamp: now,
            participants: vec![source_shard.clone(), dest_shard.clone()],
            operations: vec![
                TxOperation {
                    shard_id: source_shard.clone(),
                    op_type: TxOpType::Delete { path: source_path },
                },
                TxOperation {
                    shard_id: dest_shard,
                    op_type: TxOpType::Create {
                        path: dest_path,
                        metadata: source_metadata,
                    },
                },
            ],
            coordinator_shard: source_shard,
            participant_acked: false,
            applied: false,
            inquiry_count: 0,
        }
    }

    /// The record a participant shard creates (PrepareTransaction) for its
    /// part of a cross-shard rename: create `dest_path` with `metadata`.
    pub fn new_participant(
        tx_id: String,
        coordinator_shard: String,
        participant_shard: String,
        dest_path: String,
        metadata: FileMetadata,
    ) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis() as u64;
        TransactionRecord {
            tx_id,
            tx_type: TransactionType::Rename {
                source_path: String::new(), // unknown at the participant
                dest_path: dest_path.clone(),
            },
            state: TxState::Prepared,
            timestamp: now,
            participants: vec![coordinator_shard.clone(), participant_shard.clone()],
            operations: vec![TxOperation {
                shard_id: participant_shard,
                op_type: TxOpType::Create {
                    path: dest_path,
                    metadata,
                },
            }],
            coordinator_shard,
            participant_acked: false,
            applied: false,
            inquiry_count: 0,
        }
    }

    /// Check if this transaction deletes the specified file
    pub fn deletes_file(&self, path: &str) -> bool {
        self.operations
            .iter()
            .any(|op| matches!(&op.op_type, TxOpType::Delete { path: p } if p == path))
    }

    /// Check if this transaction creates the specified file
    pub fn creates_file(&self, path: &str) -> bool {
        self.operations
            .iter()
            .any(|op| matches!(&op.op_type, TxOpType::Create { path: p, .. } if p == path))
    }

    /// Get metadata for a file created by this transaction
    pub fn get_created_metadata(&self, path: &str) -> Option<FileMetadata> {
        for op in &self.operations {
            if let TxOpType::Create { path: p, metadata } = &op.op_type {
                if p == path {
                    return Some(metadata.clone());
                }
            }
        }
        None
    }

    /// Whether the transaction has timed out at `now_ms` (10 seconds).
    pub fn is_timed_out_at(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.timestamp) > 10_000
    }

    /// Whether the transaction is stale at `now_ms` and can be garbage
    /// collected (1 hour).
    pub fn is_stale_at(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.timestamp) > 3_600_000
    }

    /// The source's delete, which commits a decided record.
    pub fn delete_command(&self) -> Option<MasterCommand> {
        self.operations
            .iter()
            .find(|op| matches!(op.op_type, TxOpType::Delete { .. }))
            .map(|op| MasterCommand::ApplyTransactionOperation {
                tx_id: self.tx_id.clone(),
                operation: op.clone(),
            })
    }

    /// The commands coordinator recovery proposes, in order, once the
    /// participant has answered CommitTransaction with success; `self` is
    /// the record as recovery read it before sending the commit.
    pub fn recovery_commands(&self) -> Vec<MasterCommand> {
        let tx_id = self.tx_id.clone();
        let mut commands = Vec::new();
        match self.state {
            // Already committed locally: only the acknowledgement is missing.
            TxState::Committed => {}
            // The participant committed: delete the source, which commits.
            TxState::CommitDecided => commands.extend(self.delete_command()),
            _ => return commands,
        }
        commands.push(MasterCommand::SetParticipantAcked { tx_id });
        commands
    }

    /// The commands a participant proposes, in order, after asking the
    /// coordinator for the outcome of its prepared transaction. `status` is
    /// the coordinator's answer (None when no coordinator answered).
    pub fn inquiry_commands(&self, status: Option<&str>, max_inquiries: u32) -> Vec<MasterCommand> {
        let tx_id = self.tx_id.clone();
        // Only while prepared and not applied: a CommitTransaction may
        // have applied the create since the record was read.
        let abort = || MasterCommand::UpdateTransactionState {
            tx_id: tx_id.clone(),
            new_state: TxState::Aborted,
            only_from: Some(TxState::Prepared),
        };
        match status {
            Some(INQUIRY_COMMITTED) => match self.operations.first() {
                Some(op) => vec![
                    MasterCommand::ApplyTransactionOperation {
                        tx_id: tx_id.clone(),
                        operation: op.clone(),
                    },
                    MasterCommand::UpdateTransactionState {
                        tx_id: tx_id.clone(),
                        new_state: TxState::Committed,
                        only_from: None,
                    },
                ],
                None => vec![],
            },
            Some(INQUIRY_ABORTED) => vec![abort()],
            Some(INQUIRY_UNKNOWN) => {
                let mut commands = vec![MasterCommand::IncrementInquiryCount {
                    tx_id: tx_id.clone(),
                }];
                if self.inquiry_count + 1 > max_inquiries {
                    tracing::warn!(
                        "Tx {} exceeded max inquiries ({}), presuming abort",
                        tx_id,
                        max_inquiries
                    );
                    commands.push(abort());
                }
                commands
            }
            // RPC failed to all peers: wait and retry next cycle.
            _ => vec![],
        }
    }

    /// The commands coordinator recovery proposes when the participant
    /// refuses CommitTransaction (it presumed abort, or has no record of
    /// it): abort, if the record is still decided and has not deleted the
    /// source when the entry is applied. The source is deleted only after
    /// a commit the participant confirmed, and not after this abort, so
    /// the abort keeps it.
    pub fn recovery_refused_commands(&self) -> Vec<MasterCommand> {
        if self.state != TxState::CommitDecided {
            return vec![];
        }
        vec![MasterCommand::UpdateTransactionState {
            tx_id: self.tx_id.clone(),
            new_state: TxState::Aborted,
            only_from: Some(TxState::CommitDecided),
        }]
    }

    /// Recovery's abort of a prepared record no commit was decided for:
    /// the handler that prepared it stalled or is gone. It applies only if
    /// the record is still undecided, so it cannot undo a decision.
    pub fn undecided_abort_command(&self) -> MasterCommand {
        MasterCommand::UpdateTransactionState {
            tx_id: self.tx_id.clone(),
            new_state: TxState::Aborted,
            only_from: Some(TxState::Prepared),
        }
    }

    /// The cleanup's abort of a timed-out pending record: it applies only
    /// if the record is still pending, so that it cannot abort a
    /// transaction the rename handler has meanwhile prepared.
    pub fn cleanup_abort_command(&self) -> MasterCommand {
        MasterCommand::UpdateTransactionState {
            tx_id: self.tx_id.clone(),
            new_state: TxState::Aborted,
            only_from: Some(TxState::Pending),
        }
    }
}

/// InquireTransaction answers.
pub const INQUIRY_COMMITTED: &str = "COMMITTED";
pub const INQUIRY_ABORTED: &str = "ABORTED";
pub const INQUIRY_UNKNOWN: &str = "UNKNOWN";

/// How many UNKNOWN answers a participant accepts before it presumes abort.
pub const MAX_INQUIRY_RETRIES: u32 = 60;

/// What the transaction cleanup task does with a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupAction {
    /// Propose `TransactionRecord::cleanup_abort_command`.
    Abort,
    /// Ask the coordinator for the outcome (InquireTransaction).
    Inquire,
    /// Garbage collect the record (DeleteTransactionRecord).
    Delete,
}

/// How a participant's CommitTransaction handler proceeds, decided on the
/// state it reads before proposing anything.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum CommitCheck {
    /// Already committed: reply success.
    Committed,
    /// Aborted: reply failure.
    Aborted,
    /// No record: the participant prepared (the coordinator sends
    /// CommitTransaction only once it decided, which needs a successful
    /// prepare) and its record ended and was collected. It cannot have
    /// aborted, since a participant aborts only after the coordinator
    /// recorded Aborted (see `inquiry_status`), and then the coordinator
    /// never decides: so it committed, and the reply is success.
    NotFound,
    /// Propose ApplyTransactionOperation(op), then Committed, then reply
    /// with the record's state then.
    Apply(TxOperation),
}

/// A participant's answer to CommitTransaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitReply {
    /// The record is committed.
    Committed,
    /// The record is aborted or missing: the coordinator may abort.
    Refused,
    /// Not committed yet (the Committed entry did not take effect).
    NotYet,
}

impl CommitCheck {
    /// The reply for this state of the record.
    pub fn reply(&self) -> CommitReply {
        match self {
            CommitCheck::Committed | CommitCheck::NotFound => CommitReply::Committed,
            CommitCheck::Aborted => CommitReply::Refused,
            CommitCheck::Apply(_) => CommitReply::NotYet,
        }
    }
}

// ============================================================================
// ChunkServer and Master State
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChunkServerStatus {
    pub last_heartbeat: u64,
    pub used_space: u64,
    pub available_space: u64,
    pub chunk_count: u64,
    pub rack_id: String,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct MasterState {
    /// The published version of each file: path -> metadata
    pub files: std::collections::BTreeMap<String, FileMetadata>,

    /// Staged writes, invisible to readers until published: writer_id ->
    /// the version being written (its `path` is the file it will replace)
    pub writes: BTreeMap<String, FileMetadata>,

    /// The lowest generation the next published version may take
    pub next_generation: u64,

    /// Transaction records for cross-shard operations: tx_id -> record
    pub transaction_records: HashMap<String, TransactionRecord>,

    /// Prefixes currently undergoing background data shuffling
    pub shuffling_prefixes: HashSet<String>,

    /// This shard's id, set with its owned ranges
    pub shard_id: String,

    /// Key ranges this shard serves, and a split in progress (see split.rs)
    pub ranges: Box<crate::split::RangeState>,

    /// ChunkServer status (not persisted via Raft, local state only)
    #[serde(skip)]
    pub chunk_servers: HashMap<String, ChunkServerStatus>, // address -> status

    /// The Raft term in which this node is the leader, 0 when it is not
    /// (local, not persisted): set by the Raft node, under this state's lock,
    /// when it becomes leader or steps down (`set_leadership`). Only a
    /// leader queues ChunkServer commands, and only it answers a heartbeat
    /// with success and its term.
    #[serde(skip)]
    pub leader_term: u64,

    /// Pending commands for ChunkServers (not persisted via Raft)
    #[serde(skip)]
    pub pending_commands: HashMap<String, Vec<ChunkServerCommand>>, // address -> commands

    /// Safe Mode: cluster is in safe mode until enough blocks are reported
    #[serde(skip)]
    pub safe_mode: bool,

    /// Timestamp when safe mode was entered (millis since epoch)
    #[serde(skip)]
    pub safe_mode_entered_at: u64,

    /// Expected minimum number of ChunkServers before exiting safe mode
    #[serde(skip)]
    pub safe_mode_min_chunkservers: usize,

    /// Total blocks known from metadata
    #[serde(skip)]
    pub expected_block_count: usize,

    /// Number of blocks reported by ChunkServers
    #[serde(skip)]
    pub reported_block_count: usize,

    /// The writes this shard published most recently, oldest first, with
    /// their paths (at most RECENT_COMMITS): a retried commit whose reply
    /// was lost reports success from here (formal/tla/ObjectPut.tla, Retry).
    pub recent_commits: std::collections::VecDeque<(String, String)>,

    /// Blocks that no version or staged write of this shard lists any more,
    /// with the servers that held them when they were discarded. The leader
    /// deletes them after a grace period (`collect_garbage`); see
    /// formal/tla/BlockGc.tla.
    pub garbage: BTreeMap<String, Vec<String>>,

    /// Safe mode threshold (percentage of blocks that must be reported, 0.0-1.0)
    #[serde(skip)]
    pub safe_mode_threshold: f64,

    /// Whether safe mode was manually forced
    #[serde(skip)]
    pub safe_mode_manual: bool,

    /// Blocks known to be corrupted on specific ChunkServers (not Raft-persisted).
    /// Maps block_id -> set of ChunkServer addresses with a bad copy.
    #[serde(skip)]
    pub bad_block_locations: HashMap<String, HashSet<String>>,

    /// Copies a reader reported failing verification, as (block id,
    /// server), waiting for verify_suspects to ask their server to check
    /// them. A reader is not trusted to mark a copy bad (local, not
    /// persisted; at most MAX_SUSPECT_COPIES).
    #[serde(skip)]
    pub suspect_copies: BTreeSet<(String, String)>,

    /// A ChunkServer reported a bad copy since the last heal: the liveness
    /// checker runs the healer (local, not persisted).
    #[serde(skip)]
    pub heal_wanted: bool,

    /// Liveness checks left until the healer runs for a write that not every
    /// allocated server acknowledged (local, not persisted). Longer than it
    /// takes to notice a dead server, so the healer does not send the missing
    /// copy to the server that just failed.
    #[serde(skip)]
    pub heal_after_checks: Option<u32>,

    /// The last incarnation each ChunkServer reported (local, not persisted).
    #[serde(skip)]
    pub incarnations: HashMap<String, String>,

    /// Servers whose listed copies the next liveness check asks for
    /// (`audit_copies`): those that have started, or that this leader has
    /// not asked yet (local, not persisted).
    #[serde(skip)]
    pub audit_wanted: BTreeSet<String>,

    /// Outcomes of applied commands that carry an op_id (local, not persisted).
    #[serde(skip)]
    pub op_outcomes: Box<OpOutcomes>,

    /// The responses of applied client requests, by the request's
    /// SessionKey::outcome_key (local, not persisted): the handler reads its
    /// request's response here even if the session expired since.
    #[serde(skip)]
    pub session_replies: Box<OpOutcomes<crate::sessions::SessionResponse>>,

    /// The clients' sessions: the responses of their requests, so that a
    /// retried request is answered instead of applied again.
    pub sessions: crate::sessions::ClientSessions,

    /// Copies and deletions awaiting a ChunkServer's report (local, not
    /// persisted). See `schedule_copy` and `schedule_delete`.
    #[serde(skip)]
    pub copy_tracker: Box<CopyTracker>,
    /// Copies get names. For the Master on the key-value store (meta/keeper.rs),
    /// which keeps `files` only while it looks at them.
    #[serde(skip)]
    pub named_copies: bool,
    /// Each block has to outlive the loss of any one rack, and so must not be
    /// brought into fewer racks for want of a word from a ChunkServer
    /// (`may_replace`).
    #[serde(skip)]
    pub survive_rack_loss: bool,
    /// The racks of the ChunkServers that this Master has ever heard, also of
    /// those that it does not hear now.
    #[serde(skip)]
    pub last_racks: HashMap<String, String>,
}

#[derive(Debug, Default, Clone)]
pub struct CopyTracker {
    /// Block copies this leader scheduled and has not recorded yet, by
    /// command id.
    pub copies: HashMap<String, PendingCopy>,
    /// block_id -> servers told to delete their copy that have not confirmed
    /// it yet.
    pub deletes: HashMap<String, HashSet<String>>,
    /// ENCODE_EC commands this leader scheduled and has not recorded yet, by
    /// command id.
    pub encodes: HashMap<String, PendingEncode>,
    /// With `named_copies`: blocks that need another copy after the one that is
    /// under way.
    pub waiting: HashSet<String>,
    /// When this leader first saw each garbage block (see collect_garbage).
    pub garbage_seen: HashMap<String, u64>,
    /// When this leader first saw each staged write (see stale_writes).
    pub write_seen: HashMap<String, u64>,
}

/// An ENCODE_EC command awaiting its report, then the report of its
/// VERIFY_EC: converting `block_id` of version `generation` of `path` into
/// the EC block `ec_block`, encoded by `encoder`.
#[derive(Debug, Clone)]
pub struct PendingEncode {
    pub path: String,
    pub generation: u64,
    pub block_id: String,
    pub ec_block: BlockInfo,
    pub encoder: String,
    /// Set when the encode is reported: the VERIFY_EC sent to a server other
    /// than the encoder.
    pub verify: Option<PendingVerify>,
    pub scheduled_at_ms: u64,
}

/// The VERIFY_EC of an encode: its command id and the server it was sent to.
#[derive(Debug, Clone)]
pub struct PendingVerify {
    pub command_id: String,
    pub verifier: String,
}

/// A block copy (REPLICATE or RECONSTRUCT_EC_SHARD) awaiting its report.
#[derive(Debug, Clone)]
pub struct PendingCopy {
    pub block_id: String,
    pub target: String,
    /// The server whose copy it replaces, or "".
    pub replaces: String,
    pub scheduled_at_ms: u64,
    /// With `named_copies`: the file, and the version of the block's locations
    /// that the copy is made for (formal/tla/CopyNames.tla).
    pub path: String,
    pub version: u64,
}

/// How long a scheduled copy waits for its report before it is forgotten;
/// a later report for it is then ignored.
pub const PENDING_COPY_TTL_MS: u64 = 10 * 60 * 1000;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis() as u64
}

/// Lets the handler that proposed a command learn whether it took effect.
///
/// Commit-wait only says that a command was committed; whether e.g. a delete
/// found its file is decided when it is applied. Commands that carry an op_id
/// record their outcome here on every replica; the proposing leader takes it
/// right after the commit. Bounded, since followers never take their entries.
#[derive(Debug, Clone)]
pub struct OpOutcomes<T = Result<(), String>> {
    outcomes: HashMap<String, T>,
    order: VecDeque<String>,
}

impl<T> Default for OpOutcomes<T> {
    fn default() -> Self {
        OpOutcomes {
            outcomes: HashMap::new(),
            order: VecDeque::new(),
        }
    }
}

impl<T> OpOutcomes<T> {
    const CAPACITY: usize = 4096;

    pub fn record(&mut self, op_id: &str, outcome: T) {
        if op_id.is_empty() {
            return;
        }
        if self.outcomes.insert(op_id.to_string(), outcome).is_none() {
            self.order.push_back(op_id.to_string());
            while self.order.len() > Self::CAPACITY {
                if let Some(old) = self.order.pop_front() {
                    self.outcomes.remove(&old);
                }
            }
        }
    }

    pub fn take(&mut self, op_id: &str) -> Option<T> {
        let outcome = self.outcomes.remove(op_id)?;
        if let Some(at) = self.order.iter().position(|k| k == op_id) {
            self.order.remove(at);
        }
        Some(outcome)
    }

    pub fn get(&self, op_id: &str) -> Option<&T> {
        self.outcomes.get(op_id)
    }
}

/// Error for an operation on a path that an unfinished cross-shard
/// transaction holds.
pub const PATH_LOCKED_ERROR: &str = "Path is locked by a cross-shard transaction";

/// Writer ids of the staged writes of a multipart upload start with this
/// (see `upload_prefix` in the S3 gateway); they are never expired.
pub const MULTIPART_WRITE_PREFIX: &str = "mpu:";

/// How many published writes a shard remembers for retried commits.
pub const RECENT_COMMITS: usize = 65536;

/// Prefix of the error of a request whose leader appended it and stepped
/// down before it was applied: it may still be applied (see
/// MyMaster::propose_session).
pub const LEADER_CHANGED: &str = "LEADER_CHANGED";

/// How long a cross-shard rename waits for its transaction to end before
/// the client retries: less than the client's RPC timeout.
const RENAME_WAIT: Duration = Duration::from_secs(8);

/// The session of a client's request: required.
fn session_key(session: Option<&crate::dfs::ClientSession>) -> Result<SessionKey, Status> {
    match session {
        Some(s) if !s.client_id.is_empty() => Ok(SessionKey::from(s)),
        _ => Err(Status::invalid_argument("session is required")),
    }
}

/// The AllocateBlock response for the response of its application.
fn allocated(
    response: SessionResponse,
    master_term: u64,
    shard_id: String,
) -> Result<Response<AllocateBlockResponse>, Status> {
    let block = match (response.outcome, response.block) {
        (Ok(()), Some(block)) => block,
        (Err(e), _) => return Err(Status::not_found(e)),
        (Ok(()), None) => return Err(Status::internal("AllocateBlock recorded no block")),
    };
    Ok(Response::new(AllocateBlockResponse {
        block: Some(BlockInfo {
            block_id: block.block_id,
            locations: block.locations.clone(),
            ec_data_shards: block.ec_data_shards,
            ec_parity_shards: block.ec_parity_shards,
            ..Default::default()
        }),
        chunk_server_addresses: block.locations,
        leader_hint: String::new(),
        ec_data_shards: block.ec_data_shards,
        ec_parity_shards: block.ec_parity_shards,
        master_term,
        shard_id,
    }))
}

/// Prefix of the error for a write whose precondition does not hold.
pub const PRECONDITION_FAILED: &str = "PRECONDITION_FAILED";

/// Whether a write may replace `current` (None: the file does not exist).
pub fn check_precondition(
    current: Option<&FileMetadata>,
    precondition: Option<&crate::dfs::WritePrecondition>,
) -> Result<(), String> {
    use crate::dfs::write_precondition::Condition;
    let Some(condition) = precondition.and_then(|p| p.condition.as_ref()) else {
        return Ok(());
    };
    let holds = match (condition, current) {
        (Condition::MustNotExist(_), current) => current.is_none(),
        (Condition::EtagMatch(etag), Some(f)) => &f.etag_md5 == etag,
        (Condition::GenerationMatch(g), Some(f)) => f.generation == *g,
        (Condition::GenerationMatch(0), None) => true,
        (_, None) => false,
    };
    if holds {
        Ok(())
    } else if current.is_some() && matches!(condition, Condition::MustNotExist(_)) {
        Err(format!("{}: File already exists", PRECONDITION_FAILED))
    } else if current.is_none() {
        Err(format!("{}: File not found", PRECONDITION_FAILED))
    } else {
        Err(format!(
            "{}: the current version does not match",
            PRECONDITION_FAILED
        ))
    }
}

/// Whether block reports name exactly the blocks of `write`, each once,
/// each with its BLAKE3: of the block's bytes for a replicated block, of
/// each of its k+m shards for an EC block. A replicated block also needs the
/// servers that acknowledged a copy: at least one, each once, each one the
/// block was allocated to.
pub fn reports_every_block(write: &FileMetadata, reports: &[crate::dfs::BlockReport]) -> bool {
    let is_hash = |h: &Vec<u8>| h.len() == dfs_common::integrity::HASH_LEN;
    let reported: HashMap<&str, &crate::dfs::BlockReport> =
        reports.iter().map(|r| (r.block_id.as_str(), r)).collect();
    reported.len() == reports.len()
        && reported.len() == write.blocks.len()
        && write.blocks.iter().all(|b| {
            reported.get(b.block_id.as_str()).is_some_and(|r| {
                if b.ec_data_shards > 0 {
                    is_hash(&r.blake3)
                        && r.shard_blake3.len() == (b.ec_data_shards + b.ec_parity_shards) as usize
                        && r.shard_blake3.iter().all(is_hash)
                        && r.locations.is_empty()
                } else {
                    let holders: HashSet<&String> = r.locations.iter().collect();
                    is_hash(&r.blake3)
                        && r.shard_blake3.is_empty()
                        && !holders.is_empty()
                        && holders.len() == r.locations.len()
                        && holders.iter().all(|l| b.locations.contains(l))
                }
            })
        })
}

/// The most copies a Master keeps as suspects of readers' reports between
/// two passes of verify_suspects; reports past it are dropped.
pub const MAX_SUSPECT_COPIES: usize = 10_000;

/// The refusal of a CompleteFile whose reports do not pass
/// `reports_every_block`.
pub const BAD_BLOCK_REPORTS: &str =
    "CompleteFile must report every block of the write once, with its BLAKE3 and its copies";

/// No copy is moved to another rack while this many copies are under way.
const MAX_SPREAD_COPIES: usize = 1_000;

/// The most blocks one CHECK command names.
const CHECK_BLOCKS: usize = 10_000;

/// Liveness checks (5 s each) between a write with a missing copy and the
/// healer's run for it: past the 15 s after which a silent server is dead.
const SHORT_WRITE_HEAL_CHECKS: u32 = 5;

/// Prefix of the error for a write with a block that too few servers
/// acknowledged (`MasterConfig::min_write_replicas`).
pub const TOO_FEW_REPLICAS: &str = "TOO_FEW_REPLICAS";

/// Refuses reports of a replicated block with fewer than `min` copies: the
/// loss of one server could lose the block before the healer copies it.
pub(crate) fn check_min_replicas(
    reports: &[crate::dfs::BlockReport],
    min: usize,
) -> Result<(), String> {
    match reports
        .iter()
        .find(|r| r.shard_blake3.is_empty() && r.locations.len() < min)
    {
        Some(r) => Err(format!(
            "{}: block {} has {} copies, a write needs {}",
            TOO_FEW_REPLICAS,
            r.block_id,
            r.locations.len(),
            min
        )),
        None => Ok(()),
    }
}

/// Prefix of the error for a ComposeFile part that is not a sealed write.
pub const INVALID_PART: &str = "INVALID_PART";
/// Prefix of the error for a ComposeFile whose attributes_from write is gone.
pub const NO_SUCH_UPLOAD: &str = "NO_SUCH_UPLOAD";
/// Prefix of the error for a write whose container (S3: the bucket's
/// marker) does not exist when it is published.
pub const NO_SUCH_CONTAINER: &str = "NO_SUCH_CONTAINER";
/// Prefix of the error for a DeleteFile with empty_prefix whose prefix
/// holds other files.
pub const NOT_EMPTY: &str = "NOT_EMPTY";

/// Sets the BLAKE3 and size of each reported block, and the locations of a
/// replicated one: the servers that acknowledged it, not all it was allocated
/// to. A listed server without the block would count as a copy, and the
/// healer would not replace it.
pub(crate) fn fill_reports(write: &mut FileMetadata, reports: &[crate::dfs::BlockReport]) {
    for info in reports {
        if let Some(block) = write
            .blocks
            .iter_mut()
            .find(|b| b.block_id == info.block_id)
        {
            block.blake3 = info.blake3.clone();
            block.shard_blake3 = info.shard_blake3.clone();
            block.size = info.actual_size;
            block.original_size = info.actual_size;
            if block.ec_data_shards == 0 {
                block.locations = info.locations.clone();
            }
        }
    }
}

/// What CompleteFile sets on the version it publishes.
pub struct Published<'a> {
    pub size: u64,
    pub etag_md5: Option<String>,
    pub created_at_ms: Option<u64>,
    pub blocks: &'a [crate::dfs::BlockReport],
    pub precondition: Option<&'a crate::dfs::WritePrecondition>,
    pub attributes: &'a HashMap<String, String>,
    /// A path that must exist when the version is published ("": none).
    pub container: &'a str,
}

// Block copies and deletions follow the protocol checked by
// formal/tla/BlockLocations.tla (Fixed = TRUE):
// - every copy command has an id; a report is recorded only if its id is
//   pending, once (`schedule_copy`, `take_pending_copy`);
// - a DELETE is sent only when recording a report replaced a listed copy, and
//   not again while one is unconfirmed (`schedule_delete`);
// - no copy goes to a server with a pending copy or an unconfirmed DELETE of
//   the block (`copy_target_blocked`).
// Without these, a DELETE sent for a moved copy could remove a newer copy the
// Master had since placed on the same server, leaving a listed location
// without the block.
impl MasterState {
    /// Publish the staged write `writer_id` of `path` in one step: check its
    /// blocks and precondition, then replace the file's current version (see
    /// formal/tla/ObjectPut.tla). A repeated call for a published write is Ok.
    pub fn publish_write(
        &mut self,
        path: &str,
        writer_id: &str,
        p: Published,
    ) -> Result<(), String> {
        let Some(write) = self.writes.get(writer_id).filter(|w| w.path == path) else {
            return self.already_published(path, writer_id);
        };
        if !reports_every_block(write, p.blocks) {
            return Err(BAD_BLOCK_REPORTS.into());
        }
        let mut version = write.clone();
        fill_reports(&mut version, p.blocks);
        version.size = p.size;
        self.install(path, writer_id, version, &p, &[writer_id.to_string()])
    }

    /// Record the block reports, size, etag and attributes of the staged
    /// write `writer_id` of `path`, without publishing it.
    pub fn seal_write(&mut self, path: &str, writer_id: &str, p: Published) -> Result<(), String> {
        let write = self
            .writes
            .get_mut(writer_id)
            .filter(|w| w.path == path)
            .ok_or_else(|| format!("No write {} of {}", writer_id, path))?;
        if !reports_every_block(write, p.blocks) {
            return Err(BAD_BLOCK_REPORTS.into());
        }
        fill_reports(write, p.blocks);
        write.size = p.size;
        write.etag_md5 = p.etag_md5.unwrap_or_default();
        write.attributes = p.attributes.clone();
        write.created_at_ms = p.created_at_ms.unwrap_or_default();
        write.sealed = true;
        Ok(())
    }

    /// Publish, in one step, a version of `path` made of the blocks of the
    /// sealed staged writes `parts`, in order; then discard every staged
    /// write of `path` whose id starts with `discard_prefix`.
    pub fn compose_write(
        &mut self,
        path: &str,
        writer_id: &str,
        parts: &[crate::dfs::ComposePart],
        p: Published,
        discard_prefix: &str,
    ) -> Result<(), String> {
        if parts.is_empty() {
            return self
                .already_published(path, writer_id)
                .map_err(|_| "No parts".into());
        }
        let mut chosen = Vec::new();
        for part in parts {
            match self.find_part(path, part) {
                Some((id, w)) => chosen.push((id.clone(), w.clone())),
                None => {
                    return self.already_published(path, writer_id).map_err(|_| {
                        format!(
                            "{}: no part {} with etag {}",
                            INVALID_PART, part.writer_id_prefix, part.etag_md5
                        )
                    })
                }
            }
        }
        let mut version = FileMetadata {
            path: path.to_string(),
            writer_id: writer_id.to_string(),
            ..Default::default()
        };
        for (_, w) in &chosen {
            version.blocks.extend(w.blocks.iter().cloned());
            version.size += w.size;
        }
        let mut discard: Vec<String> = chosen.into_iter().map(|(id, _)| id).collect();
        discard.extend(
            self.writes
                .iter()
                .filter(|(id, w)| {
                    w.path == path && !discard_prefix.is_empty() && id.starts_with(discard_prefix)
                })
                .map(|(id, _)| id.clone()),
        );
        self.install(path, writer_id, version, &p, &discard)
    }

    /// The sealed staged write of `path` that `part` names.
    fn find_part(
        &self,
        path: &str,
        part: &crate::dfs::ComposePart,
    ) -> Option<(&String, &FileMetadata)> {
        self.writes.iter().find(|(id, w)| {
            w.path == path
                && w.sealed
                && id.starts_with(part.writer_id_prefix.as_str())
                && w.etag_md5 == part.etag_md5
        })
    }

    /// Sets each of `keys` in `attributes` to the concatenation of the JSON
    /// arrays the parts hold under that key. Missing parts are left to
    /// compose_write to report.
    fn concat_part_attributes(
        &self,
        path: &str,
        parts: &[crate::dfs::ComposePart],
        keys: &[String],
        attributes: &mut HashMap<String, String>,
    ) -> Result<(), String> {
        for key in keys {
            let mut items = Vec::new();
            for part in parts {
                let Some((_, w)) = self.find_part(path, part) else {
                    return Err("a part is missing".into());
                };
                let value = w.attributes.get(key).map_or("[]", String::as_str);
                let inner = value
                    .trim()
                    .strip_prefix('[')
                    .and_then(|v| v.strip_suffix(']'))
                    .ok_or_else(|| format!("attribute {} of a part is not a JSON array", key))?;
                if !inner.trim().is_empty() {
                    items.push(inner.trim().to_string());
                }
            }
            attributes.insert(key.clone(), format!("[{}]", items.join(",")));
        }
        Ok(())
    }

    /// Apply a ComposeFile: the version starts from the attributes of
    /// `attributes_from`, adds `attributes` and the concatenated
    /// `concat_attributes` of the parts, and is published by compose_write.
    pub fn compose(&mut self, req: &crate::dfs::ComposeFileRequest) -> Result<(), String> {
        // A retry of a compose that is already the current version.
        if self.already_published(&req.path, &req.writer_id).is_ok() {
            return Ok(());
        }
        let mut attributes = req.attributes.clone();
        for (k, v) in self.base_attributes(&req.path, &req.attributes_from)? {
            attributes.entry(k).or_insert(v);
        }
        // A missing part is reported by compose_write.
        let _ = self.concat_part_attributes(
            &req.path,
            &req.parts,
            &req.concat_attributes,
            &mut attributes,
        );
        self.compose_write(
            &req.path,
            &req.writer_id,
            &req.parts,
            Published {
                size: 0,
                etag_md5: Some(req.etag_md5.clone()),
                created_at_ms: Some(req.created_at_ms),
                blocks: &[],
                precondition: req.precondition.as_ref(),
                attributes: &attributes,
                container: &req.container,
            },
            &req.discard_prefix,
        )
    }

    /// The attributes of the sealed staged write `writer_id` of `path` (none
    /// if `writer_id` is empty).
    fn base_attributes(
        &self,
        path: &str,
        writer_id: &str,
    ) -> Result<HashMap<String, String>, String> {
        if writer_id.is_empty() {
            return Ok(HashMap::new());
        }
        match self.writes.get(writer_id) {
            Some(w) if w.path == path && w.sealed => Ok(w.attributes.clone()),
            _ => Err(format!(
                "{}: no write {} of {}",
                NO_SUCH_UPLOAD, writer_id, path
            )),
        }
    }

    /// A repeated publish of a write this shard published recently is Ok,
    /// whatever happened to the path since: the first attempt succeeded.
    fn already_published(&self, path: &str, writer_id: &str) -> Result<(), String> {
        if self
            .recent_commits
            .iter()
            .any(|(id, p)| id == writer_id && p == path)
        {
            Ok(())
        } else {
            Err(format!("No write {} of {}", writer_id, path))
        }
    }

    /// One liveness check: asks for the healer's run once the checks a write
    /// with a missing copy waits for have passed.
    fn count_down_heal(&mut self) {
        match self.heal_after_checks {
            Some(n) if n > 1 => self.heal_after_checks = Some(n - 1),
            Some(_) => {
                self.heal_after_checks = None;
                self.heal_wanted = true;
            }
            None => {}
        }
    }

    /// The commit step of ObjectPut.tla: check the precondition against the
    /// current version and replace it, then drop the staged writes `consumed`.
    fn install(
        &mut self,
        path: &str,
        writer_id: &str,
        mut version: FileMetadata,
        p: &Published,
        consumed: &[String],
    ) -> Result<(), String> {
        if self.is_path_locked(path, None) {
            return Err(PATH_LOCKED_ERROR.to_string());
        }
        // A container on another shard cannot be checked in this step; the
        // gateway checked it before the write (see BucketDelete.tla).
        if !p.container.is_empty()
            && self.ranges.access(p.container) == crate::split::Access::Serve
            && !self.files.contains_key(p.container)
        {
            return Err(format!(
                "{}: {} does not exist",
                NO_SUCH_CONTAINER, p.container
            ));
        }
        let current = self.files.get(path);
        check_precondition(current, p.precondition)?;
        let generation = self
            .next_generation
            .max(current.map_or(0, |f| f.generation + 1))
            .max(1);
        // A copy was not acknowledged: heal soon, not at the next periodic
        // scan.
        let wanted = DEFAULT_REPLICATION_FACTOR.min(self.chunk_servers.len());
        if self.leader_term != 0
            && version
                .blocks
                .iter()
                .any(|b| b.ec_data_shards == 0 && b.locations.len() < wanted)
        {
            self.heal_after_checks
                .get_or_insert(SHORT_WRITE_HEAL_CHECKS);
        }
        version.writer_id = writer_id.to_string();
        version.etag_md5 = p.etag_md5.clone().unwrap_or_default();
        version.created_at_ms = p.created_at_ms.unwrap_or_default();
        version.attributes = p.attributes.clone();
        version.generation = generation;
        version.sealed = false;
        self.next_generation = generation + 1;
        let mut dropped: Vec<FileMetadata> = consumed
            .iter()
            .filter_map(|id| self.writes.remove(id))
            .collect();
        if let Some(old) = self.files.insert(path.to_string(), version) {
            dropped.push(old);
        }
        let kept = self.files[path].clone();
        self.discard_blocks(&dropped, Some(&kept));
        if self.recent_commits.len() >= RECENT_COMMITS {
            self.recent_commits.pop_front();
        }
        self.recent_commits
            .push_back((writer_id.to_string(), path.to_string()));
        Ok(())
    }

    /// The staged writes, other than those of multipart uploads, that this
    /// leader has seen for more than `ttl_ms`: writes whose client went away
    /// without completing or aborting them. Multipart uploads stay until
    /// they are completed or aborted, as in S3 and GCS.
    pub fn stale_writes(&mut self, now_ms: u64, ttl_ms: u64) -> Vec<(String, String)> {
        let writes = &self.writes;
        let seen = &mut self.copy_tracker.write_seen;
        seen.retain(|id, _| writes.contains_key(id));
        let mut stale = Vec::new();
        for (id, w) in writes {
            if id.starts_with(MULTIPART_WRITE_PREFIX) {
                continue;
            }
            let first_seen = *seen.entry(id.clone()).or_insert(now_ms);
            if now_ms.saturating_sub(first_seen) > ttl_ms {
                stale.push((w.path.clone(), id.clone()));
            }
        }
        stale
    }

    /// Replace the attributes of `path`'s current version that start with
    /// `prefix` by `attributes`, without making a new version: the
    /// generation, data and blocks stay. With `if_generation` > 0, only if
    /// the current version has that generation.
    pub fn update_attributes(
        &mut self,
        path: &str,
        prefix: &str,
        attributes: &HashMap<String, String>,
        if_generation: u64,
    ) -> Result<(), String> {
        if prefix.is_empty() || attributes.keys().any(|k| !k.starts_with(prefix)) {
            return Err(format!("Attribute names must start with {:?}", prefix));
        }
        if self.is_path_locked(path, None) {
            return Err(PATH_LOCKED_ERROR.to_string());
        }
        let Some(file) = self.files.get_mut(path) else {
            return Err("File not found".to_string());
        };
        if if_generation != 0 && file.generation != if_generation {
            return Err(format!(
                "{}: generation is {}, not {}",
                PRECONDITION_FAILED, file.generation, if_generation
            ));
        }
        file.attributes.retain(|k, _| !k.starts_with(prefix));
        file.attributes
            .extend(attributes.iter().map(|(k, v)| (k.clone(), v.clone())));
        Ok(())
    }

    /// Delete `path`. With an `empty_prefix`, only if no file other than
    /// `path` and `also_delete` is under it; then, in the same step, also
    /// delete `also_delete` and abort the staged writes under the prefix
    /// (S3 DeleteBucket; formal/tla/BucketDelete.tla).
    pub fn delete_file(
        &mut self,
        path: &str,
        empty_prefix: &str,
        also_delete: &[String],
    ) -> Result<(), String> {
        if !self.files.contains_key(path) {
            return Err("File not found".to_string());
        }
        if self.is_path_locked(path, None) {
            return Err(PATH_LOCKED_ERROR.to_string());
        }
        let mut doomed = vec![path.to_string()];
        if !empty_prefix.is_empty() {
            if let Some(other) = self
                .files
                .keys()
                .find(|f| f.starts_with(empty_prefix) && *f != path && !also_delete.contains(f))
            {
                return Err(format!("{}: {} holds {}", NOT_EMPTY, empty_prefix, other));
            }
            doomed.extend(
                also_delete
                    .iter()
                    .filter(|f| self.files.contains_key(f.as_str()))
                    .cloned(),
            );
            let aborted: Vec<String> = self
                .writes
                .iter()
                .filter(|(_, w)| w.path.starts_with(empty_prefix))
                .map(|(id, _)| id.clone())
                .collect();
            let dropped: Vec<FileMetadata> = aborted
                .iter()
                .filter_map(|id| self.writes.remove(id))
                .collect();
            self.discard_blocks(&dropped, None);
        }
        for f in doomed {
            if let Some(file) = self.files.remove(&f) {
                self.discard_blocks(&[file], None);
                tracing::info!("Deleted file {}", f);
            }
        }
        Ok(())
    }

    /// The staged writes of the paths this shard serves whose path and id
    /// start with the given prefixes, by id.
    /// One page of the files this shard can read (see `ListPageRequest`):
    /// it seeks past a rolled-up common prefix instead of reading its files,
    /// so a page costs about `max_entries` lookups.
    pub fn list_page(&self, req: &ListPageRequest) -> ListPageResponse {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let prefix = req.prefix.as_str();
        let after = req.start_after.as_str();
        let delimiter = Some(req.delimiter.as_str()).filter(|d| !d.is_empty());
        let mut out = ListPageResponse::default();
        let mut from = if after >= prefix {
            Excluded(after.to_string())
        } else {
            Included(prefix.to_string())
        };
        let mut count = 0;
        while let Some((path, meta)) = self
            .files
            .range::<String, _>((from.clone(), Unbounded))
            .next()
        {
            if !path.starts_with(prefix) {
                break;
            }
            from = Excluded(path.clone());
            if req.exclude.contains(path)
                || !matches!(
                    self.ranges.access(path),
                    crate::split::Access::Serve | crate::split::Access::Frozen
                )
            {
                continue;
            }
            let common = delimiter.and_then(|d| {
                path[prefix.len()..]
                    .find(d)
                    .map(|i| path[..prefix.len() + i + d.len()].to_string())
            });
            if let Some(p) = &common {
                // Every path that starts with `p` sorts before this bound,
                // except ones that continue with U+10FFFF; those meet the
                // check below (and must not move the bound back).
                let end = format!("{}\u{10FFFF}", p);
                if end > *path {
                    from = Excluded(end);
                }
                if after.starts_with(p.as_str()) || out.common_prefixes.last() == Some(p) {
                    continue;
                }
            }
            if count == req.max_entries {
                out.truncated = true;
                break;
            }
            count += 1;
            match common {
                Some(p) => out.common_prefixes.push(p),
                None => out.files.push(FileMetadata {
                    blocks: Vec::new(),
                    ..meta.clone()
                }),
            }
        }
        out
    }

    pub fn staged_writes(&self, path_prefix: &str, writer_id_prefix: &str) -> Vec<StagedWrite> {
        self.writes
            .range(writer_id_prefix.to_string()..)
            .take_while(|(id, _)| id.starts_with(writer_id_prefix))
            .filter(|(_, w)| {
                w.path.starts_with(path_prefix)
                    && self.ranges.access(&w.path) == crate::split::Access::Serve
            })
            .map(|(id, w)| StagedWrite {
                writer_id: id.clone(),
                metadata: Some(w.clone()),
            })
            .collect()
    }

    /// Whether `path` is the source of an unfinished cross-shard rename: its
    /// metadata is moving to another shard, and must not be read here.
    pub fn is_moving_away(&self, path: &str) -> bool {
        self.transaction_records.values().any(|r| {
            matches!(
                r.state,
                TxState::Pending | TxState::Prepared | TxState::CommitDecided
            ) && r.deletes_file(path)
        })
    }

    /// Records as garbage the blocks of `dropped` (versions or staged writes
    /// this shard no longer lists) that `kept` does not list. Call it only
    /// where metadata is discarded, never where it moves to another shard
    /// (a cross-shard rename's source, a split's range).
    pub fn discard_blocks(&mut self, dropped: &[FileMetadata], kept: Option<&FileMetadata>) {
        let kept: HashSet<&str> = kept
            .map(|k| k.blocks.iter().map(|b| b.block_id.as_str()).collect())
            .unwrap_or_default();
        for block in dropped.iter().flat_map(|f| &f.blocks) {
            if !kept.contains(block.block_id.as_str()) {
                self.garbage
                    .entry(block.block_id.clone())
                    .or_default()
                    .extend(block.locations.iter().cloned());
            }
        }
    }

    /// Schedules deleting the copies of every garbage block this leader has
    /// known for more than `grace_ms`, so that readers that fetched the
    /// metadata before it was discarded can finish. Returns the blocks to
    /// forget (ForgetGarbage). Copies on servers that are not live are left.
    pub fn collect_garbage(&mut self, now_ms: u64, grace_ms: u64) -> Vec<String> {
        let mut due = Vec::new();
        for (block_id, locations) in &self.garbage {
            let first_seen = *self
                .copy_tracker
                .garbage_seen
                .entry(block_id.clone())
                .or_insert(now_ms);
            if now_ms.saturating_sub(first_seen) > grace_ms {
                due.push((block_id.clone(), locations.clone()));
            }
        }
        for (block_id, locations) in &due {
            for server in locations {
                if self.chunk_servers.contains_key(server) {
                    self.schedule_delete(server, block_id);
                }
            }
        }
        due.into_iter().map(|(block_id, _)| block_id).collect()
    }

    /// Whether a new copy of `block_id` must not go to `server`: a copy to it
    /// is pending, or it has not confirmed deleting its previous copy.
    pub fn copy_target_blocked(&self, block_id: &str, server: &str) -> bool {
        self.copy_tracker
            .copies
            .values()
            .any(|c| c.block_id == block_id && c.target == server)
            || self
                .copy_tracker
                .deletes
                .get(block_id)
                .is_some_and(|s| s.contains(server))
    }

    /// Whether a scheduled copy of `block_id` goes to `server` or replaces the
    /// copy there. Such a server is left alone until that copy is over: a
    /// second one could be made in place where the first has the copy deleted
    /// (Disjoint in formal/tla/BlockAudit.tla).
    pub fn copy_involves(&self, block_id: &str, server: &str) -> bool {
        self.copy_tracker
            .copies
            .values()
            .any(|c| c.block_id == block_id && (c.target == server || c.replaces == server))
    }

    /// Whether the copy of `block` on `source` may be moved to `target`: no
    /// other copy or deletion is in the way, and the copies are in as many
    /// racks after it as before (formal/tla/RackSpread.tla).
    fn may_move(&self, block: &crate::dfs::BlockInfo, source: &str, target: &str) -> bool {
        let after = block
            .locations
            .iter()
            .map(|l| if l == source { target } else { l.as_str() });
        // The rack of a dead server is not known, and its copy is healed first.
        block
            .locations
            .iter()
            .all(|l| self.chunk_servers.contains_key(l))
            && !self.copy_target_blocked(&block.block_id, target)
            && !self.copy_involves(&block.block_id, source)
            && self.racks(after).len()
                >= self.racks(block.locations.iter().map(String::as_str)).len()
    }

    /// The rack of `server`: a server without one, or not known, is a rack
    /// of its own.
    fn rack<'a>(&'a self, server: &'a str) -> &'a str {
        match self.chunk_servers.get(server) {
            Some(status) if !status.rack_id.is_empty() => &status.rack_id,
            _ => server,
        }
    }

    fn racks<'a>(&'a self, servers: impl Iterator<Item = &'a str>) -> HashSet<&'a str> {
        servers.map(|s| self.rack(s)).collect()
    }

    /// The best of `free` for a copy beside those on `held`: in a rack
    /// without a copy if there is one, then the one with the most space.
    fn best_target<'a>(&self, free: &[&'a String], held: &[String]) -> Option<&'a String> {
        let taken = self.racks(held.iter().map(String::as_str));
        free.iter().copied().max_by_key(|s| {
            let space = self.chunk_servers.get(*s).map_or(0, |c| c.available_space);
            (!taken.contains(self.rack(s)), space, std::cmp::Reverse(*s))
        })
    }

    /// Whether a new copy or shard on `target` may be listed in place of the
    /// one on `lost`, when the good ones on servers that are heard are on
    /// `held`, and `readable` of them are enough to read the block.
    ///
    /// The one on a server that is not heard may be there all the same, and is
    /// deleted once it is not listed. Only the loss of the rack of `target` can
    /// do more harm afterwards than before, so enough has to be left then
    /// (formal/tla/HealRacks.tla, formal/tla/HealShards.tla).
    fn may_replace(&self, lost: &str, target: &str, held: &[String], readable: usize) -> bool {
        if !self.survive_rack_loss || self.chunk_servers.contains_key(lost) {
            return true;
        }
        let rack = self.rack(target);
        held.iter().filter(|s| self.rack(s) != rack).count() >= readable
    }

    /// A copy for a block that has enough of them, but all that are heard and
    /// good in one rack, beside one that is not. (With all of them good, see
    /// `spread_move`.) The target, and the location that it replaces.
    fn copy_apart<'a>(
        &'a self,
        block: &'a crate::dfs::BlockInfo,
        held: &[String],
    ) -> Option<(&'a String, &'a String)> {
        if !self.survive_rack_loss
            || self.pending_copy_count(&block.block_id) > 0
            || self.racks(held.iter().map(String::as_str)).len() != 1
        {
            return None;
        }
        let lost = |l: &&String| !held.contains(*l);
        let free: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| !held.contains(s) && !self.copy_target_blocked(&block.block_id, s))
            .collect();
        let target = self.best_target(&free, held)?;
        if self.rack(target) == self.rack(&held[0]) {
            return None;
        }
        // On a server that has a bad copy, the new one is in its place.
        let in_place = block.locations.iter().find(|l| *l == target);
        let replaced = in_place.or_else(|| block.locations.iter().find(lost))?;
        Some((target, replaced))
    }

    /// A move that puts the copies of `block` in more racks, if they could be:
    /// they gather in one when the others are down as the block is written or
    /// healed. None while another copy of the block is under way.
    fn spread_move(&self, block: &crate::dfs::BlockInfo) -> Option<(String, String)> {
        let locations = &block.locations;
        let racks = self.racks(locations.iter().map(String::as_str)).len();
        if racks >= locations.len() || self.pending_copy_count(&block.block_id) > 0 {
            return None;
        }
        // One of two copies in the same rack.
        let source = locations.iter().enumerate().find_map(|(i, l)| {
            locations[..i]
                .iter()
                .any(|other| self.rack(other) == self.rack(l))
                .then_some(l)
        })?;
        let free: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| !locations.contains(s) && !self.copy_target_blocked(&block.block_id, s))
            .collect();
        let target = self.best_target(&free, locations)?;
        let taken = self.racks(locations.iter().map(String::as_str));
        (!taken.contains(self.rack(target))).then(|| (source.clone(), target.clone()))
    }

    /// The targets of the copies of `block_id` scheduled and not yet recorded.
    fn pending_targets(&self, block_id: &str) -> Vec<String> {
        self.copy_tracker
            .copies
            .values()
            .filter(|c| c.block_id == block_id)
            .map(|c| c.target.clone())
            .collect()
    }

    /// Number of copies of `block_id` scheduled and not yet recorded.
    pub fn pending_copy_count(&self, block_id: &str) -> usize {
        self.copy_tracker
            .copies
            .values()
            .filter(|c| c.block_id == block_id)
            .count()
    }

    /// Queues a REPLICATE or RECONSTRUCT_EC_SHARD command for `recipient`
    /// under a fresh command id and remembers the copy until it is reported.
    /// Records that this node became leader of `term`, or (0) stopped being
    /// leader. The commands queued for ChunkServers and the copies, deletes
    /// and encodes awaiting reports are a leader's volatile state: those of
    /// another term were never sent under this one, so they are dropped, or
    /// they would hold back rescheduling until they expire. A new leader
    /// heals at once.
    pub fn set_leadership(&mut self, term: u64) {
        self.leader_term = term;
        self.pending_commands.clear();
        *self.copy_tracker = CopyTracker::default();
        self.suspect_copies.clear();
        self.heal_wanted = term != 0;
        self.heal_after_checks = None;
        // What the former leader asked is lost with it.
        self.audit_wanted = if term != 0 {
            self.chunk_servers.keys().cloned().collect()
        } else {
            BTreeSet::new()
        };
    }

    pub fn schedule_copy(&mut self, recipient: &str, mut cmd: ChunkServerCommand) {
        cmd.command_id = Uuid::new_v4().to_string();
        let mut copy = PendingCopy {
            block_id: cmd.block_id.clone(),
            target: cmd.target_chunk_server_address.clone(),
            replaces: cmd.replaces_location.clone(),
            scheduled_at_ms: now_ms(),
            path: String::new(),
            version: 0,
        };
        if self.named_copies {
            // Only one copy counts for a version of the locations; the others
            // are for the next one.
            let mut pending = self.copy_tracker.copies.values();
            if pending.any(|c| c.block_id == cmd.block_id) {
                self.copy_tracker.waiting.insert(cmd.block_id);
                return;
            }
            let blocks = self
                .files
                .values()
                .flat_map(|f| f.blocks.iter().map(move |b| (f, b)));
            let Some((file, block)) = blocks.into_iter().find(|(_, b)| b.block_id == cmd.block_id)
            else {
                return;
            };
            copy.path = file.path.clone();
            copy.version = block.locations_version;
            if block.locations.contains(&copy.target) {
                copy.replaces = copy.target.clone(); // in its place
            }
            cmd.copy_name = Some(copy.version + 1);
        }
        self.copy_tracker
            .copies
            .insert(cmd.command_id.clone(), copy);
        self.pending_commands
            .entry(recipient.to_string())
            .or_default()
            .push(cmd);
    }

    /// Accepts a copy report if it matches a pending copy, which it consumes.
    /// Unknown, repeated or expired reports are rejected: their copy stays
    /// unlisted, which is safe.
    pub fn take_pending_copy(&mut self, command_id: &str, block_id: &str, target: &str) -> bool {
        match self.copy_tracker.copies.get(command_id) {
            Some(c) if c.block_id == block_id && c.target == target => {
                self.copy_tracker.copies.remove(command_id);
                true
            }
            _ => false,
        }
    }

    /// Takes in what a ChunkServer says of itself and of its copies.
    pub fn observe_heartbeat(&mut self, req: &mut HeartbeatRequest, now: u64) {
        // Check if this is a new ChunkServer registration
        let is_new_chunkserver = !self.chunk_servers.contains_key(&req.chunk_server_address);

        // Use rack_id from heartbeat if provided, otherwise preserve existing
        let rack_id = if !req.rack_id.is_empty() {
            std::mem::take(&mut req.rack_id)
        } else {
            self.chunk_servers
                .get(&req.chunk_server_address)
                .map(|s| s.rack_id.clone())
                .unwrap_or_default()
        };

        self.last_racks
            .insert(req.chunk_server_address.clone(), rack_id.clone());
        self.chunk_servers.insert(
            req.chunk_server_address.clone(),
            ChunkServerStatus {
                last_heartbeat: now,
                used_space: req.used_space,
                available_space: req.available_space,
                chunk_count: req.chunk_count,
                rack_id,
            },
        );

        // If in safe mode and this is a new ChunkServer, update block count
        if self.is_in_safe_mode() && is_new_chunkserver {
            self.update_reported_blocks(req.chunk_count as usize);
        }

        // Always check if we should exit safe mode (covers timeout and 0-block case)
        if self.is_in_safe_mode() && self.should_exit_safe_mode() {
            self.exit_safe_mode();
        }

        // Process bad block reports from the ChunkServer's scrubber
        if !req.bad_blocks.is_empty() {
            tracing::warn!(
                "Heartbeat: {} bad block(s) reported by {}",
                req.bad_blocks.len(),
                req.chunk_server_address
            );
            // The liveness checker heals, outside the heartbeat.
            self.mark_bad(&req.chunk_server_address, &req.bad_blocks);
        }
        self.mark_good(&req.chunk_server_address, &req.verified_blocks);
        self.observe_incarnation(&req.chunk_server_address, &req.incarnation);
        if !req.absent_blocks.is_empty() {
            tracing::warn!(
                "Heartbeat: {} does not hold {} block(s) listed on it",
                req.chunk_server_address,
                req.absent_blocks.len()
            );
            self.mark_bad(&req.chunk_server_address, &req.absent_blocks);
        }
    }

    /// Forgets the ChunkServers that have not sent a heartbeat for 15 seconds.
    /// Whether there were any.
    pub fn drop_dead_servers(&mut self, now: u64) -> bool {
        let dead_servers: Vec<String> = self
            .chunk_servers
            .iter()
            .filter(|(_, status)| now.saturating_sub(status.last_heartbeat) > 15000)
            .map(|(addr, _)| addr.clone())
            .collect();
        for addr in &dead_servers {
            tracing::warn!("ChunkServer {} is dead (no heartbeat), removing...", addr);
            self.chunk_servers.remove(addr);
            self.pending_commands.remove(addr);
        }
        !dead_servers.is_empty()
    }

    /// Schedules moving one block of `files` from the fullest server to the
    /// emptiest, if they are far apart. Whether it did.
    pub fn balance_a_block(&mut self) -> bool {
        let servers: Vec<(String, u64)> = self
            .chunk_servers
            .iter()
            .map(|(addr, status)| (addr.clone(), status.available_space))
            .collect();

        if servers.len() < 2 {
            return false;
        }

        let mut sorted_servers = servers;
        sorted_servers.sort_by_key(|a| a.1); // Ascending available space (Least available first)

        let (most_full_addr, min_avail) = sorted_servers.first().unwrap();
        let (least_full_addr, max_avail) = sorted_servers.last().unwrap();

        // If difference is greater than 100MB (arbitrary threshold for demo)
        // In real world, use percentage or standard deviation
        if max_avail > min_avail && (max_avail - min_avail) > 100 * 1024 * 1024 {
            // Find a block on the most full server to move
            let mut block_to_move = None;
            'outer: for file in self.files.values() {
                for block in &file.blocks {
                    // EC shards are positional; they are not moved here.
                    if block.ec_data_shards == 0
                        && block.locations.contains(most_full_addr)
                        && !block.locations.contains(least_full_addr)
                        && self.may_move(block, most_full_addr, least_full_addr)
                    {
                        block_to_move = Some((block.block_id.clone(), block.blake3.clone()));
                        break 'outer;
                    }
                }
            }

            if let Some((block_id, blake3)) = block_to_move {
                // A move: the new copy replaces the source (see the shuffler).
                let command = ChunkServerCommand {
                    r#type: 1, // REPLICATE
                    block_id: block_id.clone(),
                    target_chunk_server_address: least_full_addr.clone(),
                    replaces_location: most_full_addr.clone(),
                    blake3,
                    ..Default::default()
                };

                self.schedule_copy(most_full_addr, command);

                tracing::info!(
                    "Balancer: Scheduled replication of block {} from {} to {}",
                    block_id,
                    most_full_addr,
                    least_full_addr
                );
                return true;
            }
        }
        false
    }

    /// Forgets copies scheduled more than `ttl_ms` ago.
    pub fn expire_pending_copies(&mut self, now_ms: u64, ttl_ms: u64) {
        self.copy_tracker
            .copies
            .retain(|_, c| now_ms.saturating_sub(c.scheduled_at_ms) <= ttl_ms);
    }

    /// Schedules converting the replicated block `block_id` of `path` into
    /// an EC(`data`, `parity`) block: a live server holding a copy encodes it
    /// and writes the shards, under a new block id, to `data + parity` live
    /// servers. The file's metadata does not change until the encode is
    /// reported and ConvertBlockToEc commits.
    pub fn schedule_ec_encode(
        &mut self,
        path: &str,
        block_id: &str,
        data: i32,
        parity: i32,
    ) -> Result<(), String> {
        let file = self
            .files
            .get(path)
            .ok_or_else(|| format!("{} does not exist", path))?;
        let block = file
            .blocks
            .iter()
            .find(|b| b.block_id == block_id)
            .ok_or_else(|| format!("{} has no block {}", path, block_id))?;
        if block.ec_data_shards > 0 {
            return Err(format!("block {} is already erasure coded", block_id));
        }
        if self.is_path_locked(path, None) {
            return Err(PATH_LOCKED_ERROR.to_string());
        }
        if self
            .copy_tracker
            .encodes
            .values()
            .any(|e| e.block_id == block_id)
        {
            return Err(format!("block {} is already being encoded", block_id));
        }
        let source = block
            .locations
            .iter()
            .find(|l| self.chunk_servers.contains_key(*l))
            .ok_or_else(|| format!("no live server holds block {}", block_id))?
            .clone();
        let total = (data + parity) as usize;
        let mut targets: Vec<String> = self
            .chunk_servers
            .iter()
            .filter(|(_, s)| s.available_space > 0)
            .map(|(addr, _)| addr.clone())
            .collect();
        targets.sort();
        if targets.len() < total {
            return Err(format!(
                "EC({},{}) needs {} servers, {} are live",
                data,
                parity,
                total,
                targets.len()
            ));
        }
        targets.truncate(total);
        // It keeps the block's BLAKE3, which readers check the decoded data
        // against; its shards' BLAKE3 come with the encode report.
        let ec_block = BlockInfo {
            block_id: dfs_common::ids::new_block_id(),
            blake3: block.blake3.clone(),
            size: block.size,
            locations: targets.clone(),
            ec_data_shards: data,
            ec_parity_shards: parity,
            original_size: block.size,
            ..Default::default()
        };
        let cmd = ChunkServerCommand {
            r#type: 5, // ENCODE_EC
            block_id: block_id.to_string(),
            blake3: block.blake3.clone(),
            ec_data_shards: data,
            ec_parity_shards: parity,
            command_id: Uuid::new_v4().to_string(),
            ec_block_id: ec_block.block_id.clone(),
            ec_shard_targets: targets,
            ..Default::default()
        };
        self.copy_tracker.encodes.insert(
            cmd.command_id.clone(),
            PendingEncode {
                path: path.to_string(),
                generation: file.generation,
                block_id: block_id.to_string(),
                ec_block,
                encoder: source.clone(),
                verify: None,
                scheduled_at_ms: now_ms(),
            },
        );
        self.pending_commands.entry(source).or_default().push(cmd);
        Ok(())
    }

    /// Takes the report of an encode's shards from its encoder: if it
    /// matches a pending encode not reported yet, gives the EC block its
    /// shards' BLAKE3 from the report and sends a VERIFY_EC of the shards to
    /// a live server other than the encoder (a shard holder if one is live).
    /// The encode stays pending until the verifier reports
    /// (`take_verified_encode`): the encoder is the party being checked, so
    /// nothing it reports is trusted to delete the source replicas. Unknown,
    /// repeated or expired reports, reports from another server, and reports
    /// without the BLAKE3 of every shard, are refused.
    pub fn encode_reported(
        &mut self,
        report: &crate::dfs::EcEncodeReport,
        reporter: &str,
    ) -> Result<(), String> {
        let encode = match self.copy_tracker.encodes.get(&report.command_id) {
            Some(e)
                if e.verify.is_none()
                    && e.encoder == reporter
                    && e.block_id == report.block_id
                    && e.ec_block.block_id == report.ec_block_id
                    && report.shard_blake3.len()
                        == (e.ec_block.ec_data_shards + e.ec_block.ec_parity_shards) as usize
                    && report
                        .shard_blake3
                        .iter()
                        .all(|h| h.len() == dfs_common::integrity::HASH_LEN) =>
            {
                e
            }
            _ => return Err("not a pending encode of this server".to_string()),
        };
        let mut others: Vec<&String> = self
            .chunk_servers
            .keys()
            .filter(|s| **s != encode.encoder)
            .collect();
        others.sort();
        let verifier = encode
            .ec_block
            .locations
            .iter()
            .find(|l| **l != encode.encoder && self.chunk_servers.contains_key(*l))
            .or(others.first().copied())
            .cloned();
        let Some(verifier) = verifier else {
            // No other server can check the shards: discard them.
            let encode = self
                .copy_tracker
                .encodes
                .remove(&report.command_id)
                .expect("the pending encode");
            self.ec_converted(&encode, false, &[]);
            return Err("no live server other than the encoder to verify the shards".into());
        };
        let encode = self
            .copy_tracker
            .encodes
            .get_mut(&report.command_id)
            .expect("the pending encode");
        encode.ec_block.shard_blake3 = report.shard_blake3.clone();
        let cmd = ChunkServerCommand {
            r#type: 7, // VERIFY_EC
            block_id: encode.ec_block.block_id.clone(),
            blake3: encode.ec_block.blake3.clone(),
            ec_data_shards: encode.ec_block.ec_data_shards,
            ec_parity_shards: encode.ec_block.ec_parity_shards,
            ec_shard_sources: encode.ec_block.locations.clone(),
            ec_shard_blake3: report.shard_blake3.clone(),
            original_block_size: encode.ec_block.original_size,
            command_id: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        encode.verify = Some(PendingVerify {
            command_id: cmd.command_id.clone(),
            verifier: verifier.clone(),
        });
        self.pending_commands.entry(verifier).or_default().push(cmd);
        Ok(())
    }

    /// Takes the report of an encode's VERIFY_EC from its verifier, and
    /// consumes the encode. Returns it, to be recorded (ConvertBlockToEc),
    /// only if the shards were verified; otherwise logs an error, deletes
    /// the shards and keeps the replicated block, which the EC scanner
    /// encodes again later, and returns None. Unknown, repeated or expired
    /// reports, and reports from another server, are refused.
    pub fn take_verified_encode(
        &mut self,
        report: &crate::dfs::EcVerifyReport,
        reporter: &str,
    ) -> Result<Option<PendingEncode>, String> {
        let command_id =
            self.copy_tracker
                .encodes
                .iter()
                .find(|(_, e)| {
                    e.verify.as_ref().is_some_and(|v| {
                        v.command_id == report.command_id && v.verifier == reporter
                    }) && e.ec_block.block_id == report.ec_block_id
                })
                .map(|(id, _)| id.clone())
                .ok_or_else(|| "not a pending verification of this server".to_string())?;
        let encode = self
            .copy_tracker
            .encodes
            .remove(&command_id)
            .expect("the pending encode");
        if report.verified {
            return Ok(Some(encode));
        }
        tracing::error!(
            "{} found that the shards of EC block {} do not decode to block {} of {} (encoded by {}): the shards are deleted and the replicas kept",
            reporter,
            encode.ec_block.block_id,
            encode.block_id,
            encode.path,
            encode.encoder
        );
        self.ec_converted(&encode, false, &[]);
        Ok(None)
    }

    /// The ConvertBlockToEc of `encode` was committed, and `converted` says
    /// whether it replaced the block. Delete the copies nothing lists: the
    /// old replicas on `old_locations` (where the block was when the
    /// conversion was proposed) if it did, the new shards if it did not.
    pub fn ec_converted(
        &mut self,
        encode: &PendingEncode,
        converted: bool,
        old_locations: &[String],
    ) {
        let (block_id, servers) = if converted {
            (&encode.block_id, old_locations)
        } else {
            (&encode.ec_block.block_id, &encode.ec_block.locations[..])
        };
        for server in servers {
            if self.chunk_servers.contains_key(server) {
                self.schedule_delete(server, block_id);
            }
        }
    }

    /// The locations of `block_id` of `path` now.
    pub fn block_locations(&self, path: &str, block_id: &str) -> Vec<String> {
        self.files
            .get(path)
            .and_then(|f| f.blocks.iter().find(|b| b.block_id == block_id))
            .map(|b| b.locations.clone())
            .unwrap_or_default()
    }

    /// Forgets encodes scheduled more than `ttl_ms` ago, and deletes the
    /// shards they may have written: a later report is ignored, so nothing
    /// will list them.
    pub fn expire_pending_encodes(&mut self, now_ms: u64, ttl_ms: u64) {
        let expired: Vec<PendingEncode> = self
            .copy_tracker
            .encodes
            .values()
            .filter(|e| now_ms.saturating_sub(e.scheduled_at_ms) > ttl_ms)
            .cloned()
            .collect();
        self.copy_tracker
            .encodes
            .retain(|_, e| now_ms.saturating_sub(e.scheduled_at_ms) <= ttl_ms);
        for encode in expired {
            self.ec_converted(&encode, false, &[]);
        }
    }

    /// Tells `server` to delete its copy of `block_id`, unless a DELETE of it
    /// is still unconfirmed.
    pub fn schedule_delete(&mut self, server: &str, block_id: &str) {
        self.delete_copy(server, block_id, None);
    }

    /// With a name, only the copy that has it.
    pub fn delete_copy(&mut self, server: &str, block_id: &str, name: Option<u64>) {
        if self
            .copy_tracker
            .deletes
            .entry(block_id.to_string())
            .or_default()
            .insert(server.to_string())
        {
            self.pending_commands
                .entry(server.to_string())
                .or_default()
                .push(ChunkServerCommand {
                    r#type: 2, // DELETE
                    block_id: block_id.to_string(),
                    copy_name: name,
                    ..Default::default()
                });
        }
    }

    /// Schedules moving the copy of `block_id` (a block of `path`) on `source`
    /// to `target`, as the balancer does.
    pub fn schedule_move(
        &mut self,
        path: &str,
        block_id: &str,
        source: &str,
        target: &str,
    ) -> Result<(), String> {
        let block = self
            .files
            .get(path)
            .and_then(|f| f.blocks.iter().find(|b| b.block_id == block_id))
            .ok_or_else(|| format!("{} has no block {}", path, block_id))?;
        if block.ec_data_shards > 0 {
            return Err("EC shards are positional and cannot be moved".to_string());
        }
        if !block.locations.iter().any(|l| l == source) {
            return Err(format!("{} does not hold block {}", source, block_id));
        }
        if block.locations.iter().any(|l| l == target) {
            return Err(format!("{} already holds block {}", target, block_id));
        }
        for server in [source, target] {
            if !self.chunk_servers.contains_key(server) {
                return Err(format!("{} is not a live ChunkServer", server));
            }
        }
        if !self.may_move(block, source, target) {
            return Err(format!(
                "a copy to or a deletion on {}, or a copy that involves {}, is still pending for block {}, a server that holds it is dead, or the move would put its copies in fewer racks",
                target, source, block_id
            ));
        }
        let blake3 = block.blake3.clone();
        self.schedule_copy(
            source,
            ChunkServerCommand {
                r#type: 1, // REPLICATE
                block_id: block_id.to_string(),
                target_chunk_server_address: target.to_string(),
                replaces_location: source.to_string(),
                blake3,
                ..Default::default()
            },
        );
        Ok(())
    }

    /// A copy reported in `report` was recorded through Raft
    /// (UpdateBlockLocation), and `replaced` says whether it took the place
    /// of `report.replaces_location`: tell that server, if live, to delete
    /// its copy.
    pub fn replica_recorded(&mut self, report: &crate::dfs::ReplicaReport, replaced: bool) {
        // The new copy was verified as it was made, whatever was known of an
        // earlier one on that server.
        if let Some(bad) = self.bad_block_locations.get_mut(&report.block_id) {
            bad.remove(&report.location);
            bad.remove(&report.replaces_location);
            if bad.is_empty() {
                self.bad_block_locations.remove(&report.block_id);
            }
        }
        if report.replaces_location.is_empty() {
            return;
        }
        if replaced && self.chunk_servers.contains_key(&report.replaces_location) {
            self.schedule_delete(&report.replaces_location, &report.block_id);
            tracing::info!(
                "Block {} moved to {}; deleting the copy on {}",
                report.block_id,
                report.location,
                report.replaces_location
            );
        }
    }

    /// A reader reports that the copy of `block_id` on `location` failed
    /// verification. Any client may say so, so the report only makes the
    /// copy a suspect, once, while there are fewer than MAX_SUSPECT_COPIES:
    /// verify_suspects asks the server to check it. Costs no scan of the
    /// files. Returns whether the report was kept.
    pub fn suspect_copy(&mut self, block_id: &str, location: &str) -> bool {
        if !dfs_common::ids::is_block_id(block_id)
            || !self.chunk_servers.contains_key(location)
            || self.suspect_copies.len() >= MAX_SUSPECT_COPIES
            || self
                .bad_block_locations
                .get(block_id)
                .is_some_and(|bad| bad.contains(location))
        {
            return false;
        }
        self.suspect_copies
            .insert((block_id.to_string(), location.to_string()))
    }

    /// Sends a VERIFY, with the recorded BLAKE3, to the server of every
    /// suspect copy that is a listed copy of a published block, and forgets
    /// the suspects. The server checks its copy and reports it as a bad
    /// block if it fails, so only a server marks its own copy bad. One scan
    /// of the files for all suspects.
    pub fn verify_suspects(&mut self) {
        if self.suspect_copies.is_empty() {
            return;
        }
        let suspects: Vec<_> = std::mem::take(&mut self.suspect_copies)
            .into_iter()
            .collect();
        self.verify_copies(&suspects);
    }

    /// Sends a VERIFY for each of `copies` (block, server) that is listed. The
    /// server reports it as bad if it fails, and otherwise as verified.
    fn verify_copies(&mut self, copies: &[(String, String)]) {
        if copies.is_empty() {
            return;
        }
        let mut by_block: HashMap<&str, Vec<&str>> = HashMap::new();
        for (block_id, location) in copies {
            by_block.entry(block_id).or_default().push(location);
        }
        let mut commands = Vec::new();
        for file in self.files.values() {
            for block in &file.blocks {
                let Some(locations) = by_block.get(block.block_id.as_str()) else {
                    continue;
                };
                for location in locations {
                    let Some(index) = block.locations.iter().position(|l| l == location) else {
                        continue;
                    };
                    let expected = if block.ec_data_shards > 0 {
                        block.shard_blake3.get(index).cloned().unwrap_or_default()
                    } else {
                        block.blake3.clone()
                    };
                    commands.push((
                        location.to_string(),
                        ChunkServerCommand {
                            r#type: 6, // VERIFY
                            block_id: block.block_id.clone(),
                            blake3: expected,
                            ..Default::default()
                        },
                    ));
                }
            }
        }
        for (location, command) in commands {
            self.pending_commands
                .entry(location)
                .or_default()
                .push(command);
        }
    }

    /// A heartbeat of `server`: asks for an audit of it if it has started
    /// since the last one, maybe with another disk.
    pub fn observe_incarnation(&mut self, server: &str, incarnation: &str) {
        if self.incarnations.get(server).map(String::as_str) != Some(incarnation) {
            self.incarnations
                .insert(server.to_string(), incarnation.to_string());
            self.audit_wanted.insert(server.to_string());
        }
    }

    /// Asks the live servers of `audit_wanted` which of the copies listed on
    /// them they do not hold (formal/tla/BlockAudit.tla). Nothing else would
    /// find such a copy: a server's scrubber checks only what is there.
    /// One scan of the files for all servers.
    pub fn audit_copies(&mut self) {
        let wanted = std::mem::take(&mut self.audit_wanted);
        // Copies believed bad: the belief may be wrong or out of date, and a
        // block whose only good copy is marked could not be healed (Recheck).
        let marked: Vec<(String, String)> = self
            .bad_block_locations
            .iter()
            .flat_map(|(block, servers)| servers.iter().map(move |s| (block.clone(), s.clone())))
            .filter(|(_, server)| wanted.contains(server))
            .collect();
        self.verify_copies(&marked);
        let mut listed: BTreeMap<&str, Vec<String>> = wanted
            .iter()
            .filter(|s| self.chunk_servers.contains_key(*s))
            .map(|s| (s.as_str(), Vec::new()))
            .collect();
        if listed.is_empty() {
            return;
        }
        for block in self.files.values().flat_map(|f| &f.blocks) {
            for location in &block.locations {
                if let Some(blocks) = listed.get_mut(location.as_str()) {
                    blocks.push(block.block_id.clone());
                }
            }
        }
        for (server, blocks) in listed {
            let commands = blocks.chunks(CHECK_BLOCKS).map(|ids| ChunkServerCommand {
                r#type: 8, // CHECK
                check_block_ids: ids.to_vec(),
                ..Default::default()
            });
            self.pending_commands
                .entry(server.to_string())
                .or_default()
                .extend(commands);
        }
    }

    /// The copies of `block_ids` on `server` are corrupt or gone: they no
    /// longer count, and the next liveness check heals the blocks.
    pub fn mark_bad(&mut self, server: &str, block_ids: &[String]) {
        for block_id in block_ids {
            self.bad_block_locations
                .entry(block_id.clone())
                .or_default()
                .insert(server.to_string());
        }
        self.heal_wanted |= !block_ids.is_empty();
    }

    /// `server` verified its copies of `block_ids` against the recorded
    /// BLAKE3: they count again if they were believed bad.
    pub fn mark_good(&mut self, server: &str, block_ids: &[String]) {
        for block_id in block_ids {
            if let Some(bad) = self.bad_block_locations.get_mut(block_id) {
                bad.remove(server);
                if bad.is_empty() {
                    self.bad_block_locations.remove(block_id);
                }
            }
        }
        self.heal_wanted |= !block_ids.is_empty();
    }

    /// `server` confirmed deleting these blocks.
    pub fn confirm_deletes(&mut self, server: &str, block_ids: &[String]) {
        for block_id in block_ids {
            if let Some(servers) = self.copy_tracker.deletes.get_mut(block_id) {
                servers.remove(server);
                if servers.is_empty() {
                    self.copy_tracker.deletes.remove(block_id);
                }
            }
        }
    }

    /// Records a new copy of a block (see MasterCommand::UpdateBlockLocation):
    /// `location` takes the position of `replaces_location` if that is one of
    /// the block's locations (EC shard order depends on positions), otherwise
    /// it is added to a replicated block. Returns whether `replaces_location`
    /// was removed from the locations. Changes nothing while the file is
    /// moving to another shard.
    pub fn update_block_location(
        &mut self,
        block_id: &str,
        location: &str,
        replaces_location: &str,
    ) -> bool {
        let path = self
            .files
            .iter()
            .find(|(_, f)| f.blocks.iter().any(|b| b.block_id == block_id))
            .map(|(path, _)| path.clone());
        let Some(path) = path else {
            tracing::warn!(
                "UpdateBlockLocation: block {} not found (deleted?)",
                block_id
            );
            return false;
        };
        // The file's metadata is on its way to another shard as it was when
        // the file was locked: the other shard would list a replaced copy
        // that is then deleted (formal/tla/MovingBlocks.tla).
        if self.is_moving_away(&path) || self.ranges.access(&path) == crate::split::Access::Frozen {
            tracing::warn!(
                "UpdateBlockLocation: {} is moving to another shard; the copy of block {} on {} stays unlisted",
                path,
                block_id,
                location
            );
            return false;
        }
        let block = self
            .files
            .get_mut(&path)
            .and_then(|f| f.blocks.iter_mut().find(|b| b.block_id == block_id))
            .expect("found above");
        let replaced_at = if replaces_location.is_empty() {
            None
        } else {
            block.locations.iter().position(|l| l == replaces_location)
        };
        let already = block.locations.iter().any(|l| l == location);
        let replaced = match (replaced_at, already) {
            (Some(i), false) => {
                block.locations[i] = location.to_string();
                true
            }
            // Already listed: drop the replaced copy, unless an EC block
            // needs the slot.
            (Some(i), true) if block.ec_data_shards == 0 => {
                block.locations.remove(i);
                true
            }
            (None, false) if block.ec_data_shards == 0 => {
                block.locations.push(location.to_string());
                false
            }
            _ => false,
        };
        tracing::info!("Block {} locations now {:?}", block_id, block.locations);
        replaced
    }

    /// Coordinator recovery (run_transaction_recovery): the records this
    /// shard coordinates that it ends: committed but not acknowledged, or
    /// timed out prepared (aborted) or decided (committed).
    pub fn transactions_to_recover(&self, shard_id: &str, now_ms: u64) -> Vec<TransactionRecord> {
        self.transaction_records
            .values()
            .filter(|record| {
                record.coordinator_shard == shard_id
                    && ((record.state == TxState::Committed && !record.participant_acked)
                        || (matches!(record.state, TxState::Prepared | TxState::CommitDecided)
                            && record.is_timed_out_at(now_ms)))
            })
            .cloned()
            .collect()
    }

    /// The transaction cleanup task (run_transaction_cleanup): what it does
    /// with each record at `now_ms`.
    pub fn cleanup_actions(
        &self,
        shard_id: &str,
        now_ms: u64,
    ) -> Vec<(TransactionRecord, CleanupAction)> {
        self.transaction_records
            .values()
            .filter_map(|record| {
                let is_coordinator = record.coordinator_shard == shard_id;
                let timed_out = record.is_timed_out_at(now_ms);
                let action = match (&record.state, is_coordinator) {
                    // Pending: abort (the coordinator never sent prepare).
                    (TxState::Pending, _) if timed_out => CleanupAction::Abort,
                    (TxState::Pending, _) => return None,
                    // The coordinator's prepared records are recovery's.
                    (TxState::Prepared | TxState::CommitDecided, true) => return None,
                    // Only a coordinator decides.
                    (TxState::CommitDecided, false) => return None,
                    // A participant asks the coordinator for the outcome.
                    (TxState::Prepared, false) if timed_out => CleanupAction::Inquire,
                    (TxState::Prepared, false) => return None,
                    // Recovery needs the record until the participant acks.
                    (TxState::Committed, true) if !record.participant_acked => return None,
                    (TxState::Committed | TxState::Aborted, _) if record.is_stale_at(now_ms) => {
                        CleanupAction::Delete
                    }
                    (TxState::Committed | TxState::Aborted, _) => return None,
                };
                Some((record.clone(), action))
            })
            .collect()
    }

    /// The InquireTransaction answer for `tx_id`: no record is UNKNOWN
    /// (presumed abort once the participant gives up asking). An undecided
    /// Prepared record has no answer: the handler first records Aborted
    /// (`InquireTransaction`), so that a participant never aborts while the
    /// coordinator may still decide to commit; until that applies the
    /// participant asks again, without counting it towards presuming abort.
    pub fn inquiry_status(&self, tx_id: &str) -> Option<&'static str> {
        match self.transaction_records.get(tx_id).map(|r| &r.state) {
            Some(TxState::CommitDecided | TxState::Committed) => Some(INQUIRY_COMMITTED),
            Some(TxState::Aborted) => Some(INQUIRY_ABORTED),
            Some(TxState::Prepared) => None,
            Some(TxState::Pending) | None => Some(INQUIRY_UNKNOWN),
        }
    }

    /// PrepareTransaction for a transaction this shard already has a record
    /// of: the reply, success unless the record is aborted.
    pub fn existing_prepare_reply(&self, tx_id: &str) -> Option<Result<(), String>> {
        let record = self.transaction_records.get(tx_id)?;
        Some(if record.state == TxState::Aborted {
            Err("Transaction aborted".to_string())
        } else {
            Ok(())
        })
    }

    /// How CommitTransaction for `tx_id` proceeds.
    pub fn commit_check(&self, tx_id: &str) -> CommitCheck {
        match self.transaction_records.get(tx_id) {
            Some(record) if record.state == TxState::Committed => CommitCheck::Committed,
            Some(record) if record.state == TxState::Aborted => CommitCheck::Aborted,
            Some(record) => match record.operations.first() {
                Some(op) => CommitCheck::Apply(op.clone()),
                None => CommitCheck::NotFound,
            },
            None => CommitCheck::NotFound,
        }
    }

    /// Whether an unfinished (pending or prepared) transaction other than
    /// `except_tx` holds `path`. A rename's source and destination stay locked
    /// from the transaction record's creation until it commits or aborts.
    pub fn is_path_locked(&self, path: &str, except_tx: Option<&str>) -> bool {
        self.transaction_records.values().any(|record| {
            matches!(
                record.state,
                TxState::Pending | TxState::Prepared | TxState::CommitDecided
            ) && Some(record.tx_id.as_str()) != except_tx
                && record.locked_paths().any(|p| p == path)
        })
    }

    /// Initialize safe mode on startup
    pub fn enter_safe_mode(&mut self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis() as u64;

        self.safe_mode = true;
        self.safe_mode_entered_at = now;
        self.safe_mode_min_chunkservers = 1; // At least 1 ChunkServer required
        self.safe_mode_threshold = 0.99; // 99% of blocks must be reported
        self.expected_block_count = self.count_total_blocks();
        self.reported_block_count = 0;
        self.safe_mode_manual = false;

        tracing::info!(
            "Entering Safe Mode: expecting {} blocks, threshold {}%",
            self.expected_block_count,
            (self.safe_mode_threshold * 100.0) as u32
        );
    }

    /// Count total blocks across all files
    fn count_total_blocks(&self) -> usize {
        self.files.values().map(|f| f.blocks.len()).sum()
    }

    /// Check if safe mode should be exited automatically
    pub fn should_exit_safe_mode(&self) -> bool {
        if self.safe_mode_manual {
            return false; // Manual safe mode requires manual exit
        }

        if !self.safe_mode {
            return false; // Already not in safe mode
        }

        // Check minimum ChunkServers
        if self.chunk_servers.len() < self.safe_mode_min_chunkservers {
            return false;
        }

        // Check block reporting threshold
        if self.expected_block_count == 0 {
            // No blocks to report, can exit immediately
            return true;
        }

        let reported_ratio = self.reported_block_count as f64 / self.expected_block_count as f64;
        if reported_ratio >= self.safe_mode_threshold {
            return true;
        }

        // Check timeout (60 seconds max in safe mode)
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis() as u64;
        if now - self.safe_mode_entered_at > 60_000 {
            tracing::info!("Safe Mode timeout reached, forcing exit");
            return true;
        }

        false
    }

    /// Exit safe mode
    pub fn exit_safe_mode(&mut self) {
        if self.safe_mode {
            tracing::info!(
                "Safe Mode exit threshold reached: {}/{} blocks reported ({:.2}%)",
                self.reported_block_count,
                self.expected_block_count,
                self.reported_block_count as f64 / self.expected_block_count as f64 * 100.0
            );
            self.safe_mode = false;
            self.safe_mode_manual = false;
        }
    }

    /// Force enter safe mode (manual)
    pub fn force_enter_safe_mode(&mut self) {
        self.enter_safe_mode();
        self.safe_mode_manual = true;
        tracing::info!("Manually entered Safe Mode");
    }

    /// Force exit safe mode (manual)
    pub fn force_exit_safe_mode(&mut self) {
        self.safe_mode_manual = false;
        self.exit_safe_mode();
        tracing::info!("Manually exited Safe Mode");
    }

    /// Check if in safe mode
    pub fn is_in_safe_mode(&self) -> bool {
        self.safe_mode
    }

    /// Update reported block count from heartbeat
    pub fn update_reported_blocks(&mut self, block_count: usize) {
        self.reported_block_count += block_count;

        // Check if we should exit safe mode
        if self.should_exit_safe_mode() {
            self.exit_safe_mode();
        }
    }
}

/// Select up to `n` chunk servers for replica placement, maximizing rack diversity.
///
/// Algorithm:
/// 1. Sort all candidates by available_space descending (best-first).
/// 2. Round-robin through racks: in each round, pick the best remaining server
///    from each rack that hasn't contributed yet in this round.
/// 3. Stop when `n` servers are selected or candidates exhausted.
///
/// Empty rack_id strings are each treated as a unique rack (address-keyed).
pub(crate) fn select_servers_rack_aware(
    servers: &[(String, ChunkServerStatus)],
    n: usize,
) -> Vec<String> {
    if n == 0 || servers.is_empty() {
        return vec![];
    }

    // Sort candidates by available_space descending
    let mut candidates: Vec<&(String, ChunkServerStatus)> = servers.iter().collect();
    candidates.sort_by_key(|b| std::cmp::Reverse(b.1.available_space));

    // Group by rack. Empty rack_id → use address as key to avoid grouping them.
    let mut rack_buckets: HashMap<String, Vec<&(String, ChunkServerStatus)>> = HashMap::new();
    for s in &candidates {
        let rack_key = if s.1.rack_id.is_empty() {
            format!("__addr__{}", s.0)
        } else {
            s.1.rack_id.clone()
        };
        rack_buckets.entry(rack_key).or_default().push(s);
    }

    // Collect racks ordered by their best (first) server's available_space.
    // Tie-breaking between racks with equal best-server space is non-deterministic
    // (HashMap iteration order), but this is benign — all racks still participate
    // in the round-robin and any server from a tied rack is equally valid.
    let racks: Vec<Vec<&(String, ChunkServerStatus)>> = {
        let mut r: Vec<Vec<&(String, ChunkServerStatus)>> = rack_buckets.into_values().collect();
        // Sort racks by best server descending
        r.sort_by_key(|a| std::cmp::Reverse(a[0].1.available_space));
        r
    };

    let mut selected: Vec<String> = Vec::with_capacity(n);
    let mut rack_positions: Vec<usize> = vec![0; racks.len()];

    // Round-robin: each round picks one server per rack
    'outer: loop {
        let mut picked_this_round = false;
        for (rack_idx, rack) in racks.iter().enumerate() {
            if selected.len() >= n {
                break 'outer;
            }
            let pos = rack_positions[rack_idx];
            if pos < rack.len() {
                selected.push(rack[pos].0.clone());
                rack_positions[rack_idx] += 1;
                picked_this_round = true;
            }
        }
        if !picked_this_round {
            break; // All candidates exhausted
        }
    }

    selected
}

/// Schedule replication commands for all blocks with fewer live replicas than REPLICATION_FACTOR.
/// Considers both dead chunk servers and known-bad block locations.
pub(crate) fn heal_under_replicated_blocks(state: &mut MasterState) {
    const REPLICATION_FACTOR: usize = 3;

    let live_servers: Vec<String> = state.chunk_servers.keys().cloned().collect();
    if live_servers.is_empty() {
        return;
    }

    // (recipient, command), scheduled after the scan.
    let mut copies: Vec<(String, ChunkServerCommand)> = Vec::new();
    for file in state.files.values() {
        for block in &file.blocks {
            if block.ec_data_shards > 0 {
                // ── EC block: detect missing shards and issue RECONSTRUCT_EC_SHARD ──
                // Reconstructions already scheduled must report first.
                if state.pending_copy_count(&block.block_id) > 0 {
                    continue;
                }
                let k = block.ec_data_shards as usize;
                // A shard on a dead server, or one that failed verification.
                let bad_on = state
                    .bad_block_locations
                    .get(&block.block_id)
                    .cloned()
                    .unwrap_or_default();
                let usable =
                    |loc: &String| state.chunk_servers.contains_key(loc) && !bad_on.contains(loc);

                let total = (block.ec_data_shards + block.ec_parity_shards) as usize;
                if block.locations.len() != total {
                    tracing::error!(
                        "EC block {} has {} locations but EC({},{}) expects {}; skipping heal",
                        block.block_id,
                        block.locations.len(),
                        block.ec_data_shards,
                        block.ec_parity_shards,
                        total
                    );
                    continue; // skip this block
                }

                // Count usable shards
                let live_count = block.locations.iter().filter(|loc| usable(loc)).count();

                // For each shard position, check if its shard is usable
                for (shard_idx, loc) in block.locations.iter().enumerate() {
                    if usable(loc) {
                        // Shard is on a live server — nothing to do for this shard
                        continue;
                    }

                    // Shard is missing
                    if live_count < k {
                        tracing::error!(
                            "EC block {} is unrecoverable: only {}/{} shards available (need {} to recover)",
                            block.block_id,
                            live_count,
                            block.ec_data_shards + block.ec_parity_shards,
                            k
                        );
                        // Can't recover any shard; skip all remaining shards too
                        break;
                    }

                    // A server without a shard of this block, in a rack with few
                    // of them. With none left, the one whose shard is corrupt or
                    // gone gets it again.
                    let taken = |s: &String| {
                        state.copy_target_blocked(&block.block_id, s)
                            || copies.iter().any(|(_, c)| {
                                c.block_id == block.block_id && c.target_chunk_server_address == *s
                            })
                    };
                    let free: Vec<&String> = live_servers
                        .iter()
                        .filter(|s| !block.locations.contains(s) && !taken(s))
                        .collect();
                    let mut held: Vec<String> = block
                        .locations
                        .iter()
                        .filter(|l| usable(l))
                        .cloned()
                        .collect();
                    let coming = copies.iter().filter(|(_, c)| c.block_id == block.block_id);
                    held.extend(coming.map(|(_, c)| c.target_chunk_server_address.clone()));
                    // The shards that are coming may not arrive. In the rack of
                    // the old one a new one does no harm.
                    let there = &held[..live_count];
                    let free: Vec<&String> = free
                        .into_iter()
                        .filter(|s| {
                            let same = state.last_racks.get(loc);
                            same.is_some_and(|r| r == state.rack(s))
                                || state.may_replace(loc, s, there, k)
                        })
                        .collect();
                    let in_place = state.chunk_servers.contains_key(loc) && !taken(loc);
                    let target = state.best_target(&free, &held).or(in_place.then_some(loc));
                    let target = match target {
                        Some(t) => t.clone(),
                        None => {
                            tracing::warn!(
                                "EC heal: no CS that may hold reconstructed shard {} of block {} now; \
                                 cluster may need more nodes, or more racks",
                                shard_idx,
                                block.block_id
                            );
                            continue;
                        }
                    };

                    // Build sources list: usable address or empty string
                    let sources: Vec<String> = block
                        .locations
                        .iter()
                        .map(|l| if usable(l) { l.clone() } else { String::new() })
                        .collect();

                    copies.push((
                        target.clone(),
                        ChunkServerCommand {
                            r#type: 3, // RECONSTRUCT_EC_SHARD
                            block_id: block.block_id.clone(),
                            target_chunk_server_address: target.clone(),
                            shard_index: shard_idx as i32,
                            ec_data_shards: block.ec_data_shards,
                            ec_parity_shards: block.ec_parity_shards,
                            ec_shard_sources: sources,
                            blake3: block.blake3.clone(),
                            ec_shard_blake3: block.shard_blake3.clone(),
                            original_block_size: block.original_size,
                            master_term: 0, // Term set by heartbeat response
                            // The reconstructed shard takes the dead host's position.
                            replaces_location: loc.clone(),
                            command_id: String::new(), // set by schedule_copy
                            ..Default::default()
                        },
                    ));
                    tracing::info!(
                        "Healer: scheduled EC reconstruction of shard {} of block {} to {}",
                        shard_idx,
                        block.block_id,
                        target
                    );
                }
            } else {
                // ── Replication block: existing logic (unchanged) ──
                let bad_on = state
                    .bad_block_locations
                    .get(&block.block_id)
                    .cloned()
                    .unwrap_or_default();

                let live_locs: Vec<String> = block
                    .locations
                    .iter()
                    .filter(|loc| state.chunk_servers.contains_key(*loc) && !bad_on.contains(*loc))
                    .cloned()
                    .collect();

                // Copies already scheduled count as replicas on their way.
                let needed = REPLICATION_FACTOR
                    .saturating_sub(live_locs.len() + state.pending_copy_count(&block.block_id));
                if needed == 0 {
                    // Whole; but not if one loss could take all of it.
                    // Behind every repair, and some at a time.
                    if state.copy_tracker.copies.len() + copies.len() >= MAX_SPREAD_COPIES {
                        continue;
                    }
                    if live_locs.len() < block.locations.len() {
                        if let Some((target, lost)) = state.copy_apart(block, &live_locs) {
                            tracing::info!(
                                "Healer: copying block {} to {}, in another rack, in place of {}",
                                block.block_id,
                                target,
                                lost
                            );
                            copies.push((
                                live_locs[0].clone(),
                                ChunkServerCommand {
                                    r#type: 1, // REPLICATE
                                    block_id: block.block_id.clone(),
                                    target_chunk_server_address: target.clone(),
                                    replaces_location: lost.clone(),
                                    blake3: block.blake3.clone(),
                                    ..Default::default()
                                },
                            ));
                        }
                    } else {
                        if let Some((source, target)) = state.spread_move(block) {
                            tracing::info!(
                                "Healer: moving a copy of block {} from {} to {}, in another rack",
                                block.block_id,
                                source,
                                target
                            );
                            copies.push((
                                source.clone(),
                                ChunkServerCommand {
                                    r#type: 1, // REPLICATE
                                    block_id: block.block_id.clone(),
                                    target_chunk_server_address: target,
                                    replaces_location: source,
                                    blake3: block.blake3.clone(),
                                    ..Default::default()
                                },
                            ));
                        }
                    }
                    continue;
                }

                if live_locs.is_empty() {
                    tracing::error!(
                        "Healer: block {} has NO live replicas — data may be lost",
                        block.block_id
                    );
                    continue;
                }

                let source = &live_locs[0];
                let free = |s: &&String| !state.copy_target_blocked(&block.block_id, s);
                let involved = |s: &String| state.copy_involves(&block.block_id, s);
                // Each in a rack without a copy, while there is one.
                let mut unlisted: Vec<&String> = live_servers
                    .iter()
                    .filter(|s| !block.locations.contains(s))
                    .filter(free)
                    .collect();
                let mut held = live_locs.clone();
                held.extend(state.pending_targets(&block.block_id));
                let mut chosen = Vec::new();
                while chosen.len() < needed {
                    let Some(target) = state.best_target(&unlisted, &held) else {
                        break;
                    };
                    unlisted.retain(|s| *s != target);
                    held.push(target.clone());
                    chosen.push(target);
                }
                let targets: Vec<String> = chosen
                    .into_iter()
                    // With no other server left, one whose copy is corrupt or
                    // gone gets a new one in its place.
                    .chain(
                        block
                            .locations
                            .iter()
                            .filter(|s| state.chunk_servers.contains_key(*s) && bad_on.contains(*s))
                            .filter(|s| !involved(s))
                            .filter(free),
                    )
                    .take(needed)
                    .cloned()
                    .collect();

                // Replicas a new copy should replace (dead server or corrupt copy).
                let mut lost_locs: Vec<&String> = block
                    .locations
                    .iter()
                    .filter(|l| !live_locs.contains(*l) && !targets.contains(*l) && !involved(l))
                    .collect();

                for target in &targets {
                    // Listed beside the others if it may replace none: the other
                    // new copies do not count, as they may not arrive.
                    let replaced = if block.locations.contains(target) {
                        None // in its place
                    } else {
                        lost_locs
                            .iter()
                            .position(|l| state.may_replace(l, target, &live_locs, 1))
                            .map(|i| lost_locs.remove(i).clone())
                    };
                    copies.push((
                        source.clone(),
                        ChunkServerCommand {
                            r#type: 1, // REPLICATE
                            block_id: block.block_id.clone(),
                            target_chunk_server_address: target.clone(),
                            shard_index: -1,
                            ec_data_shards: 0,
                            ec_parity_shards: 0,
                            ec_shard_sources: vec![],
                            original_block_size: 0,
                            master_term: 0, // Term set by heartbeat response
                            replaces_location: replaced.unwrap_or_default(),
                            blake3: block.blake3.clone(),
                            command_id: String::new(), // set by schedule_copy
                            ..Default::default()
                        },
                    ));
                    tracing::info!(
                        "Healer: scheduled replication of block {} from {} to {}",
                        block.block_id,
                        source,
                        target
                    );
                }
            }
        }
    }
    for (recipient, cmd) in copies {
        state.schedule_copy(&recipient, cmd);
    }
}

use dfs_common::security::{ClusterTls, Role as PeerRole};
use dfs_common::sharding::{ShardId, ShardMap};

// ============================================================================
// Throughput Monitoring for Dynamic Sharding
// ============================================================================

#[derive(Debug, Default, Clone)]
pub struct PrefixMetrics {
    pub rps: f64,
    pub bps: f64,
    pub last_count: u64,
    pub last_bytes: u64,
}

#[derive(Debug)]
pub struct ThroughputMonitor {
    pub metrics: Mutex<HashMap<String, PrefixMetrics>>,
    pub split_threshold_rps: f64,
    pub split_cooldown_secs: u64,
    pub last_split_time: Mutex<Instant>,
}

impl ThroughputMonitor {
    pub fn new(split_threshold: f64, cooldown: u64) -> Self {
        Self {
            metrics: Mutex::new(HashMap::new()),
            split_threshold_rps: split_threshold,
            split_cooldown_secs: cooldown,
            last_split_time: Mutex::new(Instant::now() - Duration::from_secs(cooldown)),
        }
    }

    pub fn record_request(&self, path: &str, bytes: u64) {
        let prefix = self.get_path_prefix(path);
        tracing::info!("Recording request for path: {} (prefix: {})", path, prefix);
        let mut metrics = self.metrics.lock().expect("Mutex poisoned");
        let entry = metrics.entry(prefix).or_default();
        entry.last_count += 1;
        entry.last_bytes += bytes;
    }

    fn get_path_prefix(&self, path: &str) -> String {
        let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        if !parts.is_empty() {
            format!("/{}/", parts[0])
        } else {
            "/".to_string()
        }
    }

    pub fn decay_metrics(&self) {
        let mut metrics = self.metrics.lock().expect("Mutex poisoned");
        for (prefix, m) in metrics.iter_mut() {
            // Simple exponential moving average (EMA)
            // rps = last_count / interval (we assume 5s interval for now)
            let current_rps = m.last_count as f64 / 5.0;
            let current_bps = m.last_bytes as f64 / 5.0;

            m.rps = m.rps * 0.3 + current_rps * 0.7;
            m.bps = m.bps * 0.3 + current_bps * 0.7;

            if m.rps > 0.1 {
                tracing::debug!("Prefix {} RPS: {:.2}, BPS: {:.2}", prefix, m.rps, m.bps);
            }

            m.last_count = 0;
            m.last_bytes = 0;
        }
    }
}

/// Configuration for MyMaster
#[derive(Debug, Clone)]
pub struct MasterConfig {
    pub shard_id: ShardId,
    pub config_server_addrs: Vec<String>,
    pub master_address: String,
    pub split_threshold_rps: f64,
    pub split_cooldown_secs: u64,
    /// Split a hot range to a standby shard automatically (off by default;
    /// an operator can always split with `dfs_cli split`).
    pub auto_split: bool,
    /// This Master's identity for mutual TLS with the rest of the cluster.
    pub tls: ClusterTls,
    /// Seconds since last access before a file is considered cold (env: COLD_THRESHOLD_SECS, default: 604800 = 7 days)
    pub cold_threshold_secs: u64,
    /// Seconds after cold move before EC conversion (env: EC_THRESHOLD_SECS, default: 2592000 = 30 days)
    pub ec_threshold_secs: u64,
    /// The EC scheme cold files are converted to: data and parity shards.
    pub ec_conversion: (i32, i32),
    /// How long a discarded block is kept before it is deleted, so that
    /// reads that started before it was discarded can finish.
    pub gc_grace_secs: u64,
    /// How long a staged write that is not part of a multipart upload may
    /// stay uncompleted before it is aborted.
    pub staged_write_ttl_secs: u64,
    /// The fewest servers that must have acknowledged each replicated block
    /// of a write for the write to succeed.
    pub min_write_replicas: usize,
}

#[derive(Debug, Clone)]
pub struct MyMaster {
    state: Arc<Mutex<AppState>>,
    raft_tx: mpsc::Sender<Event>,
    shard_map: Arc<Mutex<ShardMap>>,
    shard_id: ShardId,
    monitor: Arc<ThroughputMonitor>,
    _master_address: String,
    _config_server_addrs: Vec<String>,
    config: MasterConfig,
    /// Current Raft term, updated by a background poller.
    /// Used for epoch-based fencing so ChunkServers can reject stale leader commands.
    current_term: Arc<AtomicU64>,
    split_ctx: crate::split_driver::SplitContext,
}

/// Background task that polls the Raft node for the current term and updates
/// the shared `AtomicU64`. This allows the Master to stamp commands with the
/// current term without blocking on the Raft event loop.
async fn run_term_updater(raft_tx: mpsc::Sender<Event>, current_term: Arc<AtomicU64>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        if raft_tx
            .send(Event::GetClusterInfo { reply_tx: tx })
            .await
            .is_ok()
        {
            if let Ok(info) = rx.await {
                current_term.store(info.current_term, Ordering::Relaxed);
            }
        }
    }
}

async fn run_liveness_checker(state: Arc<Mutex<AppState>>) {
    let audit_every = Duration::from_secs(
        std::env::var("BLOCK_AUDIT_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3600),
    );
    let mut audited = Instant::now();
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
    loop {
        interval.tick().await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis() as u64;

        let mut state_lock = state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref mut state) = *state_lock {
            let lost_servers = state.drop_dead_servers(now);

            // Only the leader schedules work for the ChunkServers.
            if state.leader_term == 0 {
                continue;
            }
            state.expire_pending_copies(now, PENDING_COPY_TTL_MS);
            state.expire_pending_encodes(now, PENDING_COPY_TTL_MS);

            state.verify_suspects();
            if audited.elapsed() >= audit_every {
                audited = Instant::now();
                state.audit_wanted = state.chunk_servers.keys().cloned().collect();
            }
            state.audit_copies();
            state.count_down_heal();
            // Heal after a dead server is removed or a bad copy is reported.
            if lost_servers || std::mem::take(&mut state.heal_wanted) {
                heal_under_replicated_blocks(state);
            }
        }
    }
}

async fn run_periodic_healer(state: Arc<Mutex<AppState>>) {
    // Wait 60 seconds before first run to let cluster stabilize
    tokio::time::sleep(Duration::from_secs(60)).await;

    let mut interval = tokio::time::interval(Duration::from_secs(300)); // Every 5 minutes
    loop {
        interval.tick().await;

        let mut state_lock = state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref mut master_state) = *state_lock {
            if master_state.leader_term != 0 {
                heal_under_replicated_blocks(master_state);
            }
        }
    }
}

async fn run_block_balancer(state: Arc<Mutex<AppState>>) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30)); // Check every 30s
    loop {
        interval.tick().await;
        let mut state_lock = state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref mut state) = *state_lock {
            if state.leader_term == 0 {
                continue;
            }
            state.balance_a_block();
        }
    }
}

// ============================================================================
// Raft helper functions for transaction lifecycle management
// ============================================================================

/// How long a leader holds a membership change while its last
/// configuration entry is uncommitted.
const MEMBERSHIP_HOLD: Duration = Duration::from_secs(10);

/// Starts a membership change on the Raft node: (success, error, leader
/// hint). While the last configuration entry is uncommitted (a new leader
/// that has not committed its NoOp yet, or the last change's C-new) it holds
/// the request and retries, with backoff, for up to `hold`. The entry
/// commits within a round of heartbeats when a majority is up, and the
/// caller could do nothing but retry in the meantime; past `hold` the
/// request fails as before.
async fn change_membership_held(
    raft_tx: &mpsc::Sender<Event>,
    change: MembershipChange,
    hold: Duration,
) -> Result<(bool, String, String), Status> {
    let deadline = tokio::time::Instant::now() + hold;
    let mut delay = Duration::from_millis(50);
    loop {
        let (tx, rx) = tokio::sync::oneshot::channel();
        raft_tx
            .send(Event::ChangeMembership {
                change: change.clone(),
                reply_tx: tx,
            })
            .await
            .map_err(|_| Status::internal("Raft channel closed"))?;
        match rx.await {
            Ok(Ok(())) => return Ok((true, String::new(), String::new())),
            Ok(Err(MembershipChangeError::NotLeader(hint))) => {
                return Ok((false, "Not Leader".to_string(), hint.unwrap_or_default()))
            }
            Ok(Err(MembershipChangeError::Uncommitted)) => {
                if tokio::time::Instant::now() + delay > deadline {
                    return Ok((
                        false,
                        "The last configuration change is not committed yet".to_string(),
                        String::new(),
                    ));
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(500));
            }
            Ok(Err(MembershipChangeError::Rejected(msg))) => {
                return Ok((false, msg, String::new()))
            }
            Err(_) => return Err(Status::internal("Raft response error")),
        }
    }
}

/// Proposes `command` and waits for its commit. Returns false if the Raft
/// channel is closed.
async fn propose_via_raft(
    raft_tx: &mpsc::Sender<Event>,
    tx_id: &str,
    command: MasterCommand,
) -> bool {
    let (tx, rx) = tokio::sync::oneshot::channel();
    if raft_tx
        .send(Event::ClientRequest {
            command: Command::App(AppCommand::Master(command)),
            reply_tx: tx,
        })
        .await
        .is_err()
    {
        tracing::error!("Raft channel closed while proposing for tx {}", tx_id);
        return false;
    }
    if let Err(e) = rx.await {
        tracing::error!("Raft error proposing for tx {}: {:?}", tx_id, e);
    }
    true
}

/// Proposes `commands` in order, stopping if the Raft channel closes.
async fn propose_all_via_raft(
    raft_tx: &mpsc::Sender<Event>,
    tx_id: &str,
    commands: Vec<MasterCommand>,
) {
    for command in commands {
        if !propose_via_raft(raft_tx, tx_id, command).await {
            return;
        }
    }
}

// ============================================================================
// Transaction cleanup task (coordinator/participant aware)
// ============================================================================

async fn run_transaction_cleanup(
    state: Arc<Mutex<AppState>>,
    raft_tx: mpsc::Sender<Event>,
    shard_id: String,
    shard_map: Arc<Mutex<ShardMap>>,
    tls: ClusterTls,
) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
    loop {
        interval.tick().await;

        // Collect all transaction records that need attention
        let actions = {
            let state_lock = state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref master_state) = *state_lock {
                master_state.cleanup_actions(&shard_id, now_ms())
            } else {
                vec![]
            }
        };

        for (record, action) in actions {
            let tx_id = record.tx_id.clone();
            match action {
                CleanupAction::Abort => {
                    tracing::warn!(
                        "Transaction {} ({:?}) timed out, aborting",
                        tx_id,
                        record.state
                    );
                    propose_via_raft(&raft_tx, &tx_id, record.cleanup_abort_command()).await;
                }
                CleanupAction::Delete => {
                    tracing::info!("Transaction {} is stale, removing", tx_id);
                    propose_via_raft(
                        &raft_tx,
                        &tx_id,
                        MasterCommand::DeleteTransactionRecord {
                            tx_id: tx_id.clone(),
                        },
                    )
                    .await;
                }
                // Participant with Prepared tx: inquire coordinator for outcome
                CleanupAction::Inquire => {
                    let coordinator_peers = {
                        let map = shard_map.lock().unwrap();
                        map.get_shard_peers(&record.coordinator_shard)
                            .unwrap_or_default()
                    };
                    if coordinator_peers.is_empty() {
                        tracing::warn!(
                            "Tx {}: no peers for coordinator shard {}",
                            tx_id,
                            record.coordinator_shard
                        );
                        continue;
                    }

                    let mut status = None;
                    for peer in &coordinator_peers {
                        let addr = peer;
                        match tls.connect(addr, PeerRole::Master).await {
                            Ok(channel) => {
                                let mut client =
                                    crate::dfs::master_service_client::MasterServiceClient::new(
                                        channel,
                                    );
                                match client
                                    .inquire_transaction(crate::dfs::InquireTransactionRequest {
                                        tx_id: tx_id.clone(),
                                    })
                                    .await
                                {
                                    Ok(resp) => {
                                        status = Some(resp.into_inner().status);
                                        break;
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            "Inquiry to {} for tx {} failed: {}",
                                            addr,
                                            tx_id,
                                            e
                                        );
                                        continue;
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "Connect to {} for tx {} inquiry failed: {}",
                                    addr,
                                    tx_id,
                                    e
                                );
                                continue;
                            }
                        }
                    }

                    tracing::info!("Tx {} inquiry result: {:?}", tx_id, status);
                    let commands = record.inquiry_commands(status.as_deref(), MAX_INQUIRY_RETRIES);
                    propose_all_via_raft(&raft_tx, &tx_id, commands).await;
                }
            }
        }
    }
}

// ============================================================================
// Coordinator recovery task (retries committed-but-unacked transactions)
// ============================================================================

async fn run_transaction_recovery(
    state: Arc<Mutex<AppState>>,
    raft_tx: mpsc::Sender<Event>,
    shard_id: String,
    shard_map: Arc<Mutex<ShardMap>>,
    tls: ClusterTls,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    loop {
        interval.tick().await;

        let records = {
            let state_lock = state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref master_state) = *state_lock {
                master_state.transactions_to_recover(&shard_id, now_ms())
            } else {
                vec![]
            }
        };

        for record in records {
            recover_transaction(&record, &raft_tx, &shard_id, &shard_map, &tls).await;
        }
    }
}

/// Coordinator recovery of one record (see transactions_to_recover): sends
/// the participant CommitTransaction and proposes what its answer implies.
async fn recover_transaction(
    record: &TransactionRecord,
    raft_tx: &mpsc::Sender<Event>,
    shard_id: &str,
    shard_map: &Arc<Mutex<ShardMap>>,
    tls: &ClusterTls,
) {
    let tx_id = record.tx_id.clone();
    // No commit was decided: abort (the participant learns it by inquiry).
    if record.state == TxState::Prepared {
        propose_via_raft(raft_tx, &tx_id, record.undecided_abort_command()).await;
        return;
    }
    // Find the participant shard (the one that is not us)
    let dest_shard = record
        .participants
        .iter()
        .find(|p| p.as_str() != shard_id)
        .cloned()
        .unwrap_or_default();
    let dest_peers = {
        shard_map
            .lock()
            .unwrap()
            .get_shard_peers(&dest_shard)
            .unwrap_or_default()
    };
    if dest_peers.is_empty() {
        tracing::warn!(
            "Recovery: no peers for participant shard {} of tx {}",
            dest_shard,
            tx_id
        );
        return;
    }

    // Send commit RPC to participant
    let mut reply = None;
    for peer in &dest_peers {
        if let Ok(channel) = tls.connect(peer, PeerRole::Master).await {
            let mut client = crate::dfs::master_service_client::MasterServiceClient::new(channel);
            if let Ok(resp) = client
                .commit_transaction(tonic::Request::new(crate::dfs::CommitTransactionRequest {
                    tx_id: tx_id.clone(),
                }))
                .await
            {
                let resp = resp.into_inner();
                if resp.success {
                    reply = Some(CommitReply::Committed);
                    break;
                }
                if resp.refused {
                    reply = Some(CommitReply::Refused);
                    break;
                }
            }
        }
    }

    let commands = match reply {
        Some(CommitReply::Committed) => record.recovery_commands(),
        Some(CommitReply::Refused) => {
            tracing::warn!(
                "Recovery: participant refused commit of tx {}, aborting",
                tx_id
            );
            record.recovery_refused_commands()
        }
        _ => vec![],
    };
    propose_all_via_raft(raft_tx, &tx_id, commands).await;
}

async fn run_data_shuffler(state: Arc<Mutex<AppState>>, raft_tx: mpsc::Sender<Event>) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(10));
    loop {
        interval.tick().await;

        let (prefixes, servers) = {
            let state_lock = state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref state) = *state_lock {
                if state.leader_term == 0 {
                    continue;
                }
                let prefixes: Vec<String> = state.shuffling_prefixes.iter().cloned().collect();
                let servers: Vec<(String, u64)> = state
                    .chunk_servers
                    .iter()
                    .map(|(addr, status)| (addr.clone(), status.available_space))
                    .collect();
                (prefixes, servers)
            } else {
                (vec![], vec![])
            }
        };

        if prefixes.is_empty() || servers.len() < 2 {
            continue;
        }

        // For each prefix, try to move some blocks from most full to least full servers
        for prefix in prefixes {
            let stop_shuffle = {
                let mut state_lock = state.lock().expect("Mutex poisoned");
                if let AppState::Master(ref mut state) = *state_lock {
                    let mut sorted_servers = servers.clone();
                    sorted_servers.sort_by_key(|b| std::cmp::Reverse(b.1)); // Descending available space (Coolest first)

                    let (least_full_addr, _) = sorted_servers.first().unwrap();
                    let (most_full_addr, _) = sorted_servers.last().unwrap();

                    // Find blocks with this prefix on the most full server
                    let mut block_to_shuffle = None;
                    'outer: for file in state.files.values() {
                        if file.path.starts_with(&prefix) {
                            for block in &file.blocks {
                                // EC shards are positional; they are not moved here.
                                if block.ec_data_shards == 0
                                    && block.locations.contains(most_full_addr)
                                    && !block.locations.contains(least_full_addr)
                                    && state.may_move(block, most_full_addr, least_full_addr)
                                {
                                    block_to_shuffle =
                                        Some((block.block_id.clone(), block.blake3.clone()));
                                    break 'outer;
                                }
                            }
                        }
                    }

                    if let Some((block_id, blake3)) = block_to_shuffle {
                        // A move: the new copy replaces the source, which deletes
                        // its copy once the Master has recorded the new location.
                        let command = ChunkServerCommand {
                            r#type: 1, // REPLICATE
                            block_id: block_id.clone(),
                            target_chunk_server_address: least_full_addr.clone(),
                            replaces_location: most_full_addr.clone(),
                            blake3,
                            ..Default::default()
                        };

                        state.schedule_copy(most_full_addr, command);

                        tracing::info!(
                            "Shuffle: Scheduled move of block {} (prefix: {}) from {} to {}",
                            block_id,
                            prefix,
                            most_full_addr,
                            least_full_addr
                        );
                        false
                    } else {
                        // No block of this prefix is on the most-full server without
                        // also being on the least-full one: nothing left to move.
                        tracing::info!("Shuffle: no block to move for prefix {}, stopping", prefix);
                        true
                    }
                } else {
                    false
                }
            };

            if stop_shuffle {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = raft_tx
                    .send(Event::ClientRequest {
                        command: Command::App(AppCommand::Master(MasterCommand::StopShuffle {
                            prefix: prefix.clone(),
                        })),
                        reply_tx: tx,
                    })
                    .await;
                let _ = rx.await;
            }
        }
    }
}

async fn run_metrics_decay(monitor: Arc<ThroughputMonitor>) {
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
    loop {
        interval.tick().await;
        monitor.decay_metrics();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_split_detector(
    split_ctx: crate::split_driver::SplitContext,
    monitor: Arc<ThroughputMonitor>,
    shard_id: String,
    config_server_addrs: Vec<String>,
    master_address: String,
    tls: ClusterTls,
) {
    let mut registered = false;
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
    loop {
        interval.tick().await;

        // Loop-local clones to prevent move-after-use in nested closures
        let monitor_clone = monitor.clone();
        let shard_id = shard_id.clone();
        let config_addrs = config_server_addrs.clone();
        let master_addr = master_address.clone();

        // 1. Register with Config Server if not already registered
        if !registered {
            for config_addr in &config_addrs {
                use crate::dfs::config_service_client::ConfigServiceClient;

                if let Ok(channel) = tls.connect(config_addr, PeerRole::ConfigServer).await {
                    let mut client = ConfigServiceClient::new(channel);
                    let reg_req = crate::dfs::RegisterMasterRequest {
                        address: master_addr.clone(),
                        shard_id: shard_id.clone(),
                    };
                    if let Ok(resp) = client.register_master(reg_req).await {
                        if resp.get_ref().success {
                            tracing::info!("Registered with Config Server at {}", config_addr);
                            registered = true;
                            break;
                        }
                    }
                }
            }
        }

        // 2. Heartbeat to Config Server
        let rps_per_prefix: HashMap<String, f64> = {
            let metrics = monitor_clone.metrics.lock().expect("Mutex poisoned");
            metrics.iter().map(|(p, m)| (p.clone(), m.rps)).collect()
        };
        for config_addr in &config_addrs {
            use crate::dfs::config_service_client::ConfigServiceClient;

            if let Ok(channel) = tls.connect(config_addr, PeerRole::ConfigServer).await {
                let mut client = ConfigServiceClient::new(channel);
                let hb_req = crate::dfs::ShardHeartbeatRequest {
                    address: master_addr.clone(),
                    rps_per_prefix: rps_per_prefix.clone(),
                };
                let _ = client.shard_heartbeat(hb_req).await;
            }
        }

        // 3. Split Detection
        let split_threshold = monitor_clone.split_threshold_rps;
        let split_cooldown = monitor_clone.split_cooldown_secs;
        let now = Instant::now();

        let hot_prefix = {
            let metrics = monitor_clone.metrics.lock().expect("Mutex poisoned");
            let last_split = monitor_clone.last_split_time.lock().unwrap();

            if now.duration_since(*last_split).as_secs() >= split_cooldown {
                metrics
                    .iter()
                    .find(|(_, m)| m.rps > split_threshold)
                    .map(|(p, m)| (p.clone(), m.rps))
            } else {
                None
            }
        };

        if let Some((prefix, rps)) = hot_prefix {
            tracing::warn!(
                "Hot prefix detected: {} (RPS={:.2}). Triggering shard split...",
                prefix,
                rps
            );

            match split_ctx.start_split(&prefix).await {
                Ok(split) => {
                    tracing::info!(
                        "Split {}: moving [{}, {:?}) to {}",
                        split.split_id,
                        split.start,
                        split.end,
                        split.target_shard
                    );
                    *monitor_clone.last_split_time.lock().unwrap() = Instant::now();
                }
                Err(e) => tracing::warn!("Cannot split at {}: {}", prefix, e.message()),
            }
        }
    }
}

/// The split threshold in effect: with automatic splits disabled, no RPS
/// exceeds it.
fn split_threshold(config: &MasterConfig) -> f64 {
    if config.auto_split {
        config.split_threshold_rps
    } else {
        tracing::info!("Automatic shard split disabled (enable with --auto-split)");
        f64::INFINITY
    }
}

impl MyMaster {
    pub fn new(
        state: Arc<Mutex<AppState>>,
        raft_tx: mpsc::Sender<Event>,
        shard_map: Arc<Mutex<ShardMap>>,
        config: MasterConfig,
    ) -> Self {
        let monitor = Arc::new(ThroughputMonitor::new(
            split_threshold(&config),
            config.split_cooldown_secs,
        ));

        tokio::spawn(run_liveness_checker(state.clone()));
        tokio::spawn(run_periodic_healer(state.clone()));
        tokio::spawn(run_block_balancer(state.clone()));
        tokio::spawn(run_transaction_cleanup(
            state.clone(),
            raft_tx.clone(),
            config.shard_id.clone(),
            shard_map.clone(),
            config.tls.clone(),
        ));
        tokio::spawn(run_transaction_recovery(
            state.clone(),
            raft_tx.clone(),
            config.shard_id.clone(),
            shard_map.clone(),
            config.tls.clone(),
        ));
        tokio::spawn(run_data_shuffler(state.clone(), raft_tx.clone()));
        tokio::spawn(run_metrics_decay(monitor.clone()));
        let split_ctx = crate::split_driver::SplitContext {
            state: state.clone(),
            raft_tx: raft_tx.clone(),
            shard_id: config.shard_id.clone(),
            master_address: config.master_address.clone(),
            shard_map: shard_map.clone(),
            config_server_addrs: config.config_server_addrs.clone(),
            tls: config.tls.clone(),
        };
        tokio::spawn(split_ctx.clone().run());
        tokio::spawn(run_split_detector(
            split_ctx.clone(),
            monitor.clone(),
            config.shard_id.clone(),
            config.config_server_addrs.clone(),
            config.master_address.clone(),
            config.tls.clone(),
        ));

        let current_term = Arc::new(AtomicU64::new(0));
        tokio::spawn(run_term_updater(raft_tx.clone(), current_term.clone()));

        MyMaster {
            state,
            raft_tx,
            shard_map,
            shard_id: config.shard_id.clone(),
            monitor,
            _master_address: config.master_address.clone(),
            _config_server_addrs: config.config_server_addrs.clone(),
            config,
            current_term,
            split_ctx,
        }
    }

    async fn ensure_linearizable_read(&self) -> Result<(), Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::GetReadIndex { reply_tx: tx })
            .await
            .map_err(|e| Status::internal(format!("Failed to send to Raft node: {}", e)))?;

        match rx.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(leader_hint)) => {
                let msg = if let Some(hint) = leader_hint {
                    format!("Not Leader|{}", hint)
                } else {
                    "Not Leader".to_string()
                };
                Err(Status::failed_precondition(msg))
            }
            Err(_) => Err(Status::internal("Raft node shutdown")),
        }
    }

    /// Background tiering scanner: identifies cold files and issues MOVE_TO_COLD commands.
    pub async fn scan_tiering(&self) {
        // Only the leader should run the tiering scanner
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .raft_tx
            .send(Event::GetLeaderInfo { reply_tx: tx })
            .await
            .is_err()
        {
            return;
        }
        let leader = match rx.await {
            Ok(Some(addr)) => addr,
            _ => return, // no leader or channel closed
        };
        if leader != self.config.master_address {
            return; // we are not the leader
        }

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let cold_threshold_ms = self.config.cold_threshold_secs * 1000;

        // Collect candidates without holding the lock across awaits
        let candidates: Vec<(String, Vec<crate::dfs::BlockInfo>)> = {
            let state = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref ms) = *state {
                ms.files
                    .values()
                    .filter(|f| {
                        f.moved_to_cold_at_ms == 0
                            && f.ec_data_shards == 0
                            && f.last_access_ms > 0
                            && now_ms.saturating_sub(f.last_access_ms) > cold_threshold_ms
                    })
                    .map(|f| (f.path.clone(), f.blocks.clone()))
                    .collect()
            } else {
                vec![]
            }
        };

        for (path, blocks) in candidates {
            // Queue MOVE_TO_COLD commands to all ChunkServers holding blocks
            {
                let mut state = self.state.lock().expect("Mutex poisoned");
                if let AppState::Master(ref mut ms) = *state {
                    if ms.leader_term == 0 {
                        return;
                    }
                    for block in &blocks {
                        for loc in &block.locations {
                            ms.pending_commands.entry(loc.clone()).or_default().push(
                                crate::dfs::ChunkServerCommand {
                                    r#type:
                                        crate::dfs::chunk_server_command::CommandType::MoveToCold
                                            as i32,
                                    block_id: block.block_id.clone(),
                                    ..Default::default()
                                },
                            );
                        }
                    }
                }
            }

            // Persist cold-move via Raft (best effort — ignore Not Leader errors)
            let (tx, rx) = tokio::sync::oneshot::channel();
            let _ = self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(MasterCommand::MoveToCold {
                        path: path.clone(),
                        moved_at_ms: now_ms,
                    })),
                    reply_tx: tx,
                })
                .await;
            let _ = rx.await;
            tracing::info!("Tiering scanner: queued cold move for {}", path);
        }
    }

    /// Deletes the copies of garbage blocks past their grace period and
    /// aborts stale staged writes (leader only).
    pub async fn collect_garbage(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .raft_tx
            .send(Event::GetLeaderInfo { reply_tx: tx })
            .await
            .is_err()
        {
            return;
        }
        if !matches!(rx.await, Ok(Some(ref leader)) if *leader == self.config.master_address) {
            return;
        }
        let (block_ids, stale) = {
            let mut state = self.state.lock().expect("Mutex poisoned");
            let AppState::Master(ref mut ms) = *state else {
                return;
            };
            if ms.leader_term == 0 {
                return;
            }
            let now = now_ms();
            (
                ms.collect_garbage(now, self.config.gc_grace_secs * 1000),
                ms.stale_writes(now, self.config.staged_write_ttl_secs * 1000),
            )
        };
        for (path, writer_id) in stale {
            tracing::info!("Aborting stale write {} of {}", writer_id, path);
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(MasterCommand::AbortWrite {
                        path,
                        writer_id,
                        prefix: false,
                    })),
                    reply_tx: tx,
                })
                .await
                .is_ok()
            {
                let _ = rx.await;
            }
        }
        if block_ids.is_empty() {
            return;
        }
        tracing::info!("GC: deleting {} garbage blocks", block_ids.len());
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .raft_tx
            .send(Event::ClientRequest {
                command: Command::App(AppCommand::Master(MasterCommand::ForgetGarbage {
                    block_ids,
                })),
                reply_tx: tx,
            })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    /// Background EC conversion scanner: converts cold files to erasure coding.
    pub async fn scan_ec_conversion(&self) {
        // Only the leader should run the EC conversion scanner
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .raft_tx
            .send(Event::GetLeaderInfo { reply_tx: tx })
            .await
            .is_err()
        {
            return;
        }
        let leader = match rx.await {
            Ok(Some(addr)) => addr,
            _ => return, // no leader or channel closed
        };
        if leader != self.config.master_address {
            return; // we are not the leader
        }

        let (ec_data, ec_parity) = self.config.ec_conversion;

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let ec_threshold_ms = self.config.ec_threshold_secs * 1000;

        // Schedule an encode of each replicated block of each cold file that
        // has aged past ec_threshold. The metadata changes only when the
        // encode is reported (see record_ec_encodes).
        let mut state = self.state.lock().expect("Mutex poisoned");
        let AppState::Master(ref mut ms) = *state else {
            return;
        };
        if ms.leader_term == 0 {
            return;
        }
        let blocks: Vec<(String, String)> = ms
            .files
            .values()
            .filter(|f| {
                f.moved_to_cold_at_ms > 0
                    && now_ms.saturating_sub(f.moved_to_cold_at_ms) > ec_threshold_ms
            })
            .flat_map(|f| {
                f.blocks
                    .iter()
                    .filter(|b| b.ec_data_shards == 0)
                    .map(|b| (f.path.clone(), b.block_id.clone()))
            })
            .collect();
        for (path, block_id) in blocks {
            match ms.schedule_ec_encode(&path, &block_id, ec_data, ec_parity) {
                Ok(()) => tracing::info!("EC scanner: encoding block {} of {}", block_id, path),
                Err(e) => tracing::debug!(
                    "EC scanner: not encoding block {} of {}: {}",
                    block_id,
                    path,
                    e
                ),
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn check_shard_ownership(&self, path: &str) -> Result<(), Status> {
        use crate::split::{Access, RANGE_UNAVAILABLE};
        let access = match &*self.state.lock().expect("Mutex poisoned") {
            AppState::Master(state) => state.ranges.access(path),
            _ => return Err(Status::internal("Wrong state type")),
        };
        match access {
            Access::Serve => Ok(()),
            // Retryable: the client retries until the range is served again
            // here (split aborted) or by its new owner.
            Access::Frozen => Err(Status::unavailable(format!(
                "{}: {} is moving to another shard; retry",
                RANGE_UNAVAILABLE, path
            ))),
            Access::Unknown => Err(Status::unavailable(format!(
                "{}: shard {} has not loaded its ranges yet; retry",
                RANGE_UNAVAILABLE, self.shard_id
            ))),
            Access::NotOwned => {
                let map = self.shard_map.lock().expect("Mutex poisoned");
                let hint = map
                    .get_shard(path)
                    .filter(|owner| *owner != self.shard_id)
                    .and_then(|owner| map.get_shard_peers(&owner))
                    .and_then(|peers| peers.first().cloned())
                    .unwrap_or_default();
                if hint.is_empty() {
                    // Our map is stale: the client refreshes its own and retries.
                    Err(Status::unavailable(format!(
                        "{}: {} is not served by shard {}; retry",
                        RANGE_UNAVAILABLE, path, self.shard_id
                    )))
                } else {
                    Err(Status::out_of_range(format!("REDIRECT:{}", hint)))
                }
            }
        }
    }

    /// Outcome of a command this node proposed and has applied (see OpOutcomes).
    /// Missing means the outcome is unknown, e.g. the entry was applied by a
    /// different node's handler; the caller must report an ambiguous error.
    /// The state of transaction `tx_id` in this shard's Raft state.
    fn transaction_state(&self, tx_id: &str) -> Option<TxState> {
        let state_lock = self.state.lock().expect("Mutex poisoned");
        match &*state_lock {
            AppState::Master(state) => state
                .transaction_records
                .get(tx_id)
                .map(|r| r.state.clone()),
            _ => None,
        }
    }

    /// Proposes a client's request, to be applied at most once per (client,
    /// seq) however often the client sends it (crate::sessions), and
    /// returns the response of its application, or of the first one.
    ///
    /// A request this node could not append fails with "Not Leader|<hint>";
    /// one it appended and lost by stepping down, with
    /// "LEADER_CHANGED|<hint>": it may still be applied; the client retries
    /// both. A request of an expired session fails with SESSION_EXPIRED; a
    /// write to a range moving away, as before.
    async fn propose_session(
        &self,
        session: Option<&crate::dfs::ClientSession>,
        command: MasterCommand,
    ) -> Result<SessionResponse, Status> {
        let key = session_key(session)?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::SessionRequest {
                command: Command::App(AppCommand::Master(MasterCommand::Session {
                    session: key.clone(),
                    stamp: crate::sessions::Stamp::now(),
                    command: Box::new(command),
                })),
                reply_tx: tx,
            })
            .await
            .map_err(|_| Status::internal("Raft channel closed"))?;
        match rx.await {
            Ok(Ok(())) => {}
            Ok(Err(Rejection::NotLeader(hint))) => {
                return Err(Status::unavailable(format!(
                    "Not Leader|{}",
                    hint.unwrap_or_default()
                )))
            }
            Ok(Err(Rejection::Lost(hint))) => {
                return Err(Status::unavailable(format!(
                    "{}|{}",
                    LEADER_CHANGED,
                    hint.unwrap_or_default()
                )))
            }
            Err(_) => return Err(Status::internal("Raft response error")),
        }
        let reply = match &mut *self.state.lock().expect("Mutex poisoned") {
            // Not taken: another attempt of the request on this leader
            // (a retry while this one waited) reads it too.
            AppState::Master(state) => state.session_replies.get(&key.outcome_key()).cloned(),
            _ => None,
        };
        if let Some(response) = reply {
            return Ok(response);
        }
        match self.take_op_outcome(&key.outcome_key())? {
            Err(e) if e.starts_with(crate::split::RANGE_UNAVAILABLE) => Err(Status::unavailable(e)),
            Err(e) => Err(Status::failed_precondition(e)),
            Ok(()) => Err(Status::internal("No response was recorded")),
        }
    }

    /// The response a request of a client got when it was applied, if it
    /// was and the client has not acknowledged it yet.
    fn recorded_response(&self, key: &SessionKey) -> Option<SessionResponse> {
        match &*self.state.lock().expect("Mutex poisoned") {
            AppState::Master(state) => state.sessions.response(&key.client_id, key.seq).cloned(),
            _ => None,
        }
    }

    /// The Rename response recorded for the request `key`, once final.
    async fn answer_recorded(&self, key: &SessionKey) -> Result<Response<RenameResponse>, Status> {
        match self.recorded_response(key) {
            Some(response) => self.renamed(key, response).await,
            None => Err(Status::unavailable(
                "The rename's outcome is unknown; retry",
            )),
        }
    }

    /// The Rename response for the response of a rename's application. A
    /// cross-shard rename is answered once its transaction has ended; if it
    /// does not end within RENAME_WAIT, the client retries. A transaction
    /// whose driver is gone (its leader stepped down) is ended here once it
    /// timed out, as the cleanup and recovery tasks would later: a pending
    /// one is aborted, a prepared one is committed or aborted as its
    /// participant answers.
    async fn renamed(
        &self,
        key: &SessionKey,
        mut response: SessionResponse,
    ) -> Result<Response<RenameResponse>, Status> {
        let deadline = tokio::time::Instant::now() + RENAME_WAIT;
        let mut driven = false;
        while response.pending {
            if !driven {
                if let Some(tx_id) = &response.tx_id {
                    driven = self.end_stalled_transaction(tx_id).await;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(format!(
                    "Transaction {} has not ended yet; retry",
                    response.tx_id.unwrap_or_default()
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            response = match self.recorded_response(key) {
                Some(r) => r,
                None => {
                    return Err(Status::unavailable(
                        "The rename's outcome is unknown; retry",
                    ))
                }
            };
        }
        Ok(Response::new(RenameResponse {
            success: response.outcome.is_ok(),
            error_message: response.outcome.err().unwrap_or_default(),
            leader_hint: String::new(),
            redirect_hint: String::new(),
        }))
    }

    /// Ends the transaction `tx_id` this shard coordinates if it timed out
    /// unfinished (TransactionRecord::is_timed_out_at, the same guard as the
    /// cleanup and recovery tasks use); returns whether it tried.
    async fn end_stalled_transaction(&self, tx_id: &str) -> bool {
        let record = match &*self.state.lock().expect("Mutex poisoned") {
            AppState::Master(state) => state.transaction_records.get(tx_id).cloned(),
            _ => None,
        };
        let Some(record) = record else {
            return false;
        };
        if record.coordinator_shard != self.shard_id || !record.is_timed_out_at(now_ms()) {
            return false;
        }
        match record.state {
            TxState::Pending => {
                propose_via_raft(&self.raft_tx, tx_id, record.cleanup_abort_command()).await;
            }
            TxState::Prepared | TxState::CommitDecided => {
                recover_transaction(
                    &record,
                    &self.raft_tx,
                    &self.shard_id,
                    &self.shard_map,
                    &self.config.tls,
                )
                .await;
            }
            _ => return false,
        }
        true
    }

    fn take_op_outcome(&self, op_id: &str) -> Result<Result<(), String>, Status> {
        let mut state_lock = self.state.lock().expect("Mutex poisoned");
        match *state_lock {
            AppState::Master(ref mut state) => state
                .op_outcomes
                .take(op_id)
                .ok_or_else(|| Status::unavailable("Outcome of the operation is unknown")),
            _ => Err(Status::internal("Wrong state type")),
        }
    }

    /// Check if the cluster is in safe mode and reject write operations
    #[allow(clippy::result_large_err)]
    fn check_safe_mode(&self) -> Result<(), Status> {
        let state_lock = self.state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref state) = *state_lock {
            if state.is_in_safe_mode() {
                return Err(Status::unavailable(
                    "Cluster is in Safe Mode. Write operations are blocked.",
                ));
            }
        }
        Ok(())
    }
}

impl MyMaster {
    /// Records block copies a ChunkServer created on our command. Once a copy
    /// that replaces a live server's copy (a move, or a corrupt replica) is
    /// recorded, that server is told to delete its copy.
    /// Records the copies a ChunkServer reports and confirms its deletions.
    /// Only a report of a copy this leader scheduled and has not recorded yet
    /// is applied; a DELETE of the replaced copy is sent only if applying the
    /// report removed it from the locations. See formal/tla/BlockLocations.tla.
    async fn record_new_replicas(
        &self,
        reporter: &str,
        reports: Vec<crate::dfs::ReplicaReport>,
        deleted_blocks: Vec<String>,
    ) {
        if !deleted_blocks.is_empty() {
            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref mut state) = *state_lock {
                state.confirm_deletes(reporter, &deleted_blocks);
            }
        }
        for report in reports {
            let accepted = {
                let mut state_lock = self.state.lock().expect("Mutex poisoned");
                match *state_lock {
                    AppState::Master(ref mut state) => state.take_pending_copy(
                        &report.command_id,
                        &report.block_id,
                        &report.location,
                    ),
                    _ => false,
                }
            };
            if !accepted {
                tracing::warn!(
                    "Ignoring report from {} of block {} on {}: not a pending copy (command {:?})",
                    reporter,
                    report.block_id,
                    report.location,
                    report.command_id
                );
                continue;
            }
            let op_id = Uuid::new_v4().to_string();
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(MasterCommand::UpdateBlockLocation {
                        block_id: report.block_id.clone(),
                        location: report.location.clone(),
                        replaces_location: report.replaces_location.clone(),
                        op_id: op_id.clone(),
                    })),
                    reply_tx: tx,
                })
                .await
                .is_err()
            {
                return;
            }
            if !matches!(rx.await, Ok(Ok(()))) {
                // Not the leader (any more): the copy stays unlisted and the
                // healer schedules another if needed.
                tracing::warn!(
                    "Replica report from {} for block {} not recorded",
                    reporter,
                    report.block_id
                );
                continue;
            }
            let replaced = matches!(self.take_op_outcome(&op_id), Ok(Ok(())));
            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref mut state) = *state_lock {
                state.replica_recorded(&report, replaced);
            }
        }
    }

    /// Sends the encodes `reporter` reports (ENCODE_EC) to be verified.
    fn record_ec_encodes(&self, reporter: &str, reports: Vec<crate::dfs::EcEncodeReport>) {
        let mut state_lock = self.state.lock().expect("Mutex poisoned");
        let AppState::Master(ref mut state) = *state_lock else {
            return;
        };
        for report in reports {
            if let Err(e) = state.encode_reported(&report, reporter) {
                tracing::warn!(
                    "Ignoring encode report from {} of block {} (command {:?}): {}",
                    reporter,
                    report.block_id,
                    report.command_id,
                    e
                );
            }
        }
    }

    /// Commits the EC blocks whose shards `reporter` verified (VERIFY_EC),
    /// each if the version it encoded is still there, and deletes the copies
    /// nothing lists any more.
    async fn record_ec_verifies(&self, reporter: &str, reports: Vec<crate::dfs::EcVerifyReport>) {
        for report in reports {
            let accepted = {
                let mut state_lock = self.state.lock().expect("Mutex poisoned");
                match *state_lock {
                    AppState::Master(ref mut state) => {
                        state.take_verified_encode(&report, reporter).map(|e| {
                            e.map(|e| {
                                let old = state.block_locations(&e.path, &e.block_id);
                                (e, old)
                            })
                        })
                    }
                    _ => Ok(None),
                }
            };
            let (encode, old_locations) = match accepted {
                Ok(Some(accepted)) => accepted,
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(
                        "Ignoring verify report from {} of EC block {} (command {:?}): {}",
                        reporter,
                        report.ec_block_id,
                        report.command_id,
                        e
                    );
                    continue;
                }
            };
            let op_id = Uuid::new_v4().to_string();
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(MasterCommand::ConvertBlockToEc {
                        path: encode.path.clone(),
                        generation: encode.generation,
                        block_id: encode.block_id.clone(),
                        ec_block: encode.ec_block.clone(),
                        op_id: op_id.clone(),
                    })),
                    reply_tx: tx,
                })
                .await
                .is_err()
            {
                return;
            }
            if !matches!(rx.await, Ok(Ok(()))) {
                // Not committed here: the shards stay unlisted.
                tracing::warn!("EC conversion of block {} not recorded", encode.block_id);
                continue;
            }
            let converted = matches!(self.take_op_outcome(&op_id), Ok(Ok(())));
            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref mut state) = *state_lock {
                state.ec_converted(&encode, converted, &old_locations);
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn handle_heartbeat(
        &self,
        mut req: HeartbeatRequest,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        {
            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("Time went backwards")
                .as_millis() as u64;

            if let AppState::Master(ref mut state) = *state_lock {
                state.observe_heartbeat(&mut req, now);

                // Retrieve pending commands
                let commands = state
                    .pending_commands
                    .remove(&req.chunk_server_address)
                    .unwrap_or_default();

                // A ChunkServer raises its fence of this shard to the term
                // of a successful response, so only a leader answers with
                // success and its term. A follower or candidate may have a
                // term no leader has (a partitioned candidate's rises with
                // every election it starts): reporting it would refuse the
                // real leader's writes until a leader reached that term.
                // A non-leader still records the server above, so that it
                // knows the live servers if it is elected; the commands its
                // queue is empty (`set_leadership`).
                let term = state.leader_term;
                if term == 0 {
                    return Ok(Response::new(HeartbeatResponse {
                        success: false,
                        commands: vec![],
                        master_term: 0,
                        shard_id: self.shard_id.clone(),
                    }));
                }
                Ok(Response::new(HeartbeatResponse {
                    success: true,
                    commands,
                    master_term: term,
                    shard_id: self.shard_id.clone(),
                }))
            } else {
                Ok(Response::new(HeartbeatResponse {
                    success: false,
                    commands: vec![],
                    master_term: 0,
                    shard_id: self.shard_id.clone(),
                }))
            }
        }
    }
}

#[tonic::async_trait]
impl MasterService for MyMaster {
    // ... (existing methods) ...
    async fn get_file_info(
        &self,
        request: Request<GetFileInfoRequest>,
    ) -> Result<Response<GetFileInfoResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "get_file_info");
        async move {
            let req = request.into_inner();

            self.monitor.record_request(&req.path, 0); // Read request, 0 bytes for metadata

            // Fire-and-forget access stat update for storage tiering (best effort)
            {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let raft_tx = self.raft_tx.clone();
                let path_clone = req.path.clone();
                tokio::spawn(async move {
                    let (tx, _rx) = tokio::sync::oneshot::channel();
                    let _ = raft_tx
                        .send(Event::ClientRequest {
                            command: Command::App(AppCommand::Master(
                                MasterCommand::UpdateAccessStats {
                                    path: path_clone,
                                    accessed_at_ms: now_ms,
                                },
                            )),
                            reply_tx: tx,
                        })
                        .await;
                });
            }

            self.check_shard_ownership(&req.path)?;
            self.ensure_linearizable_read().await?;

            let state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref state) = *state_lock {
                if state.is_moving_away(&req.path) {
                    // The destination may already be visible (and replaced,
                    // its blocks discarded): wait for the rename to finish.
                    return Err(Status::unavailable(format!(
                        "{}: {} is being renamed; retry",
                        PATH_LOCKED_ERROR, req.path
                    )));
                }
                if let Some(metadata) = state.files.get(&req.path) {
                    Ok(Response::new(GetFileInfoResponse {
                        metadata: Some(metadata.clone()),
                        found: true,
                    }))
                } else {
                    Ok(Response::new(GetFileInfoResponse {
                        metadata: None,
                        found: false,
                    }))
                }
            } else {
                Err(Status::internal("Invalid state"))
            }
        }
        .instrument(span)
        .await
    }

    async fn create_file(
        &self,
        request: Request<CreateFileRequest>,
    ) -> Result<Response<CreateFileResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "create_file");
        async move {
            let req = request.into_inner();
            if req.writer_id.is_empty() {
                return Err(Status::invalid_argument("writer_id is required"));
            }
            self.monitor.record_request(&req.path, 0);
            self.check_shard_ownership(&req.path)?;
            self.check_safe_mode()?;
            let response = self
                .propose_session(
                    req.session.as_ref(),
                    MasterCommand::CreateFile {
                        path: req.path,
                        ec_data_shards: req.ec_data_shards,
                        ec_parity_shards: req.ec_parity_shards,
                        writer_id: req.writer_id,
                        precondition: req.precondition,
                    },
                )
                .await?;
            Ok(Response::new(CreateFileResponse {
                success: response.outcome.is_ok(),
                error_message: response.outcome.err().unwrap_or_default(),
                leader_hint: String::new(),
            }))
        }
        .instrument(span)
        .await
    }

    async fn compose_file(
        &self,
        request: Request<crate::dfs::ComposeFileRequest>,
    ) -> Result<Response<crate::dfs::ComposeFileResponse>, Status> {
        let mut req = request.into_inner();
        if req.writer_id.is_empty() {
            return Err(Status::invalid_argument("writer_id is required"));
        }
        self.check_shard_ownership(&req.path)?;
        self.check_safe_mode()?;
        let session = req.session.take();
        let response = self
            .propose_session(session.as_ref(), MasterCommand::ComposeFile(Box::new(req)))
            .await?;
        Ok(Response::new(crate::dfs::ComposeFileResponse {
            success: response.outcome.is_ok(),
            error_message: response.outcome.err().unwrap_or_default(),
            metadata: response.metadata,
        }))
    }

    async fn abort_write(
        &self,
        request: Request<crate::dfs::AbortWriteRequest>,
    ) -> Result<Response<crate::dfs::AbortWriteResponse>, Status> {
        let req = request.into_inner();
        self.check_shard_ownership(&req.path)?;
        self.propose_session(
            req.session.as_ref(),
            MasterCommand::AbortWrite {
                path: req.path,
                writer_id: req.writer_id,
                prefix: req.prefix,
            },
        )
        .await?;
        Ok(Response::new(crate::dfs::AbortWriteResponse {}))
    }

    async fn update_attributes(
        &self,
        request: Request<UpdateAttributesRequest>,
    ) -> Result<Response<UpdateAttributesResponse>, Status> {
        let req = request.into_inner();
        self.monitor.record_request(&req.path, 0);
        self.check_shard_ownership(&req.path)?;
        self.check_safe_mode()?;
        let response = self
            .propose_session(
                req.session.as_ref(),
                MasterCommand::UpdateAttributes {
                    path: req.path,
                    op_id: Uuid::new_v4().to_string(),
                    prefix: req.prefix,
                    attributes: req.attributes,
                    if_generation: req.if_generation,
                },
            )
            .await?;
        Ok(Response::new(UpdateAttributesResponse {
            success: response.outcome.is_ok(),
            error_message: response.outcome.err().unwrap_or_default(),
            leader_hint: String::new(),
        }))
    }

    async fn delete_file(
        &self,
        request: Request<DeleteFileRequest>,
    ) -> Result<Response<DeleteFileResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "delete_file");
        async move {
            let req = request.into_inner();
            self.monitor.record_request(&req.path, 0);
            self.check_shard_ownership(&req.path)?;
            self.check_safe_mode()?;
            // The file need not exist now: the request may be a retry of
            // one that deleted it, answered from its session.
            let response = self
                .propose_session(
                    req.session.as_ref(),
                    MasterCommand::DeleteFile {
                        path: req.path,
                        op_id: Uuid::new_v4().to_string(),
                        empty_prefix: req.empty_prefix,
                        also_delete: req.also_delete,
                    },
                )
                .await?;
            Ok(Response::new(DeleteFileResponse {
                success: response.outcome.is_ok(),
                error_message: response.outcome.err().unwrap_or_default(),
                leader_hint: String::new(),
            }))
        }
        .instrument(span)
        .await
    }

    async fn allocate_block(
        &self,
        request: Request<AllocateBlockRequest>,
    ) -> Result<Response<AllocateBlockResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "allocate_block");
        async move {
            let req = request.into_inner();
            if req.writer_id.is_empty() {
                return Err(Status::invalid_argument("writer_id is required"));
            }
            // A retry of an allocation that was applied gets its block.
            let key = session_key(req.session.as_ref())?;
            if let Some(response) = self.recorded_response(&key) {
                return allocated(
                    response,
                    self.current_term.load(Ordering::Relaxed),
                    self.shard_id.clone(),
                );
            }

            self.monitor.record_request(&req.path, 0);
            self.check_shard_ownership(&req.path)?;
            self.check_safe_mode()?;

            let (selected_servers, block_id) = {
                let state_lock = self.state.lock().expect("Mutex poisoned");
                if let AppState::Master(ref state) = *state_lock {
                    let Some(file_meta) = state
                        .writes
                        .get(&req.writer_id)
                        .filter(|w| w.path == req.path)
                    else {
                        return Err(Status::not_found(format!(
                            "No write {} of {}",
                            req.writer_id, req.path
                        )));
                    };

                    let ec_data = file_meta.ec_data_shards;
                    let ec_parity = file_meta.ec_parity_shards;

                    if (ec_data > 0) != (ec_parity > 0) {
                        tracing::warn!(
                            path = %req.path,
                            ec_data,
                            ec_parity,
                            "EC policy partially set — only one of ec_data/ec_parity is non-zero; falling back to replication"
                        );
                    }

                    let candidates: Vec<(String, ChunkServerStatus)> = state
                        .chunk_servers
                        .iter()
                        .map(|(addr, status)| (addr.clone(), status.clone()))
                        .collect();

                    let needed = if ec_data > 0 && ec_parity > 0 {
                        // EC requires exactly k+m distinct chunkservers (one shard each)
                        let total = (ec_data + ec_parity) as usize;
                        if candidates.len() < total {
                            return Err(Status::unavailable(format!(
                                "Need {} chunk servers for EC({},{}), only {} available",
                                total, ec_data, ec_parity, candidates.len()
                            )));
                        }
                        total
                    } else {
                        let min = self.config.min_write_replicas;
                        if candidates.len() < min {
                            return Err(Status::unavailable(format!(
                                "Need {} chunk servers for a write, only {} available",
                                min,
                                candidates.len()
                            )));
                        }
                        // Replication: use as many replicas as possible up to DEFAULT_REPLICATION_FACTOR
                        std::cmp::min(DEFAULT_REPLICATION_FACTOR, candidates.len())
                    };

                    if needed == 0 {
                        return Err(Status::unavailable("No chunk servers available"));
                    }

                    let selected = select_servers_rack_aware(&candidates, needed);
                    (selected, dfs_common::ids::new_block_id())
                } else {
                    return Err(Status::internal("Wrong state type"));
                }
            };

            let response = self
                .propose_session(
                    req.session.as_ref(),
                    MasterCommand::AllocateBlock {
                        path: req.path,
                        block_id,
                        locations: selected_servers,
                        writer_id: req.writer_id,
                    },
                )
                .await?;
            allocated(
                response,
                self.current_term.load(Ordering::Relaxed),
                self.shard_id.clone(),
            )
        }
        .instrument(span)
        .await
    }

    async fn complete_file(
        &self,
        request: Request<CompleteFileRequest>,
    ) -> Result<Response<CompleteFileResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "complete_file");
        async move {
            let req = request.into_inner();
            if req.writer_id.is_empty() {
                return Err(Status::invalid_argument("writer_id is required"));
            }
            self.check_shard_ownership(&req.path)?;
            if let Err(error_message) =
                check_min_replicas(&req.blocks, self.config.min_write_replicas)
            {
                return Ok(Response::new(CompleteFileResponse {
                    success: false,
                    error_message,
                    metadata: None,
                }));
            }
            let response = self
                .propose_session(
                    req.session.as_ref(),
                    MasterCommand::CompleteFile {
                        path: req.path,
                        size: req.size,
                        etag_md5: if req.etag_md5.is_empty() {
                            None
                        } else {
                            Some(req.etag_md5)
                        },
                        created_at_ms: if req.created_at_ms == 0 {
                            None
                        } else {
                            Some(req.created_at_ms)
                        },
                        blocks: req.blocks,
                        writer_id: req.writer_id,
                        precondition: req.precondition,
                        attributes: req.attributes,
                        stage_only: req.stage_only,
                        part_of: req.part_of,
                        container: req.container,
                    },
                )
                .await?;
            Ok(Response::new(CompleteFileResponse {
                success: response.outcome.is_ok(),
                error_message: response.outcome.err().unwrap_or_default(),
                metadata: response.metadata,
            }))
        }
        .instrument(span)
        .await
    }

    async fn list_files(
        &self,
        request: Request<ListFilesRequest>,
    ) -> Result<Response<ListFilesResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "list_files");
        async move {
            self.ensure_linearizable_read().await?;
            let req = request.into_inner();
            let prefix = req.path;
            // A prefix listing goes to the shard that owns the prefix; another
            // shard would answer with an empty list. Whole-shard listings (used
            // to list every shard) are answered by whichever shard is asked.
            if !req.whole_shard {
                self.check_shard_ownership(&prefix)?;
            }
            let state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref state) = *state_lock {
                let files: Vec<String> = state
                    .files
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, _)| k.clone())
                    .collect();
                Ok(Response::new(ListFilesResponse { files }))
            } else {
                Err(Status::internal("Invalid state"))
            }
        }
        .instrument(span)
        .await
    }

    async fn list_page(
        &self,
        request: Request<ListPageRequest>,
    ) -> Result<Response<ListPageResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "list_page");
        async move {
            self.ensure_linearizable_read().await?;
            let req = request.into_inner();
            let state_lock = self.state.lock().expect("Mutex poisoned");
            let AppState::Master(ref state) = *state_lock else {
                return Err(Status::internal("Invalid state"));
            };
            Ok(Response::new(state.list_page(&req)))
        }
        .instrument(span)
        .await
    }

    async fn list_staged_writes(
        &self,
        request: Request<ListStagedWritesRequest>,
    ) -> Result<Response<ListStagedWritesResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "list_staged_writes");
        async move {
            self.ensure_linearizable_read().await?;
            let req = request.into_inner();
            let state_lock = self.state.lock().expect("Mutex poisoned");
            let AppState::Master(ref state) = *state_lock else {
                return Err(Status::internal("Invalid state"));
            };
            Ok(Response::new(ListStagedWritesResponse {
                writes: state.staged_writes(&req.path_prefix, &req.writer_id_prefix),
            }))
        }
        .instrument(span)
        .await
    }

    async fn register_chunk_server(
        &self,
        request: Request<RegisterChunkServerRequest>,
    ) -> Result<Response<RegisterChunkServerResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "register_chunk_server");
        async move {
            let req = request.into_inner();

            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("Time went backwards")
                .as_millis() as u64;

            if let AppState::Master(ref mut state) = *state_lock {
                // Initial registration with default stats or provided capacity
                state.chunk_servers.insert(
                    req.address,
                    ChunkServerStatus {
                        last_heartbeat: now,
                        used_space: 0,
                        available_space: req.capacity,
                        chunk_count: 0,
                        rack_id: req.rack_id,
                    },
                );
            }

            Ok(Response::new(RegisterChunkServerResponse { success: true }))
        }
        .instrument(span)
        .await
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "heartbeat");
        async move {
            let mut req = request.into_inner();
            let reports = std::mem::take(&mut req.new_replicas);
            let deleted_blocks = std::mem::take(&mut req.deleted_blocks);
            let encodes = std::mem::take(&mut req.encoded_blocks);
            let verifies = std::mem::take(&mut req.verified_encodes);
            let reporter = req.chunk_server_address.clone();
            let response = self.handle_heartbeat(req)?;
            if !reports.is_empty() || !deleted_blocks.is_empty() {
                self.record_new_replicas(&reporter, reports, deleted_blocks)
                    .await;
            }
            if !encodes.is_empty() {
                self.record_ec_encodes(&reporter, encodes);
            }
            if !verifies.is_empty() {
                self.record_ec_verifies(&reporter, verifies).await;
            }
            Ok(response)
        }
        .instrument(span)
        .await
    }

    async fn get_block_locations(
        &self,
        request: Request<GetBlockLocationsRequest>,
    ) -> Result<Response<GetBlockLocationsResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "get_block_locations");
        async move {
            let req = request.into_inner();
            // Search for the block in all files
            // (Note: This is expensive, but for now we do it)
            // No path provided in GetBlockLocationsRequest, so we can't easily record_request per prefix
            // unless we find the file first.
            // For now, let's skip recording for GetBlockLocations or use "/" prefix.
            self.ensure_linearizable_read().await?;
            let state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref state) = *state_lock {
                // Search for the block in all files
                for file_metadata in state.files.values() {
                    for block in &file_metadata.blocks {
                        if block.block_id == req.block_id {
                            return Ok(Response::new(GetBlockLocationsResponse {
                                locations: block.locations.clone(),
                                found: true,
                                blake3: block.blake3.clone(),
                                shard_blake3: block.shard_blake3.clone(),
                            }));
                        }
                    }
                }
            }

            // Block not found
            Ok(Response::new(GetBlockLocationsResponse {
                locations: vec![],
                found: false,
                ..Default::default()
            }))
        }
        .instrument(span)
        .await
    }

    /// A reader found the copy of a block on a server failing verification.
    /// Only the leader keeps the report, as a suspect its server is asked to
    /// verify (see MasterState::suspect_copy): the call does no scan and no
    /// healing, and a repeated report is dropped.
    async fn report_bad_block(
        &self,
        request: Request<crate::dfs::ReportBadBlockRequest>,
    ) -> Result<Response<crate::dfs::ReportBadBlockResponse>, Status> {
        let req = request.into_inner();
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::GetLeaderInfo { reply_tx: tx })
            .await
            .map_err(|_| Status::unavailable("Raft is not running"))?;
        if !matches!(rx.await, Ok(Some(ref leader)) if *leader == self.config.master_address) {
            return Err(Status::failed_precondition("Not Leader"));
        }
        let mut state_lock = self.state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref mut state) = *state_lock {
            if state.suspect_copy(&req.block_id, &req.location) {
                tracing::warn!(
                    "A reader reported the copy of block {} on {} as bad; asking it to verify",
                    req.block_id,
                    req.location
                );
            }
        }
        Ok(Response::new(crate::dfs::ReportBadBlockResponse {}))
    }

    // =========================================================================
    // Rename RPC Handler (Coordinator for Cross-Shard Operations)
    // =========================================================================
    async fn rename(
        &self,
        request: Request<RenameRequest>,
    ) -> Result<Response<RenameResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "rename");
        async move {
            let req = request.into_inner();
            let source_path = req.source_path;
            let dest_path = req.dest_path;
            // A retry of a rename that was applied is answered as it was
            // (the source may be gone by now).
            let key = session_key(req.session.as_ref())?;
            if let Some(response) = self.recorded_response(&key) {
                return self.renamed(&key, response).await;
            }

            self.monitor.record_request(&source_path, 0);
            // Check source shard ownership
            self.check_shard_ownership(&source_path)?;
            self.check_safe_mode()?;

            // Determine source and dest shard IDs
            let (source_shard, dest_shard, dest_peers) = {
                let map = self.shard_map.lock().expect("Mutex poisoned");
                let source = map
                    .get_shard(&source_path)
                    .unwrap_or_else(|| self.shard_id.clone());
                let dest = map
                    .get_shard(&dest_path)
                    .unwrap_or_else(|| self.shard_id.clone());
                let peers = map.get_shard_peers(&dest).unwrap_or_default();
                (source, dest, peers)
            };

            // Check if source file exists and get its metadata
            let source_metadata = match &*self.state.lock().expect("Mutex poisoned") {
                AppState::Master(state) => state.files.get(&source_path).cloned(),
                _ => return Err(Status::internal("Wrong state type")),
            };
            let Some(source_metadata) = source_metadata else {
                // Answered through the log: an earlier attempt of this
                // request may have renamed the source away, and is then
                // the answer.
                let response = self
                    .propose_session(
                        req.session.as_ref(),
                        MasterCommand::Refuse {
                            path: source_path.clone(),
                            op_id: Uuid::new_v4().to_string(),
                            error: format!("Source file not found: {}", source_path),
                        },
                    )
                    .await?;
                return self.renamed(&key, response).await;
            };

            // Same-shard rename: simple atomic operation
            if source_shard == dest_shard {
                let response = self
                    .propose_session(
                        req.session.as_ref(),
                        MasterCommand::RenameFile {
                            source_path: source_path.clone(),
                            dest_path: dest_path.clone(),
                            op_id: Uuid::new_v4().to_string(),
                        },
                    )
                    .await?;
                self.renamed(&key, response).await
            } else {
                // Cross-shard rename: use Transaction Record pattern
                let tx_id = Uuid::new_v4().to_string();

                // Create dest metadata with new path
                let mut dest_metadata = source_metadata.clone();
                dest_metadata.path = dest_path.clone();

                // Step 1: Create Transaction Record (state = Pending) via Raft
                let tx_record = TransactionRecord::new_rename(
                    tx_id.clone(),
                    source_path.clone(),
                    dest_path.clone(),
                    source_shard.clone(),
                    dest_shard.clone(),
                    dest_metadata,
                );

                // The request's first application starts this transaction;
                // a repeat finds the one it started, and waits for its end.
                let response = self
                    .propose_session(
                        req.session.as_ref(),
                        MasterCommand::CreateTransactionRecord { record: tx_record },
                    )
                    .await?;
                if response.tx_id.as_deref() != Some(tx_id.as_str()) {
                    return self.renamed(&key, response).await;
                }

                // Step 2: Update to Prepared state via Raft
                let (tx, rx) = tokio::sync::oneshot::channel();
                if self
                    .raft_tx
                    .send(Event::ClientRequest {
                        command: Command::App(AppCommand::Master(
                            MasterCommand::UpdateTransactionState {
                                tx_id: tx_id.clone(),
                                new_state: TxState::Prepared,
                                only_from: None,
                            },
                        )),
                        reply_tx: tx,
                    })
                    .await
                    .is_err()
                {
                    tracing::error!("Raft channel closed during 2PC for tx {}", tx_id);
                    return Err(Status::internal("Raft channel closed"));
                }
                match rx.await {
                    Ok(Ok(())) => { /* continue */ }
                    _ => {
                        // Not prepared here, or not yet: the transaction ends
                        // by the cleanup or recovery, and the request's
                        // response with it.
                        tracing::error!("Raft commit failed during 2PC for tx {}", tx_id);
                        return self.answer_recorded(&key).await;
                    }
                }

                // The cleanup may have aborted the record while it was
                // pending: then the transaction is over.
                if self.transaction_state(&tx_id) != Some(TxState::Prepared) {
                    return self.answer_recorded(&key).await;
                }

                // The record holds the source as it was when the record locked
                // it, which may be newer than what was read above.
                let dest_metadata = match &*self.state.lock().expect("Mutex poisoned") {
                    AppState::Master(state) => state
                        .transaction_records
                        .get(&tx_id)
                        .and_then(|r| r.get_created_metadata(&dest_path)),
                    _ => None,
                };
                let Some(dest_metadata) = dest_metadata else {
                    return self.answer_recorded(&key).await;
                };

                // Step 3: Send PrepareTransaction RPC to participant
                let prepare_result = self
                    .send_prepare_to_dest_shard(&tx_id, &dest_path, &dest_metadata, &dest_peers)
                    .await;

                match prepare_result {
                    Ok(true) => { /* continue */ }
                    _ => {
                        // Prepare failed - abort locally and on participant
                        // The participant may have prepared all the same (its
                        // reply was lost). Abort while the record is still
                        // prepared; if that entry is lost, recovery ends the
                        // transaction. Either way the answer is its end.
                        tracing::error!("Prepare failed for tx {}, aborting", tx_id);
                        propose_via_raft(
                            &self.raft_tx,
                            &tx_id,
                            MasterCommand::UpdateTransactionState {
                                tx_id: tx_id.clone(),
                                new_state: TxState::Aborted,
                                only_from: Some(TxState::Prepared),
                            },
                        )
                        .await;
                        let _ = self.send_abort_to_dest_shard(&tx_id, &dest_peers).await;
                        return self.answer_recorded(&key).await;
                    }
                }

                // Step 4: Record the decision to commit before any
                // CommitTransaction is sent: recovery may have aborted the
                // record meanwhile, and then it stays aborted.
                propose_via_raft(
                    &self.raft_tx,
                    &tx_id,
                    MasterCommand::UpdateTransactionState {
                        tx_id: tx_id.clone(),
                        new_state: TxState::CommitDecided,
                        only_from: Some(TxState::Prepared),
                    },
                )
                .await;
                if self.transaction_state(&tx_id) != Some(TxState::CommitDecided) {
                    return self.answer_recorded(&key).await;
                }

                // Step 5: Send CommitTransaction RPC to participant
                match self.send_commit_to_dest_shard(&tx_id, &dest_peers).await {
                    Ok(true) => { /* proceed to delete source */ }
                    _ => {
                        tracing::warn!(
                            "Commit RPC failed for tx {}. Recovery task will retry.",
                            tx_id
                        );
                        // The outcome is recovery's: the request's response
                        // becomes final when the transaction ends.
                        return self.answer_recorded(&key).await;
                    }
                }

                // Step 6: Delete the source, which commits the record in the
                // same command. If it is lost, the record stays decided and
                // recovery deletes and commits.
                propose_via_raft(
                    &self.raft_tx,
                    &tx_id,
                    MasterCommand::ApplyTransactionOperation {
                        tx_id: tx_id.clone(),
                        operation: TxOperation {
                            shard_id: source_shard.clone(),
                            op_type: TxOpType::Delete {
                                path: source_path.clone(),
                            },
                        },
                    },
                )
                .await;
                if self.transaction_state(&tx_id) != Some(TxState::Committed) {
                    return self.answer_recorded(&key).await;
                }

                // Step 7: Set participant_acked via Raft
                let (tx, rx) = tokio::sync::oneshot::channel();
                let _ = self
                    .raft_tx
                    .send(Event::ClientRequest {
                        command: Command::App(AppCommand::Master(
                            MasterCommand::SetParticipantAcked {
                                tx_id: tx_id.clone(),
                            },
                        )),
                        reply_tx: tx,
                    })
                    .await;
                let _ = rx.await;

                // Step 8: Answer with the transaction's end, as recorded for
                // the request: committed, or aborted by recovery meanwhile
                // (the participant refused its commit, and the source was
                // not deleted). If the Committed entry was lost, recovery
                // ends the transaction, and the client's retry gets that.
                self.answer_recorded(&key).await
            }
        }
        .instrument(span)
        .await
    }

    // =========================================================================
    // PrepareTransaction RPC Handler (Participant in Cross-Shard Operations)
    // =========================================================================
    async fn prepare_transaction(
        &self,
        request: Request<PrepareTransactionRequest>,
    ) -> Result<Response<PrepareTransactionResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "prepare_transaction");
        async move {
            let req = request.into_inner();
            let tx_id = req.tx_id;
            let path = req.path;
            let metadata = req.metadata;

            // Idempotency: if we already have this transaction record, return success
            {
                let state_lock = self.state.lock().expect("Mutex poisoned");
                if let AppState::Master(ref state) = *state_lock {
                    if let Some(outcome) = state.existing_prepare_reply(&tx_id) {
                        return Ok(Response::new(PrepareTransactionResponse {
                            success: outcome.is_ok(),
                            error_message: outcome.err().unwrap_or_default(),
                            leader_hint: String::new(),
                        }));
                    }
                }
            }

            // Check shard ownership
            self.check_shard_ownership(&path)?;

            // Validate: dest file should not exist
            {
                let state_lock = self.state.lock().expect("Mutex poisoned");
                if let AppState::Master(ref state) = *state_lock {
                    if state.files.contains_key(&path) {
                        return Ok(Response::new(PrepareTransactionResponse {
                            success: false,
                            error_message: format!("Destination file already exists: {}", path),
                            leader_hint: "".to_string(),
                        }));
                    }
                }
            }

            // Create Transaction Record (state = Prepared) with CREATE operation
            let tx_record = TransactionRecord::new_participant(
                tx_id.clone(),
                req.coordinator_shard.clone(),
                self.shard_id.clone(),
                path.clone(),
                metadata.unwrap_or_default(),
            );

            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(
                        MasterCommand::CreateTransactionRecord { record: tx_record },
                    )),
                    reply_tx: tx,
                })
                .await
                .is_err()
            {
                return Err(Status::internal("Raft channel closed"));
            }

            match rx.await {
                Ok(Ok(())) => {
                    // Created aborted if the destination exists or is locked.
                    let outcome = self.take_op_outcome(&tx_id)?;
                    Ok(Response::new(PrepareTransactionResponse {
                        success: outcome.is_ok(),
                        error_message: outcome.err().unwrap_or_default(),
                        leader_hint: "".to_string(),
                    }))
                }
                Ok(Err(leader_opt)) => Ok(Response::new(PrepareTransactionResponse {
                    success: false,
                    error_message: "Not Leader".to_string(),
                    leader_hint: leader_opt.unwrap_or_default(),
                })),
                Err(_) => Err(Status::internal("Raft response error")),
            }
        }
        .instrument(span)
        .await
    }

    // =========================================================================
    // CommitTransaction RPC Handler
    // =========================================================================
    async fn commit_transaction(
        &self,
        request: Request<CommitTransactionRequest>,
    ) -> Result<Response<CommitTransactionResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "commit_transaction");
        async move {
            let req = request.into_inner();
            let tx_id = req.tx_id;

            // Answer only on the leader's applied state: a lagging replica
            // must not report a record as missing or not yet committed.
            self.ensure_linearizable_read().await?;
            if !matches!(
                &*self.state.lock().expect("Mutex poisoned"),
                AppState::Master(_)
            ) {
                return Err(Status::internal("Wrong state type"));
            }
            let read_check = || match &*self.state.lock().expect("Mutex poisoned") {
                AppState::Master(state) => state.commit_check(&tx_id),
                _ => unreachable!("checked above"),
            };

            // Idempotency: an already committed record answers success.
            let mut check = read_check();
            if let CommitCheck::Apply(op) = check {
                let commands = [
                    MasterCommand::ApplyTransactionOperation {
                        tx_id: tx_id.clone(),
                        operation: op,
                    },
                    MasterCommand::UpdateTransactionState {
                        tx_id: tx_id.clone(),
                        new_state: TxState::Committed,
                        only_from: None,
                    },
                ];
                for command in commands {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    if self
                        .raft_tx
                        .send(Event::ClientRequest {
                            command: Command::App(AppCommand::Master(command)),
                            reply_tx: tx,
                        })
                        .await
                        .is_err()
                    {
                        return Err(Status::internal("Raft channel closed"));
                    }
                    if let Err(leader_opt) = rx
                        .await
                        .map_err(|_| Status::internal("Raft response error"))?
                    {
                        return Ok(Response::new(CommitTransactionResponse {
                            success: false,
                            error_message: "Not Leader".to_string(),
                            leader_hint: leader_opt.unwrap_or_default(),
                            refused: false,
                        }));
                    }
                }
                // An abort may have landed before the entries: answer with
                // the record's state after them.
                check = read_check();
            }
            let reply = check.reply();
            Ok(Response::new(CommitTransactionResponse {
                success: reply == CommitReply::Committed,
                error_message: match check {
                    CommitCheck::Committed | CommitCheck::NotFound => String::new(),
                    CommitCheck::Aborted => format!("Transaction aborted: {}", tx_id),
                    CommitCheck::Apply(_) => format!("Transaction not committed: {}", tx_id),
                },
                leader_hint: String::new(),
                refused: reply == CommitReply::Refused,
            }))
        }
        .instrument(span)
        .await
    }

    // =========================================================================
    // AbortTransaction RPC Handler
    // =========================================================================
    async fn abort_transaction(
        &self,
        request: Request<AbortTransactionRequest>,
    ) -> Result<Response<AbortTransactionResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "abort_transaction");
        async move {
            let req = request.into_inner();
            let tx_id = req.tx_id;

            // Abort a prepared record whose create was not applied: a
            // CommitTransaction may have applied it meanwhile, and then
            // the transaction commits.
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(
                        MasterCommand::UpdateTransactionState {
                            tx_id: tx_id.clone(),
                            new_state: TxState::Aborted,
                            only_from: Some(TxState::Prepared),
                        },
                    )),
                    reply_tx: tx,
                })
                .await
                .is_err()
            {
                return Err(Status::internal("Raft channel closed"));
            }

            match rx.await {
                Ok(Ok(())) => Ok(Response::new(AbortTransactionResponse {
                    success: true,
                    error_message: "".to_string(),
                    leader_hint: "".to_string(),
                })),
                Ok(Err(leader_opt)) => Ok(Response::new(AbortTransactionResponse {
                    success: false,
                    error_message: "Not Leader".to_string(),
                    leader_hint: leader_opt.unwrap_or_default(),
                })),
                Err(_) => Err(Status::internal("Raft response error")),
            }
        }
        .instrument(span)
        .await
    }

    async fn inquire_transaction(
        &self,
        request: Request<InquireTransactionRequest>,
    ) -> Result<Response<InquireTransactionResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "inquire_transaction");
        async move {
            let req = request.into_inner();
            let tx_id = req.tx_id;

            self.ensure_linearizable_read().await?;

            // A participant asking has timed out waiting: abort an undecided
            // record before answering (see inquiry_status).
            let read = || match &*self.state.lock().expect("Mutex poisoned") {
                AppState::Master(state) => state.inquiry_status(&tx_id),
                _ => None,
            };
            if read().is_none() {
                propose_via_raft(
                    &self.raft_tx,
                    &tx_id,
                    MasterCommand::UpdateTransactionState {
                        tx_id: tx_id.clone(),
                        new_state: TxState::Aborted,
                        only_from: Some(TxState::Prepared),
                    },
                )
                .await;
            }
            match read() {
                Some(status) => Ok(Response::new(InquireTransactionResponse {
                    status: status.to_string(),
                })),
                None => Err(Status::unavailable(format!(
                    "Transaction {} is being aborted; ask again",
                    tx_id
                ))),
            }
        }
        .instrument(span)
        .await
    }

    // =========================================================================
    // Safe Mode RPC Handlers
    // =========================================================================
    async fn get_safe_mode_status(
        &self,
        _request: Request<GetSafeModeStatusRequest>,
    ) -> Result<Response<GetSafeModeStatusResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&_request, "get_safe_mode_status");
        async move {
            self.ensure_linearizable_read().await?;

            let state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref state) = *state_lock {
                Ok(Response::new(GetSafeModeStatusResponse {
                    is_safe_mode: state.safe_mode,
                    is_manual: state.safe_mode_manual,
                    chunk_server_count: state.chunk_servers.len() as u32,
                    expected_blocks: state.expected_block_count as u32,
                    reported_blocks: state.reported_block_count as u32,
                    threshold: state.safe_mode_threshold,
                    entered_at: state.safe_mode_entered_at,
                }))
            } else {
                Err(Status::internal("Wrong state type"))
            }
        }
        .instrument(span)
        .await
    }

    async fn list_versions(
        &self,
        _: Request<crate::dfs::ListVersionsRequest>,
    ) -> Result<Response<crate::dfs::ListVersionsResponse>, Status> {
        Err(Status::unimplemented("only with --ranges"))
    }

    async fn restore_version(
        &self,
        _: Request<crate::dfs::RestoreVersionRequest>,
    ) -> Result<Response<crate::dfs::RestoreVersionResponse>, Status> {
        Err(Status::unimplemented("only with --ranges"))
    }

    async fn list_nodes(
        &self,
        _: Request<crate::dfs::ListNodesRequest>,
    ) -> Result<Response<crate::dfs::ListNodesResponse>, Status> {
        Err(Status::unimplemented("only with --ranges"))
    }

    async fn drain_node(
        &self,
        _: Request<crate::dfs::DrainNodeRequest>,
    ) -> Result<Response<crate::dfs::DrainNodeResponse>, Status> {
        Err(Status::unimplemented("only with --ranges"))
    }

    async fn move_block(
        &self,
        request: Request<crate::dfs::MoveBlockRequest>,
    ) -> Result<Response<crate::dfs::MoveBlockResponse>, Status> {
        let req = request.into_inner();
        self.check_shard_ownership(&req.path)?;
        // Copies are tracked by the leader; a follower would not record them.
        self.ensure_linearizable_read().await?;
        let mut state_lock = self.state.lock().expect("Mutex poisoned");
        let AppState::Master(ref mut state) = *state_lock else {
            return Err(Status::internal("Wrong state type"));
        };
        if state.leader_term == 0 {
            return Err(Status::failed_precondition("Not Leader"));
        }
        let result = state.schedule_move(&req.path, &req.block_id, &req.source, &req.target);
        Ok(Response::new(crate::dfs::MoveBlockResponse {
            success: result.is_ok(),
            error_message: result.err().unwrap_or_default(),
        }))
    }

    async fn set_safe_mode(
        &self,
        request: Request<SetSafeModeRequest>,
    ) -> Result<Response<SetSafeModeResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "set_safe_mode");
        async move {
            let req = request.into_inner();

            let mut state_lock = self.state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref mut state) = *state_lock {
                if req.enter {
                    state.force_enter_safe_mode();
                    Ok(Response::new(SetSafeModeResponse {
                        success: true,
                        error_message: "".to_string(),
                        is_safe_mode: true,
                    }))
                } else {
                    state.force_exit_safe_mode();
                    Ok(Response::new(SetSafeModeResponse {
                        success: true,
                        error_message: "".to_string(),
                        is_safe_mode: false,
                    }))
                }
            } else {
                Err(Status::internal("Wrong state type"))
            }
        }
        .instrument(span)
        .await
    }

    // =========================================================================
    // Raft Cluster Membership Management RPC Handlers
    // =========================================================================
    async fn add_raft_server(
        &self,
        request: Request<AddRaftServerRequest>,
    ) -> Result<Response<AddRaftServerResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "add_raft_server");
        async move {
            let req = request.into_inner();
            let (success, error_message, leader_hint) = self
                .change_membership(MembershipChange::Add {
                    server_id: req.server_id as usize,
                    address: req.server_address,
                })
                .await?;
            Ok(Response::new(AddRaftServerResponse {
                success,
                error_message,
                leader_hint,
            }))
        }
        .instrument(span)
        .await
    }

    async fn remove_raft_server(
        &self,
        request: Request<RemoveRaftServerRequest>,
    ) -> Result<Response<RemoveRaftServerResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "remove_raft_server");
        async move {
            let req = request.into_inner();
            let (success, error_message, leader_hint) = self
                .change_membership(MembershipChange::Remove {
                    server_id: req.server_id as usize,
                })
                .await?;
            Ok(Response::new(RemoveRaftServerResponse {
                success,
                error_message,
                leader_hint,
            }))
        }
        .instrument(span)
        .await
    }

    async fn get_cluster_info(
        &self,
        request: Request<GetClusterInfoRequest>,
    ) -> Result<Response<GetClusterInfoResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "get_cluster_info");
        async move {
            let (tx, rx) = tokio::sync::oneshot::channel();
            if self
                .raft_tx
                .send(Event::GetClusterInfo { reply_tx: tx })
                .await
                .is_err()
            {
                return Err(Status::internal("Raft channel closed"));
            }

            match rx.await {
                Ok(info) => {
                    let role_str = match info.role {
                        Role::Leader => "Leader",
                        Role::Follower => "Follower",
                        Role::Candidate => "Candidate",
                    };

                    let members: Vec<ClusterMember> = info
                        .peers
                        .iter()
                        .enumerate()
                        .map(|(idx, addr)| ClusterMember {
                            server_id: idx as u32,
                            address: addr.clone(),
                            is_self: false,
                        })
                        .collect();

                    Ok(Response::new(GetClusterInfoResponse {
                        node_id: info.node_id as u32,
                        role: role_str.to_string(),
                        current_term: info.current_term,
                        leader_id: info.leader_id.map(|id| id as u32).unwrap_or(0),
                        leader_address: info.leader_address.unwrap_or_default(),
                        members,
                        commit_index: info.commit_index as u64,
                        last_applied: info.last_applied as u64,
                    }))
                }
                Err(_) => Err(Status::internal("Failed to get cluster info")),
            }
        }
        .instrument(span)
        .await
    }

    async fn split_range(
        &self,
        request: Request<crate::dfs::SplitRangeRequest>,
    ) -> Result<Response<crate::dfs::SplitRangeResponse>, Status> {
        let req = request.into_inner();
        self.check_shard_ownership(&req.split_key)?;
        let split = self.split_ctx.start_split(&req.split_key).await?;
        Ok(Response::new(crate::dfs::SplitRangeResponse {
            split: Some(split),
        }))
    }

    async fn receive_range(
        &self,
        request: Request<crate::dfs::ReceiveRangeRequest>,
    ) -> Result<Response<crate::dfs::ReceiveRangeResponse>, Status> {
        let req = request.into_inner();
        let op_id = uuid::Uuid::new_v4().to_string();
        let command =
            crate::split_driver::ingest_command(req, &op_id).map_err(Status::invalid_argument)?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::ClientRequest {
                command: Command::App(AppCommand::Master(command)),
                reply_tx: tx,
            })
            .await
            .map_err(|_| Status::internal("Raft channel closed"))?;
        match rx.await {
            Ok(Ok(())) => match self.take_op_outcome(&op_id)? {
                Ok(()) => Ok(Response::new(crate::dfs::ReceiveRangeResponse {})),
                Err(e) => Err(Status::failed_precondition(e)),
            },
            Ok(Err(hint)) => Err(Status::failed_precondition(format!(
                "Not Leader|{}",
                hint.unwrap_or_default()
            ))),
            Err(_) => Err(Status::internal("Raft response error")),
        }
    }

    async fn initiate_shuffle(
        &self,
        request: Request<InitiateShuffleRequest>,
    ) -> Result<Response<InitiateShuffleResponse>, Status> {
        let span = dfs_common::telemetry::create_server_span(&request, "initiate_shuffle");
        async move {
            let req = request.into_inner();
            self.check_shard_ownership(&req.prefix)?;
            self.check_safe_mode()?;

            let (tx, rx) = tokio::sync::oneshot::channel();
            let cmd = MasterCommand::TriggerShuffle { prefix: req.prefix };

            if self
                .raft_tx
                .send(Event::ClientRequest {
                    command: Command::App(AppCommand::Master(cmd)),
                    reply_tx: tx,
                })
                .await
                .is_err()
            {
                return Err(Status::internal("Raft channel closed"));
            }

            match rx.await {
                Ok(Ok(_)) => Ok(Response::new(InitiateShuffleResponse {
                    success: true,
                    error_message: "".to_string(),
                    leader_hint: "".to_string(),
                })),
                Ok(Err(hint)) => Ok(Response::new(InitiateShuffleResponse {
                    success: false,
                    error_message: "Not Leader".to_string(),
                    leader_hint: hint.unwrap_or_default(),
                })),
                Err(_) => Err(Status::internal("Internal error")),
            }
        }
        .instrument(span)
        .await
    }
}

// ============================================================================
// Helper methods for cross-shard communication
// ============================================================================
impl MyMaster {
    /// Send PrepareTransaction RPC to destination shard
    /// Start a Raft membership change (joint consensus). Returns
    /// (success, error_message, leader_hint); success means the change started,
    /// progress is visible in the cluster configuration (/raft/state).
    async fn change_membership(
        &self,
        change: MembershipChange,
    ) -> Result<(bool, String, String), Status> {
        change_membership_held(&self.raft_tx, change, MEMBERSHIP_HOLD).await
    }

    async fn send_prepare_to_dest_shard(
        &self,
        tx_id: &str,
        path: &str,
        metadata: &FileMetadata,
        dest_peers: &[String],
    ) -> Result<bool, Status> {
        use crate::dfs::master_service_client::MasterServiceClient;

        for peer in dest_peers {
            let addr = peer;
            match self.config.tls.connect(addr, PeerRole::Master).await {
                Ok(channel) => {
                    let mut client = MasterServiceClient::new(channel);
                    let request = tonic::Request::new(PrepareTransactionRequest {
                        tx_id: tx_id.to_string(),
                        operation_type: "CREATE".to_string(),
                        path: path.to_string(),
                        metadata: Some(metadata.clone()),
                        coordinator_shard: self.shard_id.clone(),
                        coordinator_peers: vec![], // Could add self peers here
                    });

                    match client.prepare_transaction(request).await {
                        Ok(response) => {
                            let resp = response.into_inner();
                            if resp.success {
                                return Ok(true);
                            }
                            if !resp.leader_hint.is_empty() {
                                // Retry with leader hint
                                continue;
                            }
                            return Ok(false);
                        }
                        Err(e) => {
                            tracing::error!("PrepareTransaction failed to {}: {}", addr, e);
                            continue;
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to connect to {}: {}", addr, e);
                    continue;
                }
            }
        }

        Ok(false)
    }

    /// Send CommitTransaction RPC to destination shard
    async fn send_commit_to_dest_shard(
        &self,
        tx_id: &str,
        dest_peers: &[String],
    ) -> Result<bool, Status> {
        use crate::dfs::master_service_client::MasterServiceClient;

        for peer in dest_peers {
            let addr = peer;
            match self.config.tls.connect(addr, PeerRole::Master).await {
                Ok(channel) => {
                    let mut client = MasterServiceClient::new(channel);
                    let request = tonic::Request::new(CommitTransactionRequest {
                        tx_id: tx_id.to_string(),
                    });

                    match client.commit_transaction(request).await {
                        Ok(response) => {
                            let resp = response.into_inner();
                            if resp.success {
                                return Ok(true);
                            }
                            if !resp.leader_hint.is_empty() {
                                continue;
                            }
                            return Ok(false);
                        }
                        Err(e) => {
                            tracing::error!("CommitTransaction failed to {}: {}", addr, e);
                            continue;
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to connect to {}: {}", addr, e);
                    continue;
                }
            }
        }

        Ok(false)
    }

    /// Send AbortTransaction RPC to destination shard
    async fn send_abort_to_dest_shard(
        &self,
        tx_id: &str,
        dest_peers: &[String],
    ) -> Result<bool, Status> {
        use crate::dfs::master_service_client::MasterServiceClient;

        for peer in dest_peers {
            let addr = peer;
            match self.config.tls.connect(addr, PeerRole::Master).await {
                Ok(channel) => {
                    let mut client = MasterServiceClient::new(channel);
                    let request = tonic::Request::new(AbortTransactionRequest {
                        tx_id: tx_id.to_string(),
                    });

                    match client.abort_transaction(request).await {
                        Ok(response) => {
                            let resp = response.into_inner();
                            if resp.success {
                                return Ok(true);
                            }
                            if !resp.leader_hint.is_empty() {
                                continue;
                            }
                            return Ok(false);
                        }
                        Err(e) => {
                            tracing::error!("AbortTransaction failed to {}: {}", addr, e);
                            continue;
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to connect to {}: {}", addr, e);
                    continue;
                }
            }
        }

        Ok(false)
    }
}

// ============================================================================
// Unit Tests
// ============================================================================
#[cfg(test)]
mod tests {
    use super::*;

    /// A Raft node that answers Uncommitted `uncommitted` times, then
    /// starts the change; returns how many requests it got.
    fn fake_raft(uncommitted: usize) -> (mpsc::Sender<Event>, tokio::task::JoinHandle<usize>) {
        let (raft_tx, mut raft_rx) = mpsc::channel(8);
        let handle = tokio::spawn(async move {
            let mut requests = 0;
            while let Some(event) = raft_rx.recv().await {
                if let Event::ChangeMembership { reply_tx, .. } = event {
                    requests += 1;
                    let reply = if requests <= uncommitted {
                        Err(MembershipChangeError::Uncommitted)
                    } else {
                        Ok(())
                    };
                    let _ = reply_tx.send(reply);
                }
            }
            requests
        });
        (raft_tx, handle)
    }

    #[tokio::test]
    async fn test_a_membership_change_waits_for_the_last_configuration_to_commit() {
        let (raft_tx, raft) = fake_raft(3);
        let reply = change_membership_held(
            &raft_tx,
            MembershipChange::Remove { server_id: 2 },
            MEMBERSHIP_HOLD,
        )
        .await
        .unwrap();
        assert_eq!(reply, (true, String::new(), String::new()));
        drop(raft_tx);
        assert_eq!(raft.await.unwrap(), 4);

        // Past the hold it fails.
        let (raft_tx, _raft) = fake_raft(usize::MAX);
        let (success, error, _) = change_membership_held(
            &raft_tx,
            MembershipChange::Remove { server_id: 2 },
            Duration::from_millis(300),
        )
        .await
        .unwrap();
        assert!(!success);
        assert_eq!(error, "The last configuration change is not committed yet");
    }

    fn sharding_config(auto_split: bool) -> MasterConfig {
        MasterConfig {
            shard_id: "shard-1".to_string(),
            config_server_addrs: vec![],
            master_address: "127.0.0.1:9000".to_string(),
            split_threshold_rps: 2.0,
            split_cooldown_secs: 10,
            auto_split,
            tls: dfs_common::security::test_certs::throwaway(&[PeerRole::Master]),
            cold_threshold_secs: 604800,
            ec_threshold_secs: 2592000,
            ec_conversion: (6, 3),
            gc_grace_secs: 3600,
            staged_write_ttl_secs: 86400,
            min_write_replicas: 1,
        }
    }

    /// An outcome taken and recorded again is not dropped early: taking it
    /// removes its place in the eviction order too.
    #[test]
    fn test_an_outcome_taken_and_recorded_again_stays() {
        let mut outcomes = OpOutcomes::<u8>::default();
        outcomes.record("a", 1);
        outcomes.take("a");
        outcomes.record("a", 2);
        for i in 1..OpOutcomes::<u8>::CAPACITY {
            outcomes.record(&i.to_string(), 0);
        }
        assert_eq!(outcomes.get("a"), Some(&2));
    }

    #[test]
    fn test_auto_split_is_off_unless_enabled() {
        // No measured RPS exceeds the split threshold.
        assert!(f64::MAX <= split_threshold(&sharding_config(false)));
        assert_eq!(split_threshold(&sharding_config(true)), 2.0);
    }

    #[test]
    fn test_tx_state_equality() {
        assert_eq!(TxState::Pending, TxState::Pending);
        assert_eq!(TxState::Prepared, TxState::Prepared);
        assert_eq!(TxState::Committed, TxState::Committed);
        assert_eq!(TxState::Aborted, TxState::Aborted);
        assert_ne!(TxState::Pending, TxState::Committed);
    }

    #[test]
    fn test_transaction_record_new_rename() {
        let metadata = FileMetadata {
            path: "/source/file.txt".to_string(),
            size: 1024,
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
            "test-tx-id".to_string(),
            "/source/file.txt".to_string(),
            "/dest/file.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata,
        );

        assert_eq!(tx_record.tx_id, "test-tx-id");
        assert_eq!(tx_record.state, TxState::Pending);
        assert_eq!(tx_record.participants.len(), 2);
        assert_eq!(tx_record.participants[0], "shard-1");
        assert_eq!(tx_record.participants[1], "shard-2");
        assert_eq!(tx_record.operations.len(), 2);

        // First operation should be DELETE
        match &tx_record.operations[0].op_type {
            TxOpType::Delete { path } => assert_eq!(path, "/source/file.txt"),
            _ => panic!("Expected Delete operation"),
        }

        // Second operation should be CREATE
        match &tx_record.operations[1].op_type {
            TxOpType::Create { path, metadata: _ } => assert_eq!(path, "/dest/file.txt"),
            _ => panic!("Expected Create operation"),
        }
    }

    #[test]
    fn test_transaction_record_deletes_file() {
        let metadata = FileMetadata {
            path: "/source/file.txt".to_string(),
            size: 1024,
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
            "test-tx-id".to_string(),
            "/source/file.txt".to_string(),
            "/dest/file.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata,
        );

        assert!(tx_record.deletes_file("/source/file.txt"));
        assert!(!tx_record.deletes_file("/other/file.txt"));
    }

    #[test]
    fn test_transaction_record_creates_file() {
        let metadata = FileMetadata {
            path: "/source/file.txt".to_string(),
            size: 1024,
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
            "test-tx-id".to_string(),
            "/source/file.txt".to_string(),
            "/dest/file.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata,
        );

        assert!(tx_record.creates_file("/dest/file.txt"));
        assert!(!tx_record.creates_file("/other/file.txt"));
    }

    #[test]
    fn test_transaction_record_get_created_metadata() {
        let metadata = FileMetadata {
            path: "/dest/file.txt".to_string(),
            size: 1024,
            blocks: vec![BlockInfo {
                block_id: "block-1".to_string(),
                size: 1024,
                locations: vec!["chunk1:50052".to_string()],
                blake3: vec![],
                shard_blake3: vec![],
                ec_data_shards: 0,
                ec_parity_shards: 0,
                original_size: 0,
                ..Default::default()
            }],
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
            "test-tx-id".to_string(),
            "/source/file.txt".to_string(),
            "/dest/file.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata.clone(),
        );

        let created_meta = tx_record.get_created_metadata("/dest/file.txt");
        assert!(created_meta.is_some());
        let created_meta = created_meta.unwrap();
        assert_eq!(created_meta.size, 1024);
        assert_eq!(created_meta.blocks.len(), 1);

        let not_found = tx_record.get_created_metadata("/other/file.txt");
        assert!(not_found.is_none());
    }

    #[test]
    fn test_transaction_type_rename() {
        let tx_type = TransactionType::Rename {
            source_path: "/source/file.txt".to_string(),
            dest_path: "/dest/file.txt".to_string(),
        };

        match tx_type {
            TransactionType::Rename {
                source_path,
                dest_path,
            } => {
                assert_eq!(source_path, "/source/file.txt");
                assert_eq!(dest_path, "/dest/file.txt");
            }
        }
    }

    #[test]
    fn test_master_state_default() {
        let state = MasterState::default();
        assert!(state.files.is_empty());
        assert!(state.transaction_records.is_empty());
        assert!(state.chunk_servers.is_empty());
        assert!(state.pending_commands.is_empty());
    }

    #[test]
    fn test_master_state_with_transaction_records() {
        let mut state = MasterState::default();

        let metadata = FileMetadata {
            path: "/test.txt".to_string(),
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
            "tx-1".to_string(),
            "/source.txt".to_string(),
            "/dest.txt".to_string(),
            "shard-1".to_string(),
            "shard-2".to_string(),
            metadata,
        );

        state
            .transaction_records
            .insert("tx-1".to_string(), tx_record);

        assert_eq!(state.transaction_records.len(), 1);
        assert!(state.transaction_records.contains_key("tx-1"));

        let record = state.transaction_records.get("tx-1").unwrap();
        assert_eq!(record.state, TxState::Pending);
    }

    #[test]
    fn test_heal_under_replicated_blocks_schedules_replication() {
        let mut state = MasterState::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/file".to_string(),
            FileMetadata {
                path: "/test/file".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-1".to_string(),
                    size: 100,
                    locations: vec!["cs1:50055".to_string()],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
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
            },
        );
        heal_under_replicated_blocks(&mut state);
        let cmds = state
            .pending_commands
            .get("cs1:50055")
            .expect("commands expected");
        assert_eq!(cmds.len(), 2);
        let targets: std::collections::HashSet<_> = cmds
            .iter()
            .map(|c| c.target_chunk_server_address.as_str())
            .collect();
        assert!(targets.contains("cs2:50056") || targets.contains("cs3:50057"));
        // No replica is lost, so the new copies are additions.
        assert!(cmds.iter().all(|c| c.replaces_location.is_empty()));
    }

    fn state_with_block(locations: &[&str], ec: bool) -> MasterState {
        let mut state = MasterState::default();
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![BlockInfo {
                    block_id: "b".to_string(),
                    locations: locations.iter().map(|l| l.to_string()).collect(),
                    ec_data_shards: if ec { 2 } else { 0 },
                    ec_parity_shards: if ec { 1 } else { 0 },
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        state
    }

    fn block_locations(state: &MasterState) -> Vec<String> {
        state.files["/f"].blocks[0].locations.clone()
    }

    #[test]
    fn test_update_block_location_moves_adds_and_is_idempotent() {
        // A move replaces the source in place.
        let mut state = state_with_block(&["a", "b", "c"], false);
        state.update_block_location("b", "d", "b");
        assert_eq!(block_locations(&state), ["a", "d", "c"]);
        // A retried report changes nothing.
        state.update_block_location("b", "d", "b");
        assert_eq!(block_locations(&state), ["a", "d", "c"]);
        // An addition appends.
        state.update_block_location("b", "e", "");
        assert_eq!(block_locations(&state), ["a", "d", "c", "e"]);
        // Unknown blocks are ignored.
        state.update_block_location("missing", "x", "");
    }

    #[test]
    fn test_update_block_location_keeps_ec_positions() {
        let mut state = state_with_block(&["a", "dead", "c"], true);
        state.update_block_location("b", "d", "dead");
        assert_eq!(block_locations(&state), ["a", "d", "c"]);
        // EC blocks never grow: an extra copy is not a shard.
        state.update_block_location("b", "e", "");
        assert_eq!(block_locations(&state), ["a", "d", "c"]);
    }

    #[test]
    fn test_heal_replaces_dead_replica_location() {
        let mut state = MasterState::default();
        for addr in ["cs1:1", "cs2:1", "cs4:1"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    available_space: 1_000_000,
                    ..Default::default()
                },
            );
        }
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![BlockInfo {
                    block_id: "b".to_string(),
                    // cs3 is dead: its copy must be replaced, not kept forever.
                    locations: vec!["cs1:1".into(), "cs2:1".into(), "cs3:1".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        heal_under_replicated_blocks(&mut state);
        let cmds: Vec<_> = state.pending_commands.values().flatten().collect();
        assert_eq!(cmds.len(), 1, "{:?}", cmds);
        assert_eq!(cmds[0].target_chunk_server_address, "cs4:1");
        assert_eq!(cmds[0].replaces_location, "cs3:1");
    }

    fn live(state: &mut MasterState, addrs: &[&str]) {
        for addr in addrs {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    available_space: 1_000_000,
                    ..Default::default()
                },
            );
        }
    }

    fn commands_for<'a>(state: &'a MasterState, addr: &str) -> Vec<&'a ChunkServerCommand> {
        state
            .pending_commands
            .get(addr)
            .map(|c| c.iter().collect())
            .unwrap_or_default()
    }

    // The counterexample TLC finds for the former code
    // (formal/tla/BlockLocationsUnfixed.cfg): a block moves from a to d, the
    // Master queues a DELETE on a, then places a new copy on a before the
    // DELETE runs, and the DELETE removes it. Now a is not a copy target until
    // it confirms the deletion, and the DELETE is sent once.
    #[test]
    fn test_moved_source_is_not_a_target_until_its_delete_is_confirmed() {
        let mut state = state_with_block(&["a", "b", "c"], false);
        live(&mut state, &["a", "b", "c", "d"]);
        state.schedule_copy(
            "a",
            ChunkServerCommand {
                r#type: 1,
                block_id: "b".into(),
                target_chunk_server_address: "d".into(),
                replaces_location: "a".into(),
                ..Default::default()
            },
        );
        let id = commands_for(&state, "a")[0].command_id.clone();
        assert!(!id.is_empty());
        assert!(state.copy_target_blocked("b", "d"), "copy to d is pending");

        // d's report is accepted once; a repeated or forged one is not.
        assert!(!state.take_pending_copy("other", "b", "d"));
        assert!(state.take_pending_copy(&id, "b", "d"));
        assert!(!state.take_pending_copy(&id, "b", "d"));

        assert!(state.update_block_location("b", "d", "a"));
        assert_eq!(block_locations(&state), ["d", "b", "c"]);
        state.schedule_delete("a", "b");
        state.schedule_delete("a", "b");
        let deletes = commands_for(&state, "a")
            .into_iter()
            .filter(|c| c.r#type == 2)
            .count();
        assert_eq!(deletes, 1, "one DELETE while unconfirmed");

        // Until a confirms, no copy of the block may go to a.
        assert!(state.copy_target_blocked("b", "a"));
        state.files.get_mut("/f").unwrap().blocks[0].locations = vec!["d".into(), "b".into()];
        heal_under_replicated_blocks(&mut state);
        assert!(
            state
                .pending_commands
                .values()
                .flatten()
                .all(|c| c.r#type != 1 || c.target_chunk_server_address != "a"),
            "healer must not target a: {:?}",
            state.pending_commands
        );

        state.confirm_deletes("a", &["b".to_string()]);
        assert!(!state.copy_target_blocked("b", "a"));
    }

    #[test]
    fn test_schedule_move_validates_and_tracks_the_copy() {
        let mut state = state_with_block(&["a", "b", "c"], false);
        live(&mut state, &["a", "b", "c", "d"]);
        assert!(state.schedule_move("/nope", "b", "a", "d").is_err());
        assert!(
            state.schedule_move("/f", "b", "x", "d").is_err(),
            "source not listed"
        );
        assert!(
            state.schedule_move("/f", "b", "a", "b").is_err(),
            "target listed"
        );
        assert!(
            state.schedule_move("/f", "b", "a", "e").is_err(),
            "target not live"
        );
        assert!(state.schedule_move("/f", "b", "a", "d").is_ok());
        let cmd = commands_for(&state, "a")[0].clone();
        assert_eq!(
            (
                cmd.r#type,
                cmd.target_chunk_server_address.as_str(),
                cmd.replaces_location.as_str()
            ),
            (1, "d", "a")
        );
        assert!(
            state.schedule_move("/f", "b", "b", "d").is_err(),
            "copy to d pending"
        );

        let mut ec = state_with_block(&["a", "b", "c"], true);
        live(&mut ec, &["a", "b", "c", "d"]);
        assert!(
            ec.schedule_move("/f", "b", "a", "d").is_err(),
            "EC shards stay put"
        );
    }

    #[test]
    fn test_update_block_location_reports_whether_it_replaced() {
        let mut state = state_with_block(&["a", "b", "c"], false);
        assert!(state.update_block_location("b", "d", "a"));
        // Repeated: a is no longer listed, nothing replaced.
        assert!(!state.update_block_location("b", "d", "a"));
        // Pure addition.
        assert!(!state.update_block_location("b", "e", ""));
        // Target already listed: the replaced copy is dropped.
        assert!(state.update_block_location("b", "e", "b"));
        assert_eq!(block_locations(&state), ["d", "c", "e"]);
        assert!(!state.update_block_location("missing", "x", "y"));
    }

    #[test]
    fn test_heal_counts_pending_copies_and_expires_them() {
        let mut state = state_with_block(&["cs1:1", "cs2:1", "cs3:1"], false);
        live(&mut state, &["cs1:1", "cs2:1", "cs4:1", "cs5:1"]);
        heal_under_replicated_blocks(&mut state);
        heal_under_replicated_blocks(&mut state);
        let copies: Vec<_> = state.pending_commands.values().flatten().collect();
        assert_eq!(copies.len(), 1, "the second run waits for the first copy");

        // An expired copy is forgotten and its late report rejected.
        let id = copies[0].command_id.clone();
        let target = copies[0].target_chunk_server_address.clone();
        state.expire_pending_copies(u64::MAX, PENDING_COPY_TTL_MS);
        assert!(!state.take_pending_copy(&id, "b", &target));
        heal_under_replicated_blocks(&mut state);
        assert_eq!(state.pending_commands.values().flatten().count(), 2);
    }

    #[test]
    fn test_heal_skips_fully_replicated_blocks() {
        let mut state = MasterState::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/full".to_string(),
            FileMetadata {
                path: "/test/full".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-full".to_string(),
                    size: 100,
                    locations: vec![
                        "cs1:50055".to_string(),
                        "cs2:50056".to_string(),
                        "cs3:50057".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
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
            },
        );
        heal_under_replicated_blocks(&mut state);
        assert!(state.pending_commands.is_empty());
    }

    #[test]
    fn test_heal_treats_bad_block_location_as_missing() {
        let mut state = MasterState::default();
        let now = 9_999_999_999_999u64;
        for addr in ["cs1:50055", "cs2:50056", "cs3:50057"] {
            state.chunk_servers.insert(
                addr.to_string(),
                ChunkServerStatus {
                    last_heartbeat: now,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        state.files.insert(
            "/test/bad".to_string(),
            FileMetadata {
                path: "/test/bad".to_string(),
                size: 100,
                blocks: vec![BlockInfo {
                    block_id: "block-bad".to_string(),
                    size: 100,
                    locations: vec![
                        "cs1:50055".to_string(),
                        "cs2:50056".to_string(),
                        "cs3:50057".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 0,
                    ec_parity_shards: 0,
                    original_size: 0,
                    ..Default::default()
                }],
                etag_md5: String::new(),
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
            },
        );
        state
            .bad_block_locations
            .entry("block-bad".to_string())
            .or_default()
            .insert("cs2:50056".to_string());
        // Two good copies, and no server that does not hold the block: the bad
        // copy is made again where it is, and replaces nothing.
        heal_under_replicated_blocks(&mut state);
        let commands: Vec<_> = state.pending_commands.iter().collect();
        assert_eq!(commands.len(), 1);
        let (source, copies) = commands[0];
        assert_ne!(source, "cs2:50056", "copied from the bad copy");
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].target_chunk_server_address, "cs2:50056");
        assert_eq!(copies[0].replaces_location, "");
        // Once is enough while it is under way.
        heal_under_replicated_blocks(&mut state);
        assert_eq!(state.pending_copy_count("block-bad"), 1);
    }

    /// A reader's report of a copy failing verification only makes it a
    /// suspect: the Master asks its server to VERIFY it against the recorded
    /// BLAKE3 (an EC shard against its shard's), with no scan per report,
    /// and drops repeats. Once the server reports the copy bad, the healer
    /// copies the block from a good replica (REPLICATE with the recorded
    /// BLAKE3), or reconstructs a bad EC shard from the others (with every
    /// shard's recorded BLAKE3).
    #[test]
    fn a_reported_bad_copy_is_healed_with_the_recorded_hashes() {
        const REP: &str = "00000000-0000-4000-8000-000000000001";
        const EC: &str = "00000000-0000-4000-8000-000000000002";
        const NOPE: &str = "00000000-0000-4000-8000-000000000003";
        let mut state = MasterState::default();
        let servers: Vec<String> = (1..=5).map(|i| format!("cs{}:5005{}", i, i)).collect();
        for addr in &servers {
            state.chunk_servers.insert(
                addr.clone(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 1,
                    rack_id: String::new(),
                },
            );
        }
        let shard_blake3: Vec<Vec<u8>> = (0..3u8).map(|i| vec![i; 32]).collect();
        state.files.insert(
            "/f".to_string(),
            FileMetadata {
                path: "/f".to_string(),
                blocks: vec![
                    BlockInfo {
                        block_id: REP.to_string(),
                        locations: servers[..3].to_vec(),
                        blake3: vec![9; 32],
                        ..Default::default()
                    },
                    BlockInfo {
                        block_id: EC.to_string(),
                        locations: servers[..3].to_vec(),
                        ec_data_shards: 2,
                        ec_parity_shards: 1,
                        blake3: vec![8; 32],
                        shard_blake3: shard_blake3.clone(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        );
        let verifies = |state: &mut MasterState| {
            state.verify_suspects();
            let mut verifies: Vec<(String, ChunkServerCommand)> = state
                .pending_commands
                .drain()
                .flat_map(|(server, commands)| {
                    commands.into_iter().map(move |c| (server.clone(), c))
                })
                .collect();
            verifies.sort_by(|a, b| a.0.cmp(&b.0));
            verifies
        };
        assert!(!state.suspect_copy("../x", &servers[0]), "not a block id");
        assert!(!state.suspect_copy(REP, "cs9:1"), "not a ChunkServer");
        assert!(state.suspect_copy(REP, &servers[4]));
        assert!(state.suspect_copy(NOPE, &servers[0]));
        assert!(state.suspect_copy(REP, &servers[1]));
        assert!(!state.suspect_copy(REP, &servers[1]), "a repeat is dropped");
        assert!(state.suspect_copy(EC, &servers[2]));
        let sent = verifies(&mut state);
        assert_eq!(sent.len(), 2, "only listed copies are verified: {:?}", sent);
        assert_eq!(sent[0].0, servers[1]);
        assert_eq!(sent[0].1.r#type, 6);
        assert_eq!(sent[0].1.block_id, REP);
        assert_eq!(sent[0].1.blake3, vec![9; 32]);
        assert_eq!(sent[1].0, servers[2]);
        assert_eq!((sent[1].1.r#type, sent[1].1.block_id.as_str()), (6, EC));
        assert_eq!(sent[1].1.blake3, shard_blake3[2], "the shard's own hash");
        assert!(state.suspect_copies.is_empty());
        assert!(
            state.bad_block_locations.is_empty(),
            "a reader does not mark a copy bad"
        );
        assert!(verifies(&mut state).is_empty());
        for i in 0..MAX_SUSPECT_COPIES {
            state
                .suspect_copies
                .insert((format!("{:036}", i), String::new()));
        }
        assert!(!state.suspect_copy(REP, &servers[1]), "past the cap");
        state.suspect_copies.clear();

        // The servers verified and reported both copies bad (heartbeat).
        for (block, server) in [(REP, &servers[1]), (EC, &servers[2])] {
            state
                .bad_block_locations
                .entry(block.to_string())
                .or_default()
                .insert(server.clone());
        }
        heal_under_replicated_blocks(&mut state);
        let commands: Vec<&ChunkServerCommand> =
            state.pending_commands.values().flatten().collect();
        let replicate = commands.iter().find(|c| c.block_id == REP).unwrap();
        assert_eq!(replicate.r#type, 1);
        assert_eq!(replicate.blake3, vec![9; 32]);
        assert_eq!(replicate.replaces_location, servers[1]);
        let reconstruct = commands.iter().find(|c| c.block_id == EC).unwrap();
        assert_eq!(reconstruct.r#type, 3);
        assert_eq!(reconstruct.shard_index, 2);
        assert_eq!(reconstruct.ec_shard_blake3, shard_blake3);
        assert_eq!(reconstruct.blake3, vec![8; 32], "the data's hash");
        assert_eq!(
            reconstruct.ec_shard_sources[2], "",
            "the bad shard is not a source"
        );
        assert_eq!(reconstruct.replaces_location, servers[2]);
    }

    #[test]
    fn test_rack_aware_selection_spreads_across_racks() {
        // 3 servers on 3 different racks — should pick one per rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
            (
                "cs3:50053".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 800_000,
                    chunk_count: 0,
                    rack_id: "rack-c".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 3);
        // All 3 racks represented
        let racks: std::collections::HashSet<String> = selected
            .iter()
            .map(|addr| {
                servers
                    .iter()
                    .find(|(a, _)| a == addr)
                    .unwrap()
                    .1
                    .rack_id
                    .clone()
            })
            .collect();
        assert_eq!(racks.len(), 3, "All 3 racks should be represented");
    }

    #[test]
    fn test_rack_aware_selection_fallback_to_same_rack() {
        // 3 servers on only 2 racks — need 3 replicas, must pick 2 from one rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs3:50053".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 800_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 3);
        // All 3 servers picked (no duplicates)
        let unique: std::collections::HashSet<&String> = selected.iter().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn test_rack_aware_selection_empty_rack_id_treated_as_distinct() {
        // Servers with empty rack_id should each be treated as their own rack
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 2);
        assert_eq!(selected.len(), 2);
    }

    #[test]
    fn test_rack_aware_selection_fewer_servers_than_replicas() {
        // Only 2 servers but want 3 replicas — return all 2
        let servers = vec![
            (
                "cs1:50051".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: "rack-a".to_string(),
                },
            ),
            (
                "cs2:50052".to_string(),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 900_000,
                    chunk_count: 0,
                    rack_id: "rack-b".to_string(),
                },
            ),
        ];
        let selected = select_servers_rack_aware(&servers, 3);
        assert_eq!(selected.len(), 2);
    }

    #[test]
    fn test_ec_file_metadata_stores_policy() {
        let mut state = MasterState::default();
        // Simulate CreateFile with EC(4,2)
        let metadata = FileMetadata {
            path: "/ec-file".to_string(),
            size: 0,
            blocks: vec![],
            etag_md5: "".to_string(),
            created_at_ms: 0,
            ec_data_shards: 4,
            ec_parity_shards: 2,
            last_access_ms: 0,
            access_count: 0,
            moved_to_cold_at_ms: 0,
            generation: 0,
            attributes: Default::default(),
            sealed: false,
            writer_id: String::new(),
        };
        state.files.insert("/ec-file".to_string(), metadata);

        // Verify policy is stored
        let stored = &state.files["/ec-file"];
        assert_eq!(stored.ec_data_shards, 4);
        assert_eq!(stored.ec_parity_shards, 2);
    }

    #[test]
    fn test_allocate_block_ec_selects_kplusm_servers() {
        let mut state = MasterState::default();
        state.files.insert(
            "/ec-file".to_string(),
            FileMetadata {
                path: "/ec-file".to_string(),
                size: 0,
                blocks: vec![],
                etag_md5: "".to_string(),
                created_at_ms: 0,
                ec_data_shards: 4,
                ec_parity_shards: 2,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );
        for i in 0..6usize {
            state.chunk_servers.insert(
                format!("cs{}:50052", i),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: String::new(),
                },
            );
        }

        // Verify state has EC policy
        assert_eq!(state.files["/ec-file"].ec_data_shards, 4);
        assert_eq!(state.files["/ec-file"].ec_parity_shards, 2);
        assert_eq!(state.chunk_servers.len(), 6);

        // The dynamic selection logic: needed = ec_data + ec_parity = 6
        let file = &state.files["/ec-file"];
        let needed = (file.ec_data_shards + file.ec_parity_shards) as usize;
        assert_eq!(needed, 6);
        assert!(state.chunk_servers.len() >= needed);
    }

    #[test]
    fn test_heal_ec_block_issues_reconstruct_command() {
        let mut state = MasterState::default();

        // 7 CSes registered: cs0, cs1, cs3, cs4, cs5 are live; cs2 is dead (not registered);
        // cs6 is a spare node not holding any shard of the block, so it can serve as the
        // reconstruction target (required by the no-fallback target selection policy).
        for i in [0usize, 1, 3, 4, 5, 6] {
            state.chunk_servers.insert(
                format!("cs{}:50052", i),
                ChunkServerStatus {
                    last_heartbeat: 9_999_999_999_999,
                    used_space: 0,
                    available_space: 1_000_000,
                    chunk_count: 0,
                    rack_id: String::new(),
                },
            );
        }

        // EC(4,2) file with one block; shard 2 was on the now-dead cs2
        state.files.insert(
            "/ec-file".to_string(),
            crate::dfs::FileMetadata {
                path: "/ec-file".to_string(),
                size: 100,
                blocks: vec![crate::dfs::BlockInfo {
                    block_id: "blk-1".to_string(),
                    size: 100,
                    locations: vec![
                        "cs0:50052".to_string(),
                        "cs1:50052".to_string(),
                        "cs2:50052".to_string(), // dead
                        "cs3:50052".to_string(),
                        "cs4:50052".to_string(),
                        "cs5:50052".to_string(),
                    ],
                    blake3: vec![],
                    shard_blake3: vec![],
                    ec_data_shards: 4,
                    ec_parity_shards: 2,
                    original_size: 100,
                    ..Default::default()
                }],
                etag_md5: "".to_string(),
                created_at_ms: 0,
                ec_data_shards: 4,
                ec_parity_shards: 2,
                last_access_ms: 0,
                access_count: 0,
                moved_to_cold_at_ms: 0,
                generation: 0,
                attributes: Default::default(),
                sealed: false,
                writer_id: String::new(),
            },
        );

        heal_under_replicated_blocks(&mut state);

        // Should issue exactly one RECONSTRUCT_EC_SHARD for shard 2
        let all_cmds: Vec<_> = state.pending_commands.values().flatten().collect();
        assert!(
            all_cmds
                .iter()
                .any(|c| c.r#type == 3 && c.block_id == "blk-1" && c.shard_index == 2),
            "Expected RECONSTRUCT_EC_SHARD for shard 2, got: {:?}",
            all_cmds
        );
        // The reconstructed shard takes the dead host's position.
        assert!(all_cmds
            .iter()
            .any(|c| c.shard_index == 2 && c.replaces_location == "cs2:50052"));
    }

    /// Build a minimal `MyMaster` backed by a fake Raft event loop that:
    ///   - applies `ClientRequest` commands directly to the shared state, and
    ///   - immediately acknowledges `GetReadIndex` (linearizable-read bypass).
    ///
    /// Returns `(master, shared_state)` so tests can inspect state afterwards.
    async fn make_test_master() -> (MyMaster, Arc<Mutex<AppState>>) {
        make_test_master_losing(Arc::new(std::sync::atomic::AtomicUsize::new(0))).await
    }

    /// make_test_master whose fake Raft, while `lose` is above zero, applies
    /// a client's request and then answers as a leader that stepped down
    /// before applying it (decrementing `lose`).
    async fn make_test_master_losing(
        lose: Arc<std::sync::atomic::AtomicUsize>,
    ) -> (MyMaster, Arc<Mutex<AppState>>) {
        let mut master_state = MasterState {
            // The fake Raft below answers as the leader.
            leader_term: 1,
            ..Default::default()
        };
        master_state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        let app_state = Arc::new(Mutex::new(AppState::Master(master_state)));

        let (raft_tx, mut raft_rx) = mpsc::channel::<Event>(64);

        // Fake Raft event loop
        let state_clone = app_state.clone();
        tokio::spawn(async move {
            while let Some(event) = raft_rx.recv().await {
                match event {
                    Event::ClientRequest { command, reply_tx } => {
                        // Apply command directly to state (single-node shortcut)
                        {
                            let mut lock = state_clone.lock().expect("Mutex poisoned");
                            if let (
                                AppState::Master(ref mut ms),
                                Command::App(AppCommand::Master(cmd)),
                            ) = (&mut *lock, &command)
                            {
                                crate::simple_raft::apply_master_command(ms, cmd);
                            }
                        }
                        let _ = reply_tx.send(Ok(()));
                    }
                    Event::SessionRequest { command, reply_tx } => {
                        {
                            let mut lock = state_clone.lock().expect("Mutex poisoned");
                            if let (
                                AppState::Master(ref mut ms),
                                Command::App(AppCommand::Master(cmd)),
                            ) = (&mut *lock, &command)
                            {
                                crate::simple_raft::apply_master_command(ms, cmd);
                            }
                        }
                        // One request at a time: no race between the two.
                        let lost = lose.load(std::sync::atomic::Ordering::SeqCst) > 0;
                        if lost {
                            lose.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        }
                        let _ = reply_tx.send(if lost {
                            Err(Rejection::Lost(Some("127.0.0.1:9001".to_string())))
                        } else {
                            Ok(())
                        });
                    }
                    Event::GetReadIndex { reply_tx } => {
                        let _ = reply_tx.send(Ok(0));
                    }
                    // In tests the master_address is "127.0.0.1:9000" — return it so
                    // leader guard passes and scan_tiering / scan_ec_conversion run.
                    Event::GetLeaderInfo { reply_tx } => {
                        let _ = reply_tx.send(Some("127.0.0.1:9000".to_string()));
                    }
                    _ => {}
                }
            }
        });

        // Build a single-shard ShardMap that owns all paths
        let shard_id = "test-shard".to_string();
        let mut shard_map = ShardMap::new();
        shard_map.add_shard(shard_id.clone(), vec!["127.0.0.1:9000".to_string()]);

        let config = MasterConfig {
            shard_id: shard_id.clone(),
            config_server_addrs: vec![],
            master_address: "127.0.0.1:9000".to_string(),
            split_threshold_rps: 1_000_000.0,
            split_cooldown_secs: 3600,
            auto_split: false,
            tls: dfs_common::security::test_certs::throwaway(&[PeerRole::Master]),
            cold_threshold_secs: 604800,
            ec_threshold_secs: 2592000,
            ec_conversion: (6, 3),
            gc_grace_secs: 3600,
            staged_write_ttl_secs: 86400,
            min_write_replicas: 1,
        };

        let master = MyMaster::new(
            app_state.clone(),
            raft_tx,
            Arc::new(Mutex::new(shard_map)),
            config,
        );

        (master, app_state)
    }

    /// A ChunkServer raises its fence of a shard to the term of any
    /// successful heartbeat response. A Master that is not the leader, such
    /// as a partitioned candidate whose term rose with every election it
    /// started, must not send its term: the leader of the majority, at a
    /// lower term, would have every write refused as stale.
    #[tokio::test]
    async fn test_only_the_leader_answers_a_heartbeat_with_its_term() {
        let app_state = Arc::new(Mutex::new(AppState::Master(MasterState::default())));
        let (raft_tx, _raft_rx) = mpsc::channel::<Event>(64);
        let master = MyMaster::new(
            app_state.clone(),
            raft_tx,
            Arc::new(Mutex::new(ShardMap::new())),
            MasterConfig {
                shard_id: "shard-1".to_string(),
                config_server_addrs: vec![],
                master_address: "127.0.0.1:9000".to_string(),
                split_threshold_rps: 1_000_000.0,
                split_cooldown_secs: 3600,
                auto_split: false,
                tls: dfs_common::security::test_certs::throwaway(&[PeerRole::Master]),
                cold_threshold_secs: 604800,
                ec_threshold_secs: 2592000,
                ec_conversion: (6, 3),
                gc_grace_secs: 3600,
                staged_write_ttl_secs: 86400,
                min_write_replicas: 1,
            },
        );
        let heartbeat = || {
            master
                .handle_heartbeat(HeartbeatRequest {
                    chunk_server_address: "cs1:1".to_string(),
                    ..Default::default()
                })
                .unwrap()
                .into_inner()
        };
        let lead = |term: u64| {
            if let AppState::Master(ref mut ms) = *app_state.lock().unwrap() {
                ms.set_leadership(term);
                ms.pending_commands.insert(
                    "cs1:1".to_string(),
                    vec![ChunkServerCommand {
                        r#type: crate::dfs::chunk_server_command::CommandType::Delete as i32,
                        block_id: "b".to_string(),
                        ..Default::default()
                    }],
                );
            }
        };

        // A follower or candidate (any term, e.g. 123) does not lead.
        lead(0);
        let response = heartbeat();
        assert!(
            !response.success && response.master_term == 0 && response.commands.is_empty(),
            "a node that does not lead raised the fence: {:?}",
            response
        );
        match &*app_state.lock().unwrap() {
            AppState::Master(ms) => assert!(
                ms.chunk_servers.contains_key("cs1:1"),
                "a follower still records the live server"
            ),
            _ => unreachable!(),
        }

        lead(2);
        let response = heartbeat();
        assert!(response.success, "{:?}", response);
        assert_eq!(response.master_term, 2);
        assert_eq!(response.commands.len(), 1);
        assert_eq!(response.shard_id, "shard-1");
    }

    fn session(client: &str, seq: u64) -> Option<crate::dfs::ClientSession> {
        Some(crate::dfs::ClientSession {
            client_id: client.to_string(),
            seq,
            acked_below: seq,
        })
    }

    fn put_version(app_state: &Arc<Mutex<AppState>>, path: &str, generation: u64) {
        if let AppState::Master(ref mut ms) = *app_state.lock().unwrap() {
            ms.files.insert(
                path.to_string(),
                FileMetadata {
                    path: path.to_string(),
                    generation,
                    ..Default::default()
                },
            );
        }
    }

    fn generation_of(app_state: &Arc<Mutex<AppState>>, path: &str) -> Option<u64> {
        match &*app_state.lock().unwrap() {
            AppState::Master(ms) => ms.files.get(path).map(|f| f.generation),
            _ => None,
        }
    }

    /// The leader applies a delete and steps down before answering; another
    /// client writes the path again; the first client's retry must not
    /// delete that newer version (Raft dissertation 6.3).
    #[tokio::test]
    async fn test_a_retried_delete_is_applied_once() {
        let lose = Arc::new(std::sync::atomic::AtomicUsize::new(1));
        let (master, app_state) = make_test_master_losing(lose).await;
        put_version(&app_state, "/f", 1);

        let first = master
            .delete_file(Request::new(DeleteFileRequest {
                path: "/f".to_string(),
                session: session("c1", 1),
                ..Default::default()
            }))
            .await
            .expect_err("the leader stepped down");
        assert!(first.message().starts_with(LEADER_CHANGED), "{:?}", first);
        assert_eq!(
            generation_of(&app_state, "/f"),
            None,
            "the delete was applied"
        );

        put_version(&app_state, "/f", 2);
        let retry = master
            .delete_file(Request::new(DeleteFileRequest {
                path: "/f".to_string(),
                session: session("c1", 1),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(retry.success, "{:?}", retry);
        assert_eq!(
            generation_of(&app_state, "/f"),
            Some(2),
            "the retry deleted the newer version"
        );
    }

    /// A retried AllocateBlock whose first attempt was applied gets the
    /// block that attempt added, and adds none.
    #[tokio::test]
    async fn test_a_retried_allocation_adds_one_block() {
        let lose = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (master, app_state) = make_test_master_losing(lose.clone()).await;
        for i in 0..3 {
            master
                .register_chunk_server(Request::new(RegisterChunkServerRequest {
                    address: format!("cs{}:50051", i),
                    capacity: 1 << 40,
                    ..Default::default()
                }))
                .await
                .unwrap();
        }
        master
            .create_file(Request::new(CreateFileRequest {
                path: "/f".to_string(),
                writer_id: "w".to_string(),
                session: session("c1", 1),
                ..Default::default()
            }))
            .await
            .unwrap();
        lose.store(1, std::sync::atomic::Ordering::SeqCst);
        let alloc = || AllocateBlockRequest {
            path: "/f".to_string(),
            writer_id: "w".to_string(),
            session: session("c1", 2),
        };
        master
            .allocate_block(Request::new(alloc()))
            .await
            .expect_err("the leader stepped down");
        let retry = master
            .allocate_block(Request::new(alloc()))
            .await
            .unwrap()
            .into_inner();
        let blocks = match &*app_state.lock().unwrap() {
            AppState::Master(ms) => ms.writes["w"].blocks.clone(),
            _ => unreachable!(),
        };
        assert_eq!(blocks.len(), 1, "the retry added a block");
        assert_eq!(retry.block.unwrap().block_id, blocks[0].block_id);
        // In the one format ChunkServers accept.
        assert!(dfs_common::ids::is_block_id(&blocks[0].block_id));
    }

    /// Records, for request ("c1", 1), the start of transaction `tx`.
    fn start_rename(app_state: &Arc<Mutex<AppState>>, tx: &str) -> SessionKey {
        let key = SessionKey::from(&session("c1", 1).unwrap());
        if let AppState::Master(ref mut ms) = *app_state.lock().unwrap() {
            assert_eq!(
                ms.sessions.admit(&key, crate::sessions::Stamp::now()),
                crate::sessions::Admission::Apply
            );
            ms.sessions.record(
                &key,
                SessionResponse {
                    tx_id: Some(tx.to_string()),
                    pending: true,
                    ..SessionResponse::of(Ok(()))
                },
            );
        }
        key
    }

    /// A cross-shard rename whose commit is left to recovery is answered
    /// with the transaction's end, not with a failure.
    #[tokio::test]
    async fn test_a_rename_is_answered_with_its_transactions_end() {
        let (master, app_state) = make_test_master().await;
        let key = start_rename(&app_state, "t");
        let state = app_state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if let AppState::Master(ref mut ms) = *state.lock().unwrap() {
                ms.sessions.finish_tx("t", Ok(()));
            }
        });
        let reply = master.answer_recorded(&key).await.unwrap().into_inner();
        assert!(reply.success, "{:?}", reply);
    }

    /// A Master with its own shard of `map`, whose Raft applies every entry at
    /// once. `before(n, state)` runs before the n-th entry it is given.
    fn master_applying(
        shard_id: &str,
        map: &ShardMap,
        tls: ClusterTls,
        mut before: impl FnMut(usize, &mut MasterState) + Send + 'static,
    ) -> (MyMaster, Arc<Mutex<AppState>>) {
        let mut state = MasterState {
            leader_term: 1,
            shard_id: shard_id.to_string(),
            ..Default::default()
        };
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: None,
            }])
            .unwrap();
        let app_state = Arc::new(Mutex::new(AppState::Master(state)));
        let (raft_tx, mut raft_rx) = mpsc::channel::<Event>(64);
        let applied = app_state.clone();
        tokio::spawn(async move {
            let mut n = 0;
            let mut apply = |command: Command| {
                let mut state = applied.lock().unwrap();
                if let (AppState::Master(ref mut ms), Command::App(AppCommand::Master(cmd))) =
                    (&mut *state, command)
                {
                    before(n, ms);
                    n += 1;
                    crate::simple_raft::apply_master_command(ms, &cmd);
                }
            };
            while let Some(event) = raft_rx.recv().await {
                match event {
                    Event::ClientRequest { command, reply_tx } => {
                        apply(command);
                        let _ = reply_tx.send(Ok(()));
                    }
                    Event::SessionRequest { command, reply_tx } => {
                        apply(command);
                        let _ = reply_tx.send(Ok(()));
                    }
                    Event::GetReadIndex { reply_tx } => {
                        let _ = reply_tx.send(Ok(0));
                    }
                    _ => {}
                }
            }
        });
        let config = MasterConfig {
            shard_id: shard_id.to_string(),
            tls,
            ..sharding_config(false)
        };
        let master = MyMaster::new(
            app_state.clone(),
            raft_tx,
            Arc::new(Mutex::new(map.clone())),
            config,
        );
        (master, app_state)
    }

    /// Writes `/a` with etag `etag`; whether that was published.
    fn overwrite(state: &mut MasterState, etag: &str) -> bool {
        use crate::simple_raft::apply_master_command;
        let writer_id = format!("writer-{etag}");
        apply_master_command(
            state,
            &MasterCommand::CreateFile {
                path: "/a".into(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: writer_id.clone(),
                precondition: None,
            },
        );
        apply_master_command(
            state,
            &MasterCommand::CompleteFile {
                path: "/a".into(),
                size: 0,
                etag_md5: Some(etag.into()),
                created_at_ms: Some(1),
                blocks: vec![],
                writer_id: writer_id.clone(),
                precondition: None,
                attributes: Default::default(),
                stage_only: false,
                part_of: String::new(),
                container: String::new(),
            },
        );
        state
            .op_outcomes
            .take(&crate::simple_raft::complete_outcome_key(&writer_id))
            == Some(Ok(()))
    }

    /// The rename handler and the participant's handlers, over gRPC, with an
    /// overwrite of the source before each entry the coordinator proposes in
    /// turn (LatestKept of formal/tla/RenameSource.tla, whose conformance test
    /// does not run the handlers): the last version published is at one of
    /// the two paths, and only there.
    #[tokio::test]
    async fn test_a_rename_keeps_the_last_version_whenever_its_source_is_overwritten() {
        use crate::dfs::master_service_server::MasterServiceServer;
        let etag = |state: &Arc<Mutex<AppState>>, path: &str| match &*state.lock().unwrap() {
            AppState::Master(ms) => ms.files.get(path).map(|f| f.etag_md5.clone()),
            _ => unreachable!(),
        };
        let mut published_at = Vec::new();
        let mut entries = usize::MAX;
        let mut at = 0;
        while at < entries {
            let pki = dfs_common::security::test_certs::TestPki::new();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut map = ShardMap::new();
            map.add_shard("A".to_string(), vec![]);
            map.add_shard(
                "B".to_string(),
                vec![listener.local_addr().unwrap().to_string()],
            );
            map.set_layout(std::collections::BTreeMap::from([
                (String::new(), "A".to_string()),
                ("/m".to_string(), "B".to_string()),
            ]))
            .unwrap();

            let tls = pki.tls(&[PeerRole::Master]);
            let (participant, state_b) = master_applying("B", &map, tls.clone(), |_, _| {});
            let incoming = tls.grpc_incoming(listener).unwrap();
            tokio::spawn(
                tls.grpc_server()
                    .add_service(MasterServiceServer::new(participant))
                    .serve_with_incoming(incoming),
            );
            // Entries seen, and whether the overwrite was published.
            let seen = Arc::new(Mutex::new((0, false)));
            let log = seen.clone();
            let (coordinator, state_a) = master_applying("A", &map, tls, move |n, state| {
                let mut log = log.lock().unwrap();
                log.0 = n + 1;
                if n == at {
                    log.1 = overwrite(state, "v2");
                }
            });
            if let AppState::Master(ref mut ms) = *state_a.lock().unwrap() {
                assert!(overwrite(ms, "v1"));
            }
            let reply = coordinator
                .rename(Request::new(RenameRequest {
                    source_path: "/a".to_string(),
                    dest_path: "/z".to_string(),
                    session: session("c", 1),
                }))
                .await
                .unwrap()
                .into_inner();
            assert!(reply.success, "overwrite before entry {at}: {reply:?}");

            let (count, published) = *seen.lock().unwrap();
            entries = count;
            let (a, z) = (etag(&state_a, "/a"), etag(&state_b, "/z"));
            let latest = Some(if published { "v2" } else { "v1" }.to_string());
            if a.is_some() {
                // Overwritten after the rename was over.
                assert_eq!((a, z), (latest, Some("v1".into())), "before entry {at}");
            } else {
                assert_eq!(z, latest, "before entry {at}");
            }
            published_at.push(published);
            at += 1;
        }
        // Both sides of the lock were tried: before the record it is
        // published, while the record holds the source it is not.
        assert!(published_at[0], "{published_at:?}");
        assert!(!published_at[1], "{published_at:?}");
    }

    /// One that does not end in time is retried by the client.
    #[tokio::test]
    async fn test_a_rename_not_ended_in_time_is_retried() {
        let (master, app_state) = make_test_master().await;
        let key = start_rename(&app_state, "t");
        let status = master.answer_recorded(&key).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable, "{:?}", status);
    }

    /// A pending transaction whose driver is gone (its leader stepped down
    /// after the record committed) is aborted by the retry once it timed
    /// out, and the retry gets that end at once.
    #[tokio::test]
    async fn test_a_retry_ends_a_transaction_left_without_driver() {
        let (master, app_state) = make_test_master().await;
        // After the cleanup task's first round: its next is 5 s later.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let key = start_rename(&app_state, "t");
        if let AppState::Master(ref mut ms) = *app_state.lock().unwrap() {
            let mut record = TransactionRecord::new_rename(
                "t".to_string(),
                "/a".to_string(),
                "/z".to_string(),
                "test-shard".to_string(),
                "other".to_string(),
                FileMetadata::default(),
            );
            record.timestamp = 0;
            ms.transaction_records.insert("t".to_string(), record);
        }
        let start = std::time::Instant::now();
        let reply = master.answer_recorded(&key).await.unwrap().into_inner();
        assert!(!reply.success, "{:?}", reply);
        assert!(reply.error_message.contains("aborted"), "{:?}", reply);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
    }

    /// A cross-shard rename whose participant does not prepare is aborted,
    /// and answered with that end: the request's recorded response, so a
    /// retry gets the same answer.
    #[tokio::test]
    async fn test_a_rename_the_participant_refused_is_answered_with_the_abort() {
        let (master, app_state) = make_test_master().await;
        {
            let mut map = master.shard_map.lock().unwrap();
            map.add_shard(master.shard_id.clone(), vec![]);
            map.add_shard("other".to_string(), vec![]);
            map.set_layout(std::collections::BTreeMap::from([
                (String::new(), master.shard_id.clone()),
                ("/m".to_string(), "other".to_string()),
            ]))
            .unwrap();
        }
        if let AppState::Master(ref mut ms) = *app_state.lock().unwrap() {
            ms.files.insert(
                "/a".to_string(),
                FileMetadata {
                    path: "/a".to_string(),
                    ..Default::default()
                },
            );
        }
        let rename = || {
            Request::new(RenameRequest {
                source_path: "/a".to_string(),
                dest_path: "/z".to_string(),
                session: session("c", 1),
            })
        };
        let reply = master.rename(rename()).await.unwrap().into_inner();
        assert!(!reply.success, "{:?}", reply);
        assert!(reply.error_message.contains("aborted"), "{:?}", reply);
        let retry = master.rename(rename()).await.unwrap().into_inner();
        assert_eq!(retry.error_message, reply.error_message);
        if let AppState::Master(ref ms) = *app_state.lock().unwrap() {
            assert!(ms.files.contains_key("/a"));
            assert!(ms
                .transaction_records
                .values()
                .all(|r| r.state == TxState::Aborted));
        };
    }

    /// Stage a one-block write of `path` by `writer` (as CreateFile and
    /// AllocateBlock do) and return the block report CompleteFile sends.
    fn stage(state: &mut MasterState, path: &str, writer: &str) -> Vec<crate::dfs::BlockReport> {
        state.writes.insert(
            writer.to_string(),
            FileMetadata {
                path: path.to_string(),
                writer_id: writer.to_string(),
                blocks: vec![crate::dfs::BlockInfo {
                    block_id: format!("{}-b", writer),
                    locations: vec!["cs1:1".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        vec![crate::dfs::BlockReport {
            block_id: format!("{}-b", writer),
            blake3: vec![7; 32],
            shard_blake3: vec![],
            actual_size: 3,
            locations: vec!["cs1:1".into()],
        }]
    }

    fn publish(
        state: &mut MasterState,
        path: &str,
        writer: &str,
        reports: &[crate::dfs::BlockReport],
        precondition: Option<crate::dfs::write_precondition::Condition>,
    ) -> Result<(), String> {
        let precondition =
            precondition.map(|c| crate::dfs::WritePrecondition { condition: Some(c) });
        let attributes = HashMap::from([("etag".to_string(), writer.to_string())]);
        state.publish_write(
            path,
            writer,
            Published {
                size: 3,
                etag_md5: Some(format!("md5-{}", writer)),
                created_at_ms: Some(1),
                blocks: reports,
                precondition: precondition.as_ref(),
                attributes: &attributes,
                container: "",
            },
        )
    }

    #[test]
    fn test_publish_replaces_the_version_in_one_step() {
        let mut state = MasterState::default();
        let r1 = stage(&mut state, "/k", "w1");
        assert!(
            !state.files.contains_key("/k"),
            "a staged write is invisible"
        );
        publish(&mut state, "/k", "w1", &r1, None).unwrap();
        let v1 = state.files["/k"].clone();
        assert_eq!(
            (v1.writer_id.as_str(), v1.attributes["etag"].as_str()),
            ("w1", "w1")
        );
        assert_eq!(v1.blocks[0].size, 3);

        // An overwrite keeps the old version visible until it is published.
        let r2 = stage(&mut state, "/k", "w2");
        assert_eq!(state.files["/k"].writer_id, "w1");
        publish(&mut state, "/k", "w2", &r2, None).unwrap();
        let v2 = &state.files["/k"];
        // Data and metadata of the same version (Consistent in ObjectPut.tla).
        assert_eq!(
            (v2.writer_id.as_str(), v2.attributes["etag"].as_str()),
            ("w2", "w2")
        );
        assert!(v2.generation > v1.generation);
        assert!(state.writes.is_empty());

        // A retried CompleteFile of a published write is Ok and changes nothing.
        publish(&mut state, "/k", "w2", &r2, None).unwrap();
        assert_eq!(state.files["/k"].writer_id, "w2");
    }

    #[test]
    fn test_preconditions_are_checked_when_the_write_is_published() {
        use crate::dfs::write_precondition::Condition;
        let mut state = MasterState::default();
        // Two If-None-Match: * writes of a missing key: only the first wins.
        let r1 = stage(&mut state, "/k", "w1");
        let r2 = stage(&mut state, "/k", "w2");
        publish(
            &mut state,
            "/k",
            "w1",
            &r1,
            Some(Condition::MustNotExist(true)),
        )
        .unwrap();
        let e = publish(
            &mut state,
            "/k",
            "w2",
            &r2,
            Some(Condition::MustNotExist(true)),
        )
        .unwrap_err();
        assert!(e.starts_with(PRECONDITION_FAILED), "{}", e);
        assert_eq!(state.files["/k"].writer_id, "w1");

        // If-Match on the etag / generation the writer saw.
        let seen = state.files["/k"].clone();
        let r3 = stage(&mut state, "/k", "w3");
        let r4 = stage(&mut state, "/k", "w4");
        publish(
            &mut state,
            "/k",
            "w3",
            &r3,
            Some(Condition::EtagMatch(seen.etag_md5.clone())),
        )
        .unwrap();
        // w4 saw the same version, which w3 has replaced.
        let e = publish(
            &mut state,
            "/k",
            "w4",
            &r4,
            Some(Condition::GenerationMatch(seen.generation)),
        )
        .unwrap_err();
        assert!(e.starts_with(PRECONDITION_FAILED), "{}", e);
        assert_eq!(state.files["/k"].writer_id, "w3");
        let current = state.files["/k"].generation;
        publish(
            &mut state,
            "/k",
            "w4",
            &r4,
            Some(Condition::GenerationMatch(current)),
        )
        .unwrap();
        assert_eq!(state.files["/k"].writer_id, "w4");

        // A conditional write of a missing file fails, except generation 0.
        let r5 = stage(&mut state, "/m", "w5");
        assert!(publish(
            &mut state,
            "/m",
            "w5",
            &r5,
            Some(Condition::EtagMatch("x".into()))
        )
        .is_err());
        publish(
            &mut state,
            "/m",
            "w5",
            &r5,
            Some(Condition::GenerationMatch(0)),
        )
        .unwrap();
    }

    #[test]
    fn test_publish_requires_every_block() {
        let mut state = MasterState::default();
        let mut reports = stage(&mut state, "/k", "w1");
        state
            .writes
            .get_mut("w1")
            .unwrap()
            .blocks
            .push(crate::dfs::BlockInfo {
                block_id: "extra".into(),
                locations: vec!["cs1:1".into()],
                ..Default::default()
            });
        assert!(publish(&mut state, "/k", "w1", &reports, None).is_err());
        assert!(!state.files.contains_key("/k"));
        assert!(state.writes.contains_key("w1"), "the write stays staged");
        // Reported without its BLAKE3: still refused.
        reports.push(crate::dfs::BlockReport {
            block_id: "extra".into(),
            locations: vec!["cs1:1".into()],
            ..Default::default()
        });
        assert_eq!(
            publish(&mut state, "/k", "w1", &reports, None),
            Err(BAD_BLOCK_REPORTS.to_string())
        );
        assert!(!state.files.contains_key("/k"));
        reports.last_mut().unwrap().blake3 = vec![2; 32];
        publish(&mut state, "/k", "w1", &reports, None).unwrap();
        assert!(publish(&mut state, "/k", "nobody", &reports, None).is_err());
    }

    /// The Master lists only the servers that acknowledged a copy, so the
    /// healer sees a missing one: with every allocated server listed, the
    /// block would keep one copy for as long as those servers live.
    #[test]
    fn test_an_unacknowledged_copy_is_not_listed_and_is_healed() {
        let mut state = MasterState::default();
        state.set_leadership(1);
        state.heal_wanted = false;
        for i in 1..=3 {
            state.chunk_servers.insert(
                format!("cs{i}:1"),
                ChunkServerStatus {
                    last_heartbeat: u64::MAX,
                    used_space: 0,
                    available_space: 1,
                    chunk_count: 0,
                    rack_id: String::new(),
                },
            );
        }
        let all: Vec<String> = (1..=3).map(|i| format!("cs{i}:1")).collect();
        let mut reports = stage(&mut state, "/k", "w1");
        state.writes.get_mut("w1").unwrap().blocks[0].locations = all.clone();
        reports[0].locations = vec!["cs1:1".into(), "cs3:1".into()];
        publish(&mut state, "/k", "w1", &reports, None).unwrap();
        assert_eq!(
            state.files["/k"].blocks[0].locations,
            ["cs1:1", "cs3:1"],
            "cs2 did not acknowledge its copy"
        );

        for _ in 1..SHORT_WRITE_HEAL_CHECKS {
            state.count_down_heal();
            assert!(!state.heal_wanted, "a dead cs2 may not be known yet");
        }
        state.count_down_heal();
        assert!(state.heal_wanted);
        heal_under_replicated_blocks(&mut state);
        let copies: Vec<_> = state.pending_commands.values().flatten().collect();
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].target_chunk_server_address, "cs2:1");

        // A write with every copy asks for nothing.
        let mut reports = stage(&mut state, "/full", "w2");
        state.writes.get_mut("w2").unwrap().blocks[0].locations = all.clone();
        reports[0].locations = all;
        publish(&mut state, "/full", "w2", &reports, None).unwrap();
        assert_eq!(state.heal_after_checks, None);
    }

    #[test]
    fn test_a_write_needs_the_minimum_of_copies() {
        let report = |copies: usize| crate::dfs::BlockReport {
            locations: (0..copies).map(|i| i.to_string()).collect(),
            ..Default::default()
        };
        let err = check_min_replicas(&[report(3), report(1)], 2).unwrap_err();
        assert!(err.starts_with(TOO_FEW_REPLICAS), "{err}");
        assert_eq!(check_min_replicas(&[report(3), report(2)], 2), Ok(()));
        assert_eq!(check_min_replicas(&[], 2), Ok(()), "an empty file");
        // An EC write fails unless every shard was written.
        let ec = crate::dfs::BlockReport {
            shard_blake3: vec![vec![1; 32]; 3],
            ..Default::default()
        };
        assert_eq!(check_min_replicas(&[ec], 2), Ok(()));
    }

    fn seal(state: &mut MasterState, path: &str, writer: &str, segments: &str) {
        let reports = stage(state, path, writer);
        let attributes = HashMap::from([("seg".to_string(), segments.to_string())]);
        state
            .seal_write(
                path,
                writer,
                Published {
                    size: 3,
                    etag_md5: Some(format!("md5-{}", writer)),
                    created_at_ms: None,
                    blocks: &reports,
                    precondition: None,
                    attributes: &attributes,
                    container: "",
                },
            )
            .unwrap();
    }

    fn compose(state: &mut MasterState, parts: &[(&str, &str)]) -> Result<(), String> {
        state.compose(&crate::dfs::ComposeFileRequest {
            path: "/k".into(),
            writer_id: "up:done".into(),
            parts: parts
                .iter()
                .map(|(prefix, etag)| crate::dfs::ComposePart {
                    writer_id_prefix: prefix.to_string(),
                    etag_md5: etag.to_string(),
                })
                .collect(),
            etag_md5: "composed".into(),
            discard_prefix: "up:".into(),
            concat_attributes: vec!["seg".into()],
            attributes_from: "up:init".into(),
            attributes: HashMap::from([("given".to_string(), "x".to_string())]),
            ..Default::default()
        })
    }

    #[test]
    fn test_compose_publishes_the_listed_sealed_parts() {
        let mut state = MasterState::default();
        let err = compose(&mut state, &[]).unwrap_err();
        assert!(err.contains(NO_SUCH_UPLOAD), "{}", err);
        seal(&mut state, "/k", "up:init", "[]");
        state.writes.get_mut("up:init").unwrap().attributes =
            HashMap::from([("meta".to_string(), "m".to_string())]);
        seal(&mut state, "/k", "up:1:a", "[1]");
        seal(&mut state, "/k", "up:2:a", "[2]");
        seal(&mut state, "/k", "up:2:b", "[3]");
        seal(&mut state, "/k", "up:3:a", "[4]");
        stage(&mut state, "/k", "unsealed");
        assert!(
            !state.files.contains_key("/k"),
            "sealed parts are not visible"
        );

        let err = compose(&mut state, &[("up:1:", "md5-up:1:a"), ("up:2:", "wrong")]);
        assert!(err.unwrap_err().contains(INVALID_PART));
        assert!(!state.files.contains_key("/k"));
        assert_eq!(state.writes.len(), 6, "a failed compose changes nothing");
        assert!(compose(&mut state, &[("unsealed", "")]).is_err());

        compose(
            &mut state,
            &[("up:1:", "md5-up:1:a"), ("up:2:", "md5-up:2:b")],
        )
        .unwrap();
        let f = &state.files["/k"];
        let blocks: Vec<&str> = f.blocks.iter().map(|b| b.block_id.as_str()).collect();
        assert_eq!(blocks, ["up:1:a-b", "up:2:b-b"]);
        assert_eq!(f.size, 6);
        assert_eq!(f.attributes["seg"], "[1,3]");
        assert_eq!(f.attributes["meta"], "m", "from the upload's record");
        assert_eq!(f.attributes["given"], "x");
        assert_eq!(f.generation, 1);
        let left: Vec<&String> = state.writes.keys().collect();
        assert_eq!(left, ["unsealed"], "every write of the upload is discarded");
        compose(&mut state, &[("up:3:", "md5-up:3:a")]).expect("a retry is Ok");
        assert_eq!(state.files["/k"].size, 6, "and changes nothing");
        // A retry after another writer replaced the object and it was
        // deleted still reports the first attempt's success.
        let reports = stage(&mut state, "/k", "other");
        publish(&mut state, "/k", "other", &reports, None).unwrap();
        state.files.remove("/k");
        compose(&mut state, &[("up:3:", "md5-up:3:a")]).expect("a later retry is Ok");
        assert!(!state.files.contains_key("/k"), "and changes nothing");
    }

    #[tokio::test]
    async fn test_get_file_info_increments_access_count() {
        let (master, app_state) = make_test_master().await;

        // Pre-insert a file directly into state so get_file_info has something to find
        {
            let mut lock = app_state.lock().expect("Mutex poisoned");
            if let AppState::Master(ref mut ms) = *lock {
                ms.files.insert(
                    "/access-test".to_string(),
                    FileMetadata {
                        path: "/access-test".to_string(),
                        size: 100,
                        blocks: vec![],
                        etag_md5: "".to_string(),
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
                    },
                );
            }
        }

        // Call get_file_info — this fires the UpdateAccessStats spawn
        let req = tonic::Request::new(GetFileInfoRequest {
            path: "/access-test".to_string(),
        });
        let resp = master.get_file_info(req).await;
        assert!(resp.is_ok(), "get_file_info should succeed");
        assert!(resp.unwrap().into_inner().found, "file should be found");

        // Give the spawned task time to execute
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        // Verify that access_count was incremented
        let lock = app_state.lock().expect("Mutex poisoned");
        if let AppState::Master(ref ms) = *lock {
            let meta = ms.files.get("/access-test").expect("file should exist");
            assert!(
                meta.access_count >= 1,
                "access_count should be >= 1 after get_file_info, got {}",
                meta.access_count
            );
        } else {
            panic!("Expected Master state");
        }
    }

    #[tokio::test]
    async fn test_scan_tiering_queues_cold_move() {
        let (master, _app_state) = make_test_master().await;

        // Insert a file with an ancient last_access_ms and a fake block location
        {
            let mut state = master.state.lock().unwrap();
            if let AppState::Master(ref mut ms) = *state {
                ms.files.insert(
                    "/old-file".to_string(),
                    crate::dfs::FileMetadata {
                        path: "/old-file".to_string(),
                        last_access_ms: 1, // epoch+1ms = ancient
                        access_count: 1,
                        moved_to_cold_at_ms: 0,
                        generation: 0,
                        attributes: Default::default(),
                        sealed: false,
                        ec_data_shards: 0,
                        ec_parity_shards: 0,
                        blocks: vec![crate::dfs::BlockInfo {
                            block_id: "blk-tiering-001".to_string(),
                            locations: vec!["127.0.0.1:9001".to_string()],
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                );
            }
        }

        // last_access_ms=1 and now_ms >> 1 + 604800*1000 guarantees cold threshold is exceeded
        master.scan_tiering().await;

        // Verify MOVE_TO_COLD command queued for the block's ChunkServer
        let state = master.state.lock().unwrap();
        if let AppState::Master(ref ms) = *state {
            let cmds = ms.pending_commands.get("127.0.0.1:9001");
            assert!(
                cmds.is_some_and(|c| c.iter().any(|cmd| cmd.block_id == "blk-tiering-001")),
                "Expected MOVE_TO_COLD command queued for blk-tiering-001"
            );
        }
    }

    #[tokio::test]
    async fn test_scan_ec_conversion_queues_commands() {
        let (master, _dir) = make_test_master().await;

        // Insert a cold file with a block and 9 fake ChunkServers
        {
            let mut state = master.state.lock().unwrap();
            if let AppState::Master(ref mut ms) = *state {
                // Register 9 fake ChunkServers
                for i in 0..9usize {
                    ms.chunk_servers.insert(
                        format!("127.0.0.{}:9000", i + 1),
                        ChunkServerStatus {
                            available_space: 1_000_000,
                            last_heartbeat: 1,
                            used_space: 0,
                            chunk_count: 0,
                            rack_id: String::new(),
                        },
                    );
                }
                ms.files.insert(
                    "/cold-ec-file".to_string(),
                    crate::dfs::FileMetadata {
                        path: "/cold-ec-file".to_string(),
                        moved_to_cold_at_ms: 1, // ancient
                        generation: 0,
                        attributes: Default::default(),
                        sealed: false,
                        ec_data_shards: 0,
                        ec_parity_shards: 0,
                        blocks: vec![crate::dfs::BlockInfo {
                            block_id: "blk-ec-conv-001".to_string(),
                            locations: vec!["127.0.0.1:9000".to_string()],
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                );
            }
        }

        master.scan_ec_conversion().await;

        let state = master.state.lock().unwrap();
        let AppState::Master(ref ms) = *state else {
            panic!("Expected Master state");
        };
        // The metadata does not change before the shards are written.
        let meta = &ms.files["/cold-ec-file"];
        assert_eq!(meta.ec_data_shards, 0);
        assert_eq!(meta.blocks[0].block_id, "blk-ec-conv-001");
        // The server holding the copy is told to encode it to nine servers.
        let cmds = &ms.pending_commands["127.0.0.1:9000"];
        assert_eq!(cmds.len(), 1);
        let cmd = &cmds[0];
        assert_eq!(cmd.r#type, 5); // ENCODE_EC
        assert_eq!(cmd.block_id, "blk-ec-conv-001");
        assert_ne!(cmd.ec_block_id, cmd.block_id);
        assert!(dfs_common::ids::is_block_id(&cmd.ec_block_id));
        assert_eq!((cmd.ec_data_shards, cmd.ec_parity_shards), (6, 3));
        assert_eq!(cmd.ec_shard_targets.len(), 9);
        let pending = &ms.copy_tracker.encodes[&cmd.command_id];
        assert_eq!(pending.ec_block.locations, cmd.ec_shard_targets);
    }

    /// A Master with nine ChunkServers (cs0..cs8) and the replicated block
    /// "b" of `path` on cs0 and cs1, scheduled to be encoded to EC(6,3) by
    /// cs0. Returns the encoder's report.
    async fn scheduled_encode(
        path: &str,
    ) -> (MyMaster, Arc<Mutex<AppState>>, crate::dfs::EcEncodeReport) {
        let (master, dir) = make_test_master().await;
        let report = {
            let mut state = master.state.lock().unwrap();
            let AppState::Master(ref mut ms) = *state else {
                panic!("Expected Master state");
            };
            for i in 0..9usize {
                ms.chunk_servers.insert(
                    format!("cs{}", i),
                    ChunkServerStatus {
                        available_space: 1,
                        ..Default::default()
                    },
                );
            }
            ms.files.insert(
                path.to_string(),
                crate::dfs::FileMetadata {
                    path: path.to_string(),
                    generation: 7,
                    blocks: vec![crate::dfs::BlockInfo {
                        block_id: "b".to_string(),
                        size: 10,
                        locations: vec!["cs0".to_string(), "cs1".to_string()],
                        blake3: vec![5; 32],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            );
            ms.schedule_ec_encode(path, "b", 6, 3).unwrap();
            let cmd = ms.pending_commands.remove("cs0").unwrap().remove(0);
            crate::dfs::EcEncodeReport {
                shard_blake3: vec![vec![1; 32]; cmd.ec_shard_targets.len()],
                command_id: cmd.command_id,
                block_id: cmd.block_id,
                ec_block_id: cmd.ec_block_id,
            }
        };
        (master, dir, report)
    }

    /// The encoder reports its shards: the block is not converted, and a
    /// server other than the encoder is told to verify them. Returns that
    /// server's report, saying `verified`.
    async fn verify_assigned(
        master: &MyMaster,
        path: &str,
        report: &crate::dfs::EcEncodeReport,
        verified: bool,
    ) -> (String, crate::dfs::EcVerifyReport) {
        master.record_ec_encodes("cs0", vec![report.clone()]);
        let mut state = master.state.lock().unwrap();
        let AppState::Master(ref mut ms) = *state else {
            panic!("Expected Master state");
        };
        assert_eq!(
            ms.files[path].blocks[0].block_id, "b",
            "the encoder's own report converts nothing"
        );
        assert!(!ms.pending_commands.contains_key("cs0"));
        let [cmd] = &ms.pending_commands["cs1"][..] else {
            panic!("one command for cs1: {:?}", ms.pending_commands);
        };
        assert_eq!(cmd.r#type, 7); // VERIFY_EC
        assert_eq!(cmd.block_id, report.ec_block_id);
        assert_eq!(cmd.blake3, vec![5; 32], "the source block's hash");
        assert_eq!(cmd.ec_shard_blake3, report.shard_blake3);
        assert_eq!(cmd.ec_shard_sources.len(), 9);
        assert_eq!((cmd.ec_data_shards, cmd.ec_parity_shards), (6, 3));
        assert_eq!(cmd.original_block_size, 10);
        let verify = crate::dfs::EcVerifyReport {
            command_id: cmd.command_id.clone(),
            ec_block_id: cmd.block_id.clone(),
            verified,
        };
        ms.pending_commands.clear();
        ("cs1".to_string(), verify)
    }

    #[tokio::test]
    async fn test_ec_encode_verified_converts_the_block_and_deletes_the_replicas() {
        let path = "/cold";
        let (master, _dir, report) = scheduled_encode(path).await;
        let (verifier, verify) = verify_assigned(&master, path, &report, true).await;
        // Only the assigned verifier's report counts, the encoder's is
        // ignored.
        master.record_ec_verifies("cs0", vec![verify.clone()]).await;
        {
            let state = master.state.lock().unwrap();
            let AppState::Master(ref ms) = *state else {
                panic!("Expected Master state");
            };
            assert_eq!(ms.files[path].blocks[0].block_id, "b");
            assert!(ms.pending_commands.is_empty());
        }
        master.record_ec_verifies(&verifier, vec![verify]).await;
        let state = master.state.lock().unwrap();
        let AppState::Master(ref ms) = *state else {
            panic!("Expected Master state");
        };
        let block = &ms.files[path].blocks[0];
        assert_eq!(block.block_id, report.ec_block_id);
        assert_eq!(block.ec_data_shards, 6);
        assert_eq!(block.locations.len(), 9);
        assert_eq!(block.original_size, 10);
        assert_eq!(
            block.blake3,
            vec![5; 32],
            "the EC block keeps the data's hash"
        );
        assert_eq!(block.shard_blake3, report.shard_blake3);
        for server in ["cs0", "cs1"] {
            assert!(
                ms.pending_commands[server]
                    .iter()
                    .any(|c| c.r#type == 2 && c.block_id == "b"),
                "no DELETE of the old replica on {}",
                server
            );
        }
        assert!(ms.copy_tracker.encodes.is_empty());
    }

    /// The encoder wrote shards that do not decode to the block: the
    /// verifier says so, the replicas stay and the shards are deleted.
    #[tokio::test]
    async fn test_ec_encode_of_wrong_shards_keeps_the_replicas() {
        let path = "/cold";
        let (master, _dir, report) = scheduled_encode(path).await;
        let (verifier, verify) = verify_assigned(&master, path, &report, false).await;
        master.record_ec_verifies(&verifier, vec![verify]).await;
        let state = master.state.lock().unwrap();
        let AppState::Master(ref ms) = *state else {
            panic!("Expected Master state");
        };
        let block = &ms.files[path].blocks[0];
        assert_eq!(block.block_id, "b", "the block stays replicated");
        assert_eq!(block.ec_data_shards, 0);
        assert_eq!(block.locations, vec!["cs0", "cs1"]);
        let cmds: Vec<_> = ms.pending_commands.values().flatten().collect();
        assert!(
            !cmds.iter().any(|c| c.block_id == "b"),
            "a replica is deleted: {:?}",
            cmds
        );
        for i in 0..9 {
            assert!(
                ms.pending_commands[&format!("cs{}", i)]
                    .iter()
                    .any(|c| c.r#type == 2 && c.block_id == report.ec_block_id),
                "the shard on cs{} is kept",
                i
            );
        }
        assert!(ms.copy_tracker.encodes.is_empty(), "the encode is over");
    }

    #[test]
    fn test_stale_writes_are_single_writes_seen_longer_than_the_ttl() {
        let mut ms = MasterState::default();
        for id in ["single", "mpu:u1:init", "mpu:u1:00001:w"] {
            ms.writes.insert(
                id.to_string(),
                FileMetadata {
                    path: "/b/k".into(),
                    writer_id: id.to_string(),
                    ..Default::default()
                },
            );
        }
        assert!(ms.stale_writes(1_000, 500).is_empty(), "first seen now");
        assert!(
            ms.stale_writes(1_500, 500).is_empty(),
            "not more than the ttl"
        );
        ms.writes.insert(
            "young".into(),
            FileMetadata {
                path: "/b/y".into(),
                ..Default::default()
            },
        );
        assert_eq!(
            ms.stale_writes(1_501, 500),
            vec![("/b/k".to_string(), "single".to_string())],
            "multipart writes and a younger write are kept"
        );
        ms.writes.remove("single");
        ms.stale_writes(1_502, 500);
        assert!(
            !ms.copy_tracker.write_seen.contains_key("single"),
            "forgotten"
        );
        assert_eq!(
            ms.copy_tracker.write_seen.keys().collect::<Vec<_>>(),
            vec!["young"],
            "multipart writes are not tracked"
        );
    }

    #[test]
    fn test_staged_writes_lists_the_writes_of_served_paths() {
        let mut ms = MasterState::default();
        ms.ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: String::new(),
                end: Some("/m".into()),
            }])
            .unwrap();
        for (id, path) in [
            ("mpu:u:init", "/b/k"),
            ("mpu:u:00001:a", "/b/k"),
            ("mpu:v:init", "/b/other"),
            ("single", "/b/k"),
            ("mpu:w:init", "/z/elsewhere"),
        ] {
            ms.writes.insert(
                id.into(),
                FileMetadata {
                    path: path.into(),
                    ..Default::default()
                },
            );
        }
        let ids =
            |ws: Vec<StagedWrite>| -> Vec<String> { ws.into_iter().map(|w| w.writer_id).collect() };
        assert_eq!(
            ids(ms.staged_writes("/b/k", "mpu:u:")),
            ["mpu:u:00001:a", "mpu:u:init"]
        );
        assert_eq!(
            ids(ms.staged_writes("/", "mpu:")),
            ["mpu:u:00001:a", "mpu:u:init", "mpu:v:init"],
            "a path this shard does not serve is not listed"
        );
    }

    #[test]
    fn test_update_attributes_replaces_a_prefix_in_place() {
        let mut ms = MasterState::default();
        ms.files.insert(
            "/b/k".into(),
            FileMetadata {
                path: "/b/k".into(),
                generation: 4,
                attributes: [
                    ("x-amz-meta-a".to_string(), "1".to_string()),
                    ("x-amz-tag:old".to_string(), "x".to_string()),
                ]
                .into(),
                ..Default::default()
            },
        );
        let tags: HashMap<String, String> = [("x-amz-tag:new".to_string(), "y".to_string())].into();
        ms.update_attributes("/b/k", "x-amz-tag:", &tags, 4)
            .unwrap();
        let f = &ms.files["/b/k"];
        assert_eq!(f.generation, 4, "no new version");
        assert_eq!(
            f.attributes.get("x-amz-meta-a").map(String::as_str),
            Some("1")
        );
        assert!(!f.attributes.contains_key("x-amz-tag:old"));
        assert_eq!(
            f.attributes.get("x-amz-tag:new").map(String::as_str),
            Some("y")
        );

        let err = ms
            .update_attributes("/b/k", "x-amz-tag:", &tags, 3)
            .unwrap_err();
        assert!(err.starts_with(PRECONDITION_FAILED), "{err}");
        let outside: HashMap<String, String> =
            [("x-amz-meta-a".to_string(), "2".to_string())].into();
        assert!(
            ms.update_attributes("/b/k", "x-amz-tag:", &outside, 0)
                .is_err(),
            "only names under the prefix"
        );
        assert_eq!(ms.files["/b/k"].attributes["x-amz-meta-a"], "1");
        assert!(ms
            .update_attributes("/b/missing", "x-amz-tag:", &tags, 0)
            .is_err());
    }

    /// The page `list_page` must return, computed by reading every path.
    fn naive_page(paths: &[String], req: &ListPageRequest) -> (Vec<String>, Vec<String>, bool) {
        let d = Some(req.delimiter.as_str()).filter(|d| !d.is_empty());
        let (mut files, mut prefixes, mut count) = (Vec::new(), Vec::<String>::new(), 0);
        for path in paths {
            if !path.starts_with(&req.prefix)
                || path.as_str() <= req.start_after.as_str()
                || req.exclude.contains(path)
            {
                continue;
            }
            let common = d.and_then(|d| {
                path[req.prefix.len()..]
                    .find(d)
                    .map(|i| path[..req.prefix.len() + i + d.len()].to_string())
            });
            if let Some(p) = &common {
                if req.start_after.starts_with(p.as_str()) || prefixes.last() == Some(p) {
                    continue;
                }
            }
            if count == req.max_entries {
                return (files, prefixes, true);
            }
            count += 1;
            match common {
                Some(p) => prefixes.push(p),
                None => files.push(path.clone()),
            }
        }
        (files, prefixes, false)
    }

    #[test]
    fn list_page_matches_reading_every_path() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        let word = |rng: &mut rand::rngs::StdRng, max: usize| -> String {
            let n = rng.gen_range(0..=max);
            (0..n)
                .map(|_| ['a', 'b', '/', '.', '\u{10FFFF}'][rng.gen_range(0..5)])
                .collect()
        };
        for _ in 0..3000 {
            let mut state = MasterState::default();
            state
                .ranges
                .set_owned(vec![dfs_common::sharding::KeyRange {
                    start: String::new(),
                    end: None,
                }])
                .unwrap();
            let mut paths: Vec<String> = (0..rng.gen_range(0..12))
                .map(|_| format!("/{}", word(&mut rng, 5)))
                .collect();
            paths.sort();
            paths.dedup();
            for p in &paths {
                state.files.insert(
                    p.clone(),
                    FileMetadata {
                        path: p.clone(),
                        blocks: vec![BlockInfo::default()],
                        ..Default::default()
                    },
                );
            }
            let req = ListPageRequest {
                prefix: format!("/{}", word(&mut rng, 2)),
                delimiter: word(&mut rng, 1),
                start_after: if rng.gen_bool(0.5) {
                    String::new()
                } else {
                    format!("/{}", word(&mut rng, 4))
                },
                max_entries: rng.gen_range(0..5),
                exclude: paths
                    .iter()
                    .filter(|_| rng.gen_bool(0.2))
                    .cloned()
                    .collect(),
            };
            let got = state.list_page(&req);
            assert!(got.files.iter().all(|f| f.blocks.is_empty()));
            let got = (
                got.files.into_iter().map(|f| f.path).collect::<Vec<_>>(),
                got.common_prefixes,
                got.truncated,
            );
            assert_eq!(got, naive_page(&paths, &req), "{:?} {:?}", paths, req);
        }
    }

    #[test]
    fn list_page_leaves_out_paths_the_shard_does_not_serve() {
        let mut state = MasterState::default();
        state
            .ranges
            .set_owned(vec![dfs_common::sharding::KeyRange {
                start: "/b/m".to_string(),
                end: None,
            }])
            .unwrap();
        for p in ["/b/a", "/b/n", "/b/z"] {
            state.files.insert(p.to_string(), FileMetadata::default());
        }
        let page = state.list_page(&ListPageRequest {
            prefix: "/b/".to_string(),
            max_entries: 10,
            ..Default::default()
        });
        assert_eq!(page.files.len(), 2);
    }
}
