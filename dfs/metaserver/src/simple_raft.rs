//! The state machines of the Master and the Config Server, replicated by
//! `raftstore`: their commands, and how each is applied.

use crate::dfs::FileMetadata;
use crate::master::MasterState;
use anyhow::Result;
use dfs_common::sharding::ShardMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub use raftstore::raft::*;

pub type Command = raftstore::raft::Command<AppCommand>;
pub type LogEntry = raftstore::raft::LogEntry<AppCommand>;
pub type Event = raftstore::raft::Event<AppCommand>;
pub type RpcMessage = raftstore::raft::RpcMessage<AppCommand>;
pub type AppendEntriesArgs = raftstore::raft::AppendEntriesArgs<AppCommand>;
pub type Replication = raftstore::raft::Replication<AppCommand>;
pub type RaftCore = raftstore::raft::RaftCore<AppCommand>;
pub type RaftNode = raftstore::raft::RaftNode<AppState>;
pub type RaftNodeConfig = raftstore::raft::RaftNodeConfig<AppState>;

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

/// What the log of a Master or Config Server group carries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AppCommand {
    Master(MasterCommand),
    Config(ConfigCommand),
}

impl StateMachine for AppState {
    type Command = AppCommand;

    fn apply(&mut self, command: &AppCommand) {
        match (self, command) {
            (AppState::Master(state), AppCommand::Master(cmd)) => apply_master_command(state, cmd),
            (AppState::Config(state), AppCommand::Config(cmd)) => apply_config_command(state, cmd),
            (_, command) => {
                tracing::error!("A command of another state machine: {:?}", command)
            }
        }
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    fn restore(data: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(data)?)
    }

    /// Only a leader queues ChunkServer commands and answers their
    /// heartbeats with its term (MasterState::set_leadership).
    fn set_leadership(&mut self, term: u64) {
        if let AppState::Master(state) = self {
            state.set_leadership(term);
        }
    }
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
                    } else if master_state.files.contains_key(dest_path) {
                        // As between shards: a rename replaces nothing.
                        Err(format!("Destination file already exists: {}", dest_path))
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

// ============================================================================
// Unit Tests
// ============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::reports_every_block;
    use std::sync::{Arc, Mutex};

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

    /// A rename has the same outcome whether its paths are in one shard or in
    /// two, for a source and a destination that exist or not. One within a
    /// shard replaced an existing destination, whose blocks then leaked.
    #[test]
    fn test_a_rename_ends_the_same_within_a_shard_and_between_two() {
        use crate::master::{MasterState, TransactionRecord, TxState};
        let file = |path: &str, block: &str| FileMetadata {
            path: path.into(),
            blocks: vec![crate::dfs::BlockInfo {
                block_id: block.into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        for (source, dest) in [(false, false), (false, true), (true, false), (true, true)] {
            let state_with = |paths: &[(&str, bool)]| {
                let mut state = MasterState::default();
                let all = dfs_common::sharding::KeyRange {
                    start: String::new(),
                    end: None,
                };
                state.ranges.set_owned(vec![all]).unwrap();
                for (path, _) in paths.iter().filter(|(_, there)| *there) {
                    state.files.insert(path.to_string(), file(path, path));
                }
                state
            };
            let mut one = state_with(&[("/x", source), ("/y", dest)]);
            let before = one.files.clone();
            apply_master_command(
                &mut one,
                &MasterCommand::RenameFile {
                    source_path: "/x".into(),
                    dest_path: "/y".into(),
                    op_id: "op".into(),
                },
            );
            let within = one.op_outcomes.take("op").expect("an outcome");

            // The source's shard and the destination's each check their path.
            let mut between = Ok(());
            for (shard, there) in [("S", ("/x", source)), ("T", ("/y", dest))] {
                let mut state = state_with(&[there]);
                let mut record = TransactionRecord::new_rename(
                    "t".into(),
                    "/x".into(),
                    "/y".into(),
                    "S".into(),
                    "T".into(),
                    file("/y", "/x"),
                );
                record.operations.retain(|op| op.shard_id == shard);
                record.state = TxState::Prepared;
                apply_master_command(
                    &mut state,
                    &MasterCommand::CreateTransactionRecord { record },
                );
                let outcome = state.op_outcomes.take("t").expect("an outcome");
                between = between.and(outcome);
            }
            assert_eq!(within, between, "source {source}, destination {dest}");
            assert_eq!(within.is_ok(), source && !dest);
            if within.is_ok() {
                assert_eq!(one.files.len(), 1);
                assert_eq!(one.files["/y"].blocks[0].block_id, "/x");
            } else {
                assert_eq!(one.files, before, "a refused rename changes nothing");
            }
        }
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
    #[test]
    fn test_leadership_changes_drop_the_chunkserver_work_of_another_term() {
        let queue_stale_work = |state: &mut AppState| {
            if let AppState::Master(ms) = state {
                ms.pending_commands
                    .insert("cs1:1".to_string(), vec![Default::default()]);
                ms.copy_tracker.copies.insert(
                    "cmd".to_string(),
                    crate::master::PendingCopy {
                        block_id: "b".to_string(),
                        target: "cs2:1".to_string(),
                        replaces: String::new(),
                        scheduled_at_ms: 0,
                        path: String::new(),
                        version: 0,
                    },
                );
            }
        };
        let work = |state: &AppState| match state {
            AppState::Master(ms) => (
                ms.leader_term,
                ms.pending_commands.len() + ms.copy_tracker.copies.len(),
            ),
            _ => unreachable!(),
        };
        let mut state = AppState::Master(MasterState::default());
        // Queued as a follower; then elected.
        queue_stale_work(&mut state);
        state.set_leadership(1);
        assert_eq!(work(&state), (1, 0), "the follower's work was kept");

        // Queued as leader of term 1; then deposed.
        queue_stale_work(&mut state);
        state.set_leadership(0);
        assert_eq!(work(&state), (0, 0), "the deposed leader's work was kept");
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
        let cmd = Command::App(AppCommand::Master(MasterCommand::RenameFile {
            source_path: "/source.txt".to_string(),
            dest_path: "/dest.txt".to_string(),
            op_id: String::new(),
        }));

        // Test that it can be serialized and deserialized
        let serialized = serde_json::to_string(&cmd).expect("Failed to serialize command");
        let deserialized: Command =
            serde_json::from_str(&serialized).expect("Failed to deserialize command");

        match deserialized {
            Command::App(AppCommand::Master(MasterCommand::RenameFile {
                source_path,
                dest_path,
                ..
            })) => {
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
            command: Command::App(AppCommand::Master(MasterCommand::CreateFile {
                path: "/test.txt".to_string(),
                ec_data_shards: 0,
                ec_parity_shards: 0,
                writer_id: String::new(),
                precondition: None,
            })),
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
            named_copies: false,
            survive_rack_loss: false,
            last_racks: HashMap::new(),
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
}
