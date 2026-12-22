//! The Master's part of a shard split (see split.rs for the protocol): it
//! starts a split, sends the frozen range to the target shard, asks the
//! Config Server for the decision and applies it, and at the target accepts
//! or drops a received range. Only the Raft leader drives a split; all state
//! is in the Raft log, so a new leader resumes where the last one stopped.

use crate::dfs::config_service_client::ConfigServiceClient;
use crate::dfs::master_service_client::MasterServiceClient;
use crate::dfs::{
    BeginSplitRequest, DecideSplitRequest, FetchShardMapRequest, GetSplitRequest,
    ReceiveRangeRequest, SplitInfo,
};
use crate::simple_raft::{AppCommand, AppState, Command, Event, MasterCommand};
use crate::split::OutgoingSplit;
use dfs_common::security::Role;
use dfs_common::sharding::{KeyRange, ShardMap};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tonic::Status;

/// Files per ReceiveRange chunk.
const CHUNK_FILES: usize = 500;
/// A source that cannot finish a transfer this long after freezing aborts.
const SPLIT_TIMEOUT_MS: u64 = 60_000;
const RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub struct SplitContext {
    pub state: Arc<Mutex<AppState>>,
    pub raft_tx: mpsc::Sender<Event>,
    pub shard_id: String,
    pub master_address: String,
    pub shard_map: Arc<Mutex<ShardMap>>,
    pub config_server_addrs: Vec<String>,
    pub tls: dfs_common::security::ClusterTls,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("Time went backwards")
        .as_millis() as u64
}

/// The ReceiveRange chunks that send the range of `out`, as `state` holds
/// it now: its files in chunks, and its staged writes with the last chunk.
pub(crate) fn transfer_chunks(
    state: &crate::master::MasterState,
    out: &OutgoingSplit,
    transfer_id: &str,
) -> Vec<ReceiveRangeRequest> {
    let mut files: Vec<_> = state
        .files
        .values()
        .filter(|f| out.range.contains(&f.path))
        .cloned()
        .collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let writes: Vec<_> = state
        .writes
        .values()
        .filter(|w| out.range.contains(&w.path))
        .cloned()
        .collect();
    let chunks: Vec<&[crate::dfs::FileMetadata]> = if files.is_empty() {
        vec![&[]]
    } else {
        files.chunks(CHUNK_FILES).collect()
    };
    let count = chunks.len();
    chunks
        .into_iter()
        .enumerate()
        .map(|(seq, chunk)| ReceiveRangeRequest {
            split_id: out.split_id.clone(),
            transfer_id: transfer_id.to_string(),
            seq: seq as u64,
            start: out.range.start.clone(),
            end: out.range.end.clone(),
            files: chunk.to_vec(),
            writes: if seq + 1 == count {
                writes.clone()
            } else {
                vec![]
            },
            last: seq + 1 == count,
            sessions: if seq + 1 == count {
                serde_json::to_vec(&state.sessions).expect("sessions serialize")
            } else {
                vec![]
            },
        })
        .collect()
}

/// The command a target proposes for a ReceiveRange chunk.
pub(crate) fn ingest_command(
    req: ReceiveRangeRequest,
    op_id: &str,
) -> Result<MasterCommand, String> {
    let sessions = if req.sessions.is_empty() {
        crate::sessions::ClientSessions::default()
    } else {
        serde_json::from_slice(&req.sessions).map_err(|e| format!("Bad sessions: {}", e))?
    };
    Ok(MasterCommand::IngestRange {
        split_id: req.split_id,
        transfer_id: req.transfer_id,
        seq: req.seq,
        range: KeyRange {
            start: req.start,
            end: req.end,
        },
        files: req.files,
        writes: req.writes,
        last: req.last,
        op_id: op_id.to_string(),
        sessions,
    })
}

/// Whether the source finishes its split as committed (Some(true)) or
/// aborted (Some(false)), given the Config Server's state of the split.
pub(crate) fn decided(state: &str) -> Option<bool> {
    match state {
        "committed" => Some(true),
        "aborted" => Some(false),
        _ => None,
    }
}

/// The same for the target: it takes the range only once it has received
/// all of it (the source finishes the transfer before it deletes the range).
pub(crate) fn incoming_decided(inc: &crate::split::IncomingSplit, state: &str) -> Option<bool> {
    match decided(state) {
        Some(true) if !inc.complete => None,
        d => d,
    }
}

fn key_range(split: &SplitInfo) -> KeyRange {
    KeyRange {
        start: split.start.clone(),
        end: split.end.clone(),
    }
}

impl SplitContext {
    fn master_state<T>(&self, f: impl FnOnce(&crate::master::MasterState) -> T) -> Option<T> {
        match &*self.state.lock().expect("Mutex poisoned") {
            AppState::Master(s) => Some(f(s)),
            _ => None,
        }
    }

    async fn is_leader(&self) -> bool {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self
            .raft_tx
            .send(Event::GetLeaderInfo { reply_tx: tx })
            .await
            .is_err()
        {
            return false;
        }
        matches!(rx.await, Ok(Some(leader)) if leader == self.master_address)
    }

    /// Proposes `command` and waits until it is applied.
    async fn propose(&self, command: MasterCommand) -> Result<(), Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::ClientRequest {
                command: Command::App(AppCommand::Master(command)),
                reply_tx: tx,
            })
            .await
            .map_err(|_| Status::internal("Raft channel closed"))?;
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(hint)) => Err(Status::failed_precondition(format!(
                "Not Leader|{}",
                hint.unwrap_or_default()
            ))),
            Err(_) => Err(Status::internal("Raft response error")),
        }
    }

    /// Proposes a command whose outcome is recorded under `op_id`.
    async fn propose_with_outcome(
        &self,
        command: MasterCommand,
        op_id: &str,
    ) -> Result<Result<(), String>, Status> {
        self.propose(command).await?;
        let mut lock = self.state.lock().expect("Mutex poisoned");
        match &mut *lock {
            AppState::Master(s) => s
                .op_outcomes
                .take(op_id)
                .ok_or_else(|| Status::unavailable("Outcome of the operation is unknown")),
            _ => Err(Status::internal("Wrong state type")),
        }
    }

    /// Runs `f` against the Config Servers until one answers (the leader).
    async fn config<T, F, Fut>(&self, f: F) -> Result<T, Status>
    where
        F: Fn(ConfigServiceClient<tonic::transport::Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let mut last = Status::unavailable("No Config Server configured");
        for addr in &self.config_server_addrs {
            let channel = match self.tls.connect(addr, Role::ConfigServer).await {
                Ok(c) => c,
                Err(e) => {
                    last = Status::unavailable(format!("Cannot reach {}: {}", addr, e));
                    continue;
                }
            };
            match tokio::time::timeout(RPC_TIMEOUT, f(ConfigServiceClient::new(channel))).await {
                Ok(Ok(resp)) => return Ok(resp.into_inner()),
                Ok(Err(status)) if status.message().starts_with("Not Leader") => last = status,
                Ok(Err(status)) => return Err(status),
                Err(_) => last = Status::deadline_exceeded(format!("{} timed out", addr)),
            }
        }
        Err(last)
    }

    async fn get_split(&self, split_id: &str) -> Result<SplitInfo, Status> {
        let split_id = split_id.to_string();
        self.config(|mut c| {
            let req = GetSplitRequest {
                split_id: split_id.clone(),
            };
            async move { c.get_split(req).await }
        })
        .await?
        .split
        .ok_or_else(|| Status::internal("Config Server returned no split"))
    }

    async fn decide_split(&self, split_id: &str, commit: bool) -> Result<SplitInfo, Status> {
        let split_id = split_id.to_string();
        self.config(|mut c| {
            let req = DecideSplitRequest {
                split_id: split_id.clone(),
                commit,
            };
            async move { c.decide_split(req).await }
        })
        .await?
        .split
        .ok_or_else(|| Status::internal("Config Server returned no split"))
    }

    /// Starts moving `[split_key, end of its range)` to a standby shard:
    /// the Config Server records the split, then this shard freezes the range.
    pub async fn start_split(&self, split_key: &str) -> Result<SplitInfo, Status> {
        let source_shard = self.shard_id.clone();
        let key = split_key.to_string();
        let split = self
            .config(|mut c| {
                let req = BeginSplitRequest {
                    source_shard: source_shard.clone(),
                    split_key: key.clone(),
                };
                async move { c.begin_split(req).await }
            })
            .await?
            .split
            .ok_or_else(|| Status::internal("Config Server returned no split"))?;

        let op_id = uuid::Uuid::new_v4().to_string();
        let outgoing = OutgoingSplit {
            split_id: split.split_id.clone(),
            range: key_range(&split),
            target_shard: split.target_shard.clone(),
            target_peers: split.target_peers.clone(),
            frozen_at_ms: now_ms(),
        };
        let outcome = self
            .propose_with_outcome(
                MasterCommand::FreezeRange {
                    split: outgoing,
                    op_id: op_id.clone(),
                },
                &op_id,
            )
            .await?;
        let frozen = self
            .master_state(|s| {
                s.ranges
                    .outgoing
                    .as_ref()
                    .is_some_and(|o| o.split_id == split.split_id)
            })
            .unwrap_or(false);
        match outcome {
            Ok(()) => {}
            Err(_) if frozen => {} // resumed: already frozen
            Err(e) => {
                // Never frozen, so nothing moved: abort the recorded split.
                let _ = self.decide_split(&split.split_id, false).await;
                return Err(Status::failed_precondition(format!(
                    "Cannot freeze the range: {}",
                    e
                )));
            }
        }
        tracing::info!(
            "Split {}: froze [{}, {:?}) to move it to {}",
            split.split_id,
            split.start,
            split.end,
            split.target_shard
        );
        Ok(split)
    }

    /// Sends the frozen range to the target shard's leader: its files in
    /// chunks, and its staged writes with the last chunk.
    async fn transfer(&self, out: &OutgoingSplit) -> Result<(), Status> {
        let transfer_id = uuid::Uuid::new_v4().to_string();
        let chunks = self
            .master_state(|s| transfer_chunks(s, out, &transfer_id))
            .ok_or_else(|| Status::internal("Not a Master state"))?;
        let (files, writes) = chunks
            .iter()
            .fold((0, 0), |(f, w), c| (f + c.files.len(), w + c.writes.len()));
        let mut target = None;
        for req in chunks.iter().cloned() {
            target = Some(self.send_chunk(&out.target_peers, target, req).await?);
        }
        tracing::info!(
            "Split {}: sent {} files and {} staged writes in {} chunks",
            out.split_id,
            files,
            writes,
            chunks.len()
        );
        Ok(())
    }

    /// Sends one chunk to the target's leader; returns the peer that took it.
    async fn send_chunk(
        &self,
        peers: &[String],
        preferred: Option<String>,
        req: ReceiveRangeRequest,
    ) -> Result<String, Status> {
        let mut candidates: Vec<String> = preferred.into_iter().collect();
        candidates.extend(peers.iter().cloned());
        let mut last = Status::unavailable("The target shard has no peers");
        for peer in candidates {
            let channel = match self.tls.connect(&peer, Role::Master).await {
                Ok(c) => c,
                Err(e) => {
                    last = Status::unavailable(format!("Cannot reach {}: {}", peer, e));
                    continue;
                }
            };
            let mut client = MasterServiceClient::new(channel);
            match tokio::time::timeout(RPC_TIMEOUT, client.receive_range(req.clone())).await {
                Ok(Ok(_)) => return Ok(peer),
                Ok(Err(status)) if status.message().starts_with("Not Leader") => last = status,
                Ok(Err(status)) => return Err(status),
                Err(_) => last = Status::deadline_exceeded(format!("{} timed out", peer)),
            }
        }
        Err(last)
    }

    /// One step of the outgoing split, if any.
    async fn drive_outgoing(&self) -> Result<(), Status> {
        let Some(out) = self.master_state(|s| s.ranges.outgoing.clone()).flatten() else {
            return Ok(());
        };
        let mut split = self.get_split(&out.split_id).await?;
        if split.state == "pending" {
            match self.transfer(&out).await {
                Ok(()) => split = self.decide_split(&out.split_id, true).await?,
                Err(e) if now_ms().saturating_sub(out.frozen_at_ms) > SPLIT_TIMEOUT_MS => {
                    tracing::warn!("Split {}: giving up: {}", out.split_id, e);
                    split = self.decide_split(&out.split_id, false).await?;
                }
                Err(e) => return Err(e),
            }
        }
        let Some(committed) = decided(&split.state) else {
            return Ok(());
        };
        self.propose(MasterCommand::FinishOutgoingSplit {
            split_id: out.split_id.clone(),
            committed,
        })
        .await
    }

    /// One step of the incoming split, if any.
    async fn drive_incoming(&self) -> Result<(), Status> {
        let Some(inc) = self.master_state(|s| s.ranges.incoming.clone()).flatten() else {
            return Ok(());
        };
        let split = self.get_split(&inc.split_id).await?;
        let Some(committed) = incoming_decided(&inc, &split.state) else {
            return Ok(());
        };
        self.propose(MasterCommand::FinishIncomingSplit {
            split_id: inc.split_id.clone(),
            committed,
        })
        .await
    }

    /// Fetches the shard map; the first time a layout exists, records the
    /// ranges this shard owns in its Raft log.
    async fn refresh_map(&self) -> Result<(), Status> {
        if self.config_server_addrs.is_empty() {
            // A static map: only record the owned ranges.
            let map = self.shard_map.lock().expect("Mutex poisoned").clone();
            return self.record_owned_ranges(&map).await;
        }
        let resp = self
            .config(|mut c| async move { c.fetch_shard_map(FetchShardMapRequest {}).await })
            .await?;
        let peers: HashMap<String, Vec<String>> = resp
            .shards
            .into_iter()
            .map(|(id, p)| (id, p.peers))
            .collect();
        let starts: BTreeMap<String, String> = resp.range_starts.into_iter().collect();
        let map = ShardMap::from_parts(starts, peers).map_err(Status::internal)?;
        self.record_owned_ranges(&map).await?;
        *self.shard_map.lock().expect("Mutex poisoned") = map;
        Ok(())
    }

    /// The first time `map` has a layout, records the ranges this shard owns
    /// in its Raft log. Later changes come only from splits.
    async fn record_owned_ranges(&self, map: &ShardMap) -> Result<(), Status> {
        let unset = self
            .master_state(|s| s.ranges.owned.is_none())
            .unwrap_or(false);
        if unset && map.has_layout() && self.is_leader().await {
            self.propose(MasterCommand::SetOwnedRanges {
                shard_id: self.shard_id.clone(),
                ranges: map.ranges_of(&self.shard_id),
            })
            .await?;
        }
        Ok(())
    }

    /// Keeps the shard map fresh and drives splits, every second.
    pub async fn run(self) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut tick: u64 = 0;
        loop {
            interval.tick().await;
            tick += 1;
            let splitting = self
                .master_state(|s| s.ranges.outgoing.is_some() || s.ranges.incoming.is_some())
                .unwrap_or(false);
            let unset = self
                .master_state(|s| s.ranges.owned.is_none())
                .unwrap_or(false);
            if splitting || unset || tick.is_multiple_of(5) {
                if let Err(e) = self.refresh_map().await {
                    tracing::debug!("Shard map refresh failed: {}", e);
                }
            }
            if !splitting || !self.is_leader().await {
                continue;
            }
            if let Err(e) = self.drive_outgoing().await {
                tracing::warn!("Outgoing split: {}", e);
            }
            if let Err(e) = self.drive_incoming().await {
                tracing::warn!("Incoming split: {}", e);
            }
        }
    }
}
