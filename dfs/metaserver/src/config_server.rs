use crate::dfs::config_service_server::ConfigService;
use crate::dfs::{
    BeginSplitRequest, BeginSplitResponse, DecideSplitRequest, DecideSplitResponse,
    FetchShardMapRequest, FetchShardMapResponse, GetSplitRequest, GetSplitResponse, ShardPeers,
    SplitInfo,
};
use crate::simple_raft::{
    AppCommand, AppState, Command, ConfigCommand, Event, SplitDecision, SplitRecord,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct MyConfigServer {
    state: Arc<Mutex<AppState>>,
    raft_tx: mpsc::Sender<Event>,
}

/// Parses `start=shard,start=shard` (the first start must be empty), e.g.
/// `=shard-1,/m=shard-2`.
pub fn parse_layout(spec: &str) -> Result<BTreeMap<String, String>, String> {
    spec.split(',')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (start, shard) = part
                .split_once('=')
                .ok_or_else(|| format!("'{}' is not start=shard", part))?;
            dfs_common::ids::check_shard_id(shard)?;
            Ok((start.to_string(), shard.to_string()))
        })
        .collect()
}

pub fn split_info(record: &SplitRecord, target_peers: Vec<String>) -> SplitInfo {
    SplitInfo {
        split_id: record.split_id.clone(),
        source_shard: record.source.clone(),
        target_shard: record.target.clone(),
        target_peers,
        start: record.range.start.clone(),
        end: record.range.end.clone(),
        state: match record.decision {
            SplitDecision::Pending => "pending",
            SplitDecision::Committed => "committed",
            SplitDecision::Aborted => "aborted",
        }
        .to_string(),
    }
}

impl MyConfigServer {
    pub fn new(state: Arc<Mutex<AppState>>, raft_tx: mpsc::Sender<Event>) -> Self {
        MyConfigServer { state, raft_tx }
    }

    /// Sets `layout` as the initial ranges once all its shards registered.
    /// Every Config Server node runs this; only the leader's proposal commits,
    /// and the apply ignores it once a layout is set.
    pub fn spawn_layout_bootstrap(&self, layout: BTreeMap<String, String>) {
        let state = self.state.clone();
        let raft_tx = self.raft_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let ready = match &*state.lock().expect("Mutex poisoned") {
                    AppState::Config(c) if c.shard_map.has_layout() => return,
                    AppState::Config(c) => layout.values().all(|s| c.shard_map.has_shard(s)),
                    _ => return,
                };
                if !ready {
                    continue;
                }
                let (tx, rx) = tokio::sync::oneshot::channel();
                let command = Command::App(AppCommand::Config(ConfigCommand::SetLayout {
                    starts: layout.clone(),
                }));
                if raft_tx
                    .send(Event::ClientRequest {
                        command,
                        reply_tx: tx,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                let _ = rx.await;
            }
        });
    }

    async fn ensure_linearizable_read(&self) -> Result<(), Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::GetReadIndex { reply_tx: tx })
            .await
            .map_err(|e| Status::internal(format!("Failed to send to Raft node: {}", e)))?;

        match rx.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(hint)) => Err(Status::failed_precondition(format!(
                "Not Leader|{}",
                hint.unwrap_or_default()
            ))),
            Err(_) => Err(Status::internal("Raft response error")),
        }
    }

    /// Proposes `command` and waits until it is committed and applied.
    async fn propose(&self, command: ConfigCommand) -> Result<(), Status> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.raft_tx
            .send(Event::ClientRequest {
                command: Command::App(AppCommand::Config(command)),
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

    fn with_config<T>(
        &self,
        f: impl FnOnce(&crate::simple_raft::ConfigStateInner) -> T,
    ) -> Result<T, Status> {
        match &*self.state.lock().expect("Mutex poisoned") {
            AppState::Config(c) => Ok(f(c)),
            _ => Err(Status::internal("Wrong state type")),
        }
    }

    fn split(&self, split_id: &str) -> Result<SplitInfo, Status> {
        self.with_config(|c| {
            c.splits.get(split_id).map(|r| {
                let peers = c.shard_map.get_shard_peers(&r.target).unwrap_or_default();
                split_info(r, peers)
            })
        })?
        .ok_or_else(|| Status::not_found(format!("No split {}", split_id)))
    }
}

#[tonic::async_trait]
impl ConfigService for MyConfigServer {
    async fn fetch_shard_map(
        &self,
        _request: Request<FetchShardMapRequest>,
    ) -> Result<Response<FetchShardMapResponse>, Status> {
        self.ensure_linearizable_read().await?;
        self.with_config(|c| {
            let shards: HashMap<String, ShardPeers> = c
                .shard_map
                .shard_peers()
                .iter()
                .map(|(id, peers)| {
                    (
                        id.clone(),
                        ShardPeers {
                            peers: peers.clone(),
                        },
                    )
                })
                .collect();
            Response::new(FetchShardMapResponse {
                shards,
                range_starts: c.shard_map.range_starts().clone().into_iter().collect(),
            })
        })
    }

    async fn register_master(
        &self,
        request: Request<crate::dfs::RegisterMasterRequest>,
    ) -> Result<Response<crate::dfs::RegisterMasterResponse>, Status> {
        let req = request.into_inner();
        let success = self
            .propose(ConfigCommand::RegisterMaster {
                address: req.address,
                shard_id: req.shard_id,
            })
            .await
            .is_ok();
        Ok(Response::new(crate::dfs::RegisterMasterResponse {
            success,
        }))
    }

    async fn shard_heartbeat(
        &self,
        request: Request<crate::dfs::ShardHeartbeatRequest>,
    ) -> Result<Response<crate::dfs::ShardHeartbeatResponse>, Status> {
        let req = request.into_inner();
        let success = self
            .propose(ConfigCommand::ShardHeartbeat {
                address: req.address,
                rps_per_prefix: req.rps_per_prefix,
            })
            .await
            .is_ok();
        Ok(Response::new(crate::dfs::ShardHeartbeatResponse {
            success,
        }))
    }

    async fn begin_split(
        &self,
        request: Request<BeginSplitRequest>,
    ) -> Result<Response<BeginSplitResponse>, Status> {
        let req = request.into_inner();
        self.ensure_linearizable_read().await?;
        // A pending split of this source is returned as is, so a source that
        // failed before freezing can resume it.
        let pending = self.with_config(|c| {
            c.splits
                .values()
                .find(|r| r.source == req.source_shard && r.decision == SplitDecision::Pending)
                .map(|r| r.split_id.clone())
        })?;
        let split_id = match pending {
            Some(id) => id,
            None => {
                let id = uuid::Uuid::new_v4().to_string();
                self.propose(ConfigCommand::BeginSplit {
                    split_id: id.clone(),
                    source: req.source_shard.clone(),
                    split_key: req.split_key.clone(),
                })
                .await?;
                id
            }
        };
        let split = self.split(&split_id).map_err(|_| {
            Status::failed_precondition(format!(
                "Cannot split {} at {}: not the owner, already a range start, \
                 another split pending, or no standby shard",
                req.source_shard, req.split_key
            ))
        })?;
        if split.start != req.split_key {
            return Err(Status::failed_precondition(format!(
                "Split {} of {} at {} is pending",
                split.split_id, req.source_shard, split.start
            )));
        }
        Ok(Response::new(BeginSplitResponse { split: Some(split) }))
    }

    async fn decide_split(
        &self,
        request: Request<DecideSplitRequest>,
    ) -> Result<Response<DecideSplitResponse>, Status> {
        let req = request.into_inner();
        self.split(&req.split_id)?;
        self.propose(ConfigCommand::DecideSplit {
            split_id: req.split_id.clone(),
            commit: req.commit,
        })
        .await?;
        Ok(Response::new(DecideSplitResponse {
            split: Some(self.split(&req.split_id)?),
        }))
    }

    async fn get_split(
        &self,
        request: Request<GetSplitRequest>,
    ) -> Result<Response<GetSplitResponse>, Status> {
        let req = request.into_inner();
        self.ensure_linearizable_read().await?;
        Ok(Response::new(GetSplitResponse {
            split: Some(self.split(&req.split_id)?),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_layout() {
        let layout = parse_layout("=shard-1,/m=shard-2").unwrap();
        assert_eq!(layout.get("").unwrap(), "shard-1");
        assert_eq!(layout.get("/m").unwrap(), "shard-2");
        assert!(parse_layout("shard-1").is_err());
        assert!(
            parse_layout("=../x").is_err(),
            "ChunkServers refuse such a shard id"
        );
    }
}
