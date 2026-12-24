//! The heartbeats to the Masters, and how this server finds them
//! (docs/finding_masters.md).
//!
//! In each round every Master of the list gets a heartbeat, all at the same time,
//! so that one that does not answer delays none of the others. The seeds that are
//! not in the list are only asked for theirs. Every answer has the list of that
//! Master, and one that is new in it gets its first heartbeat in the same round.

use crate::chunkserver::{EcRecord, Issuer, MyChunkServer};
use crate::dfs::chunk_server_command::CommandType;
use crate::dfs::master_service_client::MasterServiceClient;
use crate::dfs::{
    ChunkServerCommand, HeartbeatRequest, ListMastersRequest, MasterList, ReplicaReport,
};
use dfs_common::masters::{fence_id, View};
use dfs_common::security::Role;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::Instant;
use tonic::transport::Channel;
use tonic::Status;

/// Limit for each call to a Master.
const RPC_TIMEOUT: Duration = Duration::from_secs(3);
const INTERVAL: Duration = Duration::from_secs(5);
const MIN_INTERVAL: Duration = Duration::from_secs(1);

pub struct Heartbeats {
    pub server: MyChunkServer,
    pub rack: String,
    /// The Masters check what this server holds when they see a new one.
    pub incarnation: String,
}

/// What this server has, the same for all Masters of a round.
#[derive(Clone, Copy)]
struct Usage {
    used: u64,
    available: u64,
    chunks: u64,
}

impl Heartbeats {
    pub fn new(server: MyChunkServer, rack: String) -> Self {
        Heartbeats {
            server,
            rack,
            incarnation: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub async fn run(self) {
        let term_wanted = self.server.term_wanted();
        loop {
            let started = Instant::now();
            self.round().await;
            // The next round in 5 seconds, or at once when a write waits for a
            // term that no Master has told yet, or when there is no list yet. At
            // most one round a second, however many writes wait.
            let known = self.server.masters().cluster().is_some();
            tokio::select! {
                _ = tokio::time::sleep(if known { INTERVAL } else { MIN_INTERVAL }) => {}
                _ = term_wanted.notified() => {
                    tokio::time::sleep_until(started + MIN_INTERVAL).await;
                }
            }
        }
    }

    /// One heartbeat to each Master of the list, and a question to each seed
    /// that is not in it.
    pub async fn round(&self) {
        let usage = self.usage();
        let masters = self.server.masters();
        let mut calls = FuturesUnordered::new();
        // Whom a heartbeat was sent to, and who was asked for the list only.
        let (mut told, mut asked) = (HashSet::new(), HashSet::new());
        loop {
            let listed = masters.listed();
            for address in masters.targets() {
                let beats = listed.contains(&address);
                let new = if beats {
                    told.insert(address.clone())
                } else {
                    !told.contains(&address) && asked.insert(address.clone())
                };
                if new {
                    calls.push(self.call(address, beats, usage));
                }
            }
            if calls.next().await.is_none() {
                return;
            }
        }
    }

    async fn call(&self, address: String, beats: bool, usage: Usage) {
        let called = async {
            if beats {
                self.beat(&address, usage).await
            } else {
                self.ask(&address).await
            }
        };
        if let Err(e) = called.await {
            tracing::warn!("Master {address}: {e:#}");
        }
    }

    async fn connect(&self, address: &str) -> anyhow::Result<MasterServiceClient<Channel>> {
        let endpoint = self.server.tls().grpc_endpoint(address, Role::Master)?;
        let endpoint = endpoint.connect_timeout(RPC_TIMEOUT).timeout(RPC_TIMEOUT);
        let client = MasterServiceClient::new(endpoint.connect().await?);
        Ok(client.max_decoding_message_size(crate::chunkserver::MAX_GRPC_MESSAGE_SIZE))
    }

    fn hear(&self, from: &str, list: MasterList) {
        let masters = list.masters.into_iter().map(|m| (m.id, m.address));
        let view = View {
            cluster: list.cluster,
            number: list.number,
            list: masters.collect(),
        };
        self.server.masters().hear(from, view);
    }

    async fn ask(&self, address: &str) -> anyhow::Result<()> {
        let mut client = self.connect(address).await?;
        let list = client.list_masters(ListMastersRequest {}).await?;
        self.hear(address, list.into_inner());
        Ok(())
    }

    async fn beat(&self, address: &str, usage: Usage) -> anyhow::Result<()> {
        let server = &self.server;
        let Some(cluster) = server.masters().cluster() else {
            return Ok(()); // nobody is listed then
        };
        let mut client = match self.connect(address).await {
            Ok(client) => client,
            Err(e) => {
                server.bad_blocks().silent(address);
                return Err(e);
            }
        };
        let bad_blocks = server.bad_blocks().for_master(address);
        let request = HeartbeatRequest {
            chunk_server_address: server.advertised().to_string(),
            used_space: usage.used,
            available_space: usage.available,
            chunk_count: usage.chunks,
            bad_blocks: bad_blocks.clone(),
            rack_id: self.rack.clone(),
            new_replicas: server.take_replica_reports(address),
            deleted_blocks: server.take_deleted_blocks(address),
            encoded_blocks: server.take_encode_reports(address),
            incarnation: self.incarnation.clone(),
            absent_blocks: server.take_absent_blocks(address),
            verified_blocks: server.take_verified_blocks(address),
            verified_encodes: server.take_verify_reports(address),
            cluster,
        };
        let answer: Result<_, Status> = client.heartbeat(request).await;
        let answer = match answer {
            Ok(answer) => answer.into_inner(),
            Err(e) => {
                server.bad_blocks().silent(address);
                return Err(e.into());
            }
        };
        if let Some(list) = answer.masters {
            self.hear(address, list);
        }
        anyhow::ensure!(
            answer.cluster == cluster,
            "it is of cluster {:016x}, not of {cluster:016x}: its commands are ignored",
            answer.cluster
        );
        server.bad_blocks().acknowledged(address, bad_blocks);
        let fence = fence_id(cluster);
        let term = answer.master_term;
        server.observe_master_term(&fence, term).await;
        for command in answer.commands {
            obey(server, address, &fence, term, command);
        }
        Ok(())
    }

    fn usage(&self) -> Usage {
        let dir = self.server.get_storage_dir();
        let available = fs2::free_space(&dir).unwrap_or(0);
        let total = fs2::total_space(&dir).unwrap_or(0);
        Usage {
            used: total.saturating_sub(available),
            available,
            chunks: std::fs::read_dir(&dir).map_or(0, |entries| entries.count()) as u64,
        }
    }
}

/// Starts the work for a command of the Master at the address `master`, sent
/// with its `term`. What comes of it is in a later heartbeat to that Master.
fn obey(server: &MyChunkServer, master: &str, fence: &str, term: u64, command: ChunkServerCommand) {
    match CommandType::try_from(command.r#type) {
        Ok(CommandType::Replicate) => {
            let chunk_server_clone = server.clone();
            let block_id = command.block_id.clone();
            let target = command.target_chunk_server_address.clone();
            let replaces = command.replaces_location.clone();
            let command_id = command.command_id.clone();
            let expected = command.blake3.clone();
            let copy_name = command.copy_name.unwrap_or(0);
            let master = master.to_string();
            let shard = fence.to_string();

            tokio::spawn(async move {
                match chunk_server_clone
                    .initiate_replication(
                        Issuer {
                            shard_id: &shard,
                            term,
                        },
                        &block_id,
                        &target,
                        &expected,
                        copy_name,
                    )
                    .await
                {
                    // Tell the Master, so it records the copy.
                    Ok(()) => chunk_server_clone.queue_replica_report(
                        &master,
                        ReplicaReport {
                            block_id,
                            location: target,
                            replaces_location: replaces,
                            command_id,
                            copy_name,
                        },
                    ),
                    Err(e) => tracing::warn!(
                        "Replication of block {} to {} failed: {}",
                        block_id,
                        target,
                        e
                    ),
                }
            });
        }
        Ok(CommandType::Delete) => {
            let chunk_server_clone = server.clone();
            let block_id = command.block_id.clone();
            let name = command.copy_name;
            let master = master.to_string();
            let shard = fence.to_string();

            tokio::spawn(async move {
                match chunk_server_clone
                    .delete_copy(&shard, term, &block_id, name)
                    .await
                {
                    Ok(false) => {}
                    // Confirm, so the Master may place a copy here again.
                    Ok(true) => {
                        tracing::info!("Deleted block {} on Master's command", block_id);
                        chunk_server_clone.queue_deleted_block(&master, block_id);
                    }
                    Err(e) => tracing::warn!("Failed to delete block {}: {}", block_id, e),
                }
            });
        }
        Ok(CommandType::ReconstructEcShard) => {
            let chunk_server_clone = server.clone();
            let block_id = command.block_id.clone();
            let copy_name = command.copy_name.unwrap_or(0);
            let shard_index = command.shard_index as usize;
            let data_shards = command.ec_data_shards as usize;
            let parity_shards = command.ec_parity_shards as usize;
            let sources = command.ec_shard_sources.clone();
            let record = EcRecord {
                blake3: command.blake3.clone(),
                shard_blake3: command.ec_shard_blake3.clone(),
                original_size: command.original_block_size,
            };
            let location = command.target_chunk_server_address.clone();
            let replaces = command.replaces_location.clone();
            let command_id = command.command_id.clone();
            let master = master.to_string();

            tokio::spawn(async move {
                match chunk_server_clone
                    .reconstruct_ec_shard(
                        block_id.clone(),
                        shard_index,
                        data_shards,
                        parity_shards,
                        sources,
                        record,
                        copy_name,
                    )
                    .await
                {
                    Ok(()) => chunk_server_clone.queue_replica_report(
                        &master,
                        ReplicaReport {
                            block_id,
                            location,
                            replaces_location: replaces,
                            command_id,
                            copy_name,
                        },
                    ),
                    Err(e) => {
                        tracing::error!(
                            "EC reconstruct failed for block {} shard {}: {}",
                            block_id,
                            shard_index,
                            e
                        );
                    }
                }
            });
        }
        Ok(CommandType::EncodeEc) => {
            let chunk_server_clone = server.clone();
            let master = master.to_string();
            let shard = fence.to_string();

            tokio::spawn(async move {
                let c = command;
                match chunk_server_clone
                    .encode_to_ec(
                        Issuer {
                            shard_id: &shard,
                            term,
                        },
                        &c.block_id,
                        &c.ec_block_id,
                        c.ec_data_shards as usize,
                        c.ec_parity_shards as usize,
                        &c.ec_shard_targets,
                        &c.blake3,
                    )
                    .await
                {
                    Ok(shard_blake3) => chunk_server_clone.queue_encode_report(
                        &master,
                        crate::dfs::EcEncodeReport {
                            command_id: c.command_id,
                            block_id: c.block_id,
                            ec_block_id: c.ec_block_id,
                            shard_blake3,
                        },
                    ),
                    Err(e) => tracing::warn!("EC encode of block {} failed: {}", c.block_id, e),
                }
            });
        }
        Ok(CommandType::VerifyEc) => {
            let chunk_server_clone = server.clone();
            let master = master.to_string();
            tokio::spawn(async move {
                let c = command;
                let record = EcRecord {
                    blake3: c.blake3,
                    shard_blake3: c.ec_shard_blake3,
                    original_size: c.original_block_size,
                };
                match chunk_server_clone
                    .verify_ec_encode(
                        &c.block_id,
                        c.ec_data_shards as usize,
                        c.ec_parity_shards as usize,
                        &c.ec_shard_sources,
                        &record,
                    )
                    .await
                {
                    Ok(verified) => chunk_server_clone.queue_verify_report(
                        &master,
                        crate::dfs::EcVerifyReport {
                            command_id: c.command_id,
                            ec_block_id: c.block_id,
                            verified,
                        },
                    ),
                    Err(e) => tracing::warn!("VERIFY_EC of block {} not done: {}", c.block_id, e),
                }
            });
        }
        Ok(CommandType::MoveToCold) => {
            let server_clone = server.clone();
            let block_id = command.block_id.clone();
            tokio::spawn(async move {
                match server_clone.move_block_to_cold(&block_id).await {
                    Ok(()) => tracing::info!("Moved block {} to cold tier", block_id),
                    Err(e) => tracing::warn!("Failed to move block {} to cold: {}", block_id, e),
                }
            });
        }
        Ok(CommandType::Verify) => {
            let server_clone = server.clone();
            let block_id = command.block_id.clone();
            let expected = command.blake3.clone();
            let master = master.to_string();
            tokio::spawn(async move {
                match server_clone.verify_copy(&block_id, &expected).await {
                    Ok(true) => server_clone.queue_verified_block(&master, block_id),
                    Ok(false) => {} // reported as bad
                    Err(e) => tracing::warn!("VERIFY of block {} failed: {}", block_id, e),
                }
            });
        }
        Ok(CommandType::Check) => {
            let server_clone = server.clone();
            let master = master.to_string();
            tokio::task::spawn_blocking(move || {
                server_clone.check_held(&master, &command.check_block_ids)
            });
        }
        Ok(CommandType::Unknown) | Err(_) => {
            // No-op for unhandled command types
        }
    }
}

#[cfg(test)]
mod tests;
